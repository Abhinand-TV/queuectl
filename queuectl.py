#!/usr/bin/env python3
"""
queuectl.py

Simple CLI job queue with:
 - SQLite persistence
 - Workers (background runner)
 - Retries with exponential backoff
 - Dead Letter Queue (DLQ)
Usage: python queuectl.py <command> ...

Note: keep this file in a folder and run commands from that folder.
"""
import argparse
import sqlite3
import os
import sys
import json
import time
import datetime
import subprocess
import threading
import signal
import pathlib
import shlex
from typing import Optional

DB_PATH = "queue.db"
PID_FILE = "queuectl_worker.pid"
CONFIG_TABLE = "config"

# Default configuration
DEFAULT_CONFIG = {
    "max_retries": "3",   # default if not set in job itself
    "backoff_base": "2",  # exponential base
    "worker_poll_interval": "1"  # seconds
}

# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------
def now_iso():
    return datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)  # autocommit off as needed
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    if not os.path.exists(DB_PATH):
        print("Creating DB:", DB_PATH)
    conn = get_conn()
    c = conn.cursor()
    # jobs table
    c.execute("""
    CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        command TEXT NOT NULL,
        state TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        next_run_at TEXT,
        last_exit_code INTEGER,
        output TEXT
    )
    """)
    # simple config table
    c.execute(f"""
    CREATE TABLE IF NOT EXISTS {CONFIG_TABLE} (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """)
    # ensure defaults
    for k, v in DEFAULT_CONFIG.items():
        c.execute(f"INSERT OR IGNORE INTO {CONFIG_TABLE}(key, value) VALUES (?, ?)", (k, v))
    conn.commit()
    conn.close()

def get_config(key: str) -> Optional[str]:
    conn = get_conn()
    c = conn.cursor()
    c.execute(f"SELECT value FROM {CONFIG_TABLE} WHERE key=?", (key,))
    row = c.fetchone()
    conn.close()
    return row["value"] if row else None

def set_config(key: str, value: str):
    conn = get_conn()
    c = conn.cursor()
    c.execute(f"INSERT OR REPLACE INTO {CONFIG_TABLE}(key, value) VALUES (?, ?)", (key, value))
    conn.commit()
    conn.close()

# ---------------------------------------------------------------------------
# Job operations
# ---------------------------------------------------------------------------
def enqueue_job(job_json: str):
    """
    job_json is a JSON string with at least id and command.
    Accepts optional max_retries.
    """
    init_db()
    try:
        job = json.loads(job_json)
    except Exception as e:
        print("Invalid JSON:", e)
        return 1

    required = ["id", "command"]
    for r in required:
        if r not in job:
            print("Missing required field:", r)
            return 1

    job_id = job["id"]
    command = job["command"]
    max_retries = int(job.get("max_retries", get_config("max_retries") or 3))
    created_at = now_iso()
    updated_at = created_at
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("""
        INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, next_run_at)
        VALUES (?, ?, 'pending', 0, ?, ?, ?, ?)
        """, (job_id, command, max_retries, created_at, updated_at, created_at))
        conn.commit()
        print(f"Enqueued job {job_id}")
    except sqlite3.IntegrityError:
        print("Job with id already exists:", job_id)
        conn.rollback()
        return 1
    finally:
        conn.close()
    return 0

def list_jobs(state: Optional[str] = None):
    init_db()
    conn = get_conn()
    c = conn.cursor()
    if state:
        c.execute("SELECT * FROM jobs WHERE state = ? ORDER BY created_at", (state,))
    else:
        c.execute("SELECT * FROM jobs ORDER BY created_at")
    rows = c.fetchall()
    conn.close()
    for r in rows:
        print(dict(r))

def status():
    init_db()
    conn = get_conn()
    c = conn.cursor()
    c.execute("SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state")
    counts = {row["state"]: row["cnt"] for row in c.fetchall()}
    c.execute("SELECT COUNT(*) as active_workers FROM jobs WHERE state='processing'")
    processing = c.fetchone()["active_workers"]
    print("Job counts by state:")
    for s in ["pending", "processing", "completed", "failed", "dead"]:
        print(f"  {s}: {counts.get(s, 0)}")
    # active worker count (approx via PID file existence)
    if os.path.exists(PID_FILE):
        print("Worker process (background) appears to be running. PID file:", PID_FILE)
    else:
        print("No background worker process PID file found.")
    conn.close()

# ---------------------------------------------------------------------------
# Worker logic
# ---------------------------------------------------------------------------
def pick_and_lock_job(conn, backoff_base: float) -> Optional[sqlite3.Row]:
    """
    Atomically pick a pending job whose next_run_at <= now and lock it (set processing).
    Returns the job row or None.
    We'll:
      1) SELECT id WHERE state='pending' AND (next_run_at IS NULL OR next_run_at <= now)
      2) Attempt UPDATE to set state='processing', attempts=attempts+1 ... WHERE id=? AND state='pending'
      3) If update affected 1 row -> success and fetch row.
    """
    c = conn.cursor()
    now = now_iso()
    # 1. find candidate
    c.execute("BEGIN IMMEDIATE")  # start transaction; lock for safety
    c.execute("""
      SELECT id, command, attempts, max_retries FROM jobs
      WHERE state='pending' AND (next_run_at IS NULL OR next_run_at <= ?)
      ORDER BY created_at LIMIT 1
    """, (now,))
    row = c.fetchone()
    if not row:
        conn.commit()
        return None
    job_id = row["id"]
    # increment attempts and set state to processing, but only if still pending
    updated_at = now_iso()
    c.execute("""
      UPDATE jobs
      SET state='processing', attempts = attempts + 1, updated_at = ?
      WHERE id = ? AND state='pending'
    """, (updated_at, job_id))
    if c.rowcount == 1:
        # fetch updated job
        c.execute("SELECT * FROM jobs WHERE id=?", (job_id,))
        job_row = c.fetchone()
        conn.commit()
        return job_row
    else:
        conn.commit()
        return None

def run_command(command: str, timeout: Optional[int] = None):
    """
    Execute the command using the shell. Return (exit_code, stdout+stderr)
    """
    # Use shell=True to allow commands like "sleep 2" or "echo hi".
    try:
        # Use shlex for logging-friendly representation
        proc = subprocess.run(command, shell=True, capture_output=True, timeout=timeout, text=True)
        out = (proc.stdout or "") + (proc.stderr or "")
        return proc.returncode, out
    except subprocess.TimeoutExpired as te:
        return 124, f"timeout: {te}"
    except Exception as e:
        return 1, f"exec-error: {e}"

def worker_loop(stop_event: threading.Event, thread_id: int, poll_interval: float, backoff_base: float):
    conn = get_conn()
    # keep one connection per worker thread
    while not stop_event.is_set():
        job = pick_and_lock_job(conn, backoff_base)
        if not job:
            # nothing to do
            time.sleep(poll_interval)
            continue
        job_id = job["id"]
        cmd = job["command"]
        attempts = job["attempts"]
        max_retries = job["max_retries"]
        print(f"[worker-{thread_id}] picked job={job_id} attempts={attempts}/{max_retries} cmd={cmd}")
        # Execute command
        exit_code, output = run_command(cmd)
        updated_at = now_iso()
        c = conn.cursor()
        if exit_code == 0:
            # success -> mark completed
            c.execute("""
              UPDATE jobs
              SET state='completed', last_exit_code=?, output=?, updated_at=?
              WHERE id=?
            """, (exit_code, output, updated_at, job_id))
            conn.commit()
            print(f"[worker-{thread_id}] job {job_id} completed")
        else:
            # failure -> check if retry left
            attempts_now = attempts  # attempts was already incremented during lock
            if attempts_now >= max_retries:
                # move to dead
                c.execute("""
                  UPDATE jobs
                  SET state='dead', last_exit_code=?, output=?, updated_at=?
                  WHERE id=?
                """, (exit_code, output, updated_at, job_id))
                conn.commit()
                print(f"[worker-{thread_id}] job {job_id} moved to DLQ (dead). exit_code={exit_code}")
            else:
                # schedule retry with exponential backoff
                try:
                    delay = (backoff_base ** attempts_now)
                except Exception:
                    delay = (2 ** attempts_now)
                next_run = (datetime.datetime.utcnow() + datetime.timedelta(seconds=delay)).replace(microsecond=0).isoformat() + "Z"
                # mark as pending again
                c.execute("""
                  UPDATE jobs
                  SET state='pending', next_run_at=?, last_exit_code=?, output=?, updated_at=?
                  WHERE id=?
                """, (next_run, exit_code, output, updated_at, job_id))
                conn.commit()
                print(f"[worker-{thread_id}] job {job_id} scheduled retry in {delay}s (next_run_at={next_run})")
        # short pause between jobs
    conn.close()
    print(f"[worker-{thread_id}] stopping gracefully")

# ---------------------------------------------------------------------------
# Background process management (start/stop)
# ---------------------------------------------------------------------------
def start_background_worker(count: int):
    """
    Start a new background process that runs the worker runners.
    We'll spawn: python <thisfile> worker run --count <count>
    and write the PID to a pidfile.
    """
    if os.path.exists(PID_FILE):
        print("PID file exists. A background worker may already be running. Stop it first or remove", PID_FILE)
        return 1
    # spawn a detached process
    args = [sys.executable, os.path.abspath(__file__), "worker", "run", "--count", str(count)]
    # On Windows: creationflags to detach
    if os.name == "nt":
        p = subprocess.Popen(args, creationflags=subprocess.CREATE_NEW_CONSOLE)
    else:
        p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    pid = p.pid
    with open(PID_FILE, "w") as f:
        f.write(str(pid))
    print(f"Started background worker runner (PID {pid}) with {count} workers. PID file = {PID_FILE}")
    return 0

def stop_background_worker():
    if not os.path.exists(PID_FILE):
        print("No PID file. No background worker appears to be running.")
        return 1
    with open(PID_FILE, "r") as f:
        pid = int(f.read().strip())
    try:
        print("Stopping PID", pid)
        if os.name == "nt":
            subprocess.call(["taskkill", "/PID", str(pid), "/F"])
        else:
            os.kill(pid, signal.SIGTERM)
        time.sleep(0.5)
    except ProcessLookupError:
        print("Process not found; removing PID file.")
    except Exception as e:
        print("Error stopping process:", e)
    if os.path.exists(PID_FILE):
        try:
            os.remove(PID_FILE)
        except:
            pass
    print("Stopped.")
    return 0

# ---------------------------------------------------------------------------
# CLI handlers
# ---------------------------------------------------------------------------
def worker_run_foreground(count: int):
    """
    This command actually runs the worker threads in foreground.
    Use Ctrl+C to stop gracefully (graceful shutdown: finish current job).
    """
    init_db()
    stop_event = threading.Event()
    # set up signal handlers to ask threads to stop
    def _sigint_handler(signum, frame):
        print("Received stop signal, stopping workers (will finish current job)...")
        stop_event.set()
    signal.signal(signal.SIGINT, _sigint_handler)
    signal.signal(signal.SIGTERM, _sigint_handler)

    poll_interval = float(get_config("worker_poll_interval") or 1)
    backoff_base = float(get_config("backoff_base") or 2.0)
    print(f"Running {count} worker threads (poll_interval={poll_interval}s backoff_base={backoff_base})")
    threads = []
    for i in range(count):
        t = threading.Thread(target=worker_loop, args=(stop_event, i+1, poll_interval, backoff_base), daemon=True)
        threads.append(t)
        t.start()
    # wait until stopped
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
    except KeyboardInterrupt:
        stop_event.set()
    for t in threads:
        t.join()
    print("All workers stopped.")

def dlq_list():
    init_db()
    conn = get_conn()
    c = conn.cursor()
    c.execute("SELECT * FROM jobs WHERE state='dead' ORDER BY updated_at")
    rows = c.fetchall()
    conn.close()
    if not rows:
        print("DLQ empty.")
    for r in rows:
        print(dict(r))

def dlq_retry(job_id: str):
    init_db()
    conn = get_conn()
    c = conn.cursor()
    c.execute("SELECT * FROM jobs WHERE id=? AND state='dead'", (job_id,))
    row = c.fetchone()
    if not row:
        print("No dead job with id:", job_id)
        return 1
    # Reset attempts to 0 and set pending
    now = now_iso()
    c.execute("""
      UPDATE jobs
      SET state='pending', attempts=0, next_run_at=?, updated_at=?
      WHERE id=?
    """, (now, now, job_id))
    conn.commit()
    conn.close()
    print("Moved job back from DLQ to pending:", job_id)
    return 0

# ---------------------------------------------------------------------------
# Main CLI wiring
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(prog="queuectl", description="Minimal job queue CLI")
    sub = parser.add_subparsers(dest="sub")

    # enqueue
    p_enq = sub.add_parser("enqueue", help="Enqueue a job JSON")
    p_enq.add_argument("job_json", help="Job JSON string. Example: '{\"id\":\"job1\",\"command\":\"sleep 2\"}'")

    # worker
    p_worker = sub.add_parser("worker", help="Worker commands")
    wsub = p_worker.add_subparsers(dest="wsub")
    p_worker_start = wsub.add_parser("start", help="Start background worker process")
    p_worker_start.add_argument("--count", type=int, default=1)
    p_worker_stop = wsub.add_parser("stop", help="Stop background worker process")
    p_worker_run = wsub.add_parser("run", help=argparse.SUPPRESS)  # internal: actually run worker threads
    p_worker_run.add_argument("--count", type=int, default=1)

    # status
    sub.add_parser("status", help="Show summary of jobs & workers")

    # list
    p_list = sub.add_parser("list", help="List jobs")
    p_list.add_argument("--state", help="Filter by state (pending, processing, completed, failed, dead)", default=None)

    # dlq
    p_dlq = sub.add_parser("dlq", help="DLQ commands")
    dlq_sub = p_dlq.add_subparsers(dest="dlq_cmd")
    dlq_sub.add_parser("list", help="List DLQ")
    p_dlq_retry = dlq_sub.add_parser("retry", help="Retry a job from DLQ")
    p_dlq_retry.add_argument("job_id")

    # config
    p_cfg = sub.add_parser("config", help="Configuration")
    cfg_sub = p_cfg.add_subparsers(dest="cfg_cmd")
    p_cfg_set = cfg_sub.add_parser("set", help="Set config key")
    p_cfg_set.add_argument("key")
    p_cfg_set.add_argument("value")
    cfg_sub.add_parser("get", help="Show all config")

    args = parser.parse_args()

    # ensure DB ready
    init_db()

    if args.sub == "enqueue":
        return enqueue_job(args.job_json)
    elif args.sub == "worker":
        if args.wsub == "start":
            return start_background_worker(args.count)
        elif args.wsub == "stop":
            return stop_background_worker()
        elif args.wsub == "run":
            return worker_run_foreground(args.count)
        else:
            parser.print_help()
            return 1
    elif args.sub == "status":
        status()
        return 0
    elif args.sub == "list":
        list_jobs(state=args.state)
        return 0
    elif args.sub == "dlq":
        if args.dlq_cmd == "list":
            dlq_list()
            return 0
        elif args.dlq_cmd == "retry":
            return dlq_retry(args.job_id)
        else:
            print("dlq help")
            return 1
    elif args.sub == "config":
        if args.cfg_cmd == "set":
            set_config(args.key, args.value)
            print("Set", args.key, "=", args.value)
            return 0
        elif args.cfg_cmd == "get":
            for k in DEFAULT_CONFIG.keys():
                print(k, "=", get_config(k))
            return 0
        else:
            parser.print_help()
            return 1
    else:
        parser.print_help()
        return 1

if __name__ == "__main__":
    sys.exit(main())
