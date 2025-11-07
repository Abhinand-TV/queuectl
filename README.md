Developer: Abhinand T V
Tech Stack: Python (Click + SQLite)
Assignment: Backend Developer Internship - QueueCTL
📖 Overview

QueueCTL is a CLI-based background job queue system designed to manage and execute background tasks efficiently.
It supports multiple workers, retries with exponential backoff, persistent storage, and a Dead Letter Queue (DLQ) for permanently failed jobs.

This project demonstrates the implementation of a production-ready, fault-tolerant job queue system using Python.

🧩 Features

✅ Enqueue background jobs
✅ Parallel worker processing
✅ Retry with exponential backoff
✅ Dead Letter Queue (DLQ)
✅ Persistent storage (SQLite / JSON)
✅ Graceful worker shutdown
✅ Configurable retry and backoff
✅ Clean, simple CLI interface

⚙️ Architecture Overview
🧠 Core Components
Component	Description
Job Manager	Handles job creation, updates, and persistence in the database
Worker Manager	Manages worker threads/processes that execute jobs concurrently
Retry Mechanism	Automatically retries failed jobs using exponential backoff
DLQ (Dead Letter Queue)	Stores jobs that have exceeded maximum retry attempts
CLI Interface	Provides commands to enqueue, monitor, and manage jobs
🔄 Job Lifecycle

pending → Job is waiting for execution

processing → Picked up by a worker

completed → Executed successfully

failed → Failed execution, retry scheduled

dead → Moved to DLQ after exceeding retries

🧱 System Design
🧩 Data Model (SQLite)
Field	Type	Description
id	TEXT	Unique job ID
command	TEXT	Command to execute
state	TEXT	Job state (pending, processing, completed, failed, dead)
attempts	INTEGER	Retry count
max_retries	INTEGER	Maximum allowed retries
created_at	TEXT	Job creation time
updated_at	TEXT	Last updated time
🧰 Installation & Setup
1️⃣ Clone Repository
git clone https://github.com/<Abhinand-TV>/queuectl.git
cd queuectl

2️⃣ Create Virtual Environment
python -m venv venv
source venv/bin/activate    # On Windows: venv\Scripts\activate

3️⃣ Install Dependencies
pip install -r requirements.txt

🧪 Usage Guide

All operations are performed through the queuectl CLI.

🔹 Enqueue a Job
python queuectl.py enqueue '{"id":"job1","command":"echo Hello World"}'

🔹 Start Workers
python queuectl.py worker start --count 3

🔹 Stop Workers
python queuectl.py worker stop

🔹 Check System Status
python queuectl.py status

🔹 List Jobs by State
python queuectl.py list --state pending

🔹 View Dead Letter Queue
python queuectl.py dlq list

🔹 Retry a DLQ Job
python queuectl.py dlq retry job1

🔹 Configure Retry Settings
python queuectl.py config set max-retries 5
python queuectl.py config set backoff-base 2

⚙️ Retry & Backoff

Each failed job is retried with exponential backoff:

delay = base ^ attempts


Example (base = 2):

1st retry → 2 sec

2nd retry → 4 sec

3rd retry → 8 sec

After exceeding max_retries, the job is moved to the DLQ.

🧩 Persistence

All jobs and states are stored in a local SQLite database (jobs.db).
Jobs persist across restarts, ensuring no data loss.

🧰 Configuration

Configurations such as retry count and backoff base are stored in a config.json file.

Config Key	Description	Default
max_retries	Maximum number of retries per job	3
backoff_base	Base value for exponential backoff	2
🧾 Example Output
Enqueue
✅ Job job1 enqueued successfully

Worker Start
🚀 Started 3 workers
Worker-1 -> Processing job1
Worker-1 -> Completed job1

Status
Jobs: pending=0 | processing=0 | completed=1 | failed=0 | dead=0
Active Workers: 3

🧠 Assumptions & Trade-offs

SQLite chosen for simplicity and persistence.

CLI-only interface (no web UI) for focused backend functionality.

No job priorities implemented (bonus feature scope).

Retry delays are in seconds for simplicity.

Commands executed using Python’s subprocess module.

🧪 Testing Instructions
Run Basic Tests
python test_queuectl.py

Expected Scenarios

Successful job execution

Job failure → automatic retry → DLQ

Multiple workers processing jobs

Restart persistence check

