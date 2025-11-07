# enqueue a success job
python queuectl.py enqueue '{"id":"t1","command":"echo success"}'

# enqueue a failing job (unknown command) to test retry & DLQ
python queuectl.py enqueue '{"id":"t2","command":"false","max_retries":2}'

# run workers in foreground
python queuectl.py worker run --count 2
# watch output; t2 will retry then move to DLQ after 2 attempts

# Check DLQ
python queuectl.py dlq list

