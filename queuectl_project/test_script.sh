#!/usr/bin/env bash
set -e
echo "Starting test script for queuectl"
python3 queuectl.py enqueue '{"id":"ok1","command":"echo OK1","max_retries":2}'
python3 queuectl.py enqueue '{"id":"fail1","command":"bash -c \"exit 2\"","max_retries":2}'
python3 queuectl.py enqueue '{"id":"badcmd","command":"nonexistentcommand","max_retries":2}'
echo "Listing pending jobs:"
python3 queuectl.py list --state pending
echo "Starting a single worker for 8 seconds to process jobs..."
( python3 queuectl.py worker start --count 1 & pid=$! ; sleep 8 ; echo "Requesting stop"; python3 queuectl.py worker stop ; wait $pid ) || true
echo "Final job states:"
python3 queuectl.py list
echo "DLQ entries:"
python3 queuectl.py dlq list