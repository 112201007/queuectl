#!/usr/bin/env python3
import argparse
import sqlite3
import json
import subprocess
import threading
import time
import os

DB_FILE = "queue.db"
WORKER_SHUTDOWN_KEY = "shutdown"

def get_conn():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def now_iso():
    return time.strftime("%Y-%m-%d %H:%M:%S")

def now_ts():
    return time.time()

def init_db():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS jobs(
            id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            state TEXT NOT NULL,
            attempts INTEGER DEFAULT 0,
            max_retries INTEGER DEFAULT 3,
            created_at TEXT,
            updated_at TEXT,
            next_attempt_at REAL DEFAULT 0,
            last_exit_code INTEGER,
            worker_id TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS control(
            key TEXT PRIMARY KEY,
            value TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS config(
            key TEXT PRIMARY KEY,
            value TEXT
        )
    """)
    conn.commit()
    conn.close()

def get_config(key, default=None):
    conn = get_conn()
    cur = conn.execute("SELECT value FROM config WHERE key=?", (key,))
    row = cur.fetchone()
    conn.close()
    if row:
        return row["value"]
    return default

def set_config(key, value):
    conn = get_conn()
    conn.execute("INSERT OR REPLACE INTO config(key,value) VALUES(?,?)", (key, value))
    conn.commit()
    conn.close()

def enqueue_job(job_json):
    try:
        job = json.loads(job_json)
    except Exception:
        print("Invalid JSON")
        return

    required = ["id", "command"]
    for k in required:
        if k not in job:
            print(f"Missing required field: {k}")
            return

    job_id = job["id"]
    command = job["command"]
    max_retries = int(job.get("max_retries", int(get_config("max_retries", "3"))))
    created = now_iso()

    conn = get_conn()
    try:
        conn.execute("""
            INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, next_attempt_at)
            VALUES (?, ?, 'pending', 0, ?, ?, ?, 0)
        """, (job_id, command, max_retries, created, created))
        conn.commit()
        print(f"Enqueued job {job_id}")
    except sqlite3.IntegrityError:
        print(f"Job with id {job_id} already exists")
    conn.close()

class Worker:
    def __init__(self, worker_id, backoff_base):
        self.worker_id = worker_id
        self.backoff_base = backoff_base
        self._stop = threading.Event()

    def stop(self):
        self._stop.set()

    def stopped(self):
        return self._stop.is_set()

    def claim_job(self):
        conn = get_conn()
        cur = conn.cursor()
        now = now_ts()

        cur.execute("""
            UPDATE jobs
            SET state='processing', attempts=attempts+1, updated_at=?, worker_id=?
            WHERE id = (
                SELECT id FROM jobs
                WHERE state='pending' AND next_attempt_at<=?
                ORDER BY created_at LIMIT 1
            )
        """, (now_iso(), self.worker_id, now))

        if cur.rowcount == 0:
            conn.close()
            return None

        cur.execute("""
            SELECT * FROM jobs
            WHERE worker_id=? AND state='processing'
            ORDER BY updated_at DESC LIMIT 1
        """, (self.worker_id,))
        row = cur.fetchone()
        conn.close()

        if row:
            return dict(row)
        return None

    def update_job_state(self, job_id, **kwargs):
        fields = []
        vals = []

        for k, v in kwargs.items():
            fields.append(f"{k}=?")
            vals.append(v)

        fields.append("updated_at=?")
        vals.append(now_iso())
        vals.append(job_id)

        sql = "UPDATE jobs SET " + ", ".join(fields) + " WHERE id=?"
        conn = get_conn()
        conn.execute(sql, vals)
        conn.commit()
        conn.close()

    def process_job(self, job):
        job_id = job["id"]
        cmd = job["command"]
        attempts = job["attempts"]
        max_retries = job["max_retries"]

        print(f"Worker {self.worker_id} executing {job_id}: {cmd} (attempt {attempts}/{max_retries})")

        try:
            completed = subprocess.run(cmd, shell=True)
            exit_code = completed.returncode
        except Exception as e:
            print(f"Execution error: {e}")
            exit_code = 1

        if exit_code == 0:
            self.update_job_state(job_id, state="completed", last_exit_code=0, worker_id=None)
            print(f"Job {job_id} completed")
            return

        backoff_base = float(get_config("backoff_base", "2"))
        delay = backoff_base ** attempts

        if attempts >= max_retries:
            self.update_job_state(job_id, state="dead", last_exit_code=exit_code, worker_id=None)
            print(f"Job {job_id} moved to DLQ after {attempts} attempts")
        else:
            next_attempt = now_ts() + delay
            self.update_job_state(
                job_id,
                state="pending",
                next_attempt_at=next_attempt,
                last_exit_code=exit_code,
                worker_id=None,
            )
            print(f"Job {job_id} failed. Retrying after {int(delay)}s")

    def run_loop(self):
        print(f"Worker {self.worker_id} started")

        while not self.stopped():
            conn = get_conn()
            cur = conn.execute("SELECT value FROM control WHERE key=?", (WORKER_SHUTDOWN_KEY,))
            r = cur.fetchone()
            conn.close()

            if r:
                print(f"Worker {self.worker_id} detected shutdown")
                break

            job = self.claim_job()
            if not job:
                time.sleep(1)
                continue

            self.process_job(job)

        print(f"Worker {self.worker_id} stopped")

def start_workers(count):
    backoff_base = float(get_config("backoff_base", "2"))
    workers = []
    threads = []

    for i in range(count):
        w = Worker(worker_id=f"worker-{os.getpid()}-{i}", backoff_base=backoff_base)
        t = threading.Thread(target=w.run_loop, daemon=True)
        workers.append(w)
        threads.append(t)
        t.start()

    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Graceful shutdown requested")
        conn = get_conn()
        conn.execute("INSERT OR REPLACE INTO control(key,value) VALUES(?,?)", (WORKER_SHUTDOWN_KEY, now_iso()))
        conn.commit()
        conn.close()
        for t in threads:
            t.join()

def stop_workers():
    conn = get_conn()
    conn.execute("INSERT OR REPLACE INTO control(key,value) VALUES(?,?)", (WORKER_SHUTDOWN_KEY, now_iso()))
    conn.commit()
    conn.close()
    print("Shutdown request sent")

def status():
    conn = get_conn()
    cur = conn.execute("SELECT state, COUNT(*) AS cnt FROM jobs GROUP BY state")
    rows = cur.fetchall()

    print("Jobs summary:")
    totals = {r["state"]: r["cnt"] for r in rows}
    for s in ["pending", "processing", "completed", "failed", "dead"]:
        print(f"  {s}: {totals.get(s, 0)}")

    cur = conn.execute("SELECT value FROM control WHERE key=?", (WORKER_SHUTDOWN_KEY,))
    shutdown = cur.fetchone()
    if shutdown:
        print("Shutdown requested at:", shutdown["value"])

    conn.close()

def list_jobs(state=None):
    conn = get_conn()
    if state:
        cur = conn.execute("SELECT * FROM jobs WHERE state=? ORDER BY created_at", (state,))
    else:
        cur = conn.execute("SELECT * FROM jobs ORDER BY created_at")
    rows = cur.fetchall()

    for r in rows:
        print(dict(r))
    conn.close()

def dlq_list():
    list_jobs(state="dead")

def dlq_retry(job_id):
    conn = get_conn()
    cur = conn.execute("SELECT * FROM jobs WHERE id=? AND state='dead'", (job_id,))
    if not cur.fetchone():
        print("No such dead job")
        conn.close()
        return

    conn.execute("""
        UPDATE jobs
        SET state='pending', attempts=0, next_attempt_at=0, updated_at=?
        WHERE id=?
    """, (now_iso(), job_id))
    conn.commit()
    conn.close()

    print(f"Job {job_id} retried from DLQ")

def config_set(key, value):
    set_config(key, value)
    print(f"Config {key} set to {value}")

def parse_args():
    parser = argparse.ArgumentParser(prog="queuectl")
    sub = parser.add_subparsers(dest="cmd")

    enq = sub.add_parser("enqueue")
    enq.add_argument("job_json")

    worker = sub.add_parser("worker")
    wsub = worker.add_subparsers(dest="wcmd")
    wstart = wsub.add_parser("start")
    wstart.add_argument("--count", type=int, default=1)
    wsub.add_parser("stop")

    sub.add_parser("status")

    l = sub.add_parser("list")
    l.add_argument("--state", default=None)

    dlq = sub.add_parser("dlq")
    dlqsub = dlq.add_subparsers(dest="dsub")
    dlqsub.add_parser("list")
    dlqr = dlqsub.add_parser("retry")
    dlqr.add_argument("job_id")

    cfg = sub.add_parser("config")
    cfgsub = cfg.add_subparsers(dest="csub")
    cfgset = cfgsub.add_parser("set")
    cfgset.add_argument("key")
    cfgset.add_argument("value")

    return parser.parse_args()

def main():
    init_db()
    args = parse_args()

    if args.cmd == "enqueue":
        enqueue_job(args.job_json)
    elif args.cmd == "worker":
        if args.wcmd == "start":
            # FIX: clear old shutdown flag so workers actually run
            conn = get_conn()
            conn.execute("DELETE FROM control WHERE key=?", (WORKER_SHUTDOWN_KEY,))
            conn.commit()
            conn.close()

            start_workers(args.count)

        elif args.wcmd == "stop":
            stop_workers()
        else:
            print("worker subcommand required: start|stop")
    elif args.cmd == "status":
        status()
    elif args.cmd == "list":
        list_jobs(args.state)
    elif args.cmd == "dlq":
        if args.dsub == "list":
            dlq_list()
        elif args.dsub == "retry":
            dlq_retry(args.job_id)
        else:
            print("dlq subcommand required: list|retry")
    elif args.cmd == "config":
        if args.csub == "set":
            config_set(args.key, args.value)
        else:
            print("config subcommand required: set")
    else:
        print("No command provided. Use -h for help")

if __name__ == "__main__":
    main()
