import logging
import os
import time
from datetime import datetime, timezone
from threading import Event, Thread

from messaging import consume, relay
from storage import emit, initialize

logging.basicConfig(level=logging.INFO)


def handle_task(db, kind, payload):
    job_id = payload["id"]
    if kind == "JobCancelled":
        # The cancellation may arrive before the original task.
        db.execute("""INSERT INTO jobs(id,status) VALUES (%s,'DISCARDED')
            ON CONFLICT(id) DO UPDATE SET status='DISCARDED',word_count=NULL,completed_at=NULL""",
            (job_id,))
        return
    if kind == "JobCompleted":
        # A owns the final status. This notification requires no worker action.
        return
    if kind != "JobAccepted" or not isinstance(payload.get("text"), str):
        raise ValueError("Invalid task")
    inserted = db.execute("""INSERT INTO jobs(id,status) VALUES (%s,'PREPARED')
        ON CONFLICT DO NOTHING RETURNING id""", (job_id,)).fetchone()
    if inserted:
        time.sleep(2.5)
        count = len(payload["text"].split())
        timestamp = datetime.now(timezone.utc)
        db.execute("UPDATE jobs SET word_count=%s,completed_at=%s WHERE id=%s",
                   (count, timestamp, job_id))
        emit(db, "ResultPrepared", {"id": job_id, "result": {"wordCount": count},
                                    "completedAt": timestamp.isoformat()})


if __name__ == "__main__":
    initialize()
    stop = Event()
    Thread(target=relay, args=(stop, "results"), daemon=True).start()
    try:
        consume(stop, "tasks", handle_task, float(os.getenv("ACK_DELAY_SECONDS", "0")))
    finally:
        stop.set()
