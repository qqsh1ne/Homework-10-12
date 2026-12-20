import logging
from contextlib import asynccontextmanager
from datetime import datetime
from threading import Event, Thread
from typing import Literal
from uuid import UUID, uuid4

import psycopg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from messaging import consume, relay
from storage import connect, emit, initialize

logging.basicConfig(level=logging.INFO)


class JobRequest(BaseModel):
    text: str


class JobResult(BaseModel):
    wordCount: int = Field(ge=0)


class ResultEvent(BaseModel):
    id: UUID
    result: JobResult
    completedAt: datetime


class AcceptedJob(BaseModel):
    id: UUID
    status: Literal["ACCEPTED"] = "ACCEPTED"


class CompletedJob(ResultEvent):
    status: Literal["DONE"] = "DONE"


class CancelledJob(BaseModel):
    id: UUID
    status: Literal["CANCELLED"] = "CANCELLED"


def handle_result(db, kind, payload):
    if kind not in ("ResultPrepared", "JobCompleted"):
        raise ValueError("Unexpected result event")
    event = ResultEvent.model_validate(payload)
    changed = db.execute("""UPDATE jobs SET status='DONE',word_count=%s,completed_at=%s
        WHERE id=%s AND status='ACCEPTED' RETURNING id""",
        (event.result.wordCount, event.completedAt, event.id)).fetchone()
    if changed:
        emit(db, "JobCompleted", {"id": str(event.id)})


@asynccontextmanager
async def lifespan(app):
    initialize()
    stop = Event()
    threads = [Thread(target=relay, args=(stop, "tasks"), daemon=True),
               Thread(target=consume, args=(stop, "results", handle_result), daemon=True)]
    for thread in threads:
        thread.start()
    try:
        yield
    finally:
        stop.set()
        for thread in threads:
            thread.join(timeout=5)


app = FastAPI(title="Job API", lifespan=lifespan)


@app.post("/jobs", status_code=202)
def create_job(request: JobRequest) -> AcceptedJob:
    job = AcceptedJob(id=uuid4())
    try:
        with connect() as db:
            db.execute("INSERT INTO jobs(id,status) VALUES (%s,'ACCEPTED')", (job.id,))
            emit(db, "JobAccepted", {"id": str(job.id), "text": request.text})
    except psycopg.OperationalError as exc:
        raise HTTPException(503, "Job storage unavailable") from exc
    return job


@app.get("/jobs/{job_id}")
def get_job(job_id: UUID) -> AcceptedJob | CompletedJob | CancelledJob:
    with connect() as db:
        row = db.execute("SELECT * FROM jobs WHERE id=%s", (job_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "Job not found")
    if row["status"] == "DONE":
        return CompletedJob(id=job_id, result=JobResult(wordCount=row["word_count"]),
                            completedAt=row["completed_at"])
    if row["status"] == "CANCELLED":
        return CancelledJob(id=job_id)
    return AcceptedJob(id=job_id)


@app.delete("/jobs/{job_id}")
def cancel_job(job_id: UUID) -> CancelledJob:
    with connect() as db:
        row = db.execute("SELECT status FROM jobs WHERE id=%s FOR UPDATE", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "Job not found")
        if row["status"] != "CANCELLED":
            db.execute("""UPDATE jobs SET status='CANCELLED',word_count=NULL,completed_at=NULL
                WHERE id=%s""", (job_id,))
            emit(db, "JobCancelled", {"id": str(job_id), "reason": "client_request"})
    return CancelledJob(id=job_id)
