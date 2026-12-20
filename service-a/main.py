import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime
from threading import Event, Lock, Thread
from typing import Literal
from uuid import UUID, uuid4

import pika
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field, ValidationError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"


class JobRequest(BaseModel):
    text: str


class JobResult(BaseModel):
    wordCount: int = Field(ge=0)


class JobCompleted(BaseModel):
    id: UUID
    result: JobResult
    completedAt: datetime


class AcceptedJob(BaseModel):
    id: UUID
    status: Literal["ACCEPTED"] = "ACCEPTED"


class CompletedJob(BaseModel):
    id: UUID
    status: Literal["DONE"] = "DONE"
    result: JobResult
    completedAt: datetime


jobs: dict[UUID, AcceptedJob | CompletedJob] = {}
jobs_lock = Lock()


def connect() -> pika.BlockingConnection:
    parameters = pika.URLParameters(RABBITMQ_URL)
    parameters.socket_timeout = 5
    parameters.stack_timeout = 10
    parameters.blocked_connection_timeout = 5
    return pika.BlockingConnection(parameters)


def publish_task(job_id: UUID, request: JobRequest) -> None:
    # Each HTTP request owns its connection; Pika channels cannot be shared across threads.
    with connect() as connection:
        channel = connection.channel()
        channel.queue_declare(queue=TASKS_QUEUE, durable=True)
        channel.confirm_delivery()
        channel.basic_publish(
            exchange="",
            routing_key=TASKS_QUEUE,
            body=json.dumps({"id": str(job_id), "text": request.text}).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                message_id=str(job_id),
            ),
            mandatory=True,
        )


def handle_result(channel, method, properties, body: bytes) -> None:
    try:
        event = JobCompleted.model_validate_json(body)
    except ValidationError:
        logger.warning("Invalid completion event; rejecting message")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    with jobs_lock:
        current = jobs.get(event.id)
        if current is None:
            logger.warning("Result for unknown job %s", event.id)
        elif current.status == "DONE":
            logger.info("Ignoring duplicate completion for job %s", event.id)
        else:
            jobs[event.id] = CompletedJob(
                id=event.id,
                result=event.result,
                completedAt=event.completedAt,
            )
            logger.info("Job %s completed", event.id)

    # Acknowledge only after the in-memory state has been updated.
    channel.basic_ack(delivery_tag=method.delivery_tag)


def consume_results(stop_event: Event) -> None:
    while not stop_event.is_set():
        try:
            with connect() as connection:
                channel = connection.channel()
                channel.queue_declare(queue=TASKS_QUEUE, durable=True)
                channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(
                    queue=RESULTS_QUEUE,
                    on_message_callback=handle_result,
                    auto_ack=False,
                )
                logger.info("Listening for results")

                while not stop_event.is_set():
                    connection.process_data_events(time_limit=1)
        except (pika.exceptions.AMQPError, OSError) as exc:
            logger.warning("Results listener disconnected: %s", exc)
            stop_event.wait(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    stop_event = Event()
    listener = Thread(target=consume_results, args=(stop_event,), daemon=True)
    listener.start()
    try:
        yield
    finally:
        stop_event.set()
        listener.join(timeout=12)


app = FastAPI(title="Job API", lifespan=lifespan)


@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED, response_model=AcceptedJob)
def create_job(request: JobRequest) -> AcceptedJob:
    job = AcceptedJob(id=uuid4())
    with jobs_lock:
        jobs[job.id] = job

    try:
        publish_task(job.id, request)
    except (pika.exceptions.AMQPError, OSError) as exc:
        with jobs_lock:
            jobs.pop(job.id, None)
        logger.warning("Failed to publish job %s: %s", job.id, exc)
        raise HTTPException(status_code=503, detail="Task queue unavailable") from exc

    logger.info("Job %s accepted", job.id)
    return job


@app.get("/jobs/{job_id}", response_model=AcceptedJob | CompletedJob)
def get_job(job_id: UUID) -> AcceptedJob | CompletedJob:
    with jobs_lock:
        job = jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job
