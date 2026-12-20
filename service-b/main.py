import json
import logging
import os
import time
from datetime import datetime, timezone
from uuid import UUID

import pika

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"
PROCESSING_SECONDS = 2.5
ACK_DELAY_SECONDS = float(os.getenv("ACK_DELAY_SECONDS", "0"))


def connect() -> pika.BlockingConnection:
    parameters = pika.URLParameters(RABBITMQ_URL)
    parameters.socket_timeout = 5
    parameters.stack_timeout = 10
    parameters.blocked_connection_timeout = 5
    return pika.BlockingConnection(parameters)


def parse_task(body: bytes) -> tuple[str, str]:
    task = json.loads(body)
    if not isinstance(task, dict):
        raise ValueError("Task must be a JSON object")

    job_id = task.get("id")
    text = task.get("text")
    if not isinstance(job_id, str) or not isinstance(text, str):
        raise ValueError("Task must contain a UUID id and text")

    UUID(job_id)
    return job_id, text


def handle_task(channel, method, properties, body: bytes) -> None:
    try:
        job_id, text = parse_task(body)
    except ValueError as exc:
        logger.warning("Invalid task; rejecting message: %s", exc)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    logger.info("Processing job %s (redelivered=%s)", job_id, method.redelivered)
    time.sleep(PROCESSING_SECONDS)

    # Word counting is deterministic and has no external side effects.
    result = {"wordCount": len(text.split())}
    event = {
        "id": job_id,
        "result": result,
        "completedAt": datetime.now(timezone.utc).isoformat(),
    }

    channel.basic_publish(
        exchange="",
        routing_key=RESULTS_QUEUE,
        body=json.dumps(event).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,
            type="JobCompleted",
            message_id=job_id,
        ),
        mandatory=True,
    )
    logger.info("JobCompleted published for %s: %s", job_id, result)

    # Optional pause for demonstrating redelivery after publishing the result.
    if ACK_DELAY_SECONDS > 0:
        logger.info("Waiting %s seconds before ACK for %s", ACK_DELAY_SECONDS, job_id)
        time.sleep(ACK_DELAY_SECONDS)

    # Publisher confirms guarantee the broker accepted the result before we ack the task.
    # If publishing fails, the connection is closed and the unacked task is requeued.
    channel.basic_ack(delivery_tag=method.delivery_tag)
    logger.info("Task %s acknowledged", job_id)


def run_worker() -> None:
    while True:
        try:
            with connect() as connection:
                channel = connection.channel()
                channel.queue_declare(queue=TASKS_QUEUE, durable=True)
                channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
                channel.confirm_delivery()
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(
                    queue=TASKS_QUEUE,
                    on_message_callback=handle_task,
                    auto_ack=False,
                )
                logger.info("Listening for tasks")
                channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError) as exc:
            logger.warning("Worker disconnected: %s", exc)
            time.sleep(2)


if __name__ == "__main__":
    try:
        run_worker()
    except KeyboardInterrupt:
        logger.info("Worker stopped")
