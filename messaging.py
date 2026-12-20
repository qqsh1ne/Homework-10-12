import json
import logging
import os
from uuid import UUID

import pika
import psycopg

from storage import connect, first_delivery, relay_one

log = logging.getLogger(__name__)


def broker():
    return pika.BlockingConnection(pika.URLParameters(os.environ["RABBITMQ_URL"]))


def publish(channel, queue, event):
    channel.basic_publish(
        exchange="", routing_key=queue, mandatory=True,
        body=json.dumps(event["payload"]).encode(),
        properties=pika.BasicProperties(
            content_type="application/json", delivery_mode=2,
            message_id=str(event["id"]), type=event["event_type"]))

def relay(stop, queue):
    while not stop.is_set():
        try:
            with broker() as connection:
                channel = connection.channel()
                channel.queue_declare(queue=queue, durable=True)
                channel.confirm_delivery()

                while not stop.is_set():
                    if not relay_one(lambda event: publish(channel, queue, event)):
                        connection.process_data_events(time_limit=0.15)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError) as exc:
            log.warning("Relay retry: %s", exc)
            stop.wait(1)


def apply_event(queue, event_id, kind, payload, handler):
    with connect() as db:
        if first_delivery(db, queue, event_id):
            handler(db, kind, payload)


def consume(stop, queue, handler, ack_delay=0):
    def receive(channel, method, properties, body):
        try:
            payload = json.loads(body)
            UUID(payload["id"])
            event_id = UUID(properties.message_id or payload["id"])
            kind = properties.type or ("JobAccepted" if queue == "tasks" else "JobCompleted")
            log.info("Receiving %s for %s (redelivered=%s)", kind, payload["id"], method.redelivered)
            apply_event(queue, event_id, kind, payload, handler)
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            log.warning("Rejected invalid message: %s", exc)
            channel.basic_nack(method.delivery_tag, requeue=False)
            return
        stop.wait(ack_delay)
        channel.basic_ack(method.delivery_tag)

    while not stop.is_set():
        try:
            with broker() as connection:
                channel = connection.channel()
                channel.queue_declare(queue=queue, durable=True)
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(queue, receive, auto_ack=False)
                log.info("Listening for %s", queue)
                while not stop.is_set():
                    connection.process_data_events(time_limit=1)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError) as exc:
            log.warning("Consumer retry: %s", exc)
            stop.wait(1)
