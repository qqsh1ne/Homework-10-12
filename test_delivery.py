import json
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

from psycopg import sql
from psycopg.conninfo import make_conninfo

from main import JobRequest, cancel_job, create_job, get_job, handle_result
from messaging import apply_event, broker, publish
from storage import connect, emit, initialize, relay_one


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        schema_name = "test_" + uuid4().hex
        schema = sql.Identifier(schema_name)
        admin = connect()
        self.addCleanup(admin.close)
        admin.autocommit = True
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        self.addCleanup(admin.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        url = make_conninfo(os.environ["DATABASE_URL"], options="-csearch_path=" + schema_name)
        env = patch.dict(os.environ, DATABASE_URL=url)
        env.start()
        self.addCleanup(env.stop)
        initialize()

    def test_crash_after_confirm_before_mark(self):
        job = create_job(JobRequest(text="two words"))
        relay_one(lambda event: None)  # The accepted task has left A.
        payload = {"id": str(job.id), "result": {"wordCount": 2},
                   "completedAt": "2026-12-20T12:00:00Z"}
        with connect() as db:
            emit(db, "ResultPrepared", payload)

        with broker() as connection:
            channel = connection.channel()
            queue = channel.queue_declare(queue="", exclusive=True).method.queue
            channel.confirm_delivery()

            def publish_then_crash(event):
                publish(channel, queue, event)
                raise RuntimeError("interrupted after confirm")

            with self.assertRaisesRegex(RuntimeError, "after confirm"):
                relay_one(publish_then_crash)
            with connect() as db:
                row = db.execute("SELECT published_at FROM outbox WHERE event_type='ResultPrepared'").fetchone()
                self.assertIsNone(row["published_at"])
            self.assertTrue(relay_one(lambda event: publish(channel, queue, event)))
            deliveries = []
            for _ in range(2):
                method, props, body = channel.basic_get(queue)
                self.assertIsNotNone(method)
                apply_event("results", props.message_id, props.type, json.loads(body), handle_result)
                channel.basic_ack(method.delivery_tag)
                deliveries.append((props.message_id, get_job(job.id)))
        self.assertEqual(deliveries[0], deliveries[1])
        self.assertEqual(deliveries[0][1].result.wordCount, 2)
        with connect() as db:
            self.assertEqual(db.execute("SELECT count(*) AS n FROM processed").fetchone()["n"], 1)
            self.assertEqual(db.execute("SELECT count(*) AS n FROM outbox WHERE event_type='JobCompleted'").fetchone()["n"], 1)

    def test_late_result_after_cancel(self):
        job = create_job(JobRequest(text="one"))
        cancel_job(job.id)
        cancel_job(job.id)
        apply_event("results", uuid4(), "ResultPrepared",
                    {"id": str(job.id), "result": {"wordCount": 1},
                     "completedAt": "2026-12-20T12:00:00Z"}, handle_result)
        self.assertEqual(get_job(job.id).status, "CANCELLED")
        with connect() as db:
            events = db.execute("SELECT event_type FROM outbox ORDER BY created_at").fetchall()
        self.assertEqual([row["event_type"] for row in events], ["JobAccepted", "JobCancelled"])
