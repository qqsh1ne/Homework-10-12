import os
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row)


def initialize():
    with connect() as db:
        db.execute("""CREATE TABLE IF NOT EXISTS jobs (
            id uuid PRIMARY KEY, status text NOT NULL,
            word_count integer, completed_at timestamptz)""")
        db.execute("""CREATE TABLE IF NOT EXISTS outbox (
            id uuid PRIMARY KEY, event_type text NOT NULL, payload jsonb NOT NULL,
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            published_at timestamptz)""")
        db.execute("""CREATE TABLE IF NOT EXISTS processed (
            consumer text NOT NULL, event_id uuid NOT NULL,
            PRIMARY KEY (consumer, event_id))""")


def emit(db, kind, payload):
    db.execute("INSERT INTO outbox(id,event_type,payload) VALUES (%s,%s,%s)",
               (uuid4(), kind, Jsonb(payload)))


def first_delivery(db, consumer, event_id):
    return db.execute("""INSERT INTO processed VALUES (%s,%s)
        ON CONFLICT DO NOTHING RETURNING event_id""", (consumer, event_id)).fetchone()


def relay_one(publish):
    with connect() as db:
        event = db.execute("""SELECT * FROM outbox WHERE published_at IS NULL
            ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
        if event is None:
            return False
        publish(event)
        db.execute("UPDATE outbox SET published_at=clock_timestamp() WHERE id=%s",
                   (event["id"],))
    return True
