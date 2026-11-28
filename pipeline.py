import argparse
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
import time
from uuid import UUID

from confluent_kafka import Consumer
import psycopg


TOPIC = "telemetry"


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"])


def parse_event(payload):
    if payload is None:
        raise ValueError("empty payload")
    event = json.loads(payload, parse_float=Decimal)
    event_id = UUID(event["event_id"])
    device = event["device_id"]
    if not isinstance(device, str) or not device.strip() or "\x00" in device:
        raise ValueError("invalid device_id")
    device.encode("utf-8")
    event_time = datetime.fromisoformat(event["event_time"])
    if event_time.utcoffset() is None:
        raise ValueError("event_time needs a UTC offset")
    event_time = event_time.astimezone(timezone.utc)
    temperature = event["temperature"]
    if type(temperature) not in (int, Decimal):
        raise ValueError("temperature must be a JSON number")
    temperature = Decimal(temperature)
    if not (-100 <= temperature <= 200 and temperature == round(temperature, 2)):
        raise ValueError("temperature outside supported range or precision")
    return event_id, device, event_time, temperature


def reject(conn, message, reason):
    conn.execute(
        """INSERT INTO rejected VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT DO NOTHING""",
        (message.topic(), message.partition(), message.offset(), message.value(), reason),
    )
    return "quarantine"


def store_message(conn, message):
    try:
        event = parse_event(message.value())
    except (ValueError, TypeError, KeyError, AttributeError, InvalidOperation, OverflowError):
        return reject(conn, message, "invalid event")

    event_id, device, event_time, temperature = event
    inserted = conn.execute(
        """INSERT INTO events (event_id, device_id, event_time, temperature)
           VALUES (%s, %s, %s, %s)
           ON CONFLICT (event_id) DO NOTHING
           RETURNING event_id""",
        event,
    ).fetchone()
    if inserted is None:
        existing = conn.execute(
            """SELECT device_id, event_time, temperature FROM events WHERE event_id = %s""",
            (event_id,),
        ).fetchone()
        if existing == (device, event_time, temperature):
            return "duplicate"
        return reject(conn, message, "event_id reused with different data")

    conn.execute(
        """INSERT INTO minute_metrics VALUES (%s, %s, 1, %s)
           ON CONFLICT (minute_utc, device_id) DO UPDATE SET
               readings = minute_metrics.readings + 1,
               temperature_sum = minute_metrics.temperature_sum + EXCLUDED.temperature_sum""",
        (event_time.replace(second=0, microsecond=0), device, temperature),
    )
    # The UPDATE locks the existing day row until the whole event commits.
    conn.execute(
        """INSERT INTO pending_days VALUES (%s)
           ON CONFLICT (day) DO UPDATE SET day = EXCLUDED.day""",
        (event_time.date(),),
    )
    return "stored"


def stream():
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA"],
        "group.id": "p2-telemetry",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    try:
        consumer.subscribe([TOPIC])
        with connect() as conn:
            conn.autocommit = True
            while True:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error())
                with conn.transaction():
                    result = store_message(conn, message)
                offsets = consumer.commit(message=message, asynchronous=False)
                if any(offset.error for offset in offsets):
                    raise RuntimeError(f"Offset commit failed: {offsets}")
                print(f"{message.partition()}:{message.offset()} {result}")
    finally:
        consumer.close()


def recalculate(conn):
    with conn.transaction():
        row = conn.execute(
            """SELECT day FROM pending_days
               WHERE day < ((now() AT TIME ZONE 'UTC') - interval '15 minutes')::date
               ORDER BY day LIMIT 1 FOR UPDATE SKIP LOCKED"""
        ).fetchone()
        if row is None:
            return None

        day = row[0]
        # The row lock serializes refresh and enqueuing for this day. At READ COMMITTED
        # the aggregate query sees writes committed before it starts.
        conn.execute(
            """INSERT INTO daily_report (day, device_id, readings, temperature_sum)
               SELECT %s, device_id, count(*), sum(temperature)
               FROM events
               WHERE event_time >= (%s::timestamp AT TIME ZONE 'UTC')
                 AND event_time < ((%s::date + 1)::timestamp AT TIME ZONE 'UTC')
               GROUP BY device_id
               ON CONFLICT (day, device_id) DO UPDATE SET
                   readings = EXCLUDED.readings,
                   temperature_sum = EXCLUDED.temperature_sum,
                   calculated_at = transaction_timestamp()""",
            (day, day, day),
        )
        conn.execute("DELETE FROM pending_days WHERE day = %s", (day,))
        return day


def batch(once):
    with connect() as conn:
        conn.autocommit = True
        while True:
            day = recalculate(conn)
            if day is not None:
                print(f"daily report refreshed: {day}")
            elif once:
                return
            else:
                time.sleep(5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["stream", "batch", "demo"])
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.mode == "stream":
        stream()
    elif args.mode == "batch":
        batch(args.once)
    else:
        from demo import run
        run()


if __name__ == "__main__":
    main()
