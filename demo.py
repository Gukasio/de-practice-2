"""Publish a repeatable scenario and verify actual database results."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
import time
from uuid import uuid4

from confluent_kafka import Producer

from pipeline import TOPIC, connect


def send(producer, records):
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))

    for key, payload in records:
        producer.produce(TOPIC, key=key, value=json.dumps(payload), on_delivery=delivered)
    if producer.flush(15) or errors:
        raise RuntimeError(f"Delivery failed: {errors}")


def wait_for(conn, label, query, parameters, expected):
    deadline = time.monotonic() + 45
    while True:
        actual = conn.execute(query, parameters).fetchall()
        if actual == expected:
            print(f"OK {label}: {actual}")
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{label}: expected {expected}, got {actual}")
        time.sleep(0.5)


def run():
    midnight = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    day = (midnight - timedelta(days=3)).date()
    next_day = day + timedelta(days=1)
    device = f"sensor-{uuid4().hex[:10]}"

    def reading(date, clock, temperature):
        return {
            "event_id": str(uuid4()),
            "device_id": device,
            "event_time": f"{date}T{clock}+00:00",
            "temperature": temperature,
        }

    first = reading(day, "23:58:00", 20)
    next_reading = reading(next_day, "00:01:00", 30)
    late = reading(day, "23:59:00", 24)
    conflicting = {**late, "temperature": 99}
    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA"],
        "enable.idempotence": True,
        "acks": "all",
    })
    daily = """SELECT day, readings, temperature_sum FROM daily_report
               WHERE device_id = %s ORDER BY day"""
    expected_final = [(day, 2, Decimal("44.00")), (next_day, 1, Decimal("30.00"))]

    with connect() as conn:
        conn.autocommit = True
        print(f"Device {device}, test UTC days {day} and {next_day}")
        send(producer, [(device, event) for event in (first, next_reading)])
        wait_for(conn, "initial daily reports", daily, (device,), [
            (day, 1, Decimal("20.00")), (next_day, 1, Decimal("30.00")),
        ])

        send(producer, [(device, event) for event in (late, late, conflicting)])
        wait_for(conn, "conflicting copy quarantined",
                 """SELECT reason FROM rejected
                    WHERE position(convert_to(%s, 'UTF8') in payload) > 0""",
                 (late["event_id"],),
                 [("event_id reused with different data",)])
        wait_for(conn, "daily report corrected", daily, (device,), expected_final)
        wait_for(conn, "unique events",
                 "SELECT count(*) FROM events WHERE device_id = %s", (device,), [(3,)])
        wait_for(conn, "live one-minute windows",
                 """SELECT minute_utc, readings, temperature_sum FROM minute_metrics
                    WHERE device_id = %s ORDER BY minute_utc""", (device,), [
                     (datetime.fromisoformat(event["event_time"]), 1,
                      Decimal(event["temperature"]))
                     for event in (first, late, next_reading)
                 ])
