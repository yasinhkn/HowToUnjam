"""control.events (kopru -> Kafka) -> ClickHouse control_events + latency_log.

Mesaj sozlesmesi: docs/message_contract.md (schema 1), control.events bolumu.
"""
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import clickhouse_connect
from confluent_kafka import Consumer

BOOT = os.environ["KAFKA_BOOTSTRAP"]
TOPIC = os.environ["TOPIC_EVENTS"]
GROUP = os.getenv("CONSUMER_GROUP", "clickhouse-events-sink")
BATCH_MAX = int(os.getenv("BATCH_MAX", "100"))
FLUSH_SEC = float(os.getenv("FLUSH_SECONDS", "2"))

EVENT_COLS = ["event_time", "run_id", "kind", "junction", "tls_id", "old_program",
              "new_program", "level", "reason", "ts_sim_recv", "ts_sim_applied",
              "produced_ms", "decided_ms", "received_ms", "applied_ms"]
LAT_COLS = ["ts", "run_id", "junction", "produced_ms", "decided_ms", "received_ms",
            "applied_ms", "pipeline_latency_ms", "apply_wait_ms", "latency_ms"]

running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def ms_to_dt(v):
    return datetime.fromtimestamp(v / 1000, tz=timezone.utc)


def connect_clickhouse():
    while running:
        try:
            return clickhouse_connect.get_client(
                host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ["CLICKHOUSE_PORT"]),
                username=os.environ["CLICKHOUSE_USER"], password=os.environ["CLICKHOUSE_PASSWORD"],
                database=os.environ["CLICKHOUSE_DB"])
        except Exception as exc:
            print(f"ClickHouse'a baglanilamadi, tekrar denenecek: {exc}", flush=True)
            time.sleep(3)
    sys.exit(0)


def to_rows(e):
    produced = int(e.get("produced_ms") or 0)
    decided = int(e.get("decided_ms") or 0)
    received = int(e.get("received_ms") or 0)
    applied = int(e.get("applied_ms") or 0) or int(time.time() * 1000)
    run_id = e.get("run_id") or ""
    junction = e.get("junction") or ""
    event_row = [
        ms_to_dt(applied), run_id, e.get("kind") or "applied", junction,
        e.get("tls_id") or "", e.get("old_program") or "", e.get("new_program") or "",
        e.get("level") or "", e.get("reason") or "",
        float(e.get("ts_sim_recv") or 0), float(e.get("ts_sim_applied") or 0),
        produced, decided, received, applied,
    ]
    lat_row = [
        ms_to_dt(applied), run_id, junction, produced, decided, received, applied,
        received - produced, applied - received, applied - produced,
    ]
    return event_row, lat_row


def main():
    ch = connect_clickhouse()
    consumer = Consumer({
        "bootstrap.servers": BOOT,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    print(f"events-sink basladi: {TOPIC} -> ClickHouse", flush=True)

    events, lats = [], []
    last_flush = time.time()

    def flush():
        nonlocal events, lats, last_flush
        if events:
            ch.insert("control_events", events, column_names=EVENT_COLS)
            ch.insert("latency_log", lats, column_names=LAT_COLS)
            consumer.commit(asynchronous=False)
            print(f"{len(events)} olay yazildi", flush=True)
        events, lats = [], []
        last_flush = time.time()

    while running:
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                print(f"Kafka hatasi: {msg.error()}", flush=True)
            else:
                try:
                    ev, lat = to_rows(json.loads(msg.value().decode("utf-8")))
                    events.append(ev)
                    lats.append(lat)
                except Exception as exc:
                    print(f"Bozuk mesaj atlandi: {exc}", flush=True)
        if events and (len(events) >= BATCH_MAX or time.time() - last_flush >= FLUSH_SEC):
            try:
                flush()
            except Exception as exc:
                print(f"ClickHouse yazma hatasi: {exc}", flush=True)
                ch = connect_clickhouse()
    try:
        flush()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
