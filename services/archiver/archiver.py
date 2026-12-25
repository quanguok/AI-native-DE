import json
import time
from collections import defaultdict
from datetime import datetime, timezone
import boto3
import requests
from kafka import KafkaConsumer

# Cấu hình Kafka, SeaweedFS (S3) & ClickHouse
BOOTSTRAP = "localhost:29092"
TOPIC_EVENTS = "trip-events"
GROUP_ID = "historical-archiver-group"

S3_ENDPOINT = "http://localhost:9000"
S3_BUCKET = "taxi-raw-events"

CLICKHOUSE_URL = "http://localhost:8123"
CLICKHOUSE_USER = "default"
CLICKHOUSE_PASSWORD = "clickhouse123"
CLICKHOUSE_DB = "taxi_analytics"
CLICKHOUSE_TABLE = "trip_events_raw"

def get_s3_client():
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        region_name="us-east-1",
    )
    try:
        s3.head_bucket(Bucket=S3_BUCKET)
    except Exception:
        s3.create_bucket(Bucket=S3_BUCKET)
    return s3

def get_pickup_grid(lat, lon):
    return f"{round(lat, 2)},{round(lon, 2)}"

def flush_to_storage(s3, events):
    if not events:
        return

    # 1. Lưu raw events vào SeaweedFS theo partition: event_type / date
    grouped = defaultdict(list)
    for evt in events:
        evt_date = evt["event_time"][:10]  # YYYY-MM-DD
        grouped[(evt["event_type"], evt_date)].append(evt)

    ts = int(time.time() * 1000)
    for (evt_type, evt_date), batch in grouped.items():
        key = f"event_type={evt_type}/date={evt_date}/batch_{ts}.jsonl"
        body = "\n".join(json.dumps(e) for e in batch)
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body.encode("utf-8"))

    # 2. Chuẩn hóa & nạp batch vào ClickHouse qua HTTP JSONEachRow
    ch_rows = []
    for evt in events:
        p = evt["payload"]
        ch_rows.append({
            "event_id": evt["event_id"],
            "event_type": evt["event_type"],
            "event_time": evt["event_time"],
            "producer_time": evt["producer_time"].replace("T", " ")[:23],
            "trip_id": p["trip_id"],
            "vendor_id": p["vendor_id"],
            "passenger_count": p["passenger_count"],
            "pickup_longitude": p["pickup_longitude"],
            "pickup_latitude": p["pickup_latitude"],
            "dropoff_longitude": p["dropoff_longitude"],
            "dropoff_latitude": p["dropoff_latitude"],
            "trip_duration": p.get("trip_duration", None),
            "pickup_grid": get_pickup_grid(p["pickup_latitude"], p["pickup_longitude"]),
        })

    payload = "\n".join(json.dumps(r) for r in ch_rows)
    query = f"INSERT INTO {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE} FORMAT JSONEachRow"
    resp = requests.post(
        CLICKHOUSE_URL,
        params={"query": query, "user": CLICKHOUSE_USER, "password": CLICKHOUSE_PASSWORD},
        data=payload.encode("utf-8"),
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"ClickHouse insert failed: {resp.text}")

def main():
    s3 = get_s3_client()
    consumer = KafkaConsumer(
        TOPIC_EVENTS,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Archiver đang lắng nghe '{TOPIC_EVENTS}' (group={GROUP_ID})...")
    buffer = []
    total = 0
    BATCH_SIZE = 200

    try:
        while True:
            records = consumer.poll(timeout_ms=2000)
            for _, msgs in records.items():
                for msg in msgs:
                    buffer.append(msg.value)
                    if len(buffer) >= BATCH_SIZE:
                        flush_to_storage(s3, buffer)
                        consumer.commit()
                        total += len(buffer)
                        print(f"Đã lưu trữ & nạp ClickHouse: {total} events")
                        buffer.clear()
            if buffer and not records:
                flush_to_storage(s3, buffer)
                consumer.commit()
                total += len(buffer)
                print(f"Đã lưu trữ & nạp ClickHouse: {total} events")
                buffer.clear()
    except KeyboardInterrupt:
        if buffer:
            flush_to_storage(s3, buffer)
            consumer.commit()
            total += len(buffer)
        print(f"Đã dừng Archiver. Tổng số event đã lưu trữ: {total}")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()