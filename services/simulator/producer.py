import argparse
import json
import random
import time
from datetime import datetime, timezone
import pandas as pd
from kafka import KafkaProducer

def parse_args():
    parser = argparse.ArgumentParser(description="NYC Taxi Event Replay Simulator")
    parser.add_argument("--file", default="data/train.csv", help="Đường dẫn file CSV nguồn")
    parser.add_argument("--bootstrap", default="localhost:29092", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="trip-events", help="Kafka topic đích")
    parser.add_argument("--rate", type=float, default=10.0, help="Số event/giây (VD: 1, 10, 50)")
    parser.add_argument("--limit", type=int, default=1000, help="Số chuyến đi tối đa để phát")
    parser.add_argument("--seed", type=int, default=42, help="Seed để tái lập kết quả")
    return parser.parse_args()

def build_events(df):
    events = []
    for row in df.itertuples(index=False):
        trip_id = str(row.id)
        base_payload = {
            "trip_id": trip_id,
            "vendor_id": int(row.vendor_id),
            "passenger_count": int(row.passenger_count),
            "pickup_longitude": float(row.pickup_longitude),
            "pickup_latitude": float(row.pickup_latitude),
            "dropoff_longitude": float(row.dropoff_longitude),
            "dropoff_latitude": float(row.dropoff_latitude),
        }
        events.append({
            "event_id": f"{trip_id}_started",
            "event_type": "trip.started",
            "event_time": str(row.pickup_datetime),
            "schema_version": "1.0",
            "payload": base_payload,
        })
        events.append({
            "event_id": f"{trip_id}_ended",
            "event_type": "trip.ended",
            "event_time": str(row.dropoff_datetime),
            "schema_version": "1.0",
            "payload": {**base_payload, "trip_duration": int(row.trip_duration)},
        })
    events.sort(key=lambda e: e["event_time"])
    return events

def main():
    args = parse_args()
    random.seed(args.seed)

    print(f"Đang đọc dữ liệu từ {args.file} (limit={args.limit} chuyến)...")
    df = pd.read_csv(args.file, nrows=args.limit)
    events = build_events(df)
    print(f"Tổng số event sẽ phát: {len(events)} (tốc độ: {args.rate} event/giây)")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    sent_ok = 0
    sent_fail = 0
    delay = 1.0 / args.rate if args.rate > 0 else 0

    for idx, evt in enumerate(events, start=1):
        evt["producer_time"] = datetime.now(timezone.utc).isoformat()
        trip_id = evt["payload"]["trip_id"]
        try:
            producer.send(args.topic, key=trip_id, value=evt)
            sent_ok += 1
        except Exception as e:
            sent_fail += 1
            print(f"[ERROR] Gửi thất bại event {evt['event_id']}: {e}")

        if idx % 100 == 0 or idx == len(events):
            print(f"Tiến độ: {idx}/{len(events)} | OK={sent_ok} | FAIL={sent_fail}")

        if delay > 0:
            time.sleep(delay)

    producer.flush()
    producer.close()
    print(f"Hoàn tất phát dữ liệu! Tổng gửi OK: {sent_ok}, Thất bại: {sent_fail}")

if __name__ == "__main__":
    main()