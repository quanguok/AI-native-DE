import json
import sqlite3
import time
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter, Gauge, start_http_server

# Cấu hình Kafka & SQLite
BOOTSTRAP = "localhost:29092"
TOPIC_EVENTS = "trip-events"
TOPIC_ALERTS = "trip-alerts"
DB_PATH = "data/realtime.db"

# Metrics cho Prometheus (xem trên Grafana)
EVENTS_PROCESSED = Counter("taxi_events_processed_total", "Tổng số event đã xử lý", ["event_type"])
ALERTS_SENT = Counter("taxi_alerts_sent_total", "Tổng số cảnh báo đã phát")
ACTIVE_TRIPS_GAUGE = Gauge("taxi_active_trips", "Số chuyến taxi đang hoạt động")

def init_db():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT,
            event_time TEXT,
            trip_id TEXT,
            trip_duration INTEGER,
            pickup_grid TEXT,
            passenger_count INTEGER,
            processed_at TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS active_trips (
            trip_id TEXT PRIMARY KEY,
            start_time TEXT,
            pickup_grid TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS trip_alerts (
            event_id TEXT,
            trip_id TEXT,
            reason TEXT,
            event_time TEXT,
            trip_duration INTEGER,
            PRIMARY KEY (event_id, reason)
        )
    """)
    conn.commit()
    return conn

def get_pickup_grid(lat, lon):
    # Gom nhóm tọa độ NYC thành lưới đơn giản (làm tròn 2 chữ số thập phân ~ 1km)
    return f"{round(lat, 2)},{round(lon, 2)}"

def check_anomalies(evt):
    alerts = []
    payload = evt["payload"]
    if evt["event_type"] == "trip.ended":
        duration = payload.get("trip_duration", 0)
        if duration > 7200 or duration <= 0:
            alerts.append(f"Thoi luong bat thuong: {duration}s")
    pax = payload.get("passenger_count", 0)
    if pax <= 0 or pax > 6:
        alerts.append(f"So hanh khach bat thuong: {pax}")
    lat, lon = payload.get("pickup_latitude", 0), payload.get("pickup_longitude", 0)
    if not (40.5 <= lat <= 41.0 and -74.3 <= lon <= -73.6):
        alerts.append(f"Toa do pickup ngoai NYC: ({lat}, {lon})")
    return alerts

def main():
    # Mở cổng 8000 để Prometheus scrape metric
    start_http_server(8000)
    conn = init_db()
    cur = conn.cursor()

    consumer = KafkaConsumer(
        TOPIC_EVENTS,
        bootstrap_servers=BOOTSTRAP,
        group_id="realtime-analytics-group",
        auto_offset_reset="earliest",
        enable_auto_commit=False,  # Manual commit để kiểm soát offset an toàn
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    alert_producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Đang lắng nghe topic '{TOPIC_EVENTS}'... (Metrics tại http://localhost:8000)")
    count = 0

    for msg in consumer:
        try:
            evt = msg.value
            event_id = evt["event_id"]
            event_type = evt["event_type"]
            event_time = evt["event_time"]
            payload = evt["payload"]
            trip_id = payload["trip_id"]
            pickup_grid = get_pickup_grid(payload["pickup_latitude"], payload["pickup_longitude"])
            duration = payload.get("trip_duration", None)
            now_iso = datetime.now(timezone.utc).isoformat()

            # 1. Idempotency: Chỉ chèn nếu event_id chưa từng được xử lý
            cur.execute("""
                INSERT OR IGNORE INTO processed_events
                (event_id, event_type, event_time, trip_id, trip_duration, pickup_grid, passenger_count, processed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (event_id, event_type, event_time, trip_id, duration, pickup_grid, payload["passenger_count"], now_iso))
            if cur.rowcount == 0:
                conn.rollback()
                consumer.commit()
                continue


            # 2. Cập nhật trạng thái active_trips
            if event_type == "trip.started":
                cur.execute("INSERT OR IGNORE INTO active_trips (trip_id, start_time, pickup_grid) VALUES (?, ?, ?)",
                            (trip_id, event_time, pickup_grid))
            elif event_type == "trip.ended":
                cur.execute("DELETE FROM active_trips WHERE trip_id = ?", (trip_id,))

            # 3. Rule Engine kiểm tra cảnh báo bất thường
            reasons = check_anomalies(evt)
            for reason in reasons:
                alert_evt = {
                    "event_id": event_id,
                    "trip_id": trip_id,
                    "reason": reason,
                    "event_time": event_time,
                    "trip_duration": duration,
                }
                alert_producer.send(TOPIC_ALERTS, key=trip_id, value=alert_evt).get(timeout=10)
                cur.execute("""
                    INSERT OR IGNORE INTO trip_alerts (event_id, trip_id, reason, event_time, trip_duration)
                    VALUES (?, ?, ?, ?, ?)
                """, (event_id, trip_id, reason, event_time, duration))
                ALERTS_SENT.inc()

            conn.commit()
            consumer.commit()  # Manual commit sau khi ghi SQLite thành công

            EVENTS_PROCESSED.labels(event_type=event_type).inc()
            cur.execute("SELECT COUNT(*) FROM active_trips")
            ACTIVE_TRIPS_GAUGE.set(cur.fetchone()[0])

            count += 1
            if count % 200 == 0:
                print(f"Đã xử lý {count} events | Active trips hiện tại: {ACTIVE_TRIPS_GAUGE._value.get()}")

        except Exception as e:
            print(f"[ERROR] Event offset {msg.offset}: {e}")
            conn.rollback()
            raise

if __name__ == "__main__":
    main()