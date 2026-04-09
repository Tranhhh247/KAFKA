"""
04_consumer_alert.py - Consumer 3: Phát hiện ùn tắc và sinh cảnh báo
Ngưỡng: vol > 500 xe/15 phút trên một đoạn đường → CẢNH BÁO
Ghi log ra data/output_alerts.csv
"""

import json
import csv
import os
import sys
from datetime import datetime
from collections import defaultdict

try:
    from kafka import KafkaConsumer
    from kafka.errors import NoBrokersAvailable
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

KAFKA_BROKER = "localhost:9092"
INPUT_TOPIC  = "traffic_cleaned"
GROUP_ID     = "group_alerter"
OUTPUT_ALERTS = "data/output_alerts.csv"
TIMEOUT_MS   = 10_000

# Ngưỡng cảnh báo
VOL_THRESHOLD = 500   # xe/15 phút
SEVERE_THRESHOLD = 750


def classify_alert(vol: int) -> str:
    if vol >= SEVERE_THRESHOLD:
        return "NGHIÊM TRỌNG"
    elif vol >= VOL_THRESHOLD:
        return "CẢNH BÁO"
    return None


def run_consumer():
    if not KAFKA_AVAILABLE:
        print("[MODE] Demo – phát hiện ùn tắc từ CSV.")
        _demo_mode()
        return

    print("=" * 55)
    print("  CONSUMER 3: PHÁT HIỆN ÙN TẮC (traffic_cleaned)")
    print("=" * 55)
    print(f"Ngưỡng cảnh báo   : vol > {VOL_THRESHOLD}")
    print(f"Ngưỡng nghiêm trọng: vol > {SEVERE_THRESHOLD}")
    print()

    try:
        consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=GROUP_ID,
            auto_offset_reset="earliest",
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            consumer_timeout_ms=TIMEOUT_MS,
        )
    except NoBrokersAvailable:
        print("[ERROR] Không kết nối Kafka.")
        sys.exit(1)

    alerts = []
    total = 0
    alert_count = defaultdict(int)

    with open(OUTPUT_ALERTS, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "alert_id", "level", "boro", "street", "segmentid",
            "datetime", "vol", "detected_at"
        ])
        writer.writeheader()

        for msg in consumer:
            record = msg.value
            total += 1
            vol = int(record.get("vol", 0))
            level = classify_alert(vol)

            if level:
                alert = {
                    "alert_id"   : f"ALT-{total:07d}",
                    "level"      : level,
                    "boro"       : record.get("boro", ""),
                    "street"     : record.get("street", ""),
                    "segmentid"  : record.get("segmentid", ""),
                    "datetime"   : record.get("datetime", ""),
                    "vol"        : vol,
                    "detected_at": _now(),
                }
                writer.writerow(alert)
                alert_count[level] += 1
                alerts.append(alert)
                print(f"[{_now()}] [{level}] {record.get('boro')} | "
                      f"{record.get('street')} | {vol} xe")

    consumer.close()
    print()
    print("=" * 55)
    print(f"[OK] Consumer 3 hoàn tất! {total:,} records kiểm tra.")
    print(f"     Cảnh báo    : {alert_count.get('CẢNH BÁO', 0):,}")
    print(f"     Nghiêm trọng: {alert_count.get('NGHIÊM TRỌNG', 0):,}")
    print(f"     Output: {OUTPUT_ALERTS}")
    print("=" * 55)


def _demo_mode():
    CLEAN_CSV = "data/output_cleaned.csv"
    if not os.path.exists(CLEAN_CSV):
        CLEAN_CSV = "data/traffic_clean.csv"
    if not os.path.exists(CLEAN_CSV):
        print(f"[ERROR] Không tìm thấy cleaned CSV.")
        return

    total = 0
    alert_count = defaultdict(int)

    with open(CLEAN_CSV, newline="", encoding="utf-8") as fin, \
         open(OUTPUT_ALERTS, "w", newline="", encoding="utf-8") as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=[
            "alert_id", "level", "boro", "street", "segmentid",
            "datetime", "vol", "detected_at"
        ])
        writer.writeheader()
        for row in reader:
            total += 1
            vol = int(float(row.get("vol", 0)))
            level = classify_alert(vol)
            if level:
                alert = {
                    "alert_id"   : f"ALT-{total:07d}",
                    "level"      : level,
                    "boro"       : row.get("boro", ""),
                    "street"     : row.get("street", ""),
                    "segmentid"  : row.get("segmentid", ""),
                    "datetime"   : row.get("datetime", ""),
                    "vol"        : vol,
                    "detected_at": _now(),
                }
                writer.writerow(alert)
                alert_count[level] += 1

    print(f"[OK] Kiểm tra {total:,} records.")
    print(f"[OK] Cảnh báo    : {alert_count.get('CẢNH BÁO', 0):,}")
    print(f"[OK] Nghiêm trọng: {alert_count.get('NGHIÊM TRỌNG', 0):,}")
    print(f"[OK] Output: {OUTPUT_ALERTS}")


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


if __name__ == "__main__":
    run_consumer()
