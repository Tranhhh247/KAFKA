"""
02_consumer_clean.py - Consumer 1: Làm sạch & lưu trữ dữ liệu từ topic traffic_raw
Ghi kết quả sạch ra data/traffic_cleaned.csv và topic traffic_cleaned
"""

import json
import csv
import os
import sys
from datetime import datetime

try:
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.errors import NoBrokersAvailable
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

KAFKA_BROKER     = "localhost:9092"
INPUT_TOPIC      = "traffic_raw"
OUTPUT_TOPIC     = "traffic_cleaned"
GROUP_ID         = "group_cleaner"
OUTPUT_CSV       = "data/output_cleaned.csv"
REQUIRED_FIELDS  = ["boro", "vol", "segmentid", "datetime"]
TIMEOUT_MS       = 10_000   # ms chờ message mới


def clean_record(record: dict) -> dict | None:
    """Kiểm tra và chuẩn hóa một record. Trả None nếu lỗi."""
    try:
        vol = float(record.get("vol", -1))
        if vol < 0:
            return None
        boro = str(record.get("boro", "")).strip().title()
        if not boro or boro == "Nan":
            return None
        seg = record.get("segmentid", "")
        if not seg or str(seg).strip() == "":
            return None

        return {
            "requestid"  : record.get("requestid", ""),
            "boro"       : boro,
            "datetime"   : record.get("datetime", record.get("ingested_at", "")),
            "vol"        : int(vol),
            "segmentid"  : str(seg).strip(),
            "street"     : str(record.get("street", "")).strip().upper(),
            "direction"  : str(record.get("direction", "")).strip().upper(),
            "processed_at": _now(),
        }
    except Exception:
        return None


def run_consumer():
    if not KAFKA_AVAILABLE:
        print("[MODE] Demo không có Kafka – chạy mock pipeline.")
        _demo_mode()
        return

    print("=" * 55)
    print("  CONSUMER 1: LÀM SẠCH DỮ LIỆU (traffic_raw)")
    print("=" * 55)
    print(f"Input Topic : {INPUT_TOPIC}")
    print(f"Output Topic: {OUTPUT_TOPIC}")
    print(f"Output CSV  : {OUTPUT_CSV}")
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
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        )
    except NoBrokersAvailable:
        print("[ERROR] Không kết nối Kafka. Kiểm tra broker đang chạy.")
        sys.exit(1)

    os.makedirs(os.path.dirname(OUTPUT_CSV), exist_ok=True)
    total = 0
    cleaned = 0
    rejected = 0

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = None
        print(f"[{_now()}] Đang lắng nghe topic '{INPUT_TOPIC}'...\n")

        for msg in consumer:
            raw = msg.value
            total += 1
            record = clean_record(raw)

            if record is None:
                rejected += 1
                continue

            # Ghi CSV
            if writer is None:
                writer = csv.DictWriter(f, fieldnames=list(record.keys()))
                writer.writeheader()
            writer.writerow(record)

            # Forward sang topic cleaned
            producer.send(OUTPUT_TOPIC, value=record)
            cleaned += 1

            if cleaned % 500 == 0:
                pct = (rejected / total * 100) if total else 0
                print(f"[{_now()}] Đã xử lý: {cleaned:,} sạch | "
                      f"{rejected:,} bị loại ({pct:.1f}%)")

    producer.flush()
    consumer.close()
    producer.close()

    print()
    print("=" * 55)
    print(f"[OK] Consumer 1 hoàn tất!")
    print(f"     Tổng nhận : {total:,}")
    print(f"     Đã làm sạch: {cleaned:,}")
    print(f"     Bị loại  : {rejected:,} ({rejected/total*100:.1f}%)")
    print(f"     Output   : {OUTPUT_CSV}")
    print("=" * 55)


def _demo_mode():
    """Chạy pipeline làm sạch trực tiếp từ CSV (không cần Kafka)."""
    CLEAN_CSV = "data/traffic_clean.csv"
    if not os.path.exists(CLEAN_CSV):
        print(f"[ERROR] Không tìm thấy {CLEAN_CSV}. Chạy 00_preprocess.py trước.")
        return

    total = cleaned = rejected = 0
    os.makedirs("data", exist_ok=True)

    with open(CLEAN_CSV, newline="", encoding="utf-8") as fin, \
         open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as fout:
        reader = csv.DictReader(fin)
        writer = None
        for row in reader:
            total += 1
            record = clean_record(dict(row))
            if record is None:
                rejected += 1
                continue
            if writer is None:
                writer = csv.DictWriter(fout, fieldnames=list(record.keys()))
                writer.writeheader()
            writer.writerow(record)
            cleaned += 1

    print(f"[OK] Làm sạch: {cleaned:,} / {total:,} dòng → {OUTPUT_CSV}")
    print(f"[OK] Loại bỏ : {rejected:,} dòng lỗi")


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


if __name__ == "__main__":
    run_consumer()
