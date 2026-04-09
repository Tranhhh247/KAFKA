"""
01_producer.py - Kafka Producer: đẩy dữ liệu giao thông NYC vào topic traffic_raw
Môn: Big Data | Đề tài: Phân tích dữ liệu giao thông đô thị bằng Apache Kafka
"""

import json
import time
import csv
import os
import sys
from datetime import datetime

# Thử import kafka-python; nếu không có thì hướng dẫn cài
try:
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("[WARN] kafka-python chưa cài. Chạy: pip install kafka-python")


KAFKA_BROKER = "localhost:9092"
TOPIC_NAME   = "traffic_raw"
CLEAN_CSV    = "data/traffic_clean.csv"
SEND_DELAY   = 0.05   # giây giữa mỗi message (mô phỏng streaming)
BATCH_LOG    = 500    # in log mỗi N message


def serialize(record: dict) -> bytes:
    """Chuyển dict → JSON bytes."""
    return json.dumps(record, ensure_ascii=False, default=str).encode("utf-8")


def key_from_record(record: dict) -> bytes:
    """Dùng Boro làm partition key."""
    boro = record.get("boro", "UNKNOWN")
    return boro.encode("utf-8")


def run_producer():
    if not os.path.exists(CLEAN_CSV):
        print(f"[ERROR] Không tìm thấy {CLEAN_CSV}. Chạy 00_preprocess.py trước.")
        sys.exit(1)

    if not KAFKA_AVAILABLE:
        print("[MODE] Demo không có Kafka – in 20 message mẫu ra màn hình.")
        _demo_mode()
        return

    print("=" * 55)
    print("  BƯỚC 1: KAFKA PRODUCER – NẠP DỮ LIỆU GIAO THÔNG")
    print("=" * 55)
    print(f"Broker : {KAFKA_BROKER}")
    print(f"Topic  : {TOPIC_NAME}")
    print(f"File   : {CLEAN_CSV}")
    print()

    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=serialize,
            key_serializer=lambda k: k,
            acks="all",
            retries=3,
        )
    except NoBrokersAvailable:
        print("[ERROR] Không kết nối được Kafka Broker tại", KAFKA_BROKER)
        print("  → Đảm bảo ZooKeeper + Kafka đang chạy (xem README.txt)")
        sys.exit(1)

    sent = 0
    errors = 0
    start = time.time()

    print(f"[{_now()}] Bắt đầu gửi dữ liệu...\n")

    with open(CLEAN_CSV, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            record = dict(row)
            record["ingested_at"] = _now()

            try:
                producer.send(
                    TOPIC_NAME,
                    key=key_from_record(record),
                    value=record,
                )
                sent += 1
            except Exception as e:
                errors += 1
                if errors <= 5:
                    print(f"[WARN] Lỗi gửi: {e}")

            if sent % BATCH_LOG == 0:
                elapsed = time.time() - start
                rate = sent / elapsed if elapsed > 0 else 0
                print(f"[{_now()}] Đã gửi {sent:>7,} records | "
                      f"Lỗi: {errors} | Tốc độ: {rate:.0f} msg/s")

            time.sleep(SEND_DELAY)

    producer.flush()
    producer.close()

    elapsed = time.time() - start
    print()
    print("=" * 55)
    print(f"[OK] Hoàn tất!")
    print(f"     Tổng gửi : {sent:,} records")
    print(f"     Lỗi      : {errors}")
    print(f"     Thời gian: {elapsed:.1f}s")
    print(f"     Tốc độ   : {sent/elapsed:.0f} msg/s")
    print("=" * 55)


def _demo_mode():
    """In 20 message mẫu khi không có Kafka thật."""
    import random
    boros = ['Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island']
    print("\n[DEMO] 20 message sẽ được gửi vào topic 'traffic_raw':\n")
    for i in range(20):
        msg = {
            "requestid": 1000000 + i,
            "boro": random.choice(boros),
            "datetime": _now(),
            "vol": random.randint(10, 600),
            "segmentid": random.randint(100000, 999999),
            "street": "BROADWAY",
            "direction": random.choice(['NB', 'SB', 'EB', 'WB']),
            "ingested_at": _now(),
        }
        print(f"  [{i+1:02d}] → topic: traffic_raw | key: {msg['boro']}")
        print(f"        {json.dumps(msg, ensure_ascii=False)}")
        time.sleep(0.1)
    print("\n[OK] Demo kết thúc. Cài Kafka và kafka-python để chạy thật.")


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


if __name__ == "__main__":
    run_producer()
