"""
03_consumer_aggregate.py - Consumer 2: Tổng hợp lưu lượng theo giờ và quận
Ghi kết quả ra data/output_hourly.csv và data/output_by_boro.csv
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

KAFKA_BROKER    = "localhost:9092"
INPUT_TOPIC     = "traffic_cleaned"   # Đọc từ topic đã làm sạch
GROUP_ID        = "group_aggregator"
OUT_HOURLY      = "data/output_hourly.csv"
OUT_BORO        = "data/output_by_boro.csv"
FLUSH_EVERY     = 1000   # Ghi file mỗi N records
TIMEOUT_MS      = 10_000


# Bộ tích lũy trong bộ nhớ
hourly_vol   = defaultdict(int)   # key: (boro, hour) → total_vol
hourly_count = defaultdict(int)   # key: (boro, hour) → count
boro_total   = defaultdict(int)   # key: boro → total_vol


def process(record: dict):
    boro = record.get("boro", "UNKNOWN")
    vol  = int(record.get("vol", 0))
    dt_str = record.get("datetime", "")

    hour = _extract_hour(dt_str)

    hourly_vol[(boro, hour)]   += vol
    hourly_count[(boro, hour)] += 1
    boro_total[boro]           += vol


def _extract_hour(dt_str: str) -> int:
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(dt_str[:19], fmt).hour
        except Exception:
            pass
    return -1


def save_results():
    # Lưu lưu lượng theo giờ
    with open(OUT_HOURLY, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["boro", "hour", "total_vol", "record_count", "avg_vol"])
        for (boro, hour), total in sorted(hourly_vol.items()):
            cnt = hourly_count[(boro, hour)]
            avg = round(total / cnt, 2) if cnt else 0
            w.writerow([boro, hour, total, cnt, avg])

    # Lưu lưu lượng theo quận
    with open(OUT_BORO, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["boro", "total_vol"])
        for boro, total in sorted(boro_total.items(), key=lambda x: -x[1]):
            w.writerow([boro, total])


def run_consumer():
    if not KAFKA_AVAILABLE:
        print("[MODE] Demo – chạy aggregation trực tiếp từ CSV.")
        _demo_mode()
        return

    print("=" * 55)
    print("  CONSUMER 2: TỔNG HỢP LƯU LƯỢNG (traffic_cleaned)")
    print("=" * 55)
    print(f"Input Topic : {INPUT_TOPIC}")
    print(f"Output Hourly: {OUT_HOURLY}")
    print(f"Output Boro  : {OUT_BORO}")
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

    total = 0
    print(f"[{_now()}] Đang lắng nghe topic '{INPUT_TOPIC}'...\n")

    for msg in consumer:
        record = msg.value
        process(record)
        total += 1

        if total % FLUSH_EVERY == 0:
            save_results()
            print(f"[{_now()}] Tổng hợp {total:,} records | "
                  f"Quận: {len(boro_total)} | Khung giờ: {len(hourly_vol)}")

    save_results()
    consumer.close()

    print()
    print("=" * 55)
    print(f"[OK] Consumer 2 hoàn tất! {total:,} records tổng hợp.")
    _print_summary()
    print("=" * 55)


def _demo_mode():
    CLEAN_CSV = "data/output_cleaned.csv"
    if not os.path.exists(CLEAN_CSV):
        CLEAN_CSV = "data/traffic_clean.csv"
    if not os.path.exists(CLEAN_CSV):
        print(f"[ERROR] Không tìm thấy cleaned CSV. Chạy consumer 1 trước.")
        return

    total = 0
    with open(CLEAN_CSV, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            process(dict(row))
            total += 1

    save_results()
    print(f"[OK] Tổng hợp {total:,} records.")
    _print_summary()


def _print_summary():
    print("\n  TOP 5 QUẬN THEO LƯU LƯỢNG:")
    top5 = sorted(boro_total.items(), key=lambda x: -x[1])[:5]
    for boro, vol in top5:
        print(f"    {boro:<20} {vol:>10,} xe")

    print("\n  TOP 5 KHUNG GIỜ CAO ĐIỂM (tất cả quận):")
    hour_totals = defaultdict(int)
    for (_, h), v in hourly_vol.items():
        hour_totals[h] += v
    top_hours = sorted(hour_totals.items(), key=lambda x: -x[1])[:5]
    for h, v in top_hours:
        print(f"    {h:02d}:00 – {(h+1) % 24:02d}:00    {v:>10,} xe")


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


if __name__ == "__main__":
    run_consumer()
