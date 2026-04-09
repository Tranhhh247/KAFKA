"""
00_preprocess.py - Tiền xử lý dữ liệu giao thông NYC
Dataset: Automated Traffic Volume Counts (NYC Open Data)
Nguồn: https://catalog.data.gov/dataset/automated-traffic-volume-counts
"""

import pandas as pd
import os

RAW_CSV = "data/traffic_raw.csv"
CLEAN_CSV = "data/traffic_clean.csv"

def preprocess(input_path=RAW_CSV, output_path=CLEAN_CSV, sample_size=50000):
    print("=" * 55)
    print("  BƯỚC 0: TIỀN XỬ LÝ DỮ LIỆU GIAO THÔNG NYC")
    print("=" * 55)

    if not os.path.exists(input_path):
        print(f"[INFO] Không tìm thấy {input_path}. Tạo dữ liệu mẫu giả lập...")
        _generate_sample_data(output_path, n=sample_size)
        return

    print(f"[INFO] Đọc file: {input_path}")
    df = pd.read_csv(input_path, low_memory=False)

    print(f"[INFO] Số dòng ban đầu     : {len(df):,}")
    print(f"[INFO] Số cột              : {len(df.columns)}")

    # Chuẩn hóa tên cột về chữ thường
    df.columns = [c.strip().lower() for c in df.columns]

    # Xác định cột thời gian
    time_cols = ['yr', 'm', 'd', 'hh', 'mm']
    if all(c in df.columns for c in time_cols):
        df['datetime'] = pd.to_datetime(
            df[['yr', 'm', 'd', 'hh', 'mm']].rename(
                columns={'yr': 'year', 'm': 'month', 'd': 'day',
                         'hh': 'hour', 'mm': 'minute'}
            ), errors='coerce'
        )
    else:
        df['datetime'] = pd.Timestamp.now()

    # Kiểm tra cột bắt buộc
    required = ['vol', 'segmentid', 'boro']
    missing_cols = [c for c in required if c not in df.columns]
    if missing_cols:
        print(f"[WARN] Thiếu cột: {missing_cols}. Tạo cột mặc định.")
        for c in missing_cols:
            df[c] = 0 if c == 'vol' else 'UNKNOWN'

    # Xóa bản ghi null ở cột quan trọng
    before = len(df)
    df.dropna(subset=['vol', 'segmentid'], inplace=True)
    print(f"[INFO] Xóa null            : {before - len(df):,} dòng")

    # Xóa trùng lặp
    before = len(df)
    df.drop_duplicates(inplace=True)
    print(f"[INFO] Xóa trùng           : {before - len(df):,} dòng")

    # Lọc vol hợp lệ (>= 0)
    before = len(df)
    df = df[df['vol'] >= 0]
    print(f"[INFO] Lọc vol < 0         : {before - len(df):,} dòng")

    # Chuẩn hóa Boro
    if 'boro' in df.columns:
        df['boro'] = df['boro'].astype(str).str.strip().str.title()

    # Lưu file sạch
    df.to_csv(output_path, index=False)
    print(f"\n[OK] Dữ liệu sạch: {len(df):,} dòng → {output_path}")
    print(f"[OK] Cột: {list(df.columns)}")


def _generate_sample_data(output_path, n=50000):
    """Tạo dữ liệu giả lập khi không có file CSV thực."""
    import random
    import numpy as np

    boros = ['Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island']
    streets = ['5TH AVE', 'BROADWAY', 'FLATBUSH AVE', 'JAMAICA AVE',
               'GRAND CONCOURSE', 'RICHMOND AVE', 'ATLANTIC AVE', 'PARK AVE',
               'LEXINGTON AVE', '34TH ST']
    directions = ['NB', 'SB', 'EB', 'WB']

    rows = []
    for i in range(n):
        boro = random.choice(boros)
        hour = random.randint(0, 23)
        # Mô phỏng cao điểm sáng (7-9h) và chiều (17-19h)
        base_vol = 50
        if 7 <= hour <= 9:
            base_vol = 400
        elif 17 <= hour <= 19:
            base_vol = 450
        elif 12 <= hour <= 14:
            base_vol = 200
        elif 0 <= hour <= 5:
            base_vol = 20

        rows.append({
            'requestid': 1000000 + i,
            'boro': boro,
            'yr': random.randint(2021, 2024),
            'm': random.randint(1, 12),
            'd': random.randint(1, 28),
            'hh': hour,
            'mm': random.choice([0, 15, 30, 45]),
            'vol': max(0, int(np.random.normal(base_vol, base_vol * 0.3))),
            'segmentid': random.randint(100000, 999999),
            'street': random.choice(streets),
            'fromst': f"FROM_ST_{random.randint(1, 50)}",
            'tost': f"TO_ST_{random.randint(51, 100)}",
            'direction': random.choice(directions),
        })

    df = pd.DataFrame(rows)
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    print(f"[OK] Đã tạo {n:,} dòng dữ liệu mẫu → {output_path}")


if __name__ == "__main__":
    preprocess()
