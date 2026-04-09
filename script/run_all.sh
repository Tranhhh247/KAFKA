#!/bin/bash
# ============================================================
#  run_all.sh - Chạy toàn bộ pipeline (không cần Kafka)
#  Dùng để DEMO khi Kafka chưa sẵn sàng
# ============================================================

echo ""
echo "=============================================="
echo "  PIPELINE PHÂN TÍCH GIAO THÔNG NYC (DEMO)"
echo "=============================================="
echo ""

cd "$(dirname "$0")/.." || exit 1

pip install pandas matplotlib kafka-python --quiet 2>/dev/null

echo "[1/5] Tiền xử lý dữ liệu..."
python src/00_preprocess.py

echo ""
echo "[2/5] Làm sạch dữ liệu (Consumer 1 demo)..."
python src/02_consumer_clean.py

echo ""
echo "[3/5] Tổng hợp lưu lượng (Consumer 2 demo)..."
python src/03_consumer_aggregate.py

echo ""
echo "[4/5] Phát hiện ùn tắc (Consumer 3 demo)..."
python src/04_consumer_alert.py

echo ""
echo "[5/5] Trực quan hóa kết quả..."
python src/05_visualize.py

echo ""
echo "=============================================="
echo "  HOÀN TẤT! Xem kết quả trong thư mục data/"
echo "  - data/output_cleaned.csv"
echo "  - data/output_hourly.csv"
echo "  - data/output_by_boro.csv"
echo "  - data/output_alerts.csv"
echo "  - data/chart_*.png"
echo "=============================================="
