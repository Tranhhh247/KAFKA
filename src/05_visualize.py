"""
05_visualize.py - Trực quan hóa kết quả phân tích giao thông
Tạo biểu đồ từ output của consumer 2 và 3
Output: data/chart_hourly.png, data/chart_boro.png, data/chart_alerts.png
"""

import csv
import os
from collections import defaultdict
from datetime import datetime

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.patches as mpatches
    MATPLOTLIB_OK = True
except ImportError:
    MATPLOTLIB_OK = False
    print("[WARN] matplotlib chưa cài. Chạy: pip install matplotlib")


COLORS = {
    "Manhattan"    : "#E74C3C",
    "Brooklyn"     : "#3498DB",
    "Queens"       : "#2ECC71",
    "Bronx"        : "#F39C12",
    "Staten Island": "#9B59B6",
    "UNKNOWN"      : "#95A5A6",
}
DEFAULT_COLOR = "#1ABC9C"


def load_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def chart_hourly():
    """Biểu đồ lưu lượng theo giờ, phân theo quận."""
    rows = load_csv("data/output_hourly.csv")
    if not rows:
        print("[SKIP] Không có data/output_hourly.csv")
        return

    boro_hours = defaultdict(lambda: [0] * 24)
    for r in rows:
        try:
            h = int(r["hour"])
            boro = r["boro"]
            vol = int(r["total_vol"])
            if 0 <= h <= 23:
                boro_hours[boro][h] += vol
        except Exception:
            pass

    fig, ax = plt.subplots(figsize=(12, 5))
    for boro, vols in sorted(boro_hours.items()):
        color = COLORS.get(boro, DEFAULT_COLOR)
        ax.plot(range(24), vols, marker="o", markersize=4,
                label=boro, color=color, linewidth=2)

    ax.set_title("Lưu lượng giao thông theo giờ (phân theo quận)", fontsize=14, pad=12)
    ax.set_xlabel("Giờ trong ngày")
    ax.set_ylabel("Tổng lưu lượng (xe)")
    ax.set_xticks(range(24))
    ax.set_xticklabels([f"{h:02d}h" for h in range(24)], rotation=45, fontsize=8)
    ax.legend(loc="upper left", fontsize=9)
    ax.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig("data/chart_hourly.png", dpi=150)
    plt.close()
    print("[OK] Biểu đồ lưu lượng theo giờ → data/chart_hourly.png")


def chart_boro():
    """Biểu đồ cột tổng lưu lượng theo quận."""
    rows = load_csv("data/output_by_boro.csv")
    if not rows:
        print("[SKIP] Không có data/output_by_boro.csv")
        return

    boros = [r["boro"] for r in rows]
    vols  = [int(r["total_vol"]) for r in rows]
    colors = [COLORS.get(b, DEFAULT_COLOR) for b in boros]

    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.bar(boros, vols, color=colors, edgecolor="white", linewidth=0.5)

    for bar, vol in zip(bars, vols):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + max(vols) * 0.01,
                f"{vol:,.0f}", ha="center", va="bottom", fontsize=9)

    ax.set_title("Tổng lưu lượng giao thông theo quận", fontsize=14, pad=12)
    ax.set_xlabel("Quận")
    ax.set_ylabel("Tổng lưu lượng (xe)")
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig("data/chart_boro.png", dpi=150)
    plt.close()
    print("[OK] Biểu đồ theo quận → data/chart_boro.png")


def chart_alerts():
    """Biểu đồ phân bố cảnh báo ùn tắc theo quận."""
    rows = load_csv("data/output_alerts.csv")
    if not rows:
        print("[SKIP] Không có data/output_alerts.csv")
        return

    boro_alerts = defaultdict(lambda: {"CẢNH BÁO": 0, "NGHIÊM TRỌNG": 0})
    for r in rows:
        boro_alerts[r["boro"]][r["level"]] += 1

    boros = sorted(boro_alerts.keys())
    warn  = [boro_alerts[b]["CẢNH BÁO"] for b in boros]
    sev   = [boro_alerts[b]["NGHIÊM TRỌNG"] for b in boros]

    x = range(len(boros))
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.bar(x, warn, label="Cảnh báo (>500)", color="#F39C12", width=0.4)
    ax.bar([i + 0.4 for i in x], sev, label="Nghiêm trọng (>750)",
           color="#E74C3C", width=0.4)

    ax.set_xticks([i + 0.2 for i in x])
    ax.set_xticklabels(boros, rotation=20, ha="right")
    ax.set_title("Phân bố cảnh báo ùn tắc theo quận", fontsize=14, pad=12)
    ax.set_ylabel("Số lần cảnh báo")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig("data/chart_alerts.png", dpi=150)
    plt.close()
    print("[OK] Biểu đồ cảnh báo → data/chart_alerts.png")


def run():
    print("=" * 55)
    print("  BƯỚC 5: TRỰC QUAN HÓA KẾT QUẢ")
    print("=" * 55)
    if not MATPLOTLIB_OK:
        print("[ERROR] Cần cài matplotlib: pip install matplotlib")
        return
    os.makedirs("data", exist_ok=True)
    chart_hourly()
    chart_boro()
    chart_alerts()
    print("\n[OK] Tất cả biểu đồ đã lưu trong thư mục data/")


if __name__ == "__main__":
    run()
