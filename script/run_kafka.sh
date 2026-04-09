#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/.."
mkdir -p logs data output

BROKER="localhost:9092"
KAFKA_HOME=~/kafka_2.13-4.2.0

echo "=========================================="
echo "  PIPELINE GIAO THONG NYC (KAFKA THAT)"
echo "=========================================="

echo "[1/6] Kiem tra Java..."
java -version

echo ""
echo "[2/6] Cai kafka-python..."
pip3 install kafka-python pandas matplotlib --break-system-packages -q 2>/dev/null || true

echo ""
echo "[3/6] Khoi dong ZooKeeper + Broker..."
$KAFKA_HOME/bin/zookeeper-server-start.sh $KAFKA_HOME/config/zookeeper.properties > logs/zookeeper.log 2>&1 &
echo "  ZooKeeper PID=$!"
sleep 8

$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/server.properties > logs/kafka_broker.log 2>&1 &
echo "  Broker PID=$!"
echo "  Cho Broker san sang (20 giay)..."
sleep 20

echo ""
echo "[4/6] Tao topics..."
$KAFKA_HOME/bin/kafka-topics.sh --create --if-not-exists --topic traffic_raw     --partitions 3 --replication-factor 1 --bootstrap-server $BROKER
$KAFKA_HOME/bin/kafka-topics.sh --create --if-not-exists --topic traffic_cleaned --partitions 3 --replication-factor 1 --bootstrap-server $BROKER
echo "  Topics OK"

echo ""
echo "[5/6] Tien xu ly + Consumer + Producer..."
python3 src/00_preprocess.py

python3 src/02_consumer_clean.py     > logs/consumer1.log 2>&1 &
echo "  Consumer 1 PID=$!"
python3 src/03_consumer_aggregate.py > logs/consumer2.log 2>&1 &
echo "  Consumer 2 PID=$!"
python3 src/04_consumer_alert.py     > logs/consumer3.log 2>&1 &
echo "  Consumer 3 PID=$!"
sleep 3

python3 src/01_producer.py

echo ""
echo "Cho Consumer xu ly (20 giay)..."
sleep 20

echo ""
echo "[6/6] Tao bieu do..."
python3 src/05_visualize.py

echo ""
echo "=========================================="
echo "  HOAN TAT!"
echo "=========================================="
echo ""
echo "--- Consumer 1 (Lam sach) ---"
tail -5 logs/consumer1.log 2>/dev/null
echo ""
echo "--- Consumer 2 (Tong hop) ---"
tail -8 logs/consumer2.log 2>/dev/null
echo ""
echo "--- Consumer 3 (Canh bao) ---"
tail -5 logs/consumer3.log 2>/dev/null
