================================================================
  README - Phân tích dữ liệu giao thông đô thị bằng Apache Kafka
  Môn: Nhập môn Big Data | Nhóm 7
  Thành viên:
    - Phạm Vũ Trường Anh  (2001230010)
    - Nguyễn Hữu Thiện    (2001230925)
================================================================

== CÔNG NGHỆ SỬ DỤNG ==
  - Apache Kafka 2.13-4.2.0 (event streaming)
  - Python 3.9+
  - Thư viện: kafka-python, pandas, matplotlib
  - Môi trường: Ubuntu (VirtualBox)

== CẤU TRÚC THƯ MỤC ==
  Source/
  ├── src/
  │   ├── 00_preprocess.py       # Tiền xử lý dữ liệu CSV
  │   ├── 01_producer.py         # Kafka Producer
  │   ├── 02_consumer_clean.py   # Consumer 1: Làm sạch
  │   ├── 03_consumer_aggregate.py # Consumer 2: Tổng hợp
  │   ├── 04_consumer_alert.py   # Consumer 3: Cảnh báo ùn tắc
  │   └── 05_visualize.py        # Trực quan hóa kết quả
  ├── script/
  │   ├── run_all.sh             # Chạy demo không cần Kafka
  │   └── run_kafka.sh           # Chạy pipeline thật với Kafka
  ├── data/                      # Dữ liệu input/output (tạo tự động)
  └── README.txt                 # File này

== DATASET ==
  Tên     : Automated Traffic Volume Counts
  Nguồn   : https://catalog.data.gov/dataset/automated-traffic-volume-counts
  Kích thước: ~213 MB, 1,712,605 dòng, 14 cột
  Thành phố: New York (5 quận: Manhattan, Brooklyn, Queens, Bronx, Staten Island)

================================================================
  CÁCH CHẠY – OPTION A: DEMO (không cần Kafka thật)
================================================================
  Dùng khi muốn xem kết quả nhanh mà chưa cấu hình Kafka.

  1. Cài thư viện:
       pip install pandas matplotlib

  2. Chạy toàn bộ pipeline:
       cd Source
       bash script/run_all.sh
     Hoặc từng bước:
       python src/00_preprocess.py
       python src/02_consumer_clean.py
       python src/03_consumer_aggregate.py
       python src/04_consumer_alert.py
       python src/05_visualize.py

  3. Kết quả trong thư mục data/:
       output_cleaned.csv   - Dữ liệu đã làm sạch
       output_hourly.csv    - Lưu lượng theo giờ/quận
       output_by_boro.csv   - Tổng lưu lượng theo quận
       output_alerts.csv    - Danh sách cảnh báo ùn tắc
       chart_hourly.png     - Biểu đồ đường lưu lượng theo giờ
       chart_boro.png       - Biểu đồ cột theo quận
       chart_alerts.png     - Biểu đồ cảnh báo

================================================================
  CÁCH CHẠY – OPTION B: PIPELINE KAFKA THẬT (DEMO ĐỒ ÁN)
================================================================
  Dùng khi đã cài Kafka tại ~/kafka_2.13-4.2.0 (Ubuntu).

  1. Cài thư viện:
       pip install pandas matplotlib kafka-python

  2. Đặt file CSV dataset vào: Source/data/traffic_raw.csv
     (Tải từ: https://catalog.data.gov/dataset/automated-traffic-volume-counts)

  3. Chạy toàn bộ (tự khởi động ZooKeeper + Broker + Topics):
       cd Source
       bash script/run_kafka.sh

  4. Hoặc thủ công từng bước:

     [Terminal 1] Khởi động ZooKeeper:
       ~/kafka_2.13-4.2.0/bin/zookeeper-server-start.sh \
         ~/kafka_2.13-4.2.0/config/zookeeper.properties

     [Terminal 2] Khởi động Kafka Broker:
       ~/kafka_2.13-4.2.0/bin/kafka-server-start.sh \
         ~/kafka_2.13-4.2.0/config/server.properties

     [Terminal 3] Tạo topics:
       ~/kafka_2.13-4.2.0/bin/kafka-topics.sh --create \
         --topic traffic_raw --bootstrap-server localhost:9092 \
         --partitions 3 --replication-factor 1
       ~/kafka_2.13-4.2.0/bin/kafka-topics.sh --create \
         --topic traffic_cleaned --bootstrap-server localhost:9092 \
         --partitions 3 --replication-factor 1

     [Terminal 4] Tiền xử lý + Consumer 1:
       python src/00_preprocess.py
       python src/02_consumer_clean.py

     [Terminal 5] Consumer 2:
       python src/03_consumer_aggregate.py

     [Terminal 6] Consumer 3:
       python src/04_consumer_alert.py

     [Terminal 7] Producer (gửi dữ liệu):
       python src/01_producer.py

     [Terminal 8] Visualize:
       python src/05_visualize.py

================================================================
  KIỂM TRA KAFKA
================================================================
  # Xem danh sách topics:
  ~/kafka_2.13-4.2.0/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

  # Theo dõi messages trên topic:
  ~/kafka_2.13-4.2.0/bin/kafka-console-consumer.sh \
    --topic traffic_raw --from-beginning \
    --bootstrap-server localhost:9092

  # Xem offset (số messages đã gửi):
  ~/kafka_2.13-4.2.0/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group group_cleaner

================================================================
  PIPELINE TỔNG QUAN
================================================================
  [CSV Dataset]
       ↓ 00_preprocess.py
  [traffic_clean.csv]
       ↓ 01_producer.py
  [Kafka Topic: traffic_raw]
       ├──→ 02_consumer_clean.py   → traffic_cleaned topic + CSV
       ├──→ 03_consumer_aggregate.py → output_hourly.csv + output_by_boro.csv
       └──→ 04_consumer_alert.py  → output_alerts.csv
  [05_visualize.py → chart_*.png]

================================================================
