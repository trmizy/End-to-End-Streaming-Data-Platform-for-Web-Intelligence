# README – Pipeline cũ (không dùng Hive) để triển khai trên máy ảo

## 1. Mục tiêu

Tài liệu này hướng dẫn triển khai **pipeline dữ liệu kiểu cũ** trên nhiều máy ảo hoặc nhiều máy thật kết nối với nhau qua **Tailscale**, dùng các thành phần chính sau:

- **Tailscale**: tạo mạng riêng giữa các máy
- **Hadoop HDFS**: lưu trữ dữ liệu phân tán
- **YARN**: quản lý tài nguyên và chạy job
- **MapReduce**: xử lý dữ liệu batch
- **Không dùng Hive**
- **Không dùng Kubernetes / K3s / Spark / Kafka / Redpanda**

Mục tiêu của pipeline này là làm bản **pipeline cũ** để so sánh với pipeline mới theo hướng hiện đại.

---

## 2. Phạm vi của pipeline cũ

Pipeline này phù hợp cho:

- xử lý dữ liệu theo **batch** hoặc **micro-batch đơn giản**
- chạy trên **VM Ubuntu/Linux**
- dữ liệu dạng **CSV / JSON / log / text**
- phù hợp để so sánh với pipeline mới ở các tiêu chí:
  - thời gian xử lý
  - độ phức tạp triển khai
  - khả năng mở rộng
  - mức sử dụng tài nguyên

Pipeline này **không phù hợp** để trình diễn real-time streaming mạnh như Spark Streaming hoặc Kafka-based pipeline.

---

## 3. Luồng tổng thể của pipeline cũ

```text
Nguồn dữ liệu thô
    ↓
Máy ingest hoặc thư mục local
    ↓
Script tiền xử lý (Python/Bash)
    ↓
Đưa dữ liệu vào HDFS
    ↓
Chạy MapReduce Job 1: làm sạch / chuẩn hóa
    ↓
Chạy MapReduce Job 2: tổng hợp / thống kê
    ↓
Chạy MapReduce Job 3: sắp xếp / Top N / báo cáo
    ↓
Kết quả lưu ở HDFS
    ↓
Xuất file kết quả về local hoặc đẩy sang PostgreSQL / dashboard thủ công
```

### Giải thích từng lớp

1. **Nguồn dữ liệu thô**  
   Có thể là dữ liệu Binance, dữ liệu web intelligence, log, hoặc file CSV/JSON lấy từ GitHub.

2. **Script tiền xử lý**  
   Dùng để đổi định dạng, bỏ cột thừa, chuẩn hóa timestamp, đổi JSON sang text/CSV phù hợp để MapReduce xử lý.

3. **HDFS**  
   Nơi chứa dữ liệu raw, staging và processed.

4. **MapReduce**  
   Chạy theo từng job tách biệt. Mỗi job đảm nhiệm một công đoạn.

5. **Output cuối**  
   Lưu ở HDFS rồi tải về local, hoặc import thủ công sang nơi khác để trực quan hóa.

---

## 4. Kiến trúc khuyến nghị trên máy ảo

### 4.1 Mô hình 4 máy ảo khuyến nghị

| VM | Vai trò chính | Dịch vụ |
|---|---|---|
| `master1` | Node điều phối | NameNode, ResourceManager, JobHistoryServer, Hadoop client |
| `worker1` | Node xử lý dữ liệu | DataNode, NodeManager |
| `worker2` | Node xử lý dữ liệu | DataNode, NodeManager |
| `worker3` | Node xử lý dữ liệu | DataNode, NodeManager |

### 4.2 Mô hình 3 máy nếu ít tài nguyên

| VM | Vai trò chính | Dịch vụ |
|---|---|---|
| `master1` | Node điều phối | NameNode, ResourceManager, JobHistoryServer |
| `worker1` | Node xử lý dữ liệu | DataNode, NodeManager |
| `worker2` | Node xử lý dữ liệu | DataNode, NodeManager |

### 4.3 Mô hình tối thiểu để demo

| VM | Vai trò chính | Dịch vụ |
|---|---|---|
| `master1` | Node chính | NameNode, ResourceManager |
| `worker1` | Node phụ | DataNode, NodeManager |

> Khuyến nghị: nếu mục tiêu là so sánh công bằng với pipeline mới thì nên có **ít nhất 3 node**.

---

## 5. Sơ đồ logic thư mục HDFS

```text
/data
  /raw
    /binance
    /logs
  /staging
    /cleaned
  /processed
    /aggregated
    /topn
  /reports
```

### Ý nghĩa

- `/data/raw`: dữ liệu gốc chưa xử lý
- `/data/staging/cleaned`: dữ liệu sau khi làm sạch
- `/data/processed/aggregated`: dữ liệu sau bước tổng hợp
- `/data/processed/topn`: dữ liệu sau bước sort/top N
- `/data/reports`: báo cáo cuối cùng

---

## 6. Công nghệ sử dụng

- Ubuntu Server 22.04 hoặc 20.04
- Java 11
- Hadoop 3.3.x
- OpenSSH
- Tailscale
- Python 3 (để tiền xử lý dữ liệu)
- Maven hoặc javac + jar để build MapReduce job

---

## 7. Yêu cầu tài nguyên

### Khuyến nghị tối thiểu cho 1 VM

- CPU: 2 core
- RAM: 4 GB
- Disk: 30 GB

### Khuyến nghị ổn hơn

- `master1`: 2–4 core, 6–8 GB RAM
- mỗi `worker`: 2 core, 4–8 GB RAM

### Nếu muốn benchmark công bằng

Nên giữ:
- tổng số node gần tương đương pipeline mới
- tổng CPU/RAM tương đối gần
- cùng dataset
- cùng kích thước input

---

## 8. Kết nối mạng bằng Tailscale

## 8.1 Mục đích

Tailscale chỉ dùng để các VM nhìn thấy nhau qua mạng riêng an toàn.  
Tailscale **không thay thế Hadoop**, chỉ là lớp mạng.

## 8.2 Cài Tailscale trên từng VM

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
```

Nếu bạn đã có auth key:

```bash
sudo tailscale up --authkey <TAILSCALE_AUTH_KEY> --hostname master1
```

Làm tương tự cho `worker1`, `worker2`, `worker3`.

## 8.3 Kiểm tra kết nối

Trên từng máy:

```bash
tailscale ip -4
ping <tailscale-ip-may-khac>
```

Hoặc nếu bật MagicDNS:

```bash
ping master1
ping worker1
ping worker2
ping worker3
```

## 8.4 Khuyến nghị quan trọng

Trong toàn bộ cấu hình Hadoop, hãy dùng **một kiểu địa chỉ thống nhất**:

- hoặc toàn bộ dùng **Tailscale IP**
- hoặc toàn bộ dùng **MagicDNS hostname**

Không nên trộn:
- lúc dùng IP LAN
- lúc dùng localhost
- lúc dùng Tailscale IP

---

## 9. Chuẩn bị hệ điều hành trên tất cả VM

Thực hiện trên **mọi node**.

### 9.1 Đặt hostname

Ví dụ:

- `master1`
- `worker1`
- `worker2`
- `worker3`

```bash
sudo hostnamectl set-hostname master1
```

### 9.2 Cập nhật hệ thống

```bash
sudo apt update && sudo apt upgrade -y
```

### 9.3 Cài Java, SSH, Python

```bash
sudo apt install -y openjdk-11-jdk ssh rsync curl wget vim net-tools python3 python3-pip
```

Kiểm tra:

```bash
java -version
python3 --version
```

### 9.4 Tạo user Hadoop riêng (khuyến nghị)

```bash
sudo adduser hadoop
sudo usermod -aG sudo hadoop
su - hadoop
```

Nếu bạn đã có user sẵn thì có thể dùng luôn, miễn nhất quán trên mọi node.

---

## 10. Thiết lập SSH không mật khẩu

Thực hiện trên `master1` bằng user chạy Hadoop.

### 10.1 Tạo SSH key

```bash
ssh-keygen -t rsa -b 4096
```

### 10.2 Copy key sang các worker

```bash
ssh-copy-id hadoop@worker1
ssh-copy-id hadoop@worker2
ssh-copy-id hadoop@worker3
```

### 10.3 Kiểm tra

```bash
ssh worker1
ssh worker2
ssh worker3
```

---

## 11. Cài Hadoop trên tất cả node

Ví dụ cài vào `/home/hadoop/hadoop`.

### 11.1 Tải Hadoop

```bash
wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz
mv hadoop-3.3.6 hadoop
```

### 11.2 Thiết lập biến môi trường

Thêm vào `~/.bashrc`:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=$HOME/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_MAPRED_HOME=$HADOOP_HOME
export HADOOP_COMMON_HOME=$HADOOP_HOME
export HADOOP_HDFS_HOME=$HADOOP_HOME
export YARN_HOME=$HADOOP_HOME
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
```

Nạp lại:

```bash
source ~/.bashrc
```

Kiểm tra:

```bash
hadoop version
```

---

## 12. Cấu hình Hadoop

Các file cấu hình nằm ở:

```bash
$HADOOP_HOME/etc/hadoop
```

### 12.1 File `workers`

```text
worker1
worker2
worker3
```

Nếu chỉ có 2 worker thì giữ 2 dòng.

---

### 12.2 File `hadoop-env.sh`

Đảm bảo có dòng:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

---

### 12.3 File `core-site.xml`

```xml
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://master1:9000</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>/home/hadoop/hadoop_tmp</value>
    </property>
</configuration>
```

---

### 12.4 File `hdfs-site.xml`

```xml
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>2</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///home/hadoop/hdfs/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///home/hadoop/hdfs/datanode</value>
    </property>
</configuration>
```

Nếu có 3 worker mạnh thì có thể đổi replication lên `3`.

---

### 12.5 File `mapred-site.xml`

Nếu file chưa có, tạo từ mẫu:

```bash
cp $HADOOP_HOME/etc/hadoop/mapred-site.xml.template $HADOOP_HOME/etc/hadoop/mapred-site.xml
```

Nội dung:

```xml
<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
    <property>
        <name>mapreduce.application.classpath</name>
        <value>$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*:$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*</value>
    </property>
    <property>
        <name>mapreduce.jobhistory.address</name>
        <value>master1:10020</value>
    </property>
    <property>
        <name>mapreduce.jobhistory.webapp.address</name>
        <value>master1:19888</value>
    </property>
</configuration>
```

---

### 12.6 File `yarn-site.xml`

```xml
<configuration>
    <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>master1</value>
    </property>
    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>
</configuration>
```

---

## 13. Tạo thư mục dữ liệu trên các node

Trên `master1`:

```bash
mkdir -p ~/hdfs/namenode
mkdir -p ~/hadoop_tmp
```

Trên mỗi worker:

```bash
mkdir -p ~/hdfs/datanode
mkdir -p ~/hadoop_tmp
```

---

## 14. Đồng bộ Hadoop từ master sang worker

Nếu bạn cài trên `master1` trước rồi copy sang worker:

```bash
rsync -av ~/hadoop/ worker1:~/hadoop/
rsync -av ~/hadoop/ worker2:~/hadoop/
rsync -av ~/hadoop/ worker3:~/hadoop/
```

Làm tương tự với `.bashrc` nếu cần.

---

## 15. Khởi tạo HDFS và khởi động cluster

### 15.1 Format NameNode (chỉ làm 1 lần duy nhất)

Trên `master1`:

```bash
hdfs namenode -format
```

### 15.2 Khởi động HDFS

```bash
start-dfs.sh
```

### 15.3 Khởi động YARN

```bash
start-yarn.sh
```

### 15.4 Khởi động JobHistoryServer

```bash
mapred --daemon start historyserver
```

---

## 16. Kiểm tra dịch vụ

### 16.1 Kiểm tra bằng `jps`

Trên `master1` cần thấy gần đúng:

```text
NameNode
ResourceManager
JobHistoryServer
```

Trên worker cần thấy:

```text
DataNode
NodeManager
```

### 16.2 Kiểm tra web UI

- NameNode UI: `http://master1:9870`
- ResourceManager UI: `http://master1:8088`
- JobHistory UI: `http://master1:19888`

---

## 17. Tạo cấu trúc HDFS cho pipeline

```bash
hdfs dfs -mkdir -p /data/raw/binance
hdfs dfs -mkdir -p /data/staging/cleaned
hdfs dfs -mkdir -p /data/processed/aggregated
hdfs dfs -mkdir -p /data/processed/topn
hdfs dfs -mkdir -p /data/reports

hdfs dfs -ls /data
```

---

## 18. Luồng dữ liệu chi tiết của pipeline cũ

## 18.1 Bước 1 – Nhận dữ liệu đầu vào

Nguồn dữ liệu có thể là:
- file CSV từ GitHub
- file JSON xuất từ crawler
- dữ liệu giao dịch Binance đã tải sẵn

Ví dụ thư mục local trên `master1`:

```text
~/pipeline-input/binance/
  trades_2026_04_01.csv
  trades_2026_04_02.csv
  candles_2026_04_02.json
```

---

## 18.2 Bước 2 – Tiền xử lý dữ liệu local

Mục tiêu:
- bỏ dòng lỗi
- đổi timestamp
- thống nhất delimiter
- chọn các cột cần thiết

Ví dụ script Python:

```python
import csv

input_file = 'raw.csv'
output_file = 'cleaned.csv'

with open(input_file, 'r', encoding='utf-8') as fin, open(output_file, 'w', newline='', encoding='utf-8') as fout:
    reader = csv.DictReader(fin)
    fieldnames = ['symbol', 'event_time', 'price', 'quantity']
    writer = csv.DictWriter(fout, fieldnames=fieldnames)
    writer.writeheader()

    for row in reader:
        if not row.get('symbol') or not row.get('price'):
            continue
        writer.writerow({
            'symbol': row['symbol'],
            'event_time': row['event_time'],
            'price': row['price'],
            'quantity': row.get('quantity', '0')
        })
```

Kết quả sau bước này là file dễ xử lý hơn cho MapReduce.

---

## 18.3 Bước 3 – Đưa dữ liệu lên HDFS

```bash
hdfs dfs -put -f ~/pipeline-input/binance/cleaned.csv /data/raw/binance/
hdfs dfs -ls /data/raw/binance
```

---

## 18.4 Bước 4 – Chạy MapReduce Job 1: làm sạch / chuẩn hóa

### Mục tiêu
- đọc file raw
- loại bản ghi lỗi
- chuẩn hóa định dạng record

### Input

```text
/data/raw/binance
```

### Output

```text
/data/staging/cleaned
```

### Lệnh mẫu

```bash
hadoop jar pipeline-old.jar CleanNormalizeJob /data/raw/binance /data/staging/cleaned
```

---

## 18.5 Bước 5 – Chạy MapReduce Job 2: tổng hợp dữ liệu

### Mục tiêu
- đếm số bản ghi theo symbol
- tính tổng volume
- tính giá trung bình theo khoảng thời gian nếu cần

### Input

```text
/data/staging/cleaned
```

### Output

```text
/data/processed/aggregated
```

### Lệnh mẫu

```bash
hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
```

---

## 18.6 Bước 6 – Chạy MapReduce Job 3: sắp xếp / top N

### Mục tiêu
- lấy top symbol
- sắp xếp dữ liệu theo số lượng hoặc volume
- tạo báo cáo gọn để so sánh

### Input

```text
/data/processed/aggregated
```

### Output

```text
/data/processed/topn
```

### Lệnh mẫu

```bash
hadoop jar pipeline-old.jar TopNJob /data/processed/aggregated /data/processed/topn
```

---

## 18.7 Bước 7 – Xuất báo cáo cuối

### Xem nhanh trên HDFS

```bash
hdfs dfs -cat /data/processed/topn/part-r-00000 | head -20
```

### Tải về local

```bash
hdfs dfs -get /data/processed/topn ~/pipeline-output/topn
```

### Gộp file về một file text

```bash
hdfs dfs -getmerge /data/processed/topn ~/pipeline-output/topn_report.txt
```

---

## 19. Cấu trúc đề xuất cho project pipeline cũ

```text
old-batch-pipeline/
├── README.md
├── input/
├── output/
├── scripts/
│   ├── preprocess_binance.py
│   ├── upload_to_hdfs.sh
│   ├── run_pipeline.sh
│   └── export_result.sh
├── jobs/
│   ├── pom.xml
│   └── src/main/java/com/duy/pipeline/
│       ├── CleanNormalizeJob.java
│       ├── AggregateStatsJob.java
│       └── TopNJob.java
└── docs/
    ├── benchmark-template.md
    └── screenshots/
```

---

## 20. Script chạy pipeline tự động

Ví dụ `scripts/run_pipeline.sh`:

```bash
#!/bin/bash

set -e

hdfs dfs -rm -r -f /data/staging/cleaned || true
hdfs dfs -rm -r -f /data/processed/aggregated || true
hdfs dfs -rm -r -f /data/processed/topn || true

hadoop jar pipeline-old.jar CleanNormalizeJob /data/raw/binance /data/staging/cleaned
hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
hadoop jar pipeline-old.jar TopNJob /data/processed/aggregated /data/processed/topn

hdfs dfs -cat /data/processed/topn/part-r-00000 | head -20
```

Chạy:

```bash
chmod +x scripts/run_pipeline.sh
./scripts/run_pipeline.sh
```

---

## 21. Kiểm tra benchmark

Để so sánh công bằng, mỗi lần chạy nên lưu:

- số node
- cấu hình RAM/CPU
- dung lượng input
- thời gian upload HDFS
- thời gian Job 1
- thời gian Job 2
- thời gian Job 3
- tổng thời gian end-to-end

### Đo thời gian job

```bash
/usr/bin/time -v hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
```

### Mẫu bảng benchmark

| Lần chạy | Input size | Số node | Job 1 | Job 2 | Job 3 | Tổng thời gian |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 100 MB | 3 | 18s | 24s | 9s | 51s |
| 2 | 500 MB | 3 | 61s | 88s | 20s | 169s |

---

## 22. So sánh công bằng với pipeline mới

Khi so sánh với pipeline mới, nên giữ giống nhau các yếu tố sau:

1. cùng nguồn dữ liệu
2. cùng khoảng thời gian dữ liệu
3. cùng dung lượng input
4. cùng số lượng node hoặc tổng tài nguyên gần tương đương
5. cùng kiểu output cuối

### Không nên làm

- pipeline mới dùng streaming real-time nhưng pipeline cũ chỉ chạy trên sample nhỏ
- pipeline mới dùng 4 node còn pipeline cũ chỉ 1 node
- pipeline mới có checkpoint còn pipeline cũ không dọn input/output

---

## 23. Trình tự triển khai khuyến nghị

### Giai đoạn 1 – Dựng hạ tầng

1. tạo VM
2. cài Ubuntu
3. cài Tailscale
4. kiểm tra các VM nhìn thấy nhau

### Giai đoạn 2 – Dựng Hadoop cluster

1. cài Java
2. cài Hadoop
3. cấu hình `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, `yarn-site.xml`
4. cấu hình `workers`
5. setup SSH key
6. format NameNode
7. start HDFS và YARN

### Giai đoạn 3 – Dựng pipeline cũ

1. chuẩn bị dữ liệu input
2. viết script tiền xử lý
3. upload vào HDFS
4. build MapReduce jobs
5. chạy tuần tự các jobs
6. xuất kết quả

### Giai đoạn 4 – Benchmark và báo cáo

1. chạy nhiều lần với các mức dữ liệu khác nhau
2. đo thời gian
3. chụp màn hình web UI
4. tổng hợp bảng so sánh với pipeline mới

---

## 24. Lỗi thường gặp và cách xử lý

### 24.1 `Connection refused` khi start worker

Nguyên nhân:
- SSH chưa thông
- hostname không resolve được
- dùng sai địa chỉ mạng

Cách xử lý:
- kiểm tra `ssh worker1`
- kiểm tra `ping worker1`
- dùng thống nhất hostname Tailscale hoặc IP Tailscale

---

### 24.2 `NameNode is not formatted`

Cách xử lý:

```bash
hdfs namenode -format
```

> Chỉ làm khi cluster mới hoàn toàn.

---

### 24.3 `Input path does not exist`

Cách xử lý:

```bash
hdfs dfs -ls /data/raw/binance
```

Kiểm tra lại đường dẫn input trước khi chạy job.

---

### 24.4 `File already exists`

MapReduce không ghi đè output cũ.

Cách xử lý:

```bash
hdfs dfs -rm -r /data/processed/aggregated
```

---

### 24.5 Không thấy DataNode hoặc NodeManager

Kiểm tra trên worker:

```bash
jps
```

Nếu không thấy:
- kiểm tra Java
- kiểm tra biến môi trường
- kiểm tra cấu hình XML
- kiểm tra thư mục `datanode`

---

### 24.6 YARN không nhận tài nguyên

Kiểm tra:

```bash
yarn node -list
```

Nếu node không lên:
- kiểm tra NodeManager
- kiểm tra `yarn-site.xml`
- kiểm tra hostname

---

## 25. Khuyến nghị khi không dùng Hive

Do không dùng Hive, bạn nên tổ chức kết quả rõ ràng hơn bằng:

- thư mục HDFS theo từng stage
- tên file output dễ hiểu
- script export kết quả về local
- bảng mô tả schema trong README hoặc docs

Ví dụ schema output của bước aggregate:

| Cột | Ý nghĩa |
|---|---|
| symbol | mã coin |
| total_records | số bản ghi |
| total_volume | tổng khối lượng |
| avg_price | giá trung bình |

---

## 26. Mức hoàn thiện tối thiểu để demo

Để có một bản demo ổn và dễ thuyết trình, bạn chỉ cần đạt các điều kiện sau:

1. các VM kết nối được với nhau bằng Tailscale
2. HDFS hoạt động, thấy đủ DataNode
3. YARN hoạt động, thấy đủ NodeManager
4. upload được dữ liệu vào HDFS
5. chạy được ít nhất 2–3 MapReduce jobs liên tiếp
6. lấy được output cuối từ HDFS
7. có số đo thời gian để so sánh với pipeline mới

---

## 27. Kết luận

Pipeline cũ không có Hive nên sẽ đơn giản hơn về mặt cài đặt, dễ kiểm soát từng bước xử lý, và phù hợp để làm bản đối chứng với pipeline mới.

Điểm mạnh:
- dễ giải thích luồng xử lý
- phù hợp mô hình batch truyền thống
- dễ benchmark theo từng job

Điểm yếu:
- không mạnh về truy vấn linh hoạt như Hive
- không mạnh về real-time như Spark Streaming/Kafka
- cần viết nhiều MapReduce job hơn để hoàn thành cùng một nghiệp vụ

Nếu mục tiêu của bạn là **so sánh pipeline cũ và pipeline mới**, thì bản README này đủ để dựng một pipeline cũ hợp lý trên VM mà không cần Hive.

