# Python Hadoop Streaming pipeline thay the MapReduce Java

Bo nay duoc viet dua tren logic trong spark/jobs:
- Lam sach + dedup theo event_id
- Tong hop theo symbol, interval, ngay
- Lay top N coin theo volume moi ngay

## 1) File trong bo python_mapreduce

- mapper_clean_kline.py
- reducer_dedup.py
- mapper_aggregate_daily.py
- reducer_aggregate_daily.py
- mapper_topn_volume.py
- reducer_topn_volume.py
- run_pipeline_python_streaming.sh
- load_hdfs_to_postgres.py
- export_and_load_postgres.sh
- deploy_to_vm_and_run.ps1

## 2) Input va output

Input CSV can co cac cot kline (ho tro ca schema cu va moi):
- openTime hoac open_time
- open, high, low, close, volume
- quoteAssetVolume hoac quote_asset_volume
- numberOfTrades hoac trade_count
- symbol, interval

Pipeline HDFS output:
- /data/staging/cleaned
- /data/processed/postgres_like_detail
- /data/processed/aggregated
- /data/processed/topn

## 3) Chay tren VM

### 3.1 Copy folder len VM (tu may local)

Vi du neu VM ssh la hadoop@10.0.2.15 port 2222:

    scp -P 2222 -r ./hadoop/python_mapreduce hadoop@10.0.2.15:/home/hadoop/

### 3.2 Chay trong VM

Dang nhap VM va chay:

    cd ~/python_mapreduce
    chmod +x *.py *.sh
    bash run_pipeline_python_streaming.sh /home/hadoop/klines_1m.csv

Neu ban muon dung file co san trong repo tren VM, doi duong dan input phu hop.

Mac dinh script se tu dong load ket qua vao PostgreSQL sau khi chay xong MapReduce.
Script cung ghi log thoi gian tung buoc va tong thoi gian vao:

    ~/python_mapreduce/logs/pipeline_run_YYYYMMDD_HHMMSS.log

Thong so PostgreSQL mac dinh:
- PGHOST=localhost
- PGPORT=5432
- PGDATABASE=binance
- PGUSER=binance
- PGPASSWORD=binance

Ban co the dat env truoc khi chay:

    export PGHOST=127.0.0.1
    export PGPORT=5432
    export PGDATABASE=binance
    export PGUSER=binance
    export PGPASSWORD=binance
    bash run_pipeline_python_streaming.sh /home/hadoop/klines_1m.csv

Neu chi muon chay MapReduce ma khong load DB:

    AUTO_LOAD_POSTGRES=0 bash run_pipeline_python_streaming.sh /home/hadoop/klines_1m.csv

## 7) Output detail de so sanh voi SQL backup

Pipeline nay da them buoc tao output record-level giong kieu du lieu fact_klines:

- HDFS: /data/processed/postgres_like_detail
- Postgres table: mr_fact_klines_detail

Ban co the doi chieu voi SQL dump bang key:
- symbol
- interval_code
- open_time_ms

Neu gap loi PostgreSQL "connection refused":
- Kiem tra service Postgres tren VM:

    sudo systemctl status postgresql
    sudo systemctl start postgresql

- Kiem tra Postgres co nghe cong 5432:

    ss -ltnp | grep 5432

- Test ket noi:

    PGPASSWORD=binance psql -h 127.0.0.1 -p 5432 -U binance -d binance -c "select 1;"

## 4) Chay tung job thu cong (neu can debug)

Streaming jar:

    $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar

Job 1 clean/dedup:

    hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
      -files mapper_clean_kline.py,reducer_dedup.py \
      -mapper "python3 mapper_clean_kline.py" \
      -reducer "python3 reducer_dedup.py" \
      -input /data/raw/binance/klines_1m.csv \
      -output /data/staging/cleaned

Job 2 aggregate:

    hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
      -files mapper_aggregate_daily.py,reducer_aggregate_daily.py \
      -mapper "python3 mapper_aggregate_daily.py" \
      -reducer "python3 reducer_aggregate_daily.py" \
      -input /data/staging/cleaned \
      -output /data/processed/aggregated

Job 3 topn:

    hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
      -cmdenv TOP_N=10 \
      -files mapper_topn_volume.py,reducer_topn_volume.py \
      -mapper "python3 mapper_topn_volume.py" \
      -reducer "python3 reducer_topn_volume.py" \
      -input /data/processed/aggregated \
      -output /data/processed/topn

## 5) Xem ket qua

    hdfs dfs -cat /data/processed/aggregated/part-00000 | head -20
    hdfs dfs -cat /data/processed/topn/part-00000 | head -20

## 6) Day code len VM va luu vao PostgreSQL tren VM

### Cach nhanh tu Windows host (1 lenh)

Chay script PowerShell:

    powershell -ExecutionPolicy Bypass -File .\hadoop\python_mapreduce\deploy_to_vm_and_run.ps1

Script nay se:
- SCP folder python_mapreduce len VM
- SCP file klines_1m.csv len VM
- Chay pipeline Hadoop Streaming
- Export ket qua tu HDFS
- Load vao PostgreSQL bang Python
- Kiem tra so dong trong bang

### Cau hinh ket noi PostgreSQL

Mac dinh script dung:
- host: localhost
- port: 5432
- db: binance
- user: binance
- password: binance

Neu khac, truyen tham so khi goi script:

    powershell -ExecutionPolicy Bypass -File .\hadoop\python_mapreduce\deploy_to_vm_and_run.ps1 -PgHost localhost -PgPort 5432 -PgDatabase binance -PgUser postgres -PgPassword your_password

### Bang du lieu duoc tao/ghi

- mr_daily_agg
- mr_topn_volume
