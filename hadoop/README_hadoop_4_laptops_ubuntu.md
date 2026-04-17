# README - Cau hinh Hadoop tren 4 laptop Ubuntu (master + 3 worker)

Tai lieu nay huong dan cau hinh Hadoop cluster tren 4 laptop Ubuntu, ket noi qua Tailscale, phu hop cho bai toan phan tich du lieu Binance theo huong batch.

## 1. Muc tieu

- 4 may Ubuntu:
  - laptop1: master1
  - laptop2: worker1
  - laptop3: worker2
  - laptop4: worker3
- Dich vu:
  - master1: NameNode, ResourceManager, JobHistoryServer
  - worker1/2/3: DataNode, NodeManager
- Khong dung Hive
- Co the chay MapReduce Java hoac Hadoop Streaming bang Python

## 2. So do nhanh

Nguon du lieu -> preprocess Python -> HDFS -> MapReduce jobs -> ket qua HDFS

## 3. Bang thong tin 4 may (dien truoc khi setup)

| Vai tro | Hostname | User | Tailscale IP | Ghi chu |
|---|---|---|---|---|
| Master | master1 | hadoop | x.x.x.x | laptop1 |
| Worker | worker1 | hadoop | x.x.x.x | laptop2 |
| Worker | worker2 | hadoop | x.x.x.x | laptop3 |
| Worker | worker3 | hadoop | x.x.x.x | laptop4 |

Khuyen nghi:
- Giong nhau ve Ubuntu version
- Giong nhau ve Java va Hadoop version
- Dong bo timezone va gio he thong

## 4. Buoc A - Chuan bi tren TAT CA 4 may

### A1. Dat hostname theo vai tro

Tren tung may, thay theo vai tro:

    sudo hostnamectl set-hostname master1
    sudo hostnamectl set-hostname worker1
    sudo hostnamectl set-hostname worker2
    sudo hostnamectl set-hostname worker3

Kiem tra:

    hostname

### A2. Cai goi nen

    sudo apt update
    sudo apt upgrade -y
    sudo apt install -y openjdk-11-jdk ssh rsync curl wget vim net-tools python3 python3-pip

Kiem tra:

    java -version
    python3 --version

### A3. Tao user hadoop (neu chua co)

    sudo adduser hadoop
    sudo usermod -aG sudo hadoop
    su - hadoop

Luu y:
- Nen dung cung 1 username tren moi may, vi du hadoop.
- Neu da co user san, ban co the dung user do, nhung phai nhat quan tren tat ca node.

## 5. Buoc B - Ket noi mang bang Tailscale tren 4 may

### B1. Cai Tailscale

    curl -fsSL https://tailscale.com/install.sh | sh

### B2. Dang nhap vao tailnet

    sudo tailscale up

Hoac neu dung auth key:

    sudo tailscale up --authkey YOUR_TAILSCALE_KEY --hostname master1

Lam tuong tu cho worker1, worker2, worker3.

### B3. Kiem tra ket noi

    tailscale ip -4
    ping master1
    ping worker1
    ping worker2
    ping worker3

Quy tac quan trong:
- Chi dung mot kieu dia chi trong toan bo cau hinh Hadoop:
  - Hoac hostname Tailscale (master1, worker1, ...)
  - Hoac Tailscale IP
- Khong tron lan localhost, LAN IP va Tailscale IP.

## 6. Buoc C - SSH khong mat khau tu master1

Dang nhap vao master1 bang user chay Hadoop (vi du hadoop):

    ssh-keygen -t rsa -b 4096

Copy key sang worker:

    ssh-copy-id hadoop@worker1
    ssh-copy-id hadoop@worker2
    ssh-copy-id hadoop@worker3

Test:

    ssh worker1
    ssh worker2
    ssh worker3

Neu vao duoc khong bi hoi password la dat.

## 7. Buoc D - Cai Hadoop 3.3.6

### D1. Tren master1

    wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
    tar -xzf hadoop-3.3.6.tar.gz
    mv hadoop-3.3.6 hadoop

### D2. Them bien moi truong tren TAT CA node

Them vao cuoi file .bashrc cua user hadoop:

    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
    export HADOOP_HOME=$HOME/hadoop
    export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
    export HADOOP_MAPRED_HOME=$HADOOP_HOME
    export HADOOP_COMMON_HOME=$HADOOP_HOME
    export HADOOP_HDFS_HOME=$HADOOP_HOME
    export YARN_HOME=$HADOOP_HOME
    export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

Nap lai:

    source ~/.bashrc

Kiem tra:

    hadoop version

## 8. Buoc E - Cau hinh file Hadoop tren master1

Thu muc cau hinh:

    $HADOOP_HOME/etc/hadoop

### E1. File workers

Noi dung:

    worker1
    worker2
    worker3

### E2. File hadoop-env.sh

Dam bao co dong:

    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

### E3. File core-site.xml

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

### E4. File hdfs-site.xml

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

Goi y replication:
- Chon 2 de can bang tai nguyen
- Chon 3 neu muon do ben du lieu cao hon

### E5. File mapred-site.xml

Neu chua co:

    cp $HADOOP_HOME/etc/hadoop/mapred-site.xml.template $HADOOP_HOME/etc/hadoop/mapred-site.xml

Noi dung:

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

### E6. File yarn-site.xml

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

## 9. Buoc F - Tao thu muc du lieu tren tung node

### Tren master1

    mkdir -p ~/hdfs/namenode
    mkdir -p ~/hadoop_tmp

### Tren moi worker

    mkdir -p ~/hdfs/datanode
    mkdir -p ~/hadoop_tmp

## 10. Buoc G - Dong bo Hadoop tu master1 sang worker

Tren master1:

    rsync -av ~/hadoop/ worker1:~/hadoop/
    rsync -av ~/hadoop/ worker2:~/hadoop/
    rsync -av ~/hadoop/ worker3:~/hadoop/

Luu y:
- Dam bao tren worker da co bien moi truong trong .bashrc va da source.
- Dam bao quyen file/thu muc thuoc dung user.

## 11. Buoc H - Khoi tao va start cluster

Tren master1:

### H1. Format NameNode (chi 1 lan duy nhat cho cluster moi)

    hdfs namenode -format

### H2. Start HDFS

    start-dfs.sh

### H3. Start YARN

    start-yarn.sh

### H4. Start JobHistoryServer

    mapred --daemon start historyserver

## 12. Buoc I - Kiem tra sau khi khoi dong

### I1. Kiem tra tien trinh Java

Tren master1 can thay:
- NameNode
- ResourceManager
- JobHistoryServer

Tren worker can thay:
- DataNode
- NodeManager

Lenh:

    jps

### I2. Kiem tra YARN co nhan du node

    yarn node -list

Ky vong thay 3 node worker.

### I3. Web UI

- NameNode UI: http://master1:9870
- ResourceManager UI: http://master1:8088
- JobHistory UI: http://master1:19888

## 13. Buoc J - Tao cau truc HDFS cho bai toan Binance

Tren master1:

    hdfs dfs -mkdir -p /data/raw/binance
    hdfs dfs -mkdir -p /data/staging/cleaned
    hdfs dfs -mkdir -p /data/processed/aggregated
    hdfs dfs -mkdir -p /data/processed/topn
    hdfs dfs -mkdir -p /data/reports
    hdfs dfs -ls /data

## 14. Mau lenh upload va chay pipeline

Upload du lieu da preprocess:

    hdfs dfs -put -f ~/pipeline-input/binance/cleaned.csv /data/raw/binance/

Chay chuoi jobs:

    hadoop jar pipeline-old.jar CleanNormalizeJob /data/raw/binance /data/staging/cleaned
    hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
    hadoop jar pipeline-old.jar TopNJob /data/processed/aggregated /data/processed/topn

Xem ket qua:

    hdfs dfs -cat /data/processed/topn/part-r-00000 | head -20

## 15. Neu ban muon dung Python thay vi Java

Ban co 2 cach:

- Cach 1: Hadoop Streaming
  - Viet mapper.py va reducer.py
  - Chay bang hadoop streaming jar
  - Giu nguyen cluster HDFS + YARN

- Cach 2: PySpark
  - De phat trien logic nhanh hon cho bai toan phan tich lon
  - Phu hop khi can ETL/aggregate phuc tap

## 16. Loi thuong gap va cach xu ly

### Loi 1: Connection refused

- Kiem tra ssh worker1 tu master1
- Kiem tra ping giua cac may
- Kiem tra hostnames va Tailscale

### Loi 2: NameNode is not formatted

    hdfs namenode -format

Chi dung khi cluster moi hoan toan.

### Loi 3: Input path does not exist

    hdfs dfs -ls /data/raw/binance

### Loi 4: File already exists

MapReduce khong cho overwrite output:

    hdfs dfs -rm -r -f /data/staging/cleaned
    hdfs dfs -rm -r -f /data/processed/aggregated
    hdfs dfs -rm -r -f /data/processed/topn

### Loi 5: Worker khong len DataNode/NodeManager

- Kiem tra java -version
- Kiem tra source .bashrc
- Kiem tra file cau hinh xml da dong bo
- Kiem tra thu muc datanode co ton tai

## 17. Checklist nghiem thu nhanh

- 4 may ping nhau duoc qua Tailscale
- SSH tu master1 sang worker khong can password
- NameNode, ResourceManager, JobHistoryServer chay tren master1
- DataNode va NodeManager chay tren ca 3 worker
- yarn node -list thay du 3 worker
- Upload du lieu vao HDFS thanh cong
- Chay duoc it nhat 2-3 jobs lien tiep
- Lay duoc output cuoi tu HDFS

## 18. Lenh dung cluster

Tren master1:

    mapred --daemon stop historyserver
    stop-yarn.sh
    stop-dfs.sh

Tai lieu nay la ban implementation thuc te cho mo hinh 1 master + 3 worker tren 4 laptop Ubuntu.
