# README - Hadoop single node de test nhanh tren Ubuntu

Tai lieu nay huong dan dung 1 may Ubuntu duy nhat de test Hadoop (HDFS + YARN + MapReduce) truoc khi mo rong sang 4 node.

## 1. Muc tieu

- Chay duoc NameNode, DataNode, ResourceManager, NodeManager, JobHistoryServer tren cung 1 may
- Tao duoc thu muc HDFS
- Chay duoc mot job mapreduce mau

## 2. Cau hinh may khuyen nghi

- Ubuntu 20.04 hoac 22.04
- CPU: 2 core tro len
- RAM: 4 GB tro len (khuyen nghi 8 GB de de test)
- Disk trong: 20 GB tro len

## 3. Buoc A - Cai goi nen
    ssh -p 2222 osboxes@10.0.2.15
    sudo apt update
    sudo apt upgrade -y
    sudo apt install -y openjdk-11-jdk ssh rsync curl wget vim net-tools python3 python3-pip

Kiem tra:

    java -version
    python3 --version

## 4. Buoc B - Tao user hadoop

Neu chua co user rieng:

    sudo adduser hadoop
    sudo usermod -aG sudo hadoop
    su - hadoop

Tat ca buoc duoi day nen chay bang user hadoop.

## 5. Buoc C - Cai Hadoop 3.3.6

    wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
    tar -xzf hadoop-3.3.6.tar.gz
    mv hadoop-3.3.6 hadoop

Them vao cuoi ~/.bashrc:

    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
    export HADOOP_HOME=$HOME/hadoop
    export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
    export HADOOP_MAPRED_HOME=$HADOOP_HOME
    export HADOOP_COMMON_HOME=$HADOOP_HOME
    export HADOOP_HDFS_HOME=$HADOOP_HOME
    export YARN_HOME=$HADOOP_HOME
    export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

Nap lai moi truong:

    source ~/.bashrc

Kiem tra:

    hadoop version

## 6. Buoc D - SSH localhost khong mat khau

Can buoc nay de script start-dfs/start-yarn hoat dong on dinh.

    ssh-keygen -t rsa -b 4096
    cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
    chmod 700 ~/.ssh
    chmod 600 ~/.ssh/authorized_keys

Test:

    ssh localhost

Neu vao duoc localhost ma khong hoi password la dat.

## 7. Buoc E - Cau hinh Hadoop single node

Thu muc:

    $HADOOP_HOME/etc/hadoop

### E1. File workers

Noi dung chi 1 dong:

    localhost

### E2. File hadoop-env.sh

Dam bao co dong:

    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

### E3. File core-site.xml

    <configuration>
      <property>
        <name>fs.defaultFS</name>
        <value>hdfs://localhost:9000</value>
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
        <value>1</value>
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
        <value>localhost:10020</value>
      </property>
      <property>
        <name>mapreduce.jobhistory.webapp.address</name>
        <value>localhost:19888</value>
      </property>
    </configuration>

### E6. File yarn-site.xml

    <configuration>
      <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>localhost</value>
      </property>
      <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
      </property>
    </configuration>

## 8. Buoc F - Tao thu muc local cho HDFS

    mkdir -p ~/hdfs/namenode
    mkdir -p ~/hdfs/datanode
    mkdir -p ~/hadoop_tmp

## 9. Buoc G - Format va khoi dong cluster

Chi format 1 lan cho cluster moi:

    hdfs namenode -format

Start dich vu:

    start-dfs.sh
    start-yarn.sh
    mapred --daemon start historyserver

## 10. Buoc H - Kiem tra dich vu

### H1. jps

Lenh:

    jps

Ky vong co:
- NameNode
- DataNode
- ResourceManager
- NodeManager
- JobHistoryServer

### H2. Web UI

- NameNode: http://localhost:9870
- ResourceManager: http://localhost:8088
- JobHistory: http://localhost:19888

### H3. Kiem tra HDFS

    hdfs dfs -mkdir -p /data/raw/binance
    hdfs dfs -mkdir -p /data/staging/cleaned
    hdfs dfs -mkdir -p /data/processed/aggregated
    hdfs dfs -mkdir -p /data/processed/topn
    hdfs dfs -ls /data

## 11. Buoc I - Chay mapreduce mau de xac nhan

Tao input local:

    mkdir -p ~/mr-test/input
    echo "hello hadoop hello binance" > ~/mr-test/input/sample.txt

Put len HDFS:

    hdfs dfs -mkdir -p /tmp/mr-test/input
    hdfs dfs -put -f ~/mr-test/input/sample.txt /tmp/mr-test/input/

Chay wordcount mau:

    hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar wordcount /tmp/mr-test/input /tmp/mr-test/output

Xem output:

    hdfs dfs -cat /tmp/mr-test/output/part-r-00000

## 12. Lenh stop cluster

    mapred --daemon stop historyserver
    stop-yarn.sh
    stop-dfs.sh

## 13. Loi thuong gap

### Loi 1: Permission denied (publickey) khi ssh localhost

- Kiem tra lai ~/.ssh/authorized_keys
- Kiem tra chmod 700 ~/.ssh va chmod 600 ~/.ssh/authorized_keys

### Loi 2: NameNode da co du lieu cu, format bi loi

Neu can reset toan bo test local:

    rm -rf ~/hdfs/namenode/*
    rm -rf ~/hdfs/datanode/*
    hdfs namenode -format

### Loi 3: Port da bi chiem

Kiem tra process dang dung cong:

    sudo ss -ltnp | grep -E "9870|8088|19888|9000"

## 14. Chuyen tu single node sang 4 node

Sau khi test OK single node:
- Doi workers thanh worker1/2/3
- Doi localhost thanh master1 trong file XML
- Dat dfs.replication = 2 hoac 3
- Setup SSH va Tailscale giua cac may
- rsync Hadoop tu master1 sang worker

## 15. Thay job Java bang Python Hadoop Streaming

Neu ban muon thay bo MapReduce Java bang Python, dung bo file da tao san tai:

  hadoop/python_mapreduce/

Tai lieu huong dan:

  hadoop/python_mapreduce/README.md

Chay nhanh tren VM:

  cd ~/python_mapreduce
  chmod +x *.py run_pipeline_python_streaming.sh
  bash run_pipeline_python_streaming.sh /home/hadoop/klines_1m.csv
