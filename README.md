# Big Data Infrastructure Pipeline

This repository contains the full on-prem / lab-style pipeline for a 4-node K3s big data system built around Tailscale, MinIO, Redpanda, PostgreSQL, Spark, and a crawler service.

The intended node layout is:

- master1: K3s control-plane and embedded etcd, plus MinIO, Redpanda, PostgreSQL replica, and Spark-excluded scheduling protection.
- master2: K3s control-plane, MinIO, Redpanda, Spark executor.
- master3: K3s control-plane, MinIO, Redpanda, Spark executor.
- worker1: K3s worker, PostgreSQL primary, Spark driver, crawler, Spark executor.

## Pipeline Overview

```mermaid
flowchart LR
  S1[Phase 1\nCluster Bootstrap\nK3s HA + Tailscale + Labels] --> S2[Phase 2\nData Platform\nMinIO + Redpanda + PostgreSQL]
  S2 --> S3[Phase 3\nCompute Platform\nSpark RBAC + Spark Operator]
  S3 --> S4[Phase 4\nStreaming Pipeline\nCrawler + SparkApplication]
  S4 --> S5[Consumption Layer\nFastAPI + Frontend Dashboard]
```

### Runtime Data Flow

```mermaid
flowchart LR
  subgraph EXT[External]
    WEB[Target Websites]
    UI[Dashboard UI\nReact or similar]
  end

  subgraph K8S[Namespace: bigdata]
    CR[Crawler Pod]
    RP[Redpanda\nTopic crawler_data]
    SP[Spark Structured Streaming]
    MN[MinIO\ncheckpoint and object storage]
    PG[PostgreSQL\ncrawler_data table]
    API[FastAPI Service\nread API]
  end

  WEB --> CR
  CR -->|JSON events| RP
  RP -->|stream consume| SP
  SP -->|checkpoint / state| MN
  SP -->|curated records| PG
  PG -->|query| API
  API -->|REST/JSON| UI
```

### Node Placement Topology

```mermaid
flowchart TB
  subgraph M1[master1]
    M1CP[K3s control-plane + etcd]
    M1MINIO[MinIO pod]
    M1RED[Redpanda broker]
    M1PGR[PostgreSQL replica]
  end

  subgraph M2[master2]
    M2CP[K3s control-plane + etcd]
    M2MINIO[MinIO pod]
    M2RED[Redpanda broker]
    M2EXE[Spark executor]
  end

  subgraph M3[master3]
    M3CP[K3s control-plane + etcd]
    M3MINIO[MinIO pod]
    M3RED[Redpanda broker]
    M3EXE[Spark executor]
  end

  subgraph W1[worker1]
    W1WK[K3s worker]
    W1PGP[PostgreSQL primary]
    W1DRV[Spark driver]
    W1CR[Crawler pod]
    W1EXE[Spark executor]
  end

  M1RED --> M2RED
  M2RED --> M3RED
  W1CR --> M1RED

  W1DRV --> M2EXE
  W1DRV --> M3EXE
  W1DRV --> W1EXE

  W1DRV --> W1PGP
  W1DRV --> M1MINIO

```

### Full Pipeline In One View

```mermaid
flowchart LR
  subgraph PHASE[Deployment Phases]
    P1[Phase 1\nK3s HA + Labels]
    P2[Phase 2\nMinIO + Redpanda + PostgreSQL]
    P3[Phase 3\nSpark RBAC + Operator]
    P4[Phase 4\nCrawler + SparkApplication]
  end

  subgraph RUN[Runtime Data Flow]
    WEB[Target Websites]
    CR[Crawler]
    RP[Redpanda\nTopic crawler_data]
    SP[Spark Streaming]
    MN[MinIO\ncheckpoint/state]
    PG[PostgreSQL\ncrawler_data]
    API[FastAPI]
    UI[Frontend Dashboard]
  end

  P1 --> P2 --> P3 --> P4

  WEB --> CR
  CR --> RP
  RP --> SP
  SP --> MN
  SP --> PG
  PG --> API
  API --> UI
```

## Repository Structure

- `phase1-k3s/`: bootstrap and join scripts for the 4-node K3s cluster.
- `phase2-storage/`: namespace, credentials, MinIO, Redpanda, PostgreSQL/CNPG deployment.
- `phase3-spark/`: Spark RBAC and Spark Operator installation.
- `phase4-pipeline/`: crawler container, Spark job manifests, and initialization job.
- `k3d-test/`: local test environment that simulates the same topology on Docker Desktop.

## Prerequisites

- 4 Linux machines or VMs for the real cluster.
- Tailscale installed and authenticated on all 4 machines.
- `kubectl` configured on master1.
- Internet access for image pulls and K3s installation.
- Optional: `helm` for Spark Operator installation if not already present.

## Phase 1 - K3s HA Cluster

### Purpose

Create a 3-master HA K3s cluster with embedded etcd and one worker node, connected over Tailscale.

### Files

- [00-pre-setup.sh](phase1-k3s/00-pre-setup.sh)
- [01-setup-master1.sh](phase1-k3s/01-setup-master1.sh)
- [02-setup-master2-3.sh](phase1-k3s/02-setup-master2-3.sh)
- [03-setup-worker.sh](phase1-k3s/03-setup-worker.sh)
- [04-node-labels-taints.sh](phase1-k3s/04-node-labels-taints.sh)
- [05-verify-cluster.sh](phase1-k3s/05-verify-cluster.sh)
- [config.env](phase1-k3s/config.env)

### Workflow

1. Run `00-pre-setup.sh` on all 4 machines with the hostname argument.
2. Record each machine's Tailscale IP and update `config.env` on master1.
3. Run `01-setup-master1.sh` on master1 to initialize the cluster.
4. Run `02-setup-master2-3.sh 2` on master2 and `02-setup-master2-3.sh 3` on master3.
5. Run `03-setup-worker.sh` on worker1.
6. Run `04-node-labels-taints.sh` from master1 to apply node labels and taints.
7. Run `05-verify-cluster.sh` from master1 to confirm cluster health.

### Node Labels and Taints

- `bigdata/minio=true`: master1, master2, master3, worker1
- `bigdata/redpanda=true`: master1, master2, master3
- `bigdata/spark-executor=true`: master2, master3, worker1
- `bigdata/spark-driver=true`: worker1
- `bigdata/postgresql=true`: master1, worker1
- `bigdata/crawler=true`: worker1
- Taint on master1: `bigdata/etcd-only=true:NoSchedule`

## Phase 2 - Storage and Message Queue

### Purpose

Deploy the shared data plane used by later pipeline stages:

- MinIO for S3-compatible object storage and Spark checkpointing.
- Redpanda for Kafka-compatible event streaming.
- PostgreSQL for curated relational storage.

### Files

- [00-namespace.yaml](phase2-storage/00-namespace.yaml)
- [apply-all.sh](phase2-storage/apply-all.sh)
- [minio/minio.yaml](phase2-storage/minio/minio.yaml)
- [redpanda/redpanda.yaml](phase2-storage/redpanda/redpanda.yaml)
- [redpanda/create-topic-job.yaml](phase2-storage/redpanda/create-topic-job.yaml)
- [postgresql/install-cnpg.sh](phase2-storage/postgresql/install-cnpg.sh)
- [postgresql/postgresql.yaml](phase2-storage/postgresql/postgresql.yaml)

### What Gets Deployed

- Namespace `bigdata`.
- Shared secret `bigdata-credentials` for MinIO and PostgreSQL.
- MinIO distributed StatefulSet with NodePort services.
- Redpanda StatefulSet plus Redpanda Console.
- Kafka topic `crawler_data`.
- CloudNativePG operator and a PostgreSQL cluster.

### Important Endpoints

- MinIO API: NodePort `30900`
- MinIO Console: NodePort `30901`
- Redpanda Console: NodePort `30800`
- PostgreSQL: NodePort `30432`

### Phase 2 Run Order

1. Confirm all node labels are present.
2. Run `bash phase2-storage/apply-all.sh` from master1.
3. Verify MinIO, Redpanda, and PostgreSQL pods are running.

## Phase 3 - Spark on Kubernetes

### Purpose

Prepare Spark so it can run as a native Kubernetes workload using the Spark Operator.

### Files

- [rbac/spark-rbac.yaml](phase3-spark/rbac/spark-rbac.yaml)
- [spark-operator/install-spark-operator.sh](phase3-spark/spark-operator/install-spark-operator.sh)

### What Gets Deployed

- ServiceAccount `spark` in namespace `bigdata`.
- ClusterRole and ClusterRoleBinding for Spark driver permissions.
- Spark Operator installed via Helm.
- MinIO buckets for Spark data and checkpoints:
  - `spark-data`
  - `spark-checkpoints`

### Phase 3 Run Order

1. Apply Spark RBAC:
   - `kubectl apply -f phase3-spark/rbac/spark-rbac.yaml`
2. Install Spark Operator:
   - `bash phase3-spark/spark-operator/install-spark-operator.sh`

## Phase 4 - Pipeline Services

### Purpose

Ingest data with a crawler, send it to Redpanda, and process it with Spark into PostgreSQL and MinIO-backed checkpoints.

### Files

- [crawler/crawler.py](phase4-pipeline/crawler/crawler.py)
- [crawler/crawler-deployment.yaml](phase4-pipeline/crawler/crawler-deployment.yaml)
- [crawler/Dockerfile](phase4-pipeline/crawler/Dockerfile)
- [crawler/requirements.txt](phase4-pipeline/crawler/requirements.txt)
- [spark-job/init-db-job.yaml](phase4-pipeline/spark-job/init-db-job.yaml)
- [spark-job/spark-application.yaml](phase4-pipeline/spark-job/spark-application.yaml)

### Crawler Flow

- The crawler fetches HTML from `TARGET_URL`.
- It parses article cards using BeautifulSoup.
- It publishes JSON records to Redpanda topic `crawler_data`.

### Spark Job Flow

- Spark runs in cluster mode through Spark Operator.
- The driver is scheduled on worker1.
- Executors are scheduled on master2, master3, and worker1.
- Checkpoints go to MinIO via `s3a://spark-checkpoints/streaming/`.
- Output is written to PostgreSQL table `crawler_data`.

### Current Important Notes

- `crawler-deployment.yaml` currently contains a placeholder image `your-dockerhub/bigdata-crawler:1.0`.
- `spark-application.yaml` currently contains a placeholder image `your-dockerhub/bigdata-spark:1.0`.
- The Spark job file `spark_streaming_job.py` is not present in this workspace yet, so it must be added before the SparkApplication can run successfully.

## Local Test Environment

The `k3d-test/` folder contains a reduced-memory local environment for testing on Docker Desktop.

### Files

- [setup-k3d.sh](k3d-test/setup-k3d.sh)
- [apply-test.sh](k3d-test/apply-test.sh)
- [minio-test.yaml](k3d-test/minio-test.yaml)
- [redpanda-test.yaml](k3d-test/redpanda-test.yaml)
- [postgresql-test.yaml](k3d-test/postgresql-test.yaml)

### Test Flow

1. Create the k3d cluster with `bash k3d-test/setup-k3d.sh`.
2. Deploy the reduced manifests with `bash k3d-test/apply-test.sh`.
3. Use this for functional testing before deploying to the real 4-node cluster.

## Recommended End-to-End Run Order

1. Phase 1: prepare all machines and build the K3s HA cluster.
2. Phase 2: deploy storage and message queue services.
3. Phase 3: install Spark RBAC and Spark Operator.
4. Phase 4: build the crawler image and the Spark image, then deploy the pipeline.
5. Validate data flow from crawl -> Redpanda -> Spark -> PostgreSQL.

## Operational Ports

- MinIO API: `30900`
- MinIO Console: `30901`
- Redpanda Console: `30800`
- PostgreSQL: `30432`

## Troubleshooting

- If a node is not Ready, verify Tailscale connectivity first.
- If a pod stays Pending, check node labels and affinities.
- If MinIO is unhealthy, wait until all pods are up; distributed MinIO needs all members.
- If Redpanda is not healthy, wait for all 3 brokers to join the cluster.
- If PostgreSQL is not reachable, confirm the CNPG operator or test deployment is healthy.
- If SparkApplication does not start, verify the Spark Operator CRDs exist and the image reference is valid.

## Suggested Next Step

If you want to extend this system, the natural next module is a visualization layer that reads from PostgreSQL through FastAPI and exposes charts to a frontend.
