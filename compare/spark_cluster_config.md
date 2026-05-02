# Cấu hình hệ thống — CryptoDW Spark on Kubernetes

> Cập nhật: 2026-04-29

---

## 1. Hạ tầng Cluster

| Node | Vai trò | RAM | vCPU | IP |
|---|---|---|---|---|
| control1 | K3s Master + Spark Driver | 8 GB | 5 | 192.168.137.10 |
| worker1 | K3s Worker + Spark Executor + MinIO | 4 GB | 4 | 192.168.137.11 |
| worker2 | K3s Worker + Spark Executor + MinIO | 4 GB | 4 | 192.168.137.12 |
| worker3 | K3s Worker + Spark Executor + MinIO | 4 GB | 4 | 192.168.137.13 |
| **Tổng** | | **20 GB** | **17 vCPU** | |

- **Network**: Bridge Adapter — 192.168.137.0/24 (~150 MB/s qua iperf3)
- **VM Platform**: VirtualBox / OsBoxes

---

## 2. Software Versions

| Phần mềm | Version |
|---|---|
| OS | Ubuntu (OsBoxes) |
| K3s | v1.34.6+k3s1 |
| containerd | 1.7.24 |
| Spark | 3.x (image: huytrongbeou1310/bigdata_spark_postgresql:v1.5.0-skip-pg) |
| MinIO | Distributed StatefulSet (3 nodes × 2 drives) |
| PostgreSQL | Internal K8s Service (bigdata namespace) |
| CNI | Flannel (bridge iface) |
| Python | 3.x |

---

## 3. MinIO — Distributed Object Storage

| Tham số | Giá trị |
|---|---|
| Topology | 3 nodes × 2 drives = **6 drives** |
| Erasure coding | 4 data + 2 parity (EC:2) |
| Endpoint (internal K8s) | minio.bigdata.svc.cluster.local:9000 |
| Endpoint (external NodePort) | 192.168.137.10:30900 |
| Bucket | binance |
| Node placement | worker1, worker2, worker3 (label: bigdata/minio=true) |

---

## 4. PostgreSQL

| Tham số | Giá trị |
|---|---|
| Endpoint (internal K8s) | postgres.bigdata.svc.cluster.local:5432 |
| NodePort (external) | 192.168.137.10:30432 |
| Database | crypto_dw |
| Namespace | bigdata |

---

## 5. Spark ETL — Resource Configuration

### Driver (chạy trên control1)

| Tham số | Giá trị |
|---|---|
| driver-memory | 2 GB |
| driver-cores | 1 |
| spark.driver.memoryOverhead | 512 MB |
| **Tổng RAM driver** | **2.5 GB** |
| Node selector | spark-role=driver (control1) |

### Executor (mỗi worker 1 pod)

| Tham số | Giá trị |
|---|---|
| spark.executor.instances | 3 |
| executor-memory | 1792 MB |
| executor-cores | 2 |
| spark.executor.memoryOverhead | 512 MB |
| **Tổng RAM / executor** | **2.25 GB** |
| **Tổng RAM 3 executors** | **6.75 GB** |
| Node selector | spark-role=worker (worker1/2/3) |

### Tổng Spark resource

| | RAM | vCPU |
|---|---|---|
| Driver | 2.5 GB | 1 |
| 3 × Executor | 6.75 GB | 6 |
| **Tổng** | **~9.25 GB** | **7** |

---

## 6. Spark Tuning Parameters

| Tham số | Giá trị | Ghi chú |
|---|---|---|
| spark.sql.shuffle.partitions | 12 | 3 executors × 2 cores × 2 |
| spark.default.parallelism | 12 | match shuffle partitions |
| spark.memory.fraction | 0.75 | tăng execution memory |
| spark.memory.storageFraction | 0.4 | cache fraction |
| spark.sql.adaptive.enabled | true | AQE tự động tối ưu |
| spark.sql.adaptive.coalescePartitions.enabled | true | gộp partition nhỏ |
| spark.kubernetes.executor.request.cores | 1500m | request < limit để scheduler linh hoạt |
| spark.kubernetes.driver.request.cores | 800m | |

---

## 7. ETL Pipeline

| Tham số | Giá trị |
|---|---|
| Deploy mode | Kubernetes Cluster Mode (spark-submit native) |
| Source | MinIO `s3a://binance/DATA_SPLIT/<dataset>/` |
| Sink | PostgreSQL `crypto_dw` |
| Entrypoint | `local:///opt/project/spark/jobs/launcher.py` |
| TOP_N_SYMBOLS | 100 |

---

## 8. Benchmark Setup

| Tham số | Giá trị |
|---|---|
| Datasets | 100MB / 250MB / 1GB / 2GB / 4GB |
| Runs / dataset | 5 |
| PostgreSQL write | Run 5 của mỗi dataset (run 1–4 skip) |
| Truncate DB | Trước mỗi run (để đảm bảo sạch dữ liệu) |
| T2 (ghi log) | Wall-clock từ lúc job apply đến job Complete, **trừ thời gian ghi PostgreSQL** |
| launcher_sec | Thời gian xử lý thuần Spark bên trong container (không tính K8s overhead, không tính PG) |
| Upload workers | 4 threads song song |

---

## 9. RAM usage ước tính khi ETL đang chạy

| Node | Spark | MinIO | OS + K8s | Tổng / Max |
|---|---|---|---|---|
| control1 | 2.5 GB (driver) | — | ~0.8 GB | ~3.3 / 8 GB |
| worker1 | 2.25 GB (executor) | ~0.3 GB | ~0.4 GB | ~3.0 / 4 GB |
| worker2 | 2.25 GB (executor) | ~0.3 GB | ~0.4 GB | ~3.0 / 4 GB |
| worker3 | 2.25 GB (executor) | ~0.3 GB | ~0.4 GB | ~3.0 / 4 GB |
