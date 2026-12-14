# Bản đồ kiến trúc Lakehouse (arch-mapper)

## Context
Người dùng gọi `/arch-mapper` để nắm bức tranh toàn cảnh dự án. Đây là việc **chỉ đọc, không sửa file nào**.
Kết quả = 4 phần bên dưới, dựng từ `docker-compose.yml`, `infrastructure/spark/conf/spark-defaults.conf`,
`infrastructure/trino/etc/*`, DAG trong `infrastructure/airflow/dags/`, plugin `dag_common.py`, code `src/`.
Khi duyệt plan: không có bước thực thi nào ngoài việc trình bày nội dung này cho người dùng.

## 1. Sơ đồ Mermaid

```mermaid
flowchart LR
  subgraph SRC[Nguồn]
    ORA[(oracle-db<br/>XEPDB1:1521)]
    CSV[/data/&lt;bảng&gt;/YYYY-MM-DD.csv/]
  end
  subgraph ORCH[Điều phối - lakehouse_net]
    AF[airflow-scheduler<br/>LocalExecutor + Spark driver]
    AW[airflow-webserver :8083]
    MP[mailpit SMTP 1025]
  end
  subgraph COMPUTE[Xử lý]
    SM[spark-master :7077]
    SW[spark-worker 2 core/2G]
  end
  subgraph CAT[Catalog + Metadata]
    REST[iceberg-rest :8181]
    PG[(postgres<br/>iceberg_catalog_lakehouse<br/>airflow, superset)]
  end
  subgraph STORE[MinIO s3://lakehouse versioned]
    B[bronze.*] --> S[silver.* + quarantine] --> G[gold.* star schema]
    AU[audit.etl_run_log<br/>audit.dq_check_results]
  end
  subgraph SERVE[Truy vấn & BI]
    TR[trino :8443 HTTPS<br/>PASSWORD + rules.json]
    SS[superset :8088]
    RD[redis/valkey] --- SWK[superset-worker/beat]
  end

  AF -- "full_pipeline_DAG → bronze → silver → gold<br/>spark-submit client mode, pool spark=1" --> SM --> SW
  ORA -- JDBC ojdbc11 --> AF
  CSV -- mount ro --> AF
  AF & SW -- S3 API path-style --> STORE
  AF & SW -- REST /v1 --> REST -- JDBC --> PG
  REST -- S3FileIO --> STORE
  TR -- REST catalog 'iceberg' --> REST
  TR -- native S3 --> STORE
  TR -- catalog 'oracle' JDBC --> ORA
  SS -- "HTTPS 8443 superset_service (bi_net)" --> TR
  SS --> PG
  SWK --> TR
  AF -- email --> MP
  SWK -- report email --> MP
  PGB[pg-backup] -- pg_dump 24h --> PG
```

## 2. Vai trò & đánh đổi từng service

| Service (image) | Giải bài toán gì | Bỏ đi thì sao |
|---|---|---|
| `oracle-db` (gvenzl/oracle-xe:21-slim) | Nguồn OLTP giả lập | Bronze nhánh `oracle` không có dữ liệu; Trino catalog `oracle` chết |
| `minio` + `minio-init` (bitnamilegacy/minio:2025.4.22) | Object storage S3; init tạo bucket `lakehouse`, versioning, ILM, user app `lakehouse-rw` | Không còn chỗ lưu data/metadata file Iceberg → toàn hệ thống dừng |
| `postgres` (16.16-alpine) | 1 instance, 3 DB: catalog Iceberg (JDBC), Airflow metadata, Superset metadata | Mất con trỏ "metadata hiện tại" của mọi bảng → file trên MinIO còn nhưng không ai biết snapshot nào là đúng. Đánh đổi: điểm lỗi đơn (SPOF) |
| `pg-backup` | pg_dump hằng ngày, giữ 14 ngày | Hỏng volume Postgres = mất catalog không cứu được |
| `iceberg-rest` (tabulario/iceberg-rest:1.6.0) | REST catalog dùng chung để Spark và Trino thấy **cùng** một danh sách bảng/snapshot; commit nguyên tử | Spark và Trino mỗi bên một catalog → lệch dữ liệu. Không có auth nên không publish cổng |
| `spark-master` / `spark-worker` (lakehouse-spark:3.5.5) | Engine ETL phân tán (MERGE, SCD2) | Không chạy được job Bronze/Silver/Gold. Worker chỉ 2 core/2G → pool `spark`=1 ép chạy tuần tự |
| `airflow-init/-webserver/-scheduler` (lakehouse-airflow:2.9.3) | Lập lịch, phụ thuộc, retry; scheduler **chứa luôn Spark driver** (client mode) → mem 3G | Không có lịch/thứ tự Bronze→Silver→Gold; mất audit run_id. Đánh đổi client mode: driver OOM kéo theo scheduler |
| `airflow-log-cleanup` | Xoá log > 30 ngày | Đĩa đầy dần |
| `trino` (trinodb/trino:455) | SQL engine phục vụ người dùng, federate Iceberg + Oracle, TLS + mật khẩu + quyền theo file | Superset không có đường đọc dữ liệu; mất lớp phân quyền duy nhất |
| `superset`, `superset-init` (lakehouse-superset:3.1.0) | SQL Lab / dashboard cho người dùng | Người dùng cuối phải dùng CLI |
| `redis` (valkey 8.1.9) + `superset-worker/beat` | Broker Celery cho Alerts & Reports | Mất báo cáo/cảnh báo theo lịch; SQL Lab vẫn chạy |
| `mailpit` (axllent/mailpit:v1.34.1) | SMTP cục bộ, xem thư ở :8025 | Email DAG/Superset báo lỗi gửi |

Không có Ranger: phân quyền là Trino file-based (`access-control.properties` → `rules.json`).

## 3. Bản đồ giao tiếp

| Cặp | Giao thức / cổng | File định nghĩa |
|---|---|---|
| Airflow → Spark master | spark:// 7077 (`spark_default`) | `docker-compose.yml` `AIRFLOW_CONN_SPARK_DEFAULT`; `dag_common.py` `SPARK_ARGS` |
| Spark driver/executor → Oracle | JDBC thin `oracle-db:1521/XEPDB1` | `src/ingestion/bronze_ingestor.py` `ORACLE_URL`; jar ojdbc11 trong `spark.jars` |
| Spark → Iceberg REST | HTTP REST `iceberg-rest:8181` | `spark-defaults.conf` `spark.sql.catalog.lakehouse.*` |
| Spark → MinIO | S3 API HTTP 9000, path-style, key từ `x-s3-env` | `spark-defaults.conf` `s3.endpoint`, `path-style-access` |
| Iceberg REST → Postgres | JDBC `postgres:5432/iceberg_catalog_lakehouse` | `docker-compose.yml` `CATALOG_URI` |
| Iceberg REST → MinIO | S3FileIO | `CATALOG_IO__IMPL`, `CATALOG_S3_ENDPOINT` |
| Trino → REST / MinIO / Oracle | REST 8181; native S3 9000; JDBC 1521 | `infrastructure/trino/etc/catalog/iceberg.properties`, `oracle.properties` |
| Client → Trino | HTTPS 8443 (host 8082), PASSWORD file, cert từ `trino-auth-init` | `trino/etc/config.properties`, `password-authenticator.properties`, `rules.json` |
| Superset → Trino | HTTPS 8443, user `superset_service`, qua `bi_net` | `superset-init` + `infrastructure/scripts/dang_ky_trino_superset.py` |
| Superset → Postgres / Redis | psycopg 5432; redis:// 6379 (db0 broker, db1 result) | `infrastructure/superset/superset_config.py` |
| Airflow / Superset → Mailpit | SMTP 1025 không TLS | `AIRFLOW__SMTP__*`; `superset_config.py` `SMTP_HOST` |

Mạng: `lakehouse_net` (dữ liệu) và `bi_net` (BI). Chỉ `trino`, `postgres`, `mailpit` nằm cả hai → Superset không chạm được MinIO/Spark/REST. Mọi cổng bind `127.0.0.1`.

## 4. Lộ trình đọc 7 file
1. `docker-compose.yml` — toàn bộ service, mạng, credential anchor.
2. `infrastructure/spark/conf/spark-defaults.conf` — Spark nối REST catalog + MinIO thế nào.
3. `infrastructure/trino/etc/catalog/iceberg.properties` + `config.properties` + `rules.json` — phía phục vụ & bảo mật.
4. `infrastructure/airflow/dags/full_pipeline_dag.py` (rồi `bronze/silver/gold_dag.py`) — luồng điều phối, retry, reload.
5. `infrastructure/airflow/plugins/dag_common.py` (+ `spark_job_operator.py`) — DAG biến thành `spark-submit` ra sao, mã thoát 3/99.
6. `src/ingestion/bronze_ingestor.py` + `src/common/watermark.py` — nạp tăng dần theo watermark.
7. `src/transform/silver_runner.py` + `src/common/iceberg_writer.py` — DQ, quarantine, MERGE/SCD2, rollback snapshot.

## Ghi chú cần báo người dùng (không tự sửa)
- `CLAUDE.md` còn nhắc `plugins/ingest_operator.py` / `IngestOperator` và DAG `*_pipeline`, `daily_report`; repo hiện chỉ có `spark_job_operator.py` và DAG `bronze/silver/gold/full_pipeline_DAG/alert_smoke_test` → tài liệu đã cũ.

## Verification
Không có thay đổi code. Kiểm chứng = người dùng đối chiếu sơ đồ với `docker compose config` và `docker compose ps -a`.
