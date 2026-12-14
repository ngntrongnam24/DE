# 07. Xử lý sự cố

Cách đọc mỗi lỗi: **Triệu chứng** → **Kiểm tra** → **Sửa**. Lệnh chạy trong PowerShell tại thư mục gốc repo.

| Gặp gì | Đi tới |
|---|---|
| Service không lên, cổng bị chiếm, thiếu RAM, Trino không kết nối | [Mục 1. Hạ tầng](#1-hạ-tầng) |
| Task Airflow đỏ, job Spark chết hoặc đứng | [Mục 2. Job Spark](#2-job-spark) |
| Dữ liệu sai, cần lùi lô, dựng lại bảng, dòng lỗi trong quarantine | [Mục 3. Sự cố dữ liệu](#3-sự-cố-dữ-liệu) |
| Nhận email cảnh báo `[DQ]`, `[Freshness]`, `[Volume]` | [Mục 4. Nhận email cảnh báo](#4-nhận-email-cảnh-báo) |
| Các bẫy đã từng gặp | [Mục 5](#5-các-bẫy-đã-gặp) |

**Bước 0 cho mọi sự cố:**

```powershell
docker compose ps -a --format "table {{.Service}}\t{{.Status}}"
docker compose logs --tail 50 <service>
```

---

## 1. Hạ tầng

### 1.1. Cổng bị chiếm

**Triệu chứng:** `docker compose up` báo `Bind for 127.0.0.1:XXXX failed: port is already allocated`. Danh sách cổng: [03-kien-truc.md mục 4](03-kien-truc.md#4-dịch-vụ).

**Kiểm tra:**

```powershell
Get-NetTCPConnection -LocalPort 5432 -State Listen | Select-Object OwningProcess
Get-Process -Id <OwningProcess>
```

**Sửa:**
- Tắt chương trình đang giữ cổng (thường là Postgres cài sẵn trên Windows).
- Postgres: đặt `POSTGRES_HOST_PORT=5433` trong `.env`, chạy `docker compose up -d postgres`.
- Cổng khác: đổi **số bên trái** trong `ports:` của `docker-compose.yml` (vd `"127.0.0.1:18088:8088"`). Không đổi số bên phải: các service gọi nhau bằng cổng trong mạng Docker.

### 1.2. Thiếu RAM hoặc đĩa

**Triệu chứng:** pipeline chậm bất thường; container tự khởi động lại; log Oracle báo `Heavy swapping`; Airflow webserver báo `Worker was sent SIGKILL`; task Spark báo `exit code 137`.

**Kiểm tra:**

```powershell
docker info --format '{{.MemTotal}}'
docker stats --no-stream
docker ps -aq | ForEach-Object { docker inspect -f '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' $_ }
docker system df
```

**Sửa:**
- RAM Docker < 7,5 GB: đặt lại `.wslconfig` ([01-cai-dat.md bước 2](01-cai-dat.md#bước-2-cấp-ram-cho-docker)).
- Một container `OOMKilled=true` lặp lại: tăng `mem_limit` của nó trong `docker-compose.yml`. Nếu là JVM, tăng cả heap (Trino: `infrastructure/trino/etc/jvm.config`; Spark: `infrastructure/spark/conf/spark-defaults.conf`).
- Đang chạy lượt lớn: `docker compose stop trino superset superset-worker superset-beat`.
- Đĩa đầy: `docker builder prune` (xoá cache build, an toàn); log Airflow phình: `docker compose run --rm airflow-log-cleanup`. Những thứ khác có thể phình: [08-sao-luu-khoi-phuc.md mục 6](08-sao-luu-khoi-phuc.md#6-giữ-bao-lâu-và-dọn-dẹp).
- **Không** dùng `docker compose down -v`.

### 1.3. Sai đường dẫn volume hoặc quyền

**Triệu chứng:** container báo `Permission denied` / `No such file or directory` khi khởi động; Trino báo `File does not exist: /etc/trino/rules.json`; Airflow không thấy DAG; `pg-backup` không ghi được bản sao lưu.

**Kiểm tra:**

```powershell
docker inspect <container> -f '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{println}}{{end}}'
docker compose exec <service> ls -la <đường dẫn trong container>
git status
```

**Sửa:**
- Chạy lệnh từ **thư mục gốc repo** (đường dẫn `./infrastructure/...` tính từ thư mục chạy lệnh).
- Thiếu file cấu hình sau khi đổi nhánh: `git checkout <nhánh đúng> -- <file>`, rồi `docker compose up -d --force-recreate <service>`.
- `.env` có `COMPOSE_FILE=...`: xem [02-cau-hinh-env.md mục 4](02-cau-hinh-env.md#4-file-ghi-đè-cấu-hình).

### 1.4. Trino không đọc được catalog hoặc MinIO

**Triệu chứng:** SQL Lab hoặc Trino báo `Access Denied`, `Catalog 'iceberg' not found`, `Failed to connect to iceberg-rest`, `S3 403 Forbidden`, `NoSuchBucket`.

**Kiểm tra theo thứ tự:**

```powershell
docker compose ps minio iceberg-rest trino
docker compose exec airflow-scheduler curl -s http://iceberg-rest:8181/v1/config
docker compose config | Select-String -Pattern 'CATALOG_URI|CATALOG_WAREHOUSE'
docker compose logs --tail 50 trino | Select-String -Pattern 'error|denied'
```

**Sửa:**

| Lỗi | Nguyên nhân thường gặp | Sửa |
|---|---|---|
| `Access Denied` | Đúng thiết kế: tài khoản dịch vụ chỉ được đọc `iceberg` | Không mở quyền ghi cho `superset_service`. Quyền: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#4-trino) |
| `Authentication failed`, `401`, `Invalid credentials` | Mật khẩu lệch `password.db` | [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#đổi-mật-khẩu) |
| `S3 403 Forbidden` | Tài khoản ứng dụng MinIO không có quyền trên bucket | Thêm bucket vào `MINIO_APP_BUCKETS`, `docker compose up -d minio-init` |
| `NoSuchBucket` hoặc bảng rỗng | Catalog trỏ sai bucket (thường do `COMPOSE_FILE`) | Bucket chuẩn là `lakehouse` |
| `Catalog not found` | Trino khởi động khi chưa có file catalog | `docker compose up -d --force-recreate trino` |
| `certificate verify failed` (Superset) | Chứng chỉ Trino đổi hoặc dán thiếu | Chạy lại `python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env` |
| Trino `unhealthy` ngay sau restart | Đang khởi động (`still initializing`) | Đợi khoảng 1 phút |

---

## 2. Job Spark

### 2.1. Đọc lỗi của task

Airflow → DAG con (`bronze` / `silver` / `gold`) → ô đỏ → **Logs**. Hoặc đọc file log trên máy (không cần Docker):

```powershell
Select-String -Path "infrastructure/airflow/logs/dag_id=silver/run_id=<run_id>/task_id=<task>/attempt=1.log" -Pattern 'ERROR|Exception|exited with code|Lost executor'
```

Lỗi gần nhất trong audit:

```sql
SELECT target_table, error_message, started_at
FROM iceberg.audit.etl_run_log
WHERE status = 'FAILED'
ORDER BY started_at DESC
LIMIT 5
```

### 2.2. Mã thoát

**Của job** (Airflow hiểu): `99` → skipped (không có dữ liệu mới); `3` → kiểm tra chất lượng không đạt, failed không thử lại ([05-chat-luong-du-lieu.md mục 3](05-chat-luong-du-lieu.md#3-khi-kiểm-tra-không-đạt)); mã khác → failed, thử lại 1 lần.

**Của executor Spark:**

```powershell
docker logs spark-worker 2>&1 | Select-String 'finished with state'
```

| Mã | Ý nghĩa | Sửa |
|---|---|---|
| `KILLED exitStatus 143` / `0` | Bình thường: job xong, driver tắt executor | — |
| `EXITED ... code 52` | Executor hết heap (OOM), thường ở bước MERGE ghi Parquet | Tăng `spark.executor.memory` trong `spark-defaults.conf` (đi kèm tăng `mem_limit` của `spark-worker` và RAM Docker) |
| `EXITED ... code 134` | JVM crash. Đã gặp do Iceberg vectorized reader | Kiểm tra `spark-defaults.conf` còn `spark.sql.iceberg.vectorization.enabled=false` |
| `EXITED ... code 137` | Bị kill vì máy hết RAM | [Mục 1.2](#12-thiếu-ram-hoặc-đĩa) |

Chi tiết lỗi một executor: `docker exec spark-worker sh -c "grep -A8 'OutOfMemoryError\|Exception' /opt/spark/work/<app_id>/0/stderr | head -30"`.

### 2.3. Job đứng (không chết, không chạy tiếp)

- Xem tiến độ stage, chạy vài lần cách 1–2 phút; số task xong không tăng là đứng:
  ```powershell
  docker exec airflow-scheduler sh -c 'A=$(curl -s localhost:4040/api/v1/applications | python3 -c "import sys,json;print(json.load(sys.stdin)[0][\"id\"])"); curl -s "localhost:4040/api/v1/applications/$A/stages?status=active"'
  ```
- RAM gần hết và swap đầy: tắt bớt service ([mục 1.2](#12-thiếu-ram-hoặc-đĩa)).
- Airflow kill task "zombie": `docker logs airflow-scheduler 2>&1 | Select-String -Pattern 'zombie|externally set|SIGTERM'`.
- Task vượt 3 giờ: log có `AirflowTaskTimeout`.
- Laptop đã ngủ giữa chừng: `Get-WinEvent -FilterHashtable @{LogName='System'; Id=506,507}`.

---

## 3. Sự cố dữ liệu

### 3.0. Ba điều phải hiểu trước khi lùi bất cứ thứ gì

1. **Mốc nạp lấy từ chính bảng đích** ([03-kien-truc.md mục 2](03-kien-truc.md#2-nạp-tăng-dần-watermark)). Xoá hoặc lùi dữ liệu ở một bảng thì mốc tự lùi theo, lần chạy sau tự xử lý lại. Không phải sửa mốc bằng tay.
2. **Bronze chỉ ghi thêm, Silver/Gold MERGE.** Bronze xoá đúng một lô được (`_batch_code`). Silver/Gold không xoá theo lô được (một lô có thể sửa dòng cũ), phải **lùi snapshot** về trước lô.
3. **Hai cái bẫy khi lùi bằng tay:**

| Bẫy | Chuyện gì xảy ra | Cách tránh |
|---|---|---|
| Mốc Silver tính cả quarantine | Lùi `silver.sales` mà quarantine còn dòng lỗi của lô → mốc vẫn ở sau lô → lần sau **bỏ qua** các dòng đúng của lô | Xoá dòng quarantine của đúng các bảng đã lùi, từ thời điểm lô bắt đầu |
| Dim Gold chỉ upsert, không xoá | Lùi Silver rồi, dim Gold vẫn giữ dòng do lô sai tạo; fact có mốc sau lô nên không nạp lại | Lùi **mọi bảng Gold có snapshot sau lô** về trước lô |

### Chuẩn bị chung (cho mục 3.2–3.4)

**Hai cách chạy SQL:**

| Việc | Công cụ | Tên bảng |
|---|---|---|
| **Đọc** (đếm, tìm lô, xem quarantine) | Superset SQL Lab (chỉ đọc) | `iceberg.<namespace>.<bảng>`; lịch sử snapshot: `iceberg.silver."sales$history"` |
| **Ghi** (DELETE theo lô, lùi snapshot) | Spark: `infrastructure/scripts/chay_spark_sql.py` | `lakehouse.<namespace>.<bảng>`; lịch sử snapshot: `lakehouse.silver.sales.history` |

Chạy một file Spark SQL (các câu cách nhau bằng dòng `---`; giờ trong Spark là **UTC**; mỗi lần khoảng 1–2 phút):

```powershell
docker cp infrastructure/scripts/chay_spark_sql.py airflow-scheduler:/tmp/chay_spark_sql.py
docker cp lui_lo.sql airflow-scheduler:/tmp/lui_lo.sql
docker exec airflow-scheduler spark-submit --master "local[2]" /tmp/chay_spark_sql.py /tmp/lui_lo.sql
```

**Dừng lịch chạy** trước khi lùi:

```powershell
docker compose exec airflow-scheduler airflow dags pause full_pipeline_DAG
docker compose exec airflow-scheduler airflow dags list-runs -d full_pipeline_DAG --state running
```

Lệnh thứ hai phải không còn lượt nào.

**Tìm lô** (`batch_code`) và **thời điểm lô bắt đầu** (`T`, giờ UTC): dùng câu "Theo lượt chạy" ở [06-van-hanh-pipeline.md mục 3](06-van-hanh-pipeline.md#3-xem-kết-quả-và-thời-gian-chạy).

**Bảng nào bị lô làm thay đổi** (bảng SKIPPED không có snapshot, không cần lùi):

```sql
SELECT target_table, status, rows_written, snapshot_id
FROM iceberg.audit.etl_run_log
WHERE batch_code = '<batch_code>' AND status = 'SUCCESS' AND rows_written > 0
```

**Snapshot ngay trước `T`** của một bảng (đây là snapshot sẽ lùi về):

```sql
SELECT snapshot_id, made_current_at FROM lakehouse.silver.sales.history
WHERE made_current_at < TIMESTAMP '<T>' AND is_current_ancestor
ORDER BY made_current_at DESC LIMIT 1
```

Dùng bảng **`.history`** với `is_current_ancestor`, **không** dùng `.snapshots` lọc theo `committed_at`: `.snapshots` còn giữ snapshot đã bị lùi bỏ trước đó, nên với bảng từng được lùi, câu đó có thể chọn đúng snapshot của lô sai cũ và đưa dữ liệu sai trở lại (diễn tập 09/12 đã gặp). Kiểm tra chéo: mã tìm được phải bằng `parent_id` của snapshot đầu tiên mà lô tạo ra.

### 3.1. Pipeline lỗi giữa chừng

Không cần lùi gì. Silver và Gold tự trả bảng về snapshot trước khi ghi khi lỗi; quarantine ghi sau cùng nên bẫy 1 không xảy ra; Bronze ghi một lần (Iceberg commit nguyên tử).

1. Đọc lỗi ([mục 2.1](#21-đọc-lỗi-của-task)).
2. Sửa nguyên nhân (thiếu RAM, mất kết nối, dữ liệu vi phạm DQ-06/07/08…).
3. Airflow → task lỗi → **Clear**, hoặc trigger lại `full_pipeline_DAG`. Mốc chưa đổi nên job đọc lại đúng phần chưa nạp.

### 3.2. Lùi một lô đã nạp sai

Dùng khi một lô nạp dữ liệu rác (file CSV sai đơn vị, gửi nhầm ngày) hoặc một lỗi logic làm sai cột. Nguồn chỉ sửa giá trị (dữ liệu mới đúng hơn) thì dùng [06-van-hanh-pipeline.md mục 4](06-van-hanh-pipeline.md#4-xử-lý-lại-một-khoảng-ngày-backfill).

| Bước | Làm gì |
|---|---|
| 1 | Dừng lịch chạy; tìm `batch_code`, `T`, các bảng bị đổi (phần Chuẩn bị) |
| 2 | Ghi lại số dòng hiện tại của các bảng sẽ đụng tới |
| 3 | **Sửa nguồn trước** nếu lỗi ở nguồn: CSV thì sửa/chuyển file sai ra khỏi `data/<bảng>/`; Oracle thì sửa dòng |
| 4 | **Bronze** (chỉ khi dữ liệu Bronze của lô sai): `DELETE FROM lakehouse.bronze.<bảng> WHERE _batch_code = '<batch_code>'` |
| 5 | **Silver**: mỗi bảng có snapshot sau `T`: `CALL lakehouse.system.rollback_to_snapshot('silver.<bảng>', <snapshot trước T>)`. **Quarantine**: `DELETE FROM lakehouse.quarantine.silver_rejects WHERE table_rejects IN ('<bảng>', ...) AND _quarantined_at >= TIMESTAMP '<T>'` |
| 6 | **Gold**: mọi bảng có snapshot sau `T`, cùng lệnh `rollback_to_snapshot('gold.<bảng>', ...)` |
| 7 | Kiểm tra số dòng **và mốc** về đúng như trước lô (câu dưới) |
| 8 | Sửa nguyên nhân, `airflow dags unpause full_pipeline_DAG`, trigger 1 lượt |
| 9 | Sau lượt chạy: mọi task SUCCESS, DQ của lô mới PASS, số dòng hợp lý |

Ví dụ `lui_lo.sql` đã dùng khi diễn tập 09/12 (lô chỉ thêm dòng sales CSV):

```sql
DELETE FROM lakehouse.bronze.sales WHERE _batch_code = 'manual__2026-12-09T15:48:33+00:00'
---
CALL lakehouse.system.rollback_to_snapshot('silver.sales', 2227811559560115444)
---
DELETE FROM lakehouse.quarantine.silver_rejects
WHERE table_rejects IN ('sales') AND _quarantined_at >= TIMESTAMP '2026-12-09 15:49:12.119848'
---
CALL lakehouse.system.rollback_to_snapshot('gold.fact_sales', 2759760586113663190)
---
CALL lakehouse.system.rollback_to_snapshot('gold.agg_customer_segment', 603058416361531417)
```

Kiểm tra mốc sau bước 6 (mọi mốc phải nhỏ hơn `T`):

```sql
SELECT 'bronze.sales' AS bang, _source_system, max(_ingested_at) AS moc FROM lakehouse.bronze.sales GROUP BY _source_system
UNION ALL SELECT 'silver.sales', _source_system, max(_ingested_at) FROM lakehouse.silver.sales GROUP BY _source_system
UNION ALL SELECT 'quarantine.sales', _source_system, max(_ingested_at) FROM lakehouse.quarantine.silver_rejects WHERE table_rejects = 'sales' GROUP BY _source_system
UNION ALL SELECT 'gold.fact_sales', _source_system, max(_silver_updated_at) FROM lakehouse.gold.fact_sales GROUP BY _source_system
```

Lưu ý:
- Lô **sau** lô sai (nếu có) cũng bị lùi khỏi Silver/Gold, nhưng Bronze còn giữ nên bước 8 nạp lại.
- **Không xoá** `audit.*`: lô sai vẫn phải còn dấu vết.
- Lùi nhầm vẫn cứu được: `rollback_to_snapshot` và `DELETE` chỉ tạo snapshot mới; lùi về snapshot trước lúc mình lùi.
- Chạy câu SELECT tìm snapshot **trước**, tách khỏi file chứa `CALL`: gõ nhầm mã là lùi nhầm bảng.

### 3.3. Dựng lại toàn bộ một bảng Silver

Dùng khi sửa logic làm sạch hoặc luật DQ của một bảng và muốn tính lại từ toàn bộ Bronze. **Chưa diễn tập.**

1. Dừng lịch chạy.
2. Bằng Spark: `DELETE FROM lakehouse.silver.<bảng>` và `DELETE FROM lakehouse.quarantine.silver_rejects WHERE table_rejects = '<bảng>'`. Mốc Silver của bảng trống → lần sau đọc toàn bộ Bronze của bảng (SCD2 dựng lại đủ lịch sử vì Bronze giữ mọi phiên bản).
3. Gold:
   - Bảng master: `DELETE FROM lakehouse.gold.dim_<bảng>` (customers thì thêm `agg_customer_segment`). Dim chỉ upsert nên dòng sai không tự mất.
   - sales: `DELETE FROM lakehouse.gold.fact_sales` và `agg_customer_segment`. Lưu ý BR-05: dựng lại thì mọi dòng fact chụp **giá hiện tại** của sản phẩm. Muốn giữ giá cũ thì đừng xoá fact.
4. Bật lại lịch, trigger `full_pipeline_DAG`. Bronze SKIPPED, Silver đọc lại toàn bộ bảng, Gold dựng lại.
5. Kiểm tra số dòng Silver đúng kỳ vọng; DQ của lô PASS.

Sales khoảng 1 triệu dòng mất khoảng 20 phút; tắt Trino/Superset trong lúc chạy.

**Xoá cả lakehouse để nạp lại từ đầu:** làm bước 2–3 cho mọi bảng, và `DELETE FROM` cả 4 bảng Bronze. Xoá Bronze thì **phải** xoá cả Silver và quarantine, nếu không Silver giữ dòng cũ không còn trong nguồn.

### 3.4. Dòng lỗi trong quarantine

Không cần chạy lại tay. Sửa ở nguồn thì pipeline tự lấy lại:

| Nguồn | Sửa thế nào | Vì sao pipeline nhận |
|---|---|---|
| Oracle | `UPDATE` dòng sai, kèm `"updated_at" = SYSTIMESTAMP` | `updated_at` mới hơn mốc → Bronze nạp lại → Silver xử lý |
| CSV | Thả file đã sửa mang **ngày mới** vào `data/<bảng>/` | Ngày file mới hơn mốc `_file_date` |

Sau lượt chạy kế tiếp, liệt kê dòng lỗi **chưa được sửa** (vd sales):

```sql
SELECT q._source_system, q._source_key, q._error_code, q._error_reason, q._quarantined_at
FROM iceberg.quarantine.silver_rejects q
WHERE q.table_rejects = 'sales'
  AND NOT EXISTS (
      SELECT 1 FROM iceberg.silver.sales s
      WHERE s._source_system = q._source_system
        AND s.order_number   = json_extract_scalar(q._source_key, '$.order_number')
        AND s.line_item      = CAST(json_extract_scalar(q._source_key, '$.line_item') AS integer)
        AND s._ingested_at   > q._ingested_at)
ORDER BY q._quarantined_at DESC
```

**Đúng khi thấy:** dòng đã sửa **không còn** trong kết quả.

---

## 4. Nhận email cảnh báo

Định nghĩa 3 cảnh báo: [05-chat-luong-du-lieu.md mục 5](05-chat-luong-du-lieu.md#5-cảnh-báo-tự-động-superset-alerts).

### 4.1. `[DQ] Tỉ lệ dòng lỗi Silver vượt ngưỡng`

1. Xem email: bảng nào, lô nào, mã lỗi nào.
2. Phân loại:
   ```sql
   SELECT _error_code, _source_system, count(*) AS so_dong, min(_source_key) AS vd_khoa
   FROM iceberg.quarantine.silver_rejects
   WHERE _batch_code = '<batch_code>' AND table_rejects = '<bảng>'
   GROUP BY 1, 2 ORDER BY so_dong DESC
   ```
3. Quyết định:
   - Lỗi rải rác, đúng là dữ liệu nguồn sai → báo bên nguồn sửa → [mục 3.4](#34-dòng-lỗi-trong-quarantine).
   - Hầu hết lô dính cùng 1 mã (vd toàn DQ-05 vì master chưa nạp, hoặc một luật viết sai) → lỗi hệ thống: sửa nguyên nhân, rồi [mục 3.2](#32-lùi-một-lô-đã-nạp-sai) hoặc [3.3](#33-dựng-lại-toàn-bộ-một-bảng-silver).

### 4.2. `[Freshness] Quá 26 giờ không có dữ liệu sales mới`

1. Pipeline có chạy không? Airflow → `full_pipeline_DAG` có lượt hôm nay không, có bị tắt không.
2. Chạy nhưng đọc 0 dòng?
   ```sql
   SELECT source_system, status, rows_read, started_at FROM iceberg.audit.etl_run_log
   WHERE target_table = 'lakehouse.bronze.sales' ORDER BY started_at DESC LIMIT 6
   ```
3. Nguồn có dữ liệu mới không? CSV: có file ngày mới trong `data/sales/` không. Oracle: `SELECT max("updated_at") FROM LAKEHOUSE.SALES`.
4. Pipeline không chạy → bật lại, chạy 1 lượt. Nguồn không gửi → liên hệ bên nguồn.

### 4.3. `[Volume] Khối lượng nạp Bronze bất thường`

- **Ít bất thường**: nguồn gửi thiếu (file cắt ngang, job xuất của nguồn lỗi). So số dòng file CSV / số dòng Oracle theo `updated_at` của ngày đó.
- **Nhiều bất thường**: nguồn gửi trùng hoặc gửi lại lịch sử:
  ```sql
  SELECT order_number, line_item, count(*) FROM iceberg.bronze.sales
  WHERE _batch_code = '<batch_code>' GROUP BY 1, 2 HAVING count(*) > 1 LIMIT 20
  ```
- Dữ liệu đúng là nhiều/ít (khuyến mãi, ngày lễ) → không làm gì. Dữ liệu sai → [mục 3.2](#32-lùi-một-lô-đã-nạp-sai).

---

## 5. Các bẫy đã gặp

| Tình huống | Cách xử lý |
|---|---|
| Dừng 1 task thì lượt kế tiếp đang chờ tự chạy ngay | Tắt DAG trước khi dừng task ([06 mục 7](06-van-hanh-pipeline.md#7-dừng-một-lượt-đang-chạy)) |
| Bật lại lượt đã tắt lâu → bị `dagrun_timeout` ngay | **Mark failed** rồi **Clear** để đặt lại giờ bắt đầu |
| Git Bash biến `/opt/...` thành `C:/Program Files/Git/opt/...` khi `docker exec` | Dùng PowerShell, hoặc `export MSYS_NO_PATHCONV=1` trước |
| `airflow tasks test` báo `'Execution Date' FAILED` | Execution date ở tương lai; truyền mốc trong quá khứ |
| Trino báo `Query exceeded per-node memory limit` khi `count(DISTINCT order_id)` trên fact lớn | Đếm theo `order_number` tách theo `_source_system`, hoặc `approx_distinct` |
| Trino: cột `partition` không có trong bảng `$files` | Dùng bảng `"<bảng>$partitions"` |
| Lỗi tải jar `Downloaded file size (0)` lần đầu | Hai job cùng tải jar khi cache còn trống; retry tự thành công |
| Task chạy rất lâu, log mọi container trống trong một khoảng | Laptop đã ngủ ([mục 2.3](#23-job-đứng-không-chết-không-chạy-tiếp)) |
| Muốn "xoá dữ liệu" bằng `docker compose down -v` | **Không dùng.** Xoá dữ liệu bằng `DELETE FROM` ([mục 3.3](#33-dựng-lại-toàn-bộ-một-bảng-silver)); dừng hệ thống bằng `docker compose stop` |

Gặp lỗi mới: thêm một dòng vào bảng trên (hoặc mục tương ứng) cùng cách xử lý.
