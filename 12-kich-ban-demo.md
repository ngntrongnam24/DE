# 12. Kịch bản demo 5 phút

Tài liệu này là kịch bản trình diễn hệ thống Lakehouse trước mentor trong **5 phút**. Mọi ảnh và số liệu dưới đây được lấy từ **lần chạy thử thật ngày 14/12/2026** trên máy của nhóm (stack Docker đầy đủ, bộ dữ liệu Oracle sinh sẵn, khoảng 1 triệu dòng sales). Người đọc làm lại theo đúng thứ tự các bước là được cùng kết quả.

Mục tiêu của buổi demo: chứng minh 5 ý, mỗi ý ứng với một tiêu chí chấm của đề bài.

| # | Ý cần chứng minh | Tiêu chí chấm | Màn hình |
|---|---|---|---|
| 1 | Hệ thống chạy đủ trên Docker, có điều phối | Deploy Docker & cấu hình | Terminal, Airflow |
| 2 | Dữ liệu đi qua 3 tầng, lưu dạng bảng Iceberg trên MinIO | Kiến trúc & Data Zones, Pipeline Spark/Iceberg | MinIO |
| 3 | Người dùng truy vấn được bằng SQL | Truy vấn & DQ | Superset SQL Lab |
| 4 | Dữ liệu được kiểm tra chất lượng, chạy lại không nhân đôi | Truy vấn & DQ, Vận hành | Superset SQL Lab |
| 5 | Có thông báo khi chạy xong hoặc lỗi | Vận hành / troubleshooting | Mailpit |

Lệnh chạy trong PowerShell tại thư mục gốc repo. Tài khoản đăng nhập các giao diện: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md).

---

## 1. Vì sao phải chuẩn bị trước

Một lượt pipeline đầy đủ mất **khoảng 20–25 phút** trên máy 12 GB RAM (lần thử: 26 phút cho lượt có dữ liệu mới, 20 phút cho lượt không có dữ liệu mới). Lý do: mỗi job Spark mất khoảng 1 phút chỉ để khởi động, và các job chạy **lần lượt** (pool `spark` 1 slot). Vì vậy không thể chờ pipeline chạy xong trong 5 phút.

Cách làm: **chạy pipeline xong từ trước buổi họp**, kết quả đã nằm sẵn trong các bảng. Lúc demo chỉ bấm Trigger thêm một lượt để mentor thấy hệ thống đang chạy thật, rồi trình bày kết quả của lượt đã chạy xong.

---

## 2. Chuẩn bị (30–40 phút trước buổi họp)

### Bước 2.1. Bật hệ thống

```powershell
docker compose up -d
docker compose ps -a
```

**Kết quả lần thử:** sau khoảng 3 phút, cả 15 service chạy lâu dài đều `healthy`; 4 job chạy một lần (`minio-init`, `airflow-init`, `superset-init`, `airflow-log-cleanup`) thoát với mã `0`.

```
NAME                  STATUS
airflow-init          Exited (0) 2 minutes ago
airflow-log-cleanup   Exited (0) About a minute ago
airflow-scheduler     Up 2 minutes (healthy)
airflow-webserver     Up 2 minutes (healthy)
iceberg-rest          Up 3 minutes (healthy)
mailpit               Up 3 minutes (healthy)
minio                 Up 3 minutes (healthy)
minio-init            Exited (0) 3 minutes ago
oracle-db             Up 3 minutes (healthy)
pg-backup             Up 3 minutes (healthy)
postgres              Up 3 minutes (healthy)
redis                 Up 3 minutes (healthy)
spark-master          Up 3 minutes (healthy)
spark-worker          Up 3 minutes (healthy)
superset              Up 2 minutes (healthy)
superset-beat         Up 2 minutes (healthy)
superset-init         Exited (0) 2 minutes ago
superset-worker       Up 2 minutes (healthy)
trino                 Up 3 minutes (healthy)
```

Service nào còn `starting` sau 5 phút, hoặc `unhealthy`: xem [07-xu-ly-su-co.md](07-xu-ly-su-co.md).

### Bước 2.2. Kiểm tra công tắc DAG

```powershell
docker compose exec airflow-scheduler airflow dags list -o table
```

**Đúng khi thấy:** `bronze`, `silver`, `gold`, `full_pipeline_DAG` có `is_paused = False`; `alert_smoke_test` là `True`.

### Bước 2.3. Chạy pipeline một lượt và chờ xong

```powershell
docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG
```

Lưu ý: nếu máy tắt qua 07:00, khi bật lên Airflow sẽ **tự chạy lượt theo lịch** của ngày gần nhất. Lần thử ngày 14/12 gặp đúng trường hợp này (lượt `scheduled__2026-12-13`), nên dùng luôn lượt đó, không cần trigger thêm.

Chờ đến khi lượt chạy chuyển sang `success`:

```powershell
docker compose exec airflow-scheduler airflow dags list-runs -d full_pipeline_DAG -o table
```

**Kết quả lần thử:** lượt `scheduled__2026-12-13T00:00:00+00:00` thành công sau **26 phút** (Bronze 10 phút, Silver 4 phút, Gold 12 phút).

Nếu muốn có sẵn số liệu cho bước 3.7 (chạy lại không nhân đôi), trigger **thêm một lượt nữa** ngay sau khi lượt trên xong và chờ khoảng 20 phút. Lần thử dùng run id dễ nhận ra:

```powershell
docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG -r manual__demo-chay-lai
```

Run id phải là duy nhất. Muốn chạy lại lần nữa thì đổi tên khác, ví dụ `manual__demo-chay-lai-2`.

### Bước 2.4. Mở sẵn 4 tab trình duyệt và đăng nhập

| Tab | Địa chỉ | Để làm gì |
|---|---|---|
| Airflow | http://localhost:8083 | Bấm Trigger, xem lượt chạy |
| MinIO Console | http://localhost:9001 | Xem file của bảng Iceberg |
| Superset SQL Lab | http://localhost:8088/sqllab/ | Chạy 5 câu SQL demo |
| Mailpit | http://localhost:8025 | Xem email thông báo |

Trong SQL Lab, mở sẵn **5 tab truy vấn**, dán trước 5 câu SQL ở mục 3 (bước 3.4 đến 3.7), mỗi câu một tab, chọn database `Trino - Iceberg`. Lúc demo chỉ cần bấm **Run**, không phải gõ.

### Bước 2.5. Phương án dự phòng

Giữ sẵn các ảnh trong `docs/anh-demo/`. Nếu máy chậm, Trino chưa sẵn sàng hay Superset báo lỗi kết nối, trình bày bằng ảnh và nói rõ là ảnh của lần chạy thử ngày 14/12.

---

## 3. Kịch bản 5 phút

| Thời gian | Bước | Màn hình |
|---|---|---|
| 0:00 – 0:30 | 3.1 Giới thiệu kiến trúc | Sơ đồ |
| 0:30 – 1:15 | 3.2 Trigger pipeline, xem lượt đã chạy | Airflow |
| 1:15 – 1:45 | 3.3 Dữ liệu nằm ở đâu | MinIO |
| 1:45 – 2:30 | 3.4 Số dòng qua 3 tầng | SQL Lab |
| 2:30 – 3:00 | 3.5 Câu hỏi nghiệp vụ trên Gold | SQL Lab |
| 3:00 – 3:45 | 3.6 Kiểm tra chất lượng dữ liệu | SQL Lab |
| 3:45 – 4:30 | 3.7 Chạy lại không nhân đôi | SQL Lab |
| 4:30 – 5:00 | 3.8 Thông báo, kết luận | Mailpit |

### 3.1. Giới thiệu kiến trúc (30 giây)

**Mục đích:** cho mentor thấy bức tranh chung trước khi vào từng màn hình.

```mermaid
flowchart LR
    Oracle[(Oracle)] --> Spark
    CSV[/File CSV/] --> Spark
    Airflow -->|điều phối| Spark
    Spark -->|Bronze → Silver → Gold| Iceberg[Bảng Iceberg<br/>trên MinIO]
    Iceberg --> Trino
    Trino --> Superset[Superset SQL Lab]
```

**Lời nói gợi ý:** "Dữ liệu bán lẻ đến từ Oracle và file CSV. Airflow điều phối Spark đọc dữ liệu, đi qua 3 tầng Bronze, Silver, Gold. Mỗi tầng là bảng Iceberg lưu trên MinIO. Người dùng hỏi dữ liệu bằng SQL trong Superset, qua Trino."

Sơ đồ chi tiết: [03-kien-truc.md](03-kien-truc.md).

### 3.2. Trigger pipeline và xem lượt đã chạy (45 giây)

**Mục đích:** chứng minh pipeline được điều phối tự động, đi đúng thứ tự Bronze → Silver → Gold.

**Thao tác:**
1. Tab Airflow, trang **DAGs**. Chỉ vào 4 DAG đang bật: `full_pipeline_DAG` (chạy hằng ngày) gọi lần lượt `bronze`, `silver`, `gold`.

   ![Danh sách DAG trong Airflow](anh-demo/01-airflow-dags.png)

2. Bấm nút **▶** ở dòng `full_pipeline_DAG` → **Trigger DAG**.
3. Bấm vào tên `full_pipeline_DAG` để mở trang **Grid**.

   ![Grid của full_pipeline_DAG: 4 lượt thành công, 1 lượt đang chạy](anh-demo/02-airflow-grid-dang-chay.png)

**Kết quả lần thử:** cột thứ 5 (xanh lá nhạt) là lượt vừa trigger, đang chạy `run_bronze`. Bốn cột trước màu xanh đậm là các lượt đã thành công. Ô bên phải ghi thời gian chạy dài nhất 25 phút 21 giây, trung bình 16 phút 29 giây.

**Lời nói gợi ý:** "Lượt vừa bấm sẽ chạy khoảng 20 phút vì các job Spark xếp hàng, mỗi lần một job, để vừa với máy 12 GB. Em trình bày kết quả của lượt đã chạy xong sáng nay, cuối buổi sẽ quay lại xem lượt này."

### 3.3. Dữ liệu nằm ở đâu (30 giây)

**Mục đích:** chứng minh có đủ các vùng dữ liệu (data zone) và bảng được lưu theo định dạng Iceberg.

**Thao tác:** tab MinIO → **Object Browser** → bucket `lakehouse`.

![Bucket lakehouse có 5 thư mục theo tầng](anh-demo/03-minio-bucket.png)

**Kết quả lần thử:** bucket `lakehouse` có 5 thư mục `bronze`, `silver`, `gold`, `quarantine`, `audit`; tổng 1.976 object, 436,2 MiB.

Mở tiếp `gold` → `fact_sales` → `metadata`:

![Thư mục metadata của bảng Iceberg gold.fact_sales](anh-demo/04-minio-iceberg-metadata.png)

**Lời nói gợi ý:** "Mỗi bảng có thư mục `data` chứa file Parquet và thư mục `metadata` chứa file `.metadata.json`, manifest `.avro` và snapshot. Đây là cấu trúc của Iceberg: mỗi lần ghi tạo một snapshot mới, nhờ đó lỗi thì lùi bảng về snapshot trước được."

### 3.4. Số dòng qua 3 tầng (45 giây)

**Mục đích:** chứng minh dữ liệu đi hết 3 tầng, không mất dòng.

**Thao tác:** tab SQL Lab thứ nhất → **Run**.

```sql
SELECT 'bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'gold', count(*) FROM iceberg.gold.fact_sales
```

![Số dòng sales ở 3 tầng](anh-demo/05-sqllab-so-dong-3-tang.png)

**Kết quả lần thử:** cả 3 tầng đều **999.995 dòng**, truy vấn mất 7,6 giây.

**Lời nói gợi ý:** "Ba con số bằng nhau: mọi dòng sales từ nguồn đã đi tới Gold. Bộ dữ liệu này sạch nên không có dòng nào bị loại. Nếu có dòng lỗi thì Silver sẽ ít hơn Bronze, và phần chênh nằm trong bảng quarantine."

### 3.5. Câu hỏi nghiệp vụ trên Gold (30 giây)

**Mục đích:** chứng minh tầng Gold (star schema) trả lời được câu hỏi của người dùng.

**Thao tác:** tab SQL Lab thứ hai → **Run**.

```sql
SELECT d.year_month,
       count(DISTINCT f.order_id)  AS so_don,
       sum(f.quantity)             AS so_luong,
       round(sum(f.gross_revenue_usd), 0) AS doanh_thu_usd,
       round(sum(f.gross_profit_usd), 0)  AS loi_nhuan_usd
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_date d ON f.order_date_key = d.date_key
WHERE NOT f.is_deleted
GROUP BY d.year_month
ORDER BY d.year_month DESC
```

![Doanh thu và lợi nhuận theo tháng](anh-demo/06-sqllab-doanh-thu-thang.png)

**Kết quả lần thử (5 tháng gần nhất):**

| Tháng | Số đơn | Doanh thu (USD) | Lợi nhuận (USD) |
|---|---|---|---|
| 2026-12 | 7.348 | 30.553.896 | 12.634.155 |
| 2026-11 | 285.242 | 1.568.036.116 | 646.144.314 |
| 2026-10 | 75.094 | 315.525.056 | 130.233.780 |
| 2026-09 | 73.178 | 309.777.897 | 127.744.793 |
| 2026-08 | 75.719 | 319.661.757 | 132.081.825 |

**Lời nói gợi ý:** "Bảng fact nối với dimension ngày; người dùng chỉ cần SQL, không cần biết dữ liệu nằm ở file nào."

### 3.6. Kiểm tra chất lượng dữ liệu (45 giây)

**Mục đích:** chứng minh có kiểm tra trùng lặp, tính đầy đủ và đối soát giữa các tầng, kết quả được ghi lại.

**Thao tác:** tab SQL Lab thứ ba → **Run**.

```sql
SELECT layer, rule_code, check_name, severity,
       count(*) AS so_lan_kiem,
       sum(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS so_lan_pass,
       max(checked_at) AS lan_cuoi
FROM iceberg.audit.dq_check_results
GROUP BY layer, rule_code, check_name, severity
ORDER BY layer DESC, rule_code, check_name
```

![Tổng hợp kết quả kiểm tra chất lượng](anh-demo/07-sqllab-dq.png)

**Kết quả lần thử:** 7 loại kiểm tra, **mọi lần kiểm đều PASS** (`so_lan_kiem = so_lan_pass`):

| Tầng | Luật | Kiểm gì |
|---|---|---|
| Silver | DQ-06 `duplicate_pk_in_target` | Không trùng khoá |
| Silver | DQ-07 `one_current_per_key` | Mỗi khoá chỉ một bản "hiện tại" (lịch sử SCD2) |
| Silver | DQ-08 `batch_keys_in_target` | Mọi khoá của lô đã vào bảng (đầy đủ) |
| Gold | DQ-06 `duplicate_pk_in_target` | Không trùng khoá |
| Gold | DQ-08 `reconcile_rows` | Số dòng Gold khớp Silver |
| Gold | DQ-08 `reconcile_sum_quantity` | Tổng số lượng Gold khớp Silver (mức BLOCKER) |

Kiểm tra **từng dòng** (null, sai định dạng, sai khoá ngoại) chạy ở Silver: dòng vi phạm bị tách sang bảng `quarantine.silver_rejects`, dòng đúng vẫn được ghi. Muốn xem, chạy tab thứ tư:

```sql
SELECT table_rejects, _error_code, _source_system, count(*) AS so_dong
FROM iceberg.quarantine.silver_rejects
GROUP BY 1, 2, 3
ORDER BY so_dong DESC
```

![Bảng quarantine không có dòng lỗi](anh-demo/08-sqllab-quarantine.png)

**Kết quả lần thử:** `The query returned no data`, tức 0 dòng lỗi. Bộ dữ liệu Oracle hiện tại là bộ sinh sạch. Khi chạy bộ thử có gài lỗi (`testdata/bo-thu-1210`, bộ 2), bảng này nhận 1.716 dòng lỗi và pipeline vẫn thành công (chi tiết luật: [05-chat-luong-du-lieu.md](05-chat-luong-du-lieu.md)).

**Lời nói gợi ý:** "Kiểm tra cả bảng mà không đạt thì Spark tự lùi bảng về snapshot trước khi ghi, task báo đỏ và không thử lại, nên dữ liệu sai không bao giờ lên tới người dùng."

### 3.7. Chạy lại không nhân đôi (45 giây)

**Mục đích:** chứng minh pipeline idempotent: chạy lại khi không có dữ liệu mới thì không ghi thêm dòng nào.

**Thao tác:** câu này dùng **lượt vừa trigger ở bước 3.2**, nên chỉ chạy được khi lượt đó đã xong (khoảng 20 phút sau). Nếu demo đúng 5 phút, hãy trigger lượt chạy lại ở bước 2.3 từ trước (chạy xong lượt có dữ liệu thì trigger thêm một lượt nữa), rồi lúc demo bấm tab SQL Lab thứ năm → **Run**.

```sql
SELECT target_table, source_system, status, rows_read, rows_written,
       round(duration_sec / 60.0, 1) AS phut
FROM iceberg.audit.etl_run_log
WHERE batch_code = (SELECT max_by(batch_code, started_at) FROM iceberg.audit.etl_run_log)
ORDER BY started_at
```

![Nhật ký chạy của lượt chạy lại](anh-demo/09-sqllab-etl-run-log-chay-lai.png)

**Kết quả lần thử:** lượt chạy lại `manual__demo-chay-lai` (trigger lúc 10:58, xong lúc 11:18, mất 20 phút) có **18 job, cả 18 đều `SKIPPED`, `rows_written = 0`**:

| Tầng | Số job | Trạng thái | Dòng đọc | Dòng ghi |
|---|---|---|---|---|
| Bronze (4 bảng × 2 nguồn Oracle, CSV) | 8 | SKIPPED | 0 | 0 |
| Silver (4 bảng) | 4 | SKIPPED | 0 | 0 |
| Gold (5 dim/agg + `fact_sales`) | 6 | SKIPPED | 0 đến 1.009.858 | 0 |

Ở Gold, các bảng dim/agg vẫn đọc lại toàn bộ để so sánh (ví dụ `dim_customers` đọc 1.009.858 dòng) nhưng không có dòng nào thay đổi nên không ghi.

Trong Airflow, DAG `bronze` cho thấy cùng kết quả: các task `oracle.*` và `csv.*` màu hồng (`skipped`, không có dữ liệu mới), task `done` vẫn xanh.

![DAG bronze: lượt chạy lại bỏ qua vì không có dữ liệu mới](anh-demo/10-airflow-bronze-skipped.png)

Chạy lại câu SQL ở bước 3.4: số dòng 3 tầng **vẫn là 999.995**, không bị nhân đôi.

**Lời nói gợi ý:** "Mỗi job chỉ đọc phần mới hơn mốc (watermark) lấy từ chính bảng đích, rồi MERGE theo khoá. Chạy lại bao nhiêu lần cũng không sinh dòng trùng."

### 3.8. Thông báo và kết luận (30 giây)

**Mục đích:** chứng minh người vận hành biết ngay khi pipeline xong hoặc lỗi.

**Thao tác:** tab Mailpit, mở email mới nhất.

![Email thông báo pipeline thành công trong Mailpit](anh-demo/11-mailpit-email.png)

**Kết quả lần thử:** lượt chạy lại xong lúc 11:18, Mailpit nhận ngay email `[Lakehouse][SUCCESS] full_pipeline_DAG` ghi tên DAG, trạng thái, Run ID và mã lô. Khi task lỗi, email `[FAILED]` được gửi theo cùng cách. Ngoài ra Superset có 3 cảnh báo chạy lúc 08:00 hằng ngày (tỉ lệ dòng lỗi, độ tươi dữ liệu, khối lượng nạp bất thường), gửi email về cùng hộp thư.

**Lời kết gợi ý:** "Tóm lại: hệ thống chạy đủ trên Docker, dữ liệu đi qua 3 tầng Iceberg, người dùng hỏi bằng SQL, chất lượng được kiểm và ghi lại, chạy lại an toàn, lỗi có email báo. Em xin hết phần demo."

---

## 4. Câu hỏi mentor có thể hỏi

| Câu hỏi | Trả lời ngắn |
|---|---|
| Sao Spark chỉ chạy một job một lúc? | Worker có 2 core và 2 GB. Pool `spark` chỉ có 1 slot nên các job xếp hàng, không tranh RAM rồi bị kill. |
| Spark gọi catalog là `lakehouse`, Trino gọi là `iceberg`? | Cùng một Iceberg REST catalog và cùng bucket; tên chỉ khác nhau trong cấu hình của mỗi engine. |
| Sao Trino phải dùng HTTPS và mật khẩu? | Trino chỉ cho bật đăng nhập bằng mật khẩu khi chạy HTTPS. Tài khoản `superset_service` của Superset chỉ được đọc `iceberg` và không thấy `oracle` (`infrastructure/trino/etc/rules.json`). |
| Dữ liệu sai đã lên Gold thì làm sao? | Lùi các bảng về snapshot trước lô sai (Iceberg time travel), xem lịch sử bằng `iceberg.silver."sales$history"`. Quy trình: [07-xu-ly-su-co.md](07-xu-ly-su-co.md). |
| Mất Postgres thì mất gì? | Mất catalog Iceberg thì mất mọi bảng. Service `pg-backup` dump 3 database mỗi ngày, giữ 14 ngày: [08-sao-luu-khoi-phuc.md](08-sao-luu-khoi-phuc.md). |
| Sao không dùng Grafana, Ranger, OpenMetadata? | Đề bài cấm các nhóm dùng trùng công cụ mở rộng. Nhóm 5 dùng Superset. |
| Sao Airflow dùng LocalExecutor? | Hệ thống chạy trên một máy, không cần Celery. |

---

## 5. Khi demo gặp trục trặc

| Hiện tượng | Xử lý nhanh |
|---|---|
| SQL Lab báo lỗi kết nối Trino | `docker compose ps trino`; đợi đến khi `healthy`. Kết nối bị mất thì chạy `python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env` |
| Lượt chạy kẹt ở `queued` | Kiểm tra `bronze`, `silver`, `gold` có bị tắt (pause) không (bước 2.2) |
| Máy chậm, trang không tải | Chuyển sang trình bày bằng ảnh trong `docs/anh-demo/` |
| Task đỏ | Mở log task trong Airflow, đối chiếu [07-xu-ly-su-co.md](07-xu-ly-su-co.md) |

Sau buổi demo: `docker compose stop` để giữ dữ liệu. **Không** dùng `docker compose down -v` vì lệnh này xoá hết volume.
