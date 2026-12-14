# 12. Kịch bản demo 5 phút

Kịch bản trình diễn hệ thống Lakehouse trong **5 phút**, viết cho người xem **chưa từng biết dự án**: mỗi màn hình đều được giới thiệu "đây là gì" trước khi bấm, lời nói tránh thuật ngữ, thuật ngữ nào bắt buộc dùng thì có giải thích ở Phần E. Mọi ảnh và số liệu lấy từ **lần chạy thử thật ngày 14/12/2026**. Làm đúng thứ tự các bước là ra cùng kết quả.

Tài liệu gồm 5 phần:

| Phần | Nội dung | Khi nào dùng |
|---|---|---|
| A | Chuẩn bị (checklist) | 30–40 phút trước buổi họp |
| B | Kịch bản 5 phút: bấm gì, thấy gì, nói gì | Trong buổi demo |
| C | Câu hỏi giám khảo có thể hỏi | Sau demo |
| D | Khi demo gặp trục trặc | Bất cứ lúc nào |
| E | Giải thích thuật ngữ | Đọc trước để trả lời câu hỏi |

## Dự án này là gì (đọc trước khi demo)

**Bài toán:** một chuỗi bán lẻ có dữ liệu nằm rải rác: một phần trong cơ sở dữ liệu **Oracle**, một phần trong **file CSV**. Dữ liệu gồm 4 bảng: khách hàng, sản phẩm, cửa hàng và đơn bán hàng (khoảng **1 triệu dòng** bán hàng). Người phân tích muốn hỏi các câu như "doanh thu tháng này bao nhiêu" mà không phải tự gom và làm sạch dữ liệu.

**Giải pháp:** dựng một **Lakehouse**, tức một kho dữ liệu chung:

1. Tự động lấy dữ liệu từ Oracle và CSV mỗi ngày.
2. Làm sạch, kiểm tra chất lượng, gộp thành bảng sẵn sàng phân tích.
3. Cho người dùng hỏi dữ liệu bằng SQL qua giao diện web.

**Các công cụ, mỗi cái một việc** (đều là mã nguồn mở, chạy trên Docker trong một máy):

| Công cụ | Vai trò | Ví von dễ hiểu |
|---|---|---|
| Airflow | Lên lịch và điều phối các bước | Người quản đốc |
| Spark | Đọc, làm sạch, biến đổi dữ liệu | Công nhân xử lý |
| MinIO | Nơi lưu file dữ liệu | Nhà kho |
| Iceberg | Định dạng bảng trên file, có lịch sử phiên bản | Sổ ghi kho, ghi lại mọi lần nhập xuất |
| Trino | Chạy câu SQL trên dữ liệu trong kho | Thủ kho trả lời câu hỏi |
| Superset | Giao diện web để gõ SQL | Quầy hỏi đáp |
| Mailpit | Hộp thư nhận email thông báo | Bảng tin |

Buổi demo chứng minh 5 ý, mỗi ý ứng với một tiêu chí chấm:

| # | Ý cần chứng minh | Tiêu chí chấm | Bước |
|---|---|---|---|
| 1 | Hệ thống chạy đủ trên Docker, có điều phối | Deploy Docker & cấu hình | B2 |
| 2 | Dữ liệu đi qua 3 tầng, lưu dạng bảng Iceberg trên MinIO | Kiến trúc & Data Zones, Pipeline Spark/Iceberg | B3, B4, B5 |
| 3 | Người dùng truy vấn được bằng SQL | Truy vấn & DQ | B4, B5 |
| 4 | Dữ liệu được kiểm tra chất lượng, chạy lại không nhân đôi | Truy vấn & DQ, Vận hành | B6, B7 |
| 5 | Có thông báo khi chạy xong hoặc lỗi | Vận hành / troubleshooting | B8 |

---

## Vì sao phải chuẩn bị trước

Một lượt pipeline đầy đủ mất **20–25 phút** trên máy 12 GB RAM (lần thử: 26 phút cho lượt có dữ liệu mới, 20 phút cho lượt không có dữ liệu mới). Mỗi job Spark mất khoảng 1 phút chỉ để khởi động, và các job chạy **lần lượt** (pool `spark` chỉ có 1 slot). Không thể chờ pipeline chạy xong trong 5 phút.

Cách làm: **chạy pipeline xong từ trước buổi họp**. Lúc demo chỉ bấm Trigger thêm một lượt để giám khảo thấy hệ thống đang chạy thật, rồi trình bày kết quả của lượt đã xong.

---

## Phần A. Chuẩn bị (30–40 phút trước buổi họp)

Lệnh chạy trong PowerShell tại thư mục gốc repo.

### A1. Bật hệ thống

```powershell
docker compose up -d
docker compose ps -a
```

**Đúng khi thấy:** sau khoảng 3 phút, cả **15 service** chạy lâu dài đều `healthy`; **4 job** chạy một lần (`minio-init`, `airflow-init`, `superset-init`, `airflow-log-cleanup`) có trạng thái `Exited (0)`.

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

Còn `starting` sau 5 phút, hoặc `unhealthy`: xem [07-xu-ly-su-co.md](07-xu-ly-su-co.md).

### A2. Kiểm tra công tắc DAG

```powershell
docker compose exec airflow-scheduler airflow dags list -o table
```

**Đúng khi thấy:** cột `is_paused` của `bronze`, `silver`, `gold`, `full_pipeline_DAG` là `False`; của `alert_smoke_test` là `True`.

### A3. Kiểm tra đã có lượt chạy xong và lượt chạy lại

```powershell
docker compose exec airflow-scheduler airflow dags list-runs -d full_pipeline_DAG -o table
```

**Đúng khi thấy:** có ít nhất 2 lượt `success`, trong đó có lượt `manual__demo-chay-lai`. Trạng thái ngày 14/12:

| run_id | state | Ghi chú |
|---|---|---|
| `scheduled__2026-12-13T00:00:00+00:00` | success | Lượt có dữ liệu, 26 phút (Bronze 10, Silver 4, Gold 12) |
| `manual__demo-chay-lai` | success | Lượt chạy lại không có dữ liệu mới, 20 phút, dùng cho bước B7 |

Nếu **chưa có** hai lượt này (ví dụ dựng lại từ đầu):

1. Chạy lượt có dữ liệu, chờ đến khi `success` (khoảng 25 phút):
   ```powershell
   docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG
   ```
2. Chạy lượt chạy lại, chờ thêm khoảng 20 phút:
   ```powershell
   docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG -r manual__demo-chay-lai
   ```

Run id phải là duy nhất. Nếu `manual__demo-chay-lai` đã có, đặt tên khác (ví dụ `manual__demo-chay-lai-2`) và **sửa đúng tên đó trong câu SQL số 5** (bước B7).

Lưu ý: máy tắt qua 07:00 thì khi bật lên Airflow **tự chạy lượt theo lịch** của ngày gần nhất. Đợi lượt đó xong rồi mới demo, nếu không Grid sẽ có 2 lượt chạy cùng lúc.

### A4. Mở sẵn 4 tab trình duyệt và đăng nhập

| Tab | Địa chỉ | Tài khoản (tên biến trong `.env`) | Để làm gì |
|---|---|---|---|
| 1. Airflow | http://localhost:8083 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | Bấm Trigger, xem lượt chạy |
| 2. MinIO Console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | Xem file của bảng Iceberg |
| 3. Superset SQL Lab | http://localhost:8088/sqllab/ | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` | Chạy 5 câu SQL |
| 4. Mailpit | http://localhost:8025 | Không cần đăng nhập | Xem email thông báo |

Chi tiết tài khoản: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md).

Đặt sẵn vị trí cho từng tab:

- **Airflow:** để ở trang **DAGs** (danh sách DAG).
- **MinIO:** để ở **Object Browser** → bucket `lakehouse` (thư mục gốc).
- **Mailpit:** để ở hộp thư (Inbox).

### A5. Dán sẵn 5 câu SQL vào SQL Lab

Trong SQL Lab, với **mỗi câu** ở Phụ lục cuối tài liệu:

1. Bấm dấu **⊕** trên thanh tab để mở tab truy vấn mới.
2. Ô **DATABASE** bên trái: chọn `Trino - Iceberg`.
3. Dán câu SQL vào khung soạn thảo.
4. Nháy đúp vào tên tab để đổi tên cho dễ nhận ra: `1 So dong`, `2 Doanh thu`, `3 DQ`, `4 Quarantine`, `5 Chay lai`.
5. Bấm **RUN** thử một lần để chắc chắn ra kết quả (lần đầu Trino hơi chậm, khoảng 7 giây).

Lúc demo chỉ cần chuyển tab và bấm **RUN** (hoặc `Ctrl + Enter`), không phải gõ.

### A6. Phương án dự phòng

Mở sẵn thư mục `docs/anh-demo/`. Nếu máy chậm, Trino chưa sẵn sàng hay Superset báo lỗi, trình bày bằng ảnh và nói rõ là ảnh của lần chạy thử ngày 14/12.

### A7. Checklist cuối cùng (5 phút trước giờ họp)

- [ ] `docker compose ps -a`: 15 service `healthy`
- [ ] Không có lượt nào đang chạy trong Airflow (cột **Running** trên trang DAGs bằng 0)
- [ ] 4 tab trình duyệt đã đăng nhập
- [ ] 5 tab SQL Lab đã dán sẵn và chạy thử được
- [ ] Mailpit có email `[Lakehouse][SUCCESS] full_pipeline_DAG` mới nhất
- [ ] Thư mục `docs/anh-demo/` mở sẵn để dự phòng

---

## Phần B. Kịch bản 5 phút

| Thời gian | Bước | Màn hình |
|---|---|---|
| 0:00 – 0:45 | B1. Bài toán và kiến trúc | Sơ đồ |
| 0:45 – 1:20 | B2. Trigger pipeline, xem lượt đã chạy | Airflow |
| 1:20 – 1:50 | B3. Dữ liệu nằm ở đâu | MinIO |
| 1:50 – 2:25 | B4. Số dòng qua 3 tầng | SQL Lab tab 1 |
| 2:25 – 2:55 | B5. Câu hỏi nghiệp vụ trên Gold | SQL Lab tab 2 |
| 2:55 – 3:40 | B6. Kiểm tra chất lượng dữ liệu | SQL Lab tab 3, 4 |
| 3:40 – 4:25 | B7. Chạy lại không nhân đôi | SQL Lab tab 5 |
| 4:25 – 5:00 | B8. Thông báo, kết luận | Mailpit |

Mẹo giữ thời gian: mỗi bước làm theo thứ tự **nói "đây là gì" (1 câu) → bấm → chỉ vào con số → nói ý chính (1–2 câu)**. Không đọc hết bảng kết quả, chỉ chỉ vào con số cần thấy.

### B1. Bài toán và kiến trúc (45 giây)

**Mục đích:** người xem chưa biết gì về dự án phải hiểu được **dữ liệu gì, đi đâu, ai dùng** trước khi vào từng màn hình.

**Nói trước (15 giây):** "Nhóm em xây kho dữ liệu cho một chuỗi bán lẻ. Dữ liệu khách hàng, sản phẩm, cửa hàng và khoảng 1 triệu đơn bán hàng nằm ở hai nơi: cơ sở dữ liệu Oracle và file CSV. Hệ thống tự động gom về, làm sạch, kiểm tra, rồi cho người phân tích hỏi bằng SQL."

**Bấm gì:** mở sơ đồ dưới đây (hoặc sơ đồ chi tiết trong [03-kien-truc.md](03-kien-truc.md)).

```mermaid
flowchart LR
    Oracle[(Oracle)] --> Spark
    CSV[/File CSV/] --> Spark
    Airflow -->|điều phối| Spark
    Spark -->|Bronze → Silver → Gold| Iceberg[Bảng Iceberg<br/>trên MinIO]
    Iceberg --> Trino
    Trino --> Superset[Superset SQL Lab]
```

**Nói gì (30 giây, chỉ tay theo sơ đồ từ trái sang phải):** "Airflow là bộ lập lịch, mỗi ngày ra lệnh cho Spark đọc dữ liệu từ Oracle và CSV. Dữ liệu đi qua 3 tầng: **Bronze** là bản sao nguyên gốc, **Silver** là dữ liệu đã làm sạch và kiểm tra, **Gold** là bảng tổng hợp sẵn để phân tích. Cả 3 tầng lưu dạng bảng Iceberg trong kho file MinIO. Người dùng gõ SQL trong Superset, Trino chạy câu SQL đó trên kho. Toàn bộ hệ thống chạy bằng Docker trên một máy."

### B2. Trigger pipeline và xem lượt đã chạy (45 giây)

**Mục đích:** chứng minh pipeline được điều phối tự động, đi đúng thứ tự Bronze → Silver → Gold.

**Giới thiệu màn hình (1 câu):** "Đây là Airflow, nơi khai báo các bước xử lý và lịch chạy. Mỗi quy trình gọi là một DAG."

**Bấm gì:**

1. Chuyển sang tab **Airflow**, trang **DAGs**. Chỉ vào 4 DAG có công tắc xanh (đang bật):
   - `full_pipeline_DAG`: lịch `@daily`, là DAG tổng.
   - `bronze`, `silver`, `gold`: lịch `None`, chỉ chạy khi DAG tổng gọi.

   ![Danh sách DAG trong Airflow](anh-demo/01-airflow-dags.png)

2. Ở dòng `full_pipeline_DAG`, cột **Actions**, bấm nút **▶**. Nếu hiện trang Trigger thì bấm tiếp nút **Trigger**.
3. Bấm vào chữ `full_pipeline_DAG` để mở trang chi tiết.

**Thấy gì:**

![Grid của full_pipeline_DAG: các lượt thành công và 1 lượt đang chạy](anh-demo/02-airflow-grid-dang-chay.png)

- Bên trái là lưới (Grid): **mỗi cột là một lượt chạy**, **mỗi hàng là một bước**: `run_bronze` → `run_silver` → `run_gold` → `pipeline_completed`.
- Các cột xanh đậm là lượt đã thành công. **Cột ngoài cùng bên phải** (xanh lá nhạt) là lượt vừa bấm, đang chạy `run_bronze`. Ảnh chụp lúc có 4 lượt cũ; hiện đã có 5 lượt nên lượt mới sẽ là cột thứ 6.
- Bên phải là thống kê: thời gian chạy dài nhất 25 phút 21 giây, trung bình 16 phút 29 giây.

**Nói gì:** "Mỗi ngày DAG tổng tự chạy lúc 7 giờ sáng, gọi lần lượt 3 bước Bronze, Silver, Gold; bước sau chỉ chạy khi bước trước thành công. Em vừa bấm chạy thêm một lượt bằng tay. Lượt này mất khoảng 20 phút vì máy chỉ có 12 GB RAM nên các job Spark xếp hàng chạy từng job một. Trong lúc chờ, em trình bày kết quả của lượt đã chạy xong sáng nay."

### B3. Dữ liệu nằm ở đâu (30 giây)

**Mục đích:** chứng minh có đủ các vùng dữ liệu (data zone) và bảng được lưu theo định dạng Iceberg.

**Giới thiệu màn hình (1 câu):** "Đây là MinIO, kho lưu file của hệ thống, giống một ổ đĩa chung. Mọi dữ liệu sau xử lý đều nằm ở đây."

**Bấm gì:** chuyển sang tab **MinIO** → menu trái **Object Browser** → bucket `lakehouse`.

**Thấy gì:**

![Bucket lakehouse có 5 thư mục theo tầng](anh-demo/03-minio-bucket.png)

Bucket `lakehouse` có 5 thư mục: `bronze`, `silver`, `gold` (3 tầng dữ liệu), `quarantine` (dòng lỗi), `audit` (nhật ký). Dòng đầu ghi tổng dung lượng và số object (lần thử: 436,2 MiB, 1.976 object).

**Bấm tiếp:** `gold` → `fact_sales` → `metadata`.

![Thư mục metadata của bảng Iceberg gold.fact_sales](anh-demo/04-minio-iceberg-metadata.png)

Thấy 3 loại file: `*.metadata.json`, manifest `*.avro`, và `snap-*.avro` (snapshot).

**Nói gì:** "Mỗi tầng là một thư mục; ngoài 3 tầng còn có thư mục chứa dòng lỗi và thư mục nhật ký. Mỗi bảng gồm thư mục `data` chứa dữ liệu thật và thư mục `metadata` ghi lại từng phiên bản của bảng, gọi là snapshot. Nhờ đó nếu một lần ghi bị lỗi, bảng được lùi về phiên bản trước, giống chức năng Undo."

### B4. Số dòng qua 3 tầng (45 giây)

**Mục đích:** chứng minh dữ liệu đi hết 3 tầng, không mất dòng.

**Giới thiệu màn hình (1 câu):** "Đây là SQL Lab của Superset, nơi người phân tích gõ SQL để hỏi dữ liệu. Em đã soạn sẵn 5 câu."

**Bấm gì:** chuyển sang tab **SQL Lab**, tab truy vấn `1 So dong` → bấm **RUN**.

```sql
SELECT 'bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'gold', count(*) FROM iceberg.gold.fact_sales
```

**Thấy gì:**

![Số dòng sales ở 3 tầng](anh-demo/05-sqllab-so-dong-3-tang.png)

Cả 3 tầng đều **999.995 dòng**. Thứ tự các dòng có thể khác ảnh, không sao.

**Nói gì:** "Câu này đếm số đơn bán hàng ở cả 3 tầng. Ba con số bằng nhau, gần 1 triệu dòng: mọi dòng từ nguồn đã đi tới tầng cuối, không mất dòng nào. Nếu có dòng lỗi thì tầng Silver sẽ ít hơn Bronze, và phần chênh được giữ lại trong bảng riêng để kiểm tra, em sẽ cho xem ở bước sau."

### B5. Câu hỏi nghiệp vụ trên Gold (30 giây)

**Mục đích:** chứng minh tầng Gold (star schema) trả lời được câu hỏi của người dùng.

**Bấm gì:** tab `2 Doanh thu` → **RUN**.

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

**Thấy gì:**

![Doanh thu và lợi nhuận theo tháng](anh-demo/06-sqllab-doanh-thu-thang.png)

5 tháng gần nhất:

| Tháng | Số đơn | Doanh thu (USD) | Lợi nhuận (USD) |
|---|---|---|---|
| 2026-12 | 7.348 | 30.553.896 | 12.634.155 |
| 2026-11 | 285.242 | 1.568.036.116 | 646.144.314 |
| 2026-10 | 75.094 | 315.525.056 | 130.233.780 |
| 2026-09 | 73.178 | 309.777.897 | 127.744.793 |
| 2026-08 | 75.719 | 319.661.757 | 132.081.825 |

**Nói gì:** "Đây là câu hỏi kinh doanh thật: doanh thu và lợi nhuận theo từng tháng. Tầng Gold tổ chức theo mô hình hình sao: một bảng trung tâm chứa các đơn bán hàng, nối với các bảng mô tả như ngày, khách hàng, sản phẩm, cửa hàng. Người phân tích chỉ cần viết SQL ngắn như thế này, không cần biết dữ liệu gốc nằm ở Oracle hay file CSV."

### B6. Kiểm tra chất lượng dữ liệu (45 giây)

**Mục đích:** chứng minh có kiểm tra trùng lặp, tính đầy đủ và đối soát giữa các tầng, kết quả được ghi lại.

**Bấm gì:** tab `3 DQ` → **RUN**.

```sql
SELECT layer, rule_code, check_name, severity,
       count(*) AS so_lan_kiem,
       sum(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS so_lan_pass,
       max(checked_at) AS lan_cuoi
FROM iceberg.audit.dq_check_results
GROUP BY layer, rule_code, check_name, severity
ORDER BY layer DESC, rule_code, check_name
```

**Thấy gì:**

![Tổng hợp kết quả kiểm tra chất lượng](anh-demo/07-sqllab-dq.png)

7 dòng, **mọi dòng có `so_lan_kiem = so_lan_pass`**, tức mọi lần kiểm đều PASS:

| Tầng | Luật | Mức | Kiểm gì |
|---|---|---|---|
| Silver | DQ-06 `duplicate_pk_in_target` | ERROR | Không trùng khoá |
| Silver | DQ-07 `one_current_per_key` | ERROR | Mỗi khoá chỉ một bản "hiện tại" (lịch sử SCD2) |
| Silver | DQ-08 `batch_keys_in_target` | ERROR | Mọi khoá của lô đã vào bảng (đầy đủ) |
| Gold | DQ-06 `duplicate_pk_in_target` | ERROR | Không trùng khoá |
| Gold | DQ-08 `reconcile_rows` | ERROR | Số dòng bảng dim/agg Gold khớp Silver |
| Gold | DQ-08 `reconcile_rows` | BLOCKER | Số dòng `fact_sales` khớp `silver.sales`, tách theo nguồn Oracle/CSV |
| Gold | DQ-08 `reconcile_sum_quantity` | BLOCKER | Tổng số lượng `fact_sales` khớp Silver |

`reconcile_rows` có 2 dòng vì có 2 mức nghiêm trọng. Cột `lan_cuoi` của Silver là 13/12 vì các lượt sau không có dữ liệu mới, Silver bỏ qua nên không kiểm lại.

**Bấm tiếp:** tab `4 Quarantine` → **RUN**.

```sql
SELECT table_rejects, _error_code, _source_system, count(*) AS so_dong
FROM iceberg.quarantine.silver_rejects
GROUP BY 1, 2, 3
ORDER BY so_dong DESC
```

![Bảng quarantine không có dòng lỗi](anh-demo/08-sqllab-quarantine.png)

Kết quả `The query returned no data`, tức 0 dòng lỗi.

**Nói gì:** "Hệ thống kiểm tra chất lượng ở 2 mức. Mức từng dòng: dòng thiếu dữ liệu, sai định dạng hoặc trỏ tới khách hàng không tồn tại bị tách sang bảng cách ly gọi là quarantine, dòng đúng vẫn được ghi. Mức cả bảng: không trùng mã, số dòng và tổng số lượng giữa các tầng phải khớp nhau. Mọi lần kiểm đều được ghi lại, và như màn hình cho thấy, tất cả đều đạt. Dữ liệu hiện tại sạch nên bảng cách ly trống; khi nhóm thử với bộ dữ liệu cố tình gài lỗi, bảng này giữ lại 1.716 dòng lỗi. Nếu kiểm tra cả bảng không đạt, bảng tự lùi về phiên bản trước và báo lỗi, nên dữ liệu sai không đến tay người dùng."

Chi tiết luật: [05-chat-luong-du-lieu.md](05-chat-luong-du-lieu.md).

### B7. Chạy lại không nhân đôi (45 giây)

**Mục đích:** chứng minh pipeline idempotent: chạy lại khi không có dữ liệu mới thì không ghi thêm dòng nào.

**Bấm gì:** tab `5 Chay lai` → **RUN**.

```sql
SELECT target_table, source_system, status, rows_read, rows_written,
       round(duration_sec / 60.0, 1) AS phut
FROM iceberg.audit.etl_run_log
WHERE batch_code = 'manual__demo-chay-lai'
ORDER BY started_at
```

Câu này ghi cứng run id `manual__demo-chay-lai` (lượt chạy lại đã làm ở bước A3). **Không** dùng "lượt mới nhất", vì lượt vừa bấm ở bước B2 đã ghi vài job Bronze vào nhật ký, câu truy vấn sẽ chỉ ra 2–4 dòng thay vì 18.

**Thấy gì:**

![Nhật ký chạy của lượt chạy lại](anh-demo/09-sqllab-etl-run-log-chay-lai.png)

(Ảnh chụp với phiên bản câu SQL cũ, kết quả giống hệt.) **18 job, cả 18 đều `SKIPPED`, `rows_written = 0`**:

| Tầng | Số job | Trạng thái | Dòng đọc | Dòng ghi |
|---|---|---|---|---|
| Bronze (4 bảng × 2 nguồn Oracle, CSV) | 8 | SKIPPED | 0 | 0 |
| Silver (4 bảng) | 4 | SKIPPED | 0 | 0 |
| Gold (5 dim/agg + `fact_sales`) | 6 | SKIPPED | 0 đến 1.009.858 | 0 |

Ở Gold, các bảng dim/agg vẫn đọc lại toàn bộ để so sánh (ví dụ `dim_customers` đọc 1.009.858 dòng) nhưng không có gì thay đổi nên không ghi.

**Bấm tiếp (nếu còn thời gian):** quay lại tab `1 So dong` → **RUN**: vẫn **999.995** ở cả 3 tầng, không bị nhân đôi.

Ảnh tham khảo thêm (không bắt buộc mở lúc demo): trong Airflow, DAG `bronze` có các ô `oracle`, `csv` màu hồng (`skipped`, không có dữ liệu mới), ô `done` vẫn xanh.

![DAG bronze: lượt chạy lại bỏ qua vì không có dữ liệu mới](anh-demo/10-airflow-bronze-skipped.png)

**Nói gì:** "Một câu hỏi quan trọng khi vận hành: nếu pipeline bị chạy lại, có bị nhân đôi dữ liệu không? Đây là nhật ký của một lượt chạy lại khi nguồn không có dữ liệu mới: cả 18 bước đều bỏ qua, số dòng ghi bằng 0. Lý do: mỗi bước ghi nhớ mình đã xử lý đến đâu, lần sau chỉ đọc phần mới hơn mốc đó; khi ghi thì cập nhật theo mã, dòng đã có thì sửa chứ không thêm. Nên chạy lại bao nhiêu lần, số dòng vẫn là 999.995."

### B8. Thông báo và kết luận (30 giây)

**Mục đích:** chứng minh người vận hành biết ngay khi pipeline xong hoặc lỗi.

**Giới thiệu màn hình (1 câu):** "Đây là Mailpit, hộp thư giả lập trong môi trường lab để nhận email hệ thống gửi; khi triển khai thật chỉ cần đổi sang máy chủ email của công ty."

**Bấm gì:** chuyển sang tab **Mailpit** → bấm vào email trên cùng `[Lakehouse][SUCCESS] full_pipeline_DAG`.

**Thấy gì:**

![Email thông báo pipeline thành công trong Mailpit](anh-demo/11-mailpit-email.png)

Email gửi lúc lượt chạy lại xong (11:18), ghi tên DAG, trạng thái `SUCCESS`, Run ID `manual__demo-chay-lai` và mã lô.

**Nói gì:** "Mỗi lượt xong, Airflow gửi email báo thành công; task lỗi thì gửi email `[FAILED]` theo cùng cách. Ngoài ra Superset có 3 cảnh báo chạy lúc 8 giờ sáng hằng ngày: tỉ lệ dòng lỗi, độ tươi dữ liệu và khối lượng nạp bất thường; chỉ gửi email khi vượt ngưỡng. Hiện dữ liệu sạch nên chưa cảnh báo nào kích hoạt."

**Lời kết:** "Tóm lại, hệ thống làm được 5 việc: tự động gom dữ liệu từ Oracle và CSV mỗi ngày; đưa dữ liệu qua 3 tầng từ thô đến sẵn sàng phân tích; cho người dùng hỏi bằng SQL; kiểm tra chất lượng và ghi lại kết quả, chạy lại không nhân đôi; và gửi email khi xong hoặc khi lỗi. Toàn bộ chạy trên Docker, dựng lại được trên máy khác bằng một lệnh. Em xin hết phần demo."

---

## Phần C. Câu hỏi giám khảo có thể hỏi

| Câu hỏi | Trả lời ngắn |
|---|---|
| Lakehouse khác gì cơ sở dữ liệu thường? | Dữ liệu lưu thành file rẻ trong kho (MinIO) như một data lake, nhưng có định dạng bảng (Iceberg) để truy vấn SQL, cập nhật và quay lại phiên bản cũ như một data warehouse. |
| Sao cần 3 tầng mà không đưa thẳng vào bảng cuối? | Bronze giữ bản gốc để xử lý lại khi cần; Silver làm sạch và kiểm tra một lần cho mọi người dùng; Gold tổ chức theo câu hỏi kinh doanh. Lỗi ở tầng nào sửa ở tầng đó, không phải lấy lại từ nguồn. |
| Sao Spark chỉ chạy một job một lúc? | Worker có 2 core và 2 GB. Pool `spark` chỉ có 1 slot nên các job xếp hàng, không tranh RAM rồi bị kill. |
| Spark gọi catalog là `lakehouse`, Trino gọi là `iceberg`? | Cùng một Iceberg REST catalog và cùng bucket; tên chỉ khác nhau trong cấu hình của mỗi engine. |
| Sao Trino phải dùng HTTPS và mật khẩu? | Trino chỉ cho bật đăng nhập bằng mật khẩu khi chạy HTTPS. Tài khoản `superset_service` của Superset chỉ được đọc `iceberg` và không thấy `oracle` (`infrastructure/trino/etc/rules.json`). |
| Dữ liệu sai đã lên Gold thì làm sao? | Lùi các bảng về snapshot trước lô sai (Iceberg time travel), xem lịch sử bằng `iceberg.silver."sales$history"`. Quy trình: [07-xu-ly-su-co.md](07-xu-ly-su-co.md). |
| Mất Postgres thì mất gì? | Mất catalog Iceberg thì mất mọi bảng. Service `pg-backup` dump 3 database mỗi ngày, giữ 14 ngày: [08-sao-luu-khoi-phuc.md](08-sao-luu-khoi-phuc.md). |
| Sao không dùng Grafana, Ranger, OpenMetadata? | Đề bài cấm các nhóm dùng trùng công cụ mở rộng. Nhóm 5 dùng Superset. |
| Sao Airflow dùng LocalExecutor? | Hệ thống chạy trên một máy, không cần Celery. |
| Mailpit có email cảnh báo Superset không? | Chưa, vì 3 cảnh báo đang ở trạng thái `Not triggered` (dữ liệu sạch). Cảnh báo chỉ gửi khi vượt ngưỡng. |

---

## Phần D. Khi demo gặp trục trặc

| Hiện tượng | Xử lý nhanh |
|---|---|
| SQL Lab báo lỗi kết nối Trino | `docker compose ps trino`; đợi đến khi `healthy`. Kết nối bị mất thì chạy `python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env` |
| Câu SQL số 5 ra ít hơn 18 dòng hoặc không ra dòng nào | Kiểm tra run id trong câu có đúng tên lượt chạy lại ở bước A3 không |
| Lượt chạy kẹt ở `queued` | Kiểm tra `bronze`, `silver`, `gold` có bị tắt (pause) không (bước A2) |
| Máy chậm, trang không tải | Chuyển sang trình bày bằng ảnh trong `docs/anh-demo/` |
| Task đỏ | Mở log task trong Airflow, đối chiếu [07-xu-ly-su-co.md](07-xu-ly-su-co.md) |

Sau buổi demo: `docker compose stop` để giữ dữ liệu. **Không** dùng `docker compose down -v` vì lệnh này xoá hết volume.

---

## Phần E. Giải thích thuật ngữ

Đọc trước buổi demo. Khi giám khảo hỏi một từ, trả lời bằng cột "Nói đơn giản".

| Thuật ngữ | Nói đơn giản |
|---|---|
| Pipeline | Chuỗi các bước xử lý dữ liệu nối nhau, chạy tự động |
| DAG | Một quy trình trong Airflow: danh sách các bước và thứ tự chạy |
| Trigger | Bấm cho một DAG chạy ngay, không chờ lịch |
| Bronze / Silver / Gold | 3 tầng dữ liệu: bản gốc / đã làm sạch và kiểm tra / tổng hợp sẵn để phân tích |
| Iceberg | Định dạng bảng trên file, ghi lại mọi phiên bản của bảng |
| Snapshot | Một phiên bản của bảng sau mỗi lần ghi; quay về được như Undo |
| Parquet | Định dạng file nén theo cột, đọc nhanh khi phân tích |
| Star schema (mô hình hình sao) | Một bảng sự kiện ở giữa (đơn bán hàng), nối với các bảng mô tả xung quanh (ngày, khách hàng, sản phẩm, cửa hàng) |
| Fact / Dimension | Bảng sự kiện (con số: số lượng, doanh thu) / bảng mô tả (ai, cái gì, ở đâu, khi nào) |
| DQ (Data Quality) | Kiểm tra chất lượng dữ liệu |
| Quarantine | Bảng cách ly, giữ lại các dòng lỗi để xem xét, không cho vào bảng chính |
| Watermark | Mốc ghi nhớ đã xử lý dữ liệu đến đâu, lần sau chỉ đọc phần mới |
| MERGE | Ghi theo mã: dòng đã có thì cập nhật, dòng mới thì thêm, nên không trùng |
| Idempotent | Chạy lại bao nhiêu lần kết quả vẫn như chạy một lần |
| SCD2 | Cách lưu lịch sử thay đổi: khách đổi địa chỉ thì giữ cả bản cũ và bản mới, đánh dấu bản nào đang hiện hành |
| Catalog | Danh bạ cho biết mỗi bảng tên gì và file nằm ở đâu |

---

## Phụ lục. 5 câu SQL để dán sẵn (bước A5)

**Tab `1 So dong`:**

```sql
SELECT 'bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'gold', count(*) FROM iceberg.gold.fact_sales
```

**Tab `2 Doanh thu`:**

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

**Tab `3 DQ`:**

```sql
SELECT layer, rule_code, check_name, severity,
       count(*) AS so_lan_kiem,
       sum(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS so_lan_pass,
       max(checked_at) AS lan_cuoi
FROM iceberg.audit.dq_check_results
GROUP BY layer, rule_code, check_name, severity
ORDER BY layer DESC, rule_code, check_name
```

**Tab `4 Quarantine`:**

```sql
SELECT table_rejects, _error_code, _source_system, count(*) AS so_dong
FROM iceberg.quarantine.silver_rejects
GROUP BY 1, 2, 3
ORDER BY so_dong DESC
```

**Tab `5 Chay lai`:**

```sql
SELECT target_table, source_system, status, rows_read, rows_written,
       round(duration_sec / 60.0, 1) AS phut
FROM iceberg.audit.etl_run_log
WHERE batch_code = 'manual__demo-chay-lai'
ORDER BY started_at
```
