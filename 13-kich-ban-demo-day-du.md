# 13. Kịch bản demo đầy đủ (~50 phút): chứng minh báo cáo là thật

Nhóm đã trình bày báo cáo. Buổi demo này **không giới thiệu lại dự án** mà đem từng điều báo cáo đã nói ra chứng minh trên hệ thống đang chạy, trước giám khảo chưa từng thấy hệ thống. Kịch bản 5 phút ([12-kich-ban-demo.md](12-kich-ban-demo.md)) giữ làm bản rút gọn dự phòng.

Mọi ảnh, con số và thông báo lỗi trong tài liệu lấy từ **lần chạy thật ngày 14/12/2026**.

## Nguyên tắc để thuyết phục giám khảo khó tính

1. **Mỗi mục là một lời khẳng định trong báo cáo**, đi kèm bằng chứng chạy trực tiếp và kết quả mong đợi. Nói trước sẽ thấy gì, rồi mới bấm.
2. **Đối soát từ tận nguồn**: không chỉ so các tầng với nhau, mà so với chính Oracle và file CSV.
3. **Cố tình phá cho giám khảo xem**: thử ghi trái phép, sai mật khẩu, gọi HTTP, cho một task lỗi. Hệ thống từ chối mới là bằng chứng.
4. **Bằng chứng đang chạy**: lượt pipeline bấm ngay trong buổi họp, Spark UI đang xử lý, unit test chạy tại chỗ.
5. **Tự nêu giới hạn**: giám khảo tin nhóm hơn khi nhóm nói trước điểm chưa làm, kèm đề xuất.

## Lịch trình

| Thời gian | Phần | Màn hình chính |
|---|---|---|
| 0:00 – 0:02 | 1. Bản đồ chứng minh | Tài liệu này |
| 0:02 – 0:05 | 2. Hạ tầng chạy thật | Terminal |
| 0:05 – 0:07 | 3. Bấm chạy pipeline | Airflow, Spark UI |
| 0:07 – 0:10 | 4a. Vùng dữ liệu và Iceberg | MinIO, SQL Lab |
| 0:10 – 0:14 | 4b. Đối soát từ nguồn | Terminal, SQL Lab |
| 0:14 – 0:16 | 4c. Truy vết từng dòng | SQL Lab |
| 0:16 – 0:18 | 4d. Câu hỏi nghiệp vụ | SQL Lab |
| 0:18 – 0:21 | 4e. Chất lượng dữ liệu | SQL Lab |
| 0:21 – 0:30 | 4f. Phân quyền và bảo mật | SQL Lab, Terminal, MinIO |
| 0:30 – 0:32 | 4g. Báo lỗi tự động | Airflow, Mailpit, Superset |
| 0:32 – 0:36 | 4h. Unit test | Terminal |
| 0:36 – 0:41 | 5. Lượt chạy đã xong | Airflow, SQL Lab, Mailpit |
| 0:41 – 0:44 | 6. Sao lưu và vận hành | Terminal |
| 0:44 – 0:46 | 7. Giới hạn và kết luận | Tài liệu này |
| + 10–15 phút | Hỏi đáp | |

Phần 4 diễn ra **trong lúc pipeline đang chạy** (khoảng 20 phút). Giữa các mục, liếc sang tab Airflow chỉ bước đang chạy. Nếu thiếu thời gian, bỏ theo thứ tự: 4h → 4c → 6.

---

## 0. Chuẩn bị (40 phút trước buổi họp)

### 0.1. Làm theo docs/12

Làm các bước A1–A3 của [12-kich-ban-demo.md](12-kich-ban-demo.md):

- A1: 15 service `healthy`.
- A2: 4 DAG chính đang bật, `alert_smoke_test` đang tắt.
- A3: không có lượt nào đang chạy.

### 0.2. Mở 6 tab trình duyệt và đăng nhập

| Tab | Địa chỉ | Tài khoản (tên biến trong `.env`) | Đặt sẵn ở |
|---|---|---|---|
| Airflow | http://localhost:8083 | `AIRFLOW_ADMIN_USER` | Trang DAGs |
| Spark UI | http://localhost:8080 | Không cần | Trang chủ |
| MinIO | http://localhost:9001 | `MINIO_ROOT_USER` | Object Browser → `lakehouse` |
| Superset SQL Lab | http://localhost:8088/sqllab/ | `SUPERSET_ADMIN_USER` | Tab truy vấn số 1 |
| Superset Alerts | http://localhost:8088/alert/list/ | (chung phiên trên) | Danh sách cảnh báo |
| Mailpit | http://localhost:8025 | Không cần | Inbox |

### 0.3. Dán sẵn 11 câu SQL vào SQL Lab

Mỗi câu ở **Phụ lục A** dán vào một tab riêng. Với mỗi tab:

1. Bấm **⊕** để mở tab mới.
2. Chọn database `Trino - Iceberg`.
3. Dán câu SQL.
4. Nháy đúp vào tên tab để đặt tên theo mã câu (`S1`, `S2`…).

Chạy thử trước các câu S1–S9. **Không** chạy thử S10, S11: đó là câu dùng sau khi lượt chạy mới đã xong.

Đóng các tab SQL Lab cũ không dùng tới cho gọn.

### 0.4. Mở 2 cửa sổ PowerShell tại thư mục gốc repo

- **Cửa sổ 1 (lệnh demo):** dán lần lượt các lệnh ở Phụ lục B.
- **Cửa sổ 2 (unit test):** để sẵn lệnh `pytest -q -p no:cacheprovider`, chưa bấm Enter.

Lệnh Trino CLI sẽ **hỏi mật khẩu**. Gõ mật khẩu khi được hỏi (không hiện lên màn hình), không dán mật khẩu vào dòng lệnh. Mật khẩu của `hocvien` là `TRINO_HOCVIEN_PASSWORD`, của `superset_service` là `TRINO_SUPERSET_PASSWORD` trong `.env`.

### 0.5. Checklist cuối

- [ ] 15 service `healthy`, không có lượt nào đang chạy
- [ ] 6 tab trình duyệt đã đăng nhập
- [ ] 11 tab SQL đã dán, S1–S9 chạy thử được
- [ ] 2 cửa sổ PowerShell đã mở ở thư mục repo
- [ ] Đã thuộc mật khẩu `hocvien` và `superset_service`
- [ ] `docs/anh-demo/` mở sẵn để dự phòng

---

## 1. Bản đồ chứng minh (2 phút)

**Nói:** "Phần báo cáo nhóm em đã trình bày. Bây giờ em sẽ chứng minh từng điều trên hệ thống đang chạy. Với mỗi điều, em nói trước kết quả sẽ thấy, rồi mới chạy."

| Báo cáo nói | Chứng minh ở |
|---|---|
| Toàn bộ chạy trên Docker, có giới hạn tài nguyên, không mở ra mạng ngoài | Phần 2 |
| Airflow điều phối Spark theo thứ tự Bronze → Silver → Gold | Phần 3, 5 |
| 3 tầng dữ liệu, bảng Iceberg có lịch sử phiên bản | 4a |
| Không mất dòng từ nguồn tới Gold | 4b |
| Truy vết được mỗi dòng về lô nạp và file nguồn | 4c |
| Gold trả lời câu hỏi nghiệp vụ | 4d |
| Kiểm tra chất lượng, cách ly dòng lỗi, ghi nhật ký | 4e |
| Phân quyền theo tài khoản, xác thực, mã hoá đường truyền, bảo vệ bí mật | 4f |
| Báo lỗi tự động qua email | 4g, 5 |
| Có test tự động | 4h |
| Chạy lại không nhân đôi (idempotent) | 5 |
| Có sao lưu và quy trình khôi phục | 6 |

---

## 2. Hạ tầng chạy thật (3 phút)

**Báo cáo nói:** hệ thống chạy đủ trên Docker Compose, mỗi container có giới hạn RAM để vừa máy 12 GB, cổng chỉ mở trên máy local.

**Chạy (cửa sổ 1):**

```powershell
docker compose ps -a
docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"
```

**Thấy (lần thử):**

- 15 service `healthy` (bảng như docs/12 bước A1). Cột **PORTS** đều bắt đầu bằng `127.0.0.1:`.
- `docker stats` cho thấy mỗi container có giới hạn riêng:

```
NAME                MEM USAGE / LIMIT   MEM %
airflow-scheduler   754MiB / 3GiB       24.54%
airflow-webserver   705.3MiB / 1.5GiB   45.92%
spark-worker        571.6MiB / 3.5GiB   15.95%
trino               1.437GiB / 1.5GiB   95.78%
oracle-db           1.585GiB / 2.5GiB   63.38%
minio               672.4MiB / 1GiB     65.66%
...
```

**Nói:** "15 dịch vụ đều có kiểm tra sức khoẻ tự động và đang healthy. Mỗi container bị giới hạn RAM, nên một dịch vụ dùng quá tay không kéo sập cả máy. Mọi cổng chỉ mở trên 127.0.0.1, máy khác trong mạng không vào được."

Nếu bị hỏi Trino dùng 95%: Trino là ứng dụng Java, chiếm sẵn bộ nhớ heap đã cấp ngay từ đầu. Đây là hành vi bình thường, không phải rò rỉ bộ nhớ.

---

## 3. Bấm chạy pipeline (2 phút)

**Báo cáo nói:** Airflow điều phối, DAG tổng gọi Bronze → Silver → Gold; Spark xử lý trên cụm riêng.

**Bấm:**

1. Tab **Airflow** → trang DAGs. Chỉ vào 4 DAG đang bật.

   ![Danh sách DAG](anh-demo/01-airflow-dags.png)

2. Dòng `full_pipeline_DAG` → nút **▶** (nếu hiện trang Trigger thì bấm tiếp **Trigger**).
3. Bấm tên `full_pipeline_DAG`. Cột ngoài cùng bên phải (xanh nhạt) là lượt vừa bấm.

   ![Grid: lượt mới đang chạy](anh-demo/02-airflow-grid-dang-chay.png)

4. Khoảng 1 phút sau, sang tab **Spark UI**: mục **Running Applications** có 1 ứng dụng đang chạy (ví dụ `oracle_bronze_ingestor`). Bảng **Completed Applications** là các job đã chạy trước đó, tên theo tầng: `csv_bronze_ingestor`, `silver_transformation`, `gold_serving`.

   ![Spark UI: 1 worker, 2 core, 2 GB, lịch sử job theo tầng](anh-demo/22-spark-ui.png)

**Nói:** "Lượt này chạy khoảng 20 phút vì Spark chỉ có 1 worker 2 core 2 GB, các job xếp hàng từng cái một. Trong lúc chờ, em chứng minh các phần còn lại; cuối buổi quay lại xem kết quả của chính lượt này."

---

## 4. Trong lúc pipeline chạy

### 4a. Vùng dữ liệu và Iceberg (3 phút)

**Báo cáo nói:** dữ liệu chia 3 tầng cộng vùng cách ly và nhật ký; bảng dạng Iceberg, có lịch sử phiên bản; bucket bật versioning.

**Bấm:**

1. Tab **MinIO** → Object Browser → `lakehouse`: 5 thư mục `audit`, `bronze`, `gold`, `quarantine`, `silver`.

   ![Bucket lakehouse](anh-demo/03-minio-bucket.png)

2. Mở `gold` → `fact_sales` → `metadata`: file `.metadata.json`, manifest `.avro`, snapshot `snap-*.avro`.

   ![Metadata Iceberg](anh-demo/04-minio-iceberg-metadata.png)

3. Menu trái **Buckets** → `lakehouse`: **Access Policy: Private**, **Versioning: Versioned**.

   ![Bucket private, versioning](anh-demo/19-minio-versioning.png)

4. Tab SQL Lab **S1** (lịch sử phiên bản của `gold.dim_customers`) → **RUN**.

   ![Snapshot của dim_customers](anh-demo/15-sqllab-snapshots.png)

   Có 2 snapshot: lần `append` đầu tiên ngày 13/12 và lần `overwrite` ngày 14/12, mỗi lần 1.009.858 dòng.

**Nói:** "Mỗi lần ghi, Iceberg tạo một phiên bản mới của bảng, xem được bằng SQL như thế này. Khi một lần ghi sai, bảng được lùi về phiên bản trước. Bucket còn bật versioning: file bị xoá hoặc ghi đè nhầm vẫn giữ bản cũ thêm 7 ngày. Bucket ở chế độ Private, không có đường dẫn công khai."

### 4b. Đối soát từ nguồn (4 phút)

**Báo cáo nói:** không mất dòng nào từ nguồn tới Gold.

**Chạy (cửa sổ 1)**: đếm tận nguồn.

```powershell
# Nguồn 1: Oracle, đếm qua Trino bằng tài khoản hocvien (lệnh hỏi mật khẩu)
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SELECT count(*) FROM oracle.lakehouse.sales"

# Nguồn 2: file CSV, đếm dòng dữ liệu (trừ dòng tiêu đề)
Get-ChildItem data/sales/*.csv | ForEach-Object { "{0}: {1} dong" -f $_.Name, ((Get-Content $_.FullName | Measure-Object -Line).Lines - 1) }
```

**Thấy (lần thử):**

```
"522092"
2026-11-23.csv: 25564 dong
2026-12-07.csv: 452339 dong
```

**Bấm:** tab SQL Lab **S2** → **RUN**.

![Đối soát theo nguồn qua 3 tầng](anh-demo/16-sqllab-doi-soat-nguon.png)

| Nguồn | Tại nguồn | Bronze | Silver | Gold |
|---|---|---|---|---|
| Oracle | 522.092 | 522.092 | 522.092 | 522.092 |
| CSV | 25.564 + 452.339 = 477.903 | 477.903 | 477.903 | 477.903 |
| **Tổng** | **999.995** | 999.995 | 999.995 | 999.995 |

**Nói:** "Em đếm thẳng từ Oracle và từ file CSV, rồi so với cả 3 tầng, tách theo từng nguồn. Mọi con số khớp tuyệt đối: không mất, không thừa dòng nào. Hệ thống cũng tự làm phép đối soát này sau mỗi lần nạp Gold, ở phần chất lượng em sẽ cho xem."

### 4c. Truy vết từng dòng (2 phút)

**Báo cáo nói:** mỗi dòng mang theo nguồn gốc (lineage): hệ thống nguồn, file nguồn, mã lô, thời điểm nạp.

**Bấm:** tab **S3** → **RUN**.

![Truy vết dòng Gold về file nguồn và lô nạp](anh-demo/17-sqllab-truy-vet-dong.png)

Mỗi dòng Gold dẫn về: nguồn `csv`, file `2026-12-07.csv`, lô `manual__2026-12-12T00:00:00+00:00`, nạp lúc `2026-12-13 03:12:56 UTC`.

**Nói:** "Lấy bất kỳ dòng doanh thu nào ở Gold, em biết nó đến từ file nào, lô chạy nào, nạp lúc nào. Khi số liệu bị nghi sai, nhóm lần ngược được tới đúng file và đúng lượt chạy."

### 4d. Câu hỏi nghiệp vụ (2 phút)

**Báo cáo nói:** Gold theo mô hình hình sao, trả lời câu hỏi kinh doanh bằng SQL ngắn.

**Bấm:** tab **S4** → **RUN**.

![Doanh thu và lợi nhuận theo tháng](anh-demo/06-sqllab-doanh-thu-thang.png)

| Tháng | Số đơn | Doanh thu (USD) | Lợi nhuận (USD) |
|---|---|---|---|
| 2026-12 | 7.348 | 30.553.896 | 12.634.155 |
| 2026-11 | 285.242 | 1.568.036.116 | 646.144.314 |
| 2026-10 | 75.094 | 315.525.056 | 130.233.780 |

**Nói:** "Bảng sự kiện bán hàng nối với bảng ngày, ra doanh thu và lợi nhuận theo tháng trong vài giây trên 1 triệu dòng. Người phân tích không cần biết dữ liệu gốc nằm ở Oracle hay CSV."

### 4e. Chất lượng dữ liệu (3 phút)

**Báo cáo nói:** kiểm tra từng dòng (dòng sai đưa vào quarantine) và kiểm tra cả bảng (trùng khoá, đầy đủ, đối soát); kết quả ghi nhật ký; không đạt thì lùi bảng.

**Bấm:** tab **S5** → **RUN**.

![Tổng hợp kết quả kiểm tra chất lượng](anh-demo/07-sqllab-dq.png)

7 dòng, mọi dòng `so_lan_kiem = so_lan_pass`:

| Tầng | Luật | Mức | Kiểm gì |
|---|---|---|---|
| Silver | DQ-06 `duplicate_pk_in_target` | ERROR | Không trùng khoá |
| Silver | DQ-07 `one_current_per_key` | ERROR | Mỗi khoá chỉ một bản hiện hành (SCD2) |
| Silver | DQ-08 `batch_keys_in_target` | ERROR | Mọi khoá của lô đã vào bảng |
| Gold | DQ-06 `duplicate_pk_in_target` | ERROR | Không trùng khoá |
| Gold | DQ-08 `reconcile_rows` | ERROR | Số dòng dim/agg khớp Silver |
| Gold | DQ-08 `reconcile_rows` | BLOCKER | Số dòng `fact_sales` khớp Silver, theo từng nguồn |
| Gold | DQ-08 `reconcile_sum_quantity` | BLOCKER | Tổng số lượng khớp Silver |

**Bấm:** tab **S6** (quarantine) → **RUN** → `The query returned no data`.

![Quarantine trống](anh-demo/08-sqllab-quarantine.png)

**Nói:** "Mỗi lần chạy, hệ thống tự kiểm và ghi kết quả vào bảng nhật ký; đây là đối soát tự động mà em vừa làm tay ở phần trước. Dòng sai từng dòng thì bị cách ly vào quarantine, dòng đúng vẫn đi tiếp. Dữ liệu hiện tại sạch nên quarantine trống; với bộ thử cố tình gài lỗi, quarantine nhận 1.716 dòng và pipeline vẫn thành công. Kiểm tra mức bảng không đạt thì Spark lùi bảng về snapshot trước và task báo đỏ, nên dữ liệu sai không tới tay người dùng."

### 4f. Phân quyền và bảo mật (9 phút)

**Báo cáo nói:** bảo vệ nhiều lớp: người dùng Superset chỉ đọc; quyền theo tài khoản ở Trino; bắt buộc mật khẩu và HTTPS; ứng dụng dùng tài khoản tối thiểu quyền; bí mật không nằm trong mã nguồn.

Mở đầu bằng sơ đồ 3 lớp:

```
Người dùng ──► Superset ──(superset_service, HTTPS + mật khẩu)──► Trino ──► Iceberg / MinIO
               Lớp 1: chỉ cho SELECT      Lớp 2: rules.json theo tài khoản      Lớp 3: user MinIO tối thiểu quyền
```

**Lớp 1, Superset chỉ cho đọc.** Tab **S7** → **RUN** (`DELETE ... WHERE 1 = 0`, câu này không xoá gì dù có chạy được):

![Superset chặn câu DELETE](anh-demo/12-sqllab-chan-delete.png)

`Only SELECT statements are allowed against this database.`

**Lớp 2, Trino phân quyền theo tài khoản.** Superset kết nối Trino bằng `superset_service`.

- Tab **S8** (`SHOW CATALOGS`) → chỉ thấy `iceberg`, `system`, **không thấy** `oracle`.

  ![superset_service không thấy catalog oracle](anh-demo/13-sqllab-show-catalogs.png)

- Tab **S9** (đọc thẳng Oracle) → `Access Denied: Cannot access catalog oracle`.

  ![Truy cập Oracle bị từ chối](anh-demo/14-sqllab-oracle-access-denied.png)

**Lớp 2 (tiếp), thử phá ở terminal (cửa sổ 1).** Kết quả lần thử ghi bên dưới mỗi lệnh.

```powershell
# a) Kể cả khi vượt qua Superset, superset_service cũng không tạo được gì (gõ mật khẩu superset_service)
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user superset_service --password --execute "CREATE SCHEMA iceberg.thu_ghi_trai_phep"
#  -> Access Denied: Cannot create schema iceberg.thu_ghi_trai_phep

# b) hocvien thấy được Oracle nhưng chỉ được đọc (gõ mật khẩu hocvien)
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "DELETE FROM oracle.lakehouse.sales WHERE 1 = 0"
#  -> Access Denied: Cannot delete from table oracle.lakehouse.sales

# c) Sai mật khẩu (gõ bừa khi được hỏi)
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SELECT 1"
#  -> Authentication failed: Access Denied: Invalid credentials

# d) Gọi Trino bằng HTTP thường thay vì HTTPS
Invoke-WebRequest http://localhost:8082/v1/info -UseBasicParsing
#  -> The server committed a protocol violation (cổng chỉ nói TLS, HTTP bị từ chối)
```

Quy tắc nằm trong một file ngắn, mở cho giám khảo xem: `infrastructure/trino/etc/rules.json`.

```json
{ "user": "superset_service|airflow_service", "catalog": "iceberg", "allow": "read-only" },
{ "user": "superset_service|airflow_service", "catalog": "oracle",  "allow": "none" },
{ "catalog": "oracle",  "allow": "read-only" },
{ "catalog": "iceberg", "allow": "all" },
{ "catalog": "system",  "allow": "read-only" }
```

| Tài khoản | `iceberg` | `oracle` | `system` |
|---|---|---|---|
| `superset_service`, `airflow_service` | chỉ đọc | không thấy | chỉ đọc |
| người dùng khác (`hocvien`) | toàn quyền | chỉ đọc | chỉ đọc |

**Lớp 3, MinIO tối thiểu quyền.** Tab MinIO → **Identity → Users → `lakehouse-app` → Policies**: chỉ có `lakehouse-rw`.

![User ứng dụng lakehouse-app chỉ có policy lakehouse-rw](anh-demo/18-minio-users.png)

Policy `lakehouse-rw` (`infrastructure/minio/init-minio.sh`) chỉ cho liệt kê, đọc, ghi, xoá object trong bucket `lakehouse`. Không có quyền tạo hay xoá bucket, không có quyền quản trị. Spark và Trino dùng tài khoản này, **không dùng tài khoản root**.

**Bí mật không nằm trong mã nguồn (cửa sổ 1):**

```powershell
git check-ignore -v .env infrastructure/trino/.auth/files/password.db
```

```
.gitignore:2:.env	.env
.gitignore:3:infrastructure/trino/.auth/	infrastructure/trino/.auth/files/password.db
```

Mở `docker-compose.yml` cho giám khảo xem 2 điểm:

- Mật khẩu chỉ đọc từ `.env`, bắt buộc phải có. Thiếu thì Compose dừng ngay, không chạy với mật khẩu rỗng:

  ```yaml
  AIRFLOW__CORE__FERNET_KEY: ${AIRFLOW__CORE__FERNET_KEY:?Thieu AIRFLOW__CORE__FERNET_KEY trong .env ...}
  AWS_SECRET_ACCESS_KEY: ${MINIO_APP_SECRET_KEY:?Thieu MINIO_APP_SECRET_KEY trong .env}
  ```

- Kết nối Airflow → Trino khai báo bằng biến môi trường, **không lưu trong database Airflow**. Vì vậy trang Admin → Connections trống, không ai đọc được mật khẩu từ giao diện:

  ```yaml
  AIRFLOW_CONN_TRINO_DEFAULT: '{"conn_type": "trino", "host": "trino", "port": 8443, "login": "airflow_service", "password": "${TRINO_AIRFLOW_PASSWORD:-}"}'
  ```

Mật khẩu Trino lưu dạng băm bcrypt trong `password.db`, không lưu bản rõ.

**Nói (tổng kết 4f):** "Bảo vệ 3 lớp. Superset chỉ cho chạy SELECT. Kể cả khi vượt qua Superset, tài khoản của Superset ở Trino cũng chỉ đọc được và không nhìn thấy Oracle. Kết nối bắt buộc HTTPS và mật khẩu băm bcrypt. Tầng lưu trữ thì ứng dụng dùng tài khoản MinIO tối thiểu quyền, không dùng root. Mọi mật khẩu nằm ngoài Git, thiếu là hệ thống không khởi động."

### 4g. Báo lỗi tự động (2 phút)

**Báo cáo nói:** task lỗi thì người vận hành nhận email ngay; Superset có cảnh báo chất lượng hằng ngày.

**Bấm:**

1. Tab **Airflow** → DAG `alert_smoke_test` (DAG thử, đang tắt). Bật công tắc.
2. Bấm **▶**. Trên trang Trigger, ô `mode` chọn `failed` → **Trigger**.
3. Khoảng 30 giây sau, ô `probe` chuyển đỏ. Sang tab **Mailpit**: có email báo lỗi của task và email báo DAG dừng.

   ![Email báo lỗi trong Mailpit](anh-demo/20-mailpit-email-loi.png)

   Lần thử: 2 email đến trong vòng 6 giây sau khi bấm, `[Lakehouse][LỖI KỸ THUẬT] alert_smoke_test › probe` và `[Lakehouse][DỪNG] alert_smoke_test dừng ở tầng probe`. Mở email lỗi kỹ thuật, chỉ cho giám khảo các mục:
   - **Lượt chạy:** DAG, trạng thái `FAILED`, Run ID, giờ bắt đầu theo giờ Việt Nam.
   - **Task lỗi:** tên task, loại lỗi, lần thử thứ mấy, thông báo lỗi, đường link mở thẳng tới log của task.
   - **Trạng thái dữ liệu:** "Task không ghi lakehouse", tức lỗi không làm hỏng dữ liệu.
   - **Phụ trách xử lý:** mức độ `HIGH`, nhóm sở hữu, người phối hợp, người điều phối.

4. **Quay lại Airflow, tắt công tắc `alert_smoke_test`.**
5. Tab **Superset Alerts**: 3 cảnh báo chạy 08:00 giờ Việt Nam hằng ngày (dòng lỗi Silver, độ tươi dữ liệu, khối lượng nạp Bronze).

   ![3 cảnh báo Superset](anh-demo/23-superset-alerts.png)

**Nói:** "Em cố tình cho một task lỗi: vài giây sau email đến, ghi rõ lỗi gì, ở task nào, dữ liệu có bị ảnh hưởng không, ai phải xử lý, và có link mở thẳng log. Mỗi sáng Superset còn tự kiểm 3 chỉ số và chỉ gửi email khi vượt ngưỡng; dữ liệu hiện sạch nên chưa cảnh báo nào kích hoạt."

### 4h. Unit test (4 phút)

**Báo cáo nói:** logic biến đổi được kiểm bằng test tự động, chạy độc lập không cần Docker.

**Chạy (cửa sổ 2):** bấm Enter ở lệnh đã để sẵn.

```powershell
pytest -q -p no:cacheprovider
```

**Thấy (lần thử, máy nhóm):**

```
............................                                             [100%]
28 passed in 213.08s (0:03:33)
```

28 test chia theo phần:

| Phần | Số test | Kiểm gì |
|---|---|---|
| Watermark (`tests/common`) | 4 | Lần nạp đầu đọc hết, các lần sau chỉ đọc phần mới, có lùi mốc an toàn |
| Bronze Oracle | 1 | Bỏ qua dòng không đổi, bắt được dòng cùng thời điểm và dòng đến trễ |
| Silver SCD2 | 11 | Đóng phiên bản cũ, dữ liệu đến trễ, xoá mềm rồi khôi phục, **chạy lại không ghi gì** |
| Silver biến đổi và DQ | 5 | Khử trùng, chuẩn hoá, luật nghiệp vụ, tách dòng lỗi cho 4 bảng |
| Luồng Bronze → Silver | 3 | Nạp lần đầu, kiểm DQ, chạy lại rồi nạp tăng dần |
| Gold phân khúc khách hàng | 4 | Các trường hợp biên khi xếp hạng khách VIP |

**Nói:** "28 test bao phủ những chỗ dễ sai nhất: mốc nạp tăng dần, lịch sử SCD2 với dữ liệu đến trễ, chạy lại không ghi thêm, luật làm sạch và phân khúc khách hàng ở Gold. Test chạy trên Spark cục bộ với catalog Iceberg trong bộ nhớ, không đụng dữ liệu thật."

Lưu ý: test dùng thêm khoảng 1–2 GB RAM trong lúc pipeline cũng đang chạy. Nếu máy chậm rõ rệt, bỏ mục này và chỉ nêu kết quả của lần chạy thử.

---

## 5. Lượt chạy đã xong (5 phút)

**Báo cáo nói:** pipeline chạy đúng thứ tự, chạy lại không nhân đôi, xong thì gửi email.

**Bấm:**

1. Tab **Airflow** → `full_pipeline_DAG`: cột lượt mới **xanh đậm** cả 4 ô `run_bronze` → `run_silver` → `run_gold` → `pipeline_completed`.
2. Mở DAG `bronze`: các ô `oracle`, `csv` màu hồng (`skipped`, không có dữ liệu mới), ô `done` xanh.

   ![DAG bronze: bỏ qua vì không có dữ liệu mới](anh-demo/10-airflow-bronze-skipped.png)

3. Tab SQL Lab **S10** (nhật ký của lượt mới nhất) → **RUN**.

   ![Nhật ký lượt chạy lại](anh-demo/09-sqllab-etl-run-log-chay-lai.png)

   18 job, cả 18 đều `SKIPPED`, `rows_written = 0`.

4. Tab **S11** (số dòng 3 tầng) → **RUN**: vẫn 999.995 ở cả 3 tầng.
5. Tab **Mailpit**: email mới nhất `[Lakehouse][SUCCESS] full_pipeline_DAG`, Run ID đúng lượt vừa bấm.

   ![Email thành công](anh-demo/11-mailpit-email.png)

**Nói:** "Đây là lượt em bấm lúc đầu buổi, vừa chạy xong. Nguồn không có dữ liệu mới nên cả 18 bước đều bỏ qua và không ghi dòng nào, số dòng vẫn 999.995. Mỗi bước nhớ mốc đã xử lý (watermark), chỉ đọc phần mới hơn mốc, và ghi bằng MERGE theo khoá, nên chạy lại bao nhiêu lần cũng không nhân đôi."

Nếu lượt chưa xong khi tới phần này: chuyển sang phần 6 trước, quay lại sau.

---

## 6. Sao lưu và vận hành (3 phút)

**Báo cáo nói:** dịch vụ `pg-backup` sao lưu 3 database (catalog Iceberg, Airflow, Superset) mỗi ngày, giữ 14 ngày; có runbook khôi phục.

**Chạy (cửa sổ 1):**

```powershell
Get-ChildItem backups/postgres -Directory | Select-Object -Last 5 Name
docker compose exec pg-backup sh -c 'd=$(ls -d /backups/2* | tail -1); ls $d; pg_restore --list $d/iceberg_catalog_lakehouse.dump | grep -e dbname -e TABLE.DATA'
```

**Thấy (lần thử):**

```
20261211T005629Z
20261212T014902Z
20261213T004041Z
20261213T030208Z
20261214T033040Z

airflow.dump
globals.sql
iceberg_catalog_lakehouse.dump
superset.dump
;     dbname: iceberg_catalog_lakehouse
3452; 0 16397 TABLE DATA public iceberg_namespace_properties iceberg
3451; 0 16390 TABLE DATA public iceberg_tables iceberg
```

**Nói:** "Mỗi ngày có một bản sao lưu. Em mở thử bản mới nhất: file đọc được, có đủ bảng danh mục Iceberg. Đây là thứ quan trọng nhất, vì mất danh mục là mất toàn bộ bảng. Quy trình khôi phục từng bước nằm trong tài liệu 08, xử lý sự cố trong tài liệu 07."

---

## 7. Giới hạn và kết luận (2 phút)

**Nói thẳng các điểm chưa làm** (nguồn: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md) mục 6), kèm hướng xử lý:

| Hiện trạng | Hướng xử lý đề xuất |
|---|---|
| Spark và Trino đọc Oracle bằng tài khoản chủ schema | Tạo user Oracle chỉ có `SELECT` trên 4 bảng nguồn |
| Spark và Trino dùng chung 1 tài khoản MinIO đọc/ghi | Thêm tài khoản MinIO chỉ đọc cho Trino |
| Superset chỉ có 1 tài khoản admin dùng chung | Tạo tài khoản riêng từng người, role `Gamma` + `sql_lab` |
| Dữ liệu hiện tại chưa có lịch sử thay đổi khách hàng nên SCD2 chưa thấy trên dữ liệu thật | Đã có 11 unit test SCD2 (mục 4h) và luật DQ-07 kiểm mỗi khoá chỉ một bản hiện hành |
| Chạy trên 1 máy, Spark 1 worker | Tách worker, tăng slot pool `spark` khi có thêm máy |

**Lời kết:** "Mọi điều trong báo cáo vừa được chứng minh trên hệ thống đang chạy: dữ liệu khớp tới từng dòng từ nguồn tới Gold, truy vết được nguồn gốc, kiểm tra chất lượng tự động, phân quyền 3 lớp với các lần thử phá đều bị chặn, báo lỗi qua email, chạy lại không nhân đôi, và có sao lưu đọc được. Những điểm chưa làm, nhóm đã nêu kèm hướng xử lý. Em xin hết phần demo."

---

## An toàn khi demo

- Các lệnh thử ghi chỉ dùng `superset_service`, hoặc có `WHERE 1 = 0`. **Không** thử ghi bằng `hocvien` lên `iceberg`: tài khoản này có quyền ghi thật.
- Không chạy bộ dữ liệu có gài lỗi trong buổi demo, vì sẽ làm đổi dữ liệu.
- Không dùng `docker compose down -v`. Sau buổi demo dùng `docker compose stop`.
- Sau mục 4g phải tắt lại `alert_smoke_test`.
- Không dán mật khẩu lên dòng lệnh, không mở file `.env` trên màn hình chiếu.

## Câu hỏi khó có thể gặp

Ngoài bảng câu hỏi ở docs/12 Phần C:

| Câu hỏi | Trả lời ngắn |
|---|---|
| Đối soát khớp vì dữ liệu sạch, có dữ liệu bẩn thì sao? | Dòng bẩn vào quarantine thay vì Silver, nên phần chênh giữa Bronze và Silver nằm trong quarantine, có mã lỗi từng dòng. Với bộ thử gài lỗi, 1.716 dòng vào quarantine, pipeline vẫn thành công (docs/05). Đối soát Gold ↔ Silver vẫn phải khớp tuyệt đối. |
| Nếu kiểm tra mức bảng không đạt? | Bảng Silver lùi về snapshot trước lượt chạy (`rollback_table`), task đỏ, email báo lỗi, Gold không bị nạp dữ liệu sai. |
| Ai đó xoá nhầm file trong MinIO? | Bucket bật versioning, bản cũ giữ 7 ngày, khôi phục được. |
| `hocvien` có toàn quyền `iceberg`, có rủi ro không? | Có. Đây là tài khoản học viên trong môi trường lab. Khi triển khai thật, đưa vào nhóm chỉ đọc trong `rules.json`. |
| Sao không bật đăng nhập SSO/LDAP? | Ngoài phạm vi bài lab chạy một máy; Trino và MinIO đều hỗ trợ LDAP/OpenID khi cần. |
| Test có chạy trên dữ liệu thật không? | Không. Test dùng dữ liệu nhỏ dựng từ file JSON và catalog Iceberg trong bộ nhớ, không đụng hệ thống. |

## Khi demo gặp trục trặc

Dùng bảng Phần D của [12-kich-ban-demo.md](12-kich-ban-demo.md). Bổ sung:

| Hiện tượng | Xử lý nhanh |
|---|---|
| Lệnh Trino CLI báo `Invalid credentials` khi gõ đúng | Kiểm tra gõ đúng tài khoản (`hocvien` hay `superset_service`) và đúng mật khẩu tương ứng trong `.env` |
| `alert_smoke_test` không chạy | Kiểm tra đã bật công tắc DAG |
| Lượt pipeline chưa xong khi tới phần 5 | Làm phần 6 trước, quay lại phần 5 sau |
| Máy chậm khi chạy unit test | Ngắt test (`Ctrl + C`), nêu kết quả lần chạy thử: 28 passed |

---

## Phụ lục A. Câu SQL cho SQL Lab

**S1, lịch sử phiên bản (4a):**

```sql
SELECT committed_at, snapshot_id, operation,
       summary['added-records'] AS dong_them,
       summary['total-records'] AS tong_dong
FROM iceberg.gold."dim_customers$snapshots"
ORDER BY committed_at
```

**S2, đối soát theo nguồn (4b):**

```sql
SELECT 'bronze' AS tang, _source_system AS nguon, count(*) AS so_dong FROM iceberg.bronze.sales GROUP BY 2
UNION ALL SELECT 'silver', _source_system, count(*) FROM iceberg.silver.sales GROUP BY 2
UNION ALL SELECT 'gold', _source_system, count(*) FROM iceberg.gold.fact_sales GROUP BY 2
ORDER BY nguon, tang
```

**S3, truy vết dòng (4c):**

```sql
SELECT substr(f.sales_line_id, 1, 10) AS ma_dong, f.gross_revenue_usd AS doanh_thu,
       s._source_system AS nguon, s._source_file AS file_nguon,
       s._batch_code AS lo_nap, s._ingested_at AS luc_nap
FROM iceberg.gold.fact_sales f
JOIN iceberg.silver.sales s ON f.sales_line_id = s.sales_line_id
WHERE f._source_system = 'csv'
LIMIT 3
```

**S4, doanh thu theo tháng (4d):**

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

**S5, kết quả kiểm tra chất lượng (4e):**

```sql
SELECT layer, rule_code, check_name, severity,
       count(*) AS so_lan_kiem,
       sum(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS so_lan_pass,
       max(checked_at) AS lan_cuoi
FROM iceberg.audit.dq_check_results
GROUP BY layer, rule_code, check_name, severity
ORDER BY layer DESC, rule_code, check_name
```

**S6, quarantine (4e):**

```sql
SELECT table_rejects, _error_code, _source_system, count(*) AS so_dong
FROM iceberg.quarantine.silver_rejects
GROUP BY 1, 2, 3
ORDER BY so_dong DESC
```

**S7, thử xoá (4f, lớp 1). Câu này không xoá gì dù có chạy được:**

```sql
DELETE FROM iceberg.gold.fact_sales WHERE 1 = 0
```

**S8, catalog nhìn thấy (4f, lớp 2):**

```sql
SHOW CATALOGS
```

**S9, thử đọc Oracle (4f, lớp 2):**

```sql
SELECT count(*) FROM oracle.lakehouse.sales
```

**S10, nhật ký lượt mới nhất (5). Chỉ chạy khi lượt bấm ở phần 3 đã xong:**

```sql
SELECT target_table, source_system, status, rows_read, rows_written,
       round(duration_sec / 60.0, 1) AS phut
FROM iceberg.audit.etl_run_log
WHERE batch_code = (SELECT max_by(batch_code, started_at) FROM iceberg.audit.etl_run_log)
ORDER BY started_at
```

**S11, số dòng 3 tầng (5):**

```sql
SELECT 'bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'gold', count(*) FROM iceberg.gold.fact_sales
```

## Phụ lục B. Lệnh terminal theo thứ tự (cửa sổ 1)

```powershell
# Phần 2
docker compose ps -a
docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"

# 4b (hỏi mật khẩu hocvien)
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SELECT count(*) FROM oracle.lakehouse.sales"
Get-ChildItem data/sales/*.csv | ForEach-Object { "{0}: {1} dong" -f $_.Name, ((Get-Content $_.FullName | Measure-Object -Line).Lines - 1) }

# 4f (a: mật khẩu superset_service; b: mật khẩu hocvien; c: gõ sai mật khẩu)
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user superset_service --password --execute "CREATE SCHEMA iceberg.thu_ghi_trai_phep"
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "DELETE FROM oracle.lakehouse.sales WHERE 1 = 0"
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SELECT 1"
Invoke-WebRequest http://localhost:8082/v1/info -UseBasicParsing
git check-ignore -v .env infrastructure/trino/.auth/files/password.db

# Phần 6
Get-ChildItem backups/postgres -Directory | Select-Object -Last 5 Name
docker compose exec pg-backup sh -c 'd=$(ls -d /backups/2* | tail -1); ls $d; pg_restore --list $d/iceberg_catalog_lakehouse.dump | grep -e dbname -e TABLE.DATA'
```
