# **ĐỀ CƯƠNG BÁO CÁO DATA LAKEHOUSE**

## **CHƯƠNG 1\. GIỚI THIỆU BÀI TOÁN VÀ BỐI CẢNH NGHIỆP VỤ**

### **1.1. Tổng quan bài toán**

* 1.1.1. Bối cảnh và nhu cầu khai thác dữ liệu  
* 1.1.2. Hiện trạng hệ thống và nguồn dữ liệu  
* 1.1.3. Những vấn đề và hạn chế của phương pháp xử lý dữ liệu hiện tại

### **1.2. Mục tiêu và phạm vi triển khai**

* 1.2.1. Mục tiêu xây dựng nền tảng dữ liệu  
* 1.2.2. Phạm vi dữ liệu và các nguồn dữ liệu  
* 1.2.3. Phạm vi xử lý và khai thác dữ liệu  
* 1.2.4. Các yêu cầu nghiệp vụ cần đáp ứng

### **1.3. Định hướng giải pháp**

* 1.3.1. Định hướng xây dựng kiến trúc Data Lakehouse  
* 1.3.2. Định hướng tổ chức và xử lý dữ liệu theo Medallion Architecture  
* 1.3.3. Kết quả kỳ vọng

## **CHƯƠNG 2\. THIẾT KẾ KIẾN TRÚC DATA LAKEHOUSE**

### **2.1. Định hướng thiết kế hệ thống**

* 2.1.1. Mục tiêu thiết kế kiến trúc  
* 2.1.2. Yêu cầu kỹ thuật của nền tảng dữ liệu  
* 2.1.3. Nguyên tắc thiết kế và các quyết định kiến trúc

### **2.2. Kiến trúc tổng thể hệ thống**

* 2.2.1. Sơ đồ kiến trúc tổng thể  
* 2.2.2. Kiến trúc lưu trữ và quản lý dữ liệu  
* 2.2.3. Kiến trúc xử lý và truy vấn dữ liệu  
* 2.2.4. Kiến trúc điều phối pipeline  
* 2.2.5. Luồng tương tác giữa các thành phần

### **2.3. Lựa chọn công nghệ**

* 2.3.1. Hạ tầng triển khai: Docker và Docker Compose  
* 2.3.2. Object Storage: MinIO  
* 2.3.3. Table Format: Apache Iceberg  
* 2.3.4. Iceberg REST Catalog và PostgreSQL  
* 2.3.5. Data Processing: Apache Spark  
* 2.3.6. Query Engine: Trino  
* 2.3.7. Workflow Orchestration: Apache Airflow  
* 2.3.8. Data Exploration: Apache Superset  
* 2.3.9. Tổng hợp phiên bản và khả năng tương thích

### **2.4. Thiết kế kiến trúc Medallion**

* 2.4.1. Vai trò và mục đích của từng tầng dữ liệu  
* 2.4.2. Thiết kế tầng Bronze  
* 2.4.3. Thiết kế tầng Silver  
* 2.4.4. Thiết kế tầng Gold  
* 2.4.5. Nguyên tắc luân chuyển dữ liệu giữa các tầng

### **2.5. Thiết kế luồng dữ liệu End-to-End**

* 2.5.1. Luồng tiếp nhận dữ liệu từ hệ thống nguồn  
* 2.5.2. Luồng xử lý Bronze đến Silver  
* 2.5.3. Luồng chuyển đổi Silver đến Gold  
* 2.5.4. Luồng truy vấn và khai thác dữ liệu  
* 2.5.5. Các điểm kiểm soát chất lượng và tính toàn vẹn dữ liệu

## **CHƯƠNG 3\. XÂY DỰNG VÀ TRIỂN KHAI NỀN TẢNG DỮ LIỆU**

Chương này mô tả cách nhóm dựng nền tảng dữ liệu trên Docker: chuẩn bị máy, đóng gói từng dịch vụ, nối các dịch vụ với nhau và kiểm chứng toàn bộ hệ thống chạy đúng. Mọi cấu hình nêu ở đây lấy từ repo (`docker-compose.yml` và thư mục `infrastructure/`). Mọi số liệu đều là số đo thật trên máy của nhóm, có ghi ngày đo.

Toàn bộ nền tảng gồm **19 service** trong một file `docker-compose.yml`, chia thành ba lớp:

```
+--------------------------- LỚP LÕI (theo đề bài) ----------------------------+
|                                                                              |
|  Oracle XE ---+                                                              |
|  (nguồn)      |      Airflow (lập lịch) --gửi job--> Spark master + worker   |
|  CSV ---------+------------------------------------> (xử lý ETL)             |
|  (data/)                                                |                    |
|                                          ghi Bronze/Silver/Gold              |
|                                                         v                    |
|                Trino (SQL) --đọc bảng--> Iceberg REST Catalog                |
|                                            |                |               |
|                                   metadata v                v file dữ liệu  |
|                                       PostgreSQL         MinIO (S3)         |
+------------------------------------------------------------------------------+
+------ LỚP MỞ RỘNG (công cụ của nhóm 5) ------+  +-------- LỚP VẬN HÀNH ---------+
|  Superset SQL Lab --HTTPS--> Trino           |  |  minio-init, airflow-init,    |
|  (Redis/Valkey, worker, beat: Alerts)        |  |  superset-init, pg-backup,    |
+----------------------------------------------+  |  airflow-log-cleanup, Mailpit |
                                                  +-------------------------------+
```

### **3.1. Thiết lập môi trường triển khai**

**Mục tiêu:** chuẩn hoá máy chạy để mọi thành viên dựng được cùng một hệ thống với cùng kết quả.

#### **3.1.1. Cấu hình phần cứng và tài nguyên hệ thống**

Toàn bộ nền tảng chạy trên một máy Windows, bên trong máy ảo WSL2 của Docker Desktop. Mặc định WSL2 chỉ được dùng 50% RAM máy. Máy 12 GB khi đó chỉ còn khoảng 6 GB cho Docker, không đủ chạy hệ thống. Vì vậy mỗi thành viên đặt giới hạn RAM cho WSL trong file `C:\Users\<tên>\.wslconfig` theo một quy tắc chung:

> **RAM cho WSL = tổng RAM máy − 4 GB** (phần còn lại cho Windows), **tối đa 12 GB**; swap 4 GB.

| RAM máy | `memory=` | `swap=` | Đánh giá |
|---|---|---|---|
| 12 GB | `8GB` | `4GB` | Chạy được, nhưng sát ngưỡng: khi Spark chạy phải dùng swap |
| 16 GB | `12GB` | `4GB` | **Cấu hình khuyến nghị** |
| 20 GB trở lên | `12GB` | `4GB` | Dư tài nguyên |

```ini
[wsl2]
memory=12GB
swap=4GB
```

Nhóm chọn chuẩn theo **máy yếu nhất của nhóm (12 GB)**, nên mỗi container đều có giới hạn RAM (`mem_limit`, xem 3.2.6).

**Số đo thật:**
- **06/12/2026, WSL 8 GB:** chạy cả 4 pipeline từ bảng rỗng (1 triệu khách hàng, 550 nghìn dòng bán hàng). Xong trong 29 phút, không container nào bị tràn bộ nhớ (OOM). Lúc nặng nhất máy còn 1,1 GB trống và dùng 3 GB swap.
- **08/12/2026, WSL 12 GB:** tổng RAM các container lúc đỉnh là 8,72 GiB. Lớn nhất là `airflow-scheduler` 2,14 GiB (vì chứa Spark driver), `oracle-db` 1,96 GiB và `spark-worker` 1,71 GiB.

Máy dùng để kiểm thử nghiệm thu có 19,9 GB RAM và 8 CPU logic, đặt WSL 12 GB.

#### **3.1.2. Môi trường phần mềm và công cụ triển khai**

| Phần mềm | Vai trò | Ghi chú |
|---|---|---|
| Windows 11 | Hệ điều hành máy chủ | |
| Docker Desktop (WSL 2) | Chạy container | Kiểm thử trên Engine 29.7.2, Compose 5.4.0. Khi cài chọn WSL 2, không chọn Hyper-V |
| Git for Windows | Lấy mã nguồn, quản lý phiên bản | |
| Python 3 | Chạy các script kiểm tra hạ tầng | Script chỉ dùng thư viện chuẩn |
| PowerShell | Gõ lệnh vận hành | Hướng dẫn viết cho PowerShell |

Kiểm tra máy đã sẵn sàng:

```powershell
git --version
docker compose version
python --version
docker info --format '{{.OSType}}'    # phải in: linux
```

Hướng dẫn dựng máy mới từng bước, mỗi bước có kết quả để đối chiếu, nằm ở `docs/dung-may-moi.md`.

#### **3.1.3. Cấu trúc và tổ chức các thành phần dự án**

```
Project_DE/
├── docker-compose.yml        # khai báo toàn bộ 19 service
├── docker-compose.test.yml   # bản "đè" để dựng stack thử tách biệt
├── .env.example              # mẫu biến môi trường (không chứa mật khẩu thật)
├── infrastructure/
│   ├── airflow/              # Dockerfile, config, dags/, plugins/, logs/
│   ├── spark/                # Dockerfile, conf/spark-defaults.conf
│   ├── trino/                # etc/ (cấu hình, catalog, phân quyền), init-auth.sh
│   ├── superset/             # Dockerfile, superset_config.py
│   ├── oracle/               # Dockerfile, startdb/ (script chạy khi khởi động)
│   ├── minio/                # init-minio.sh (bucket, versioning, user ứng dụng)
│   ├── postgres/init/        # tạo 3 database và 3 user riêng
│   ├── backup/               # pg_backup.sh (sao lưu hằng ngày)
│   ├── airflow-log-cleanup/  # clean_logs.sh (dọn log cũ)
│   ├── scripts/              # platform_check.py, quet_log.py, stack thử...
│   └── testdata/             # sinh bộ dữ liệu thử có kết quả biết trước
├── src/                      # mã ETL: ingestion, transform, serving, config, sql
├── tests/                    # kiểm thử đơn vị và tích hợp
├── data/                     # file CSV nguồn (không đưa lên git)
├── backups/                  # bản sao lưu (không đưa lên git)
└── docs/                     # tài liệu
```

Mỗi phần có một người chịu trách nhiệm chính, đúng yêu cầu "không chồng chéo" của đề bài:

| Phần | Người chịu trách nhiệm | Nội dung |
|---|---|---|
| `docker-compose.yml`, `infrastructure/` (trừ `dags/`, `plugins/`), `docs/platform/` | Data Platform | Hạ tầng, cấu hình, bảo mật, sao lưu, kiểm tra |
| `src/`, `src/config/`, `src/sql/ddl/`, `tests/` | Data Engineer | Mã ETL, mô hình dữ liệu, quy tắc chất lượng |
| `infrastructure/airflow/dags/`, `infrastructure/airflow/plugins/`, `monitoring/` | DataOps | Điều phối pipeline, cảnh báo, giám sát |

#### **3.1.4. Quản lý phiên bản và thư viện phụ thuộc**

**Nguyên tắc:** mọi phiên bản đều được ghim cố định. Không dùng tag `latest`, nên build lại vào ngày nào cũng ra cùng một hệ thống.

| Thành phần | Image | Phiên bản |
|---|---|---|
| Oracle XE | `lakehouse-oracle-xe` (tự build từ `gvenzl/oracle-xe`) | 21c slim |
| MinIO | `bitnamilegacy/minio` | 2025.4.22-debian-12-r2 |
| PostgreSQL | `postgres` | 16.16-alpine |
| Iceberg REST Catalog | `tabulario/iceberg-rest` | 1.6.0 |
| Spark | `lakehouse-spark` (tự build từ `apache/spark`) | 3.5.5, Java 17 |
| Trino | `trinodb/trino` | 455 |
| Airflow | `lakehouse-airflow` (tự build từ `apache/airflow`) | 2.9.3 |
| Superset | `lakehouse-superset` (tự build từ `apache/superset`) | 3.1.0 |
| Valkey (tương thích Redis) | `valkey/valkey` | 8.1.9-alpine |
| Mailpit | `axllent/mailpit` | v1.34.1 |

| Thư viện / jar | Phiên bản | Dùng ở đâu |
|---|---|---|
| Python | 3.12.4 | Airflow (Spark driver) và Spark worker (executor): bắt buộc trùng nhau |
| `pyspark` | 3.5.5 | Khớp Spark 3.5.5 của cluster |
| `apache-airflow-providers-apache-spark` | 5.2.1 | `SparkSubmitOperator` |
| `trino` (Python client) | 0.328.0 (Airflow), 0.340.0 (Superset) | Đọc Trino qua HTTPS |
| `iceberg-spark-runtime-3.5_2.12` | 1.6.1 | Spark đọc/ghi bảng Iceberg |
| `iceberg-aws-bundle` | 1.6.1 | Spark ghi file lên MinIO (S3) |
| `ojdbc11` | 23.4.0.24.05 | Spark đọc Oracle qua JDBC |

**Jar được tải sẵn lúc build image**, kèm kiểm tra SHA-256. Nhờ vậy job Spark vẫn chạy khi mất Internet, và phát hiện được nếu file tải về bị hỏng hay bị tráo. Python 3.12.4 trong image Spark cũng được kiểm SHA-256 lấy từ file đã xác minh chữ ký GPG.

**Cấu hình và bí mật tách riêng:**
- `docker-compose.yml` và các file cấu hình chỉ chứa tên biến, ví dụ `${MINIO_APP_SECRET_KEY}`.
- Giá trị thật nằm trong file `.env` trên từng máy. File này nằm trong `.gitignore`, không đưa lên git.
- `.env.example` là bản mẫu, liệt kê đủ 27 biến với giá trị giả `change-me`.
- Biến bắt buộc được viết dạng `${TÊN:?thông báo}`: thiếu biến thì Compose dừng ngay và báo rõ thiếu gì, thay vì chạy với mật khẩu rỗng.

### **3.2. Triển khai hạ tầng Docker**

**Mục tiêu:** mỗi dịch vụ chạy trong container riêng, khởi động đúng thứ tự, có giới hạn tài nguyên, và tự báo khi không khoẻ.

#### **3.2.1. Mô hình triển khai bằng container**

Toàn bộ hệ thống chạy trên **một máy**, điều phối bằng **Docker Compose**. Có hai loại container:
- **Service chạy lâu (15 service):** luôn chạy, có `restart: unless-stopped` (tự bật lại khi lỗi hoặc khi Docker khởi động lại) và có healthcheck.
- **Job chạy một lần (4 service):** làm xong việc khởi tạo rồi thoát với mã 0. Gồm `minio-init`, `airflow-init`, `superset-init` và `airflow-log-cleanup`.

| Lớp | Service | Vai trò |
|---|---|---|
| Lõi | `oracle-db` | Cơ sở dữ liệu nguồn |
| Lõi | `minio` | Kho file dữ liệu (chuẩn S3) |
| Lõi | `postgres` | Lưu metadata cho catalog Iceberg, Airflow, Superset |
| Lõi | `iceberg-rest` | Danh mục bảng Iceberg dùng chung |
| Lõi | `spark-master`, `spark-worker` | Chạy job ETL |
| Lõi | `trino` | Truy vấn SQL |
| Lõi | `airflow-webserver`, `airflow-scheduler` | Lập lịch và chạy pipeline |
| Mở rộng | `superset` | SQL Lab cho người dùng |
| Mở rộng | `redis`, `superset-worker`, `superset-beat` | Hàng đợi cho Superset Alerts & Reports |
| Vận hành | `minio-init`, `airflow-init`, `superset-init` | Khởi tạo một lần |
| Vận hành | `pg-backup` | Sao lưu Postgres hằng ngày |
| Vận hành | `airflow-log-cleanup` | Dọn log Airflow cũ |
| Vận hành | `mailpit` | Hộp thư nội bộ nhận email cảnh báo |

Kết quả dựng mới từ đầu (08/12/2026, stack thử): lệnh bật mất 141 giây; sau 216 giây cả 19 service ổn định (15 service `healthy`, 4 job thoát mã 0).

#### **3.2.2. Xây dựng Docker Image**

Phần lớn dịch vụ dùng image chính thức. Năm image phải tự build thêm, mỗi image chỉ thêm đúng phần còn thiếu:

| Image tự build | Gốc | Thêm gì | Vì sao |
|---|---|---|---|
| `lakehouse-airflow:2.9.3` | `apache/airflow:2.9.3` | JDK 17; jar Iceberg, AWS, Oracle JDBC (kiểm SHA-256); `pyspark`, provider Spark, client Trino | Airflow chạy Spark driver ngay trong container (xem 3.5.1), nên cần Java và jar |
| `lakehouse-spark:3.5.5` | `apache/spark:3.5.5` bản Java 17 | Python 3.12.4 build từ mã nguồn | Image gốc có Python 3.10. PySpark bắt buộc driver và executor cùng phiên bản Python |
| `lakehouse-superset:3.1.0` | `apache/superset:3.1.0` | Driver `trino`, `sqlalchemy-trino`, `google-auth`; thêm `exec` trước `gunicorn` | Image gốc không có driver Trino. `exec` giúp Superset tắt êm khi dừng |
| `lakehouse-oracle-xe:21-slim` | `gvenzl/oracle-xe:21-slim` | Đặt lại quyền setuid cho `oradism` | Thiếu quyền này, Oracle báo lỗi `ORA-00800` mỗi lần khởi động |

Ví dụ: Dockerfile của Oracle chỉ có 4 dòng:

```dockerfile
FROM gvenzl/oracle-xe:21-slim
USER root
RUN chown root:oinstall "${ORACLE_HOME}/bin/oradism" \
 && chmod 4750 "${ORACLE_HOME}/bin/oradism"
USER oracle
```

Image tự build khai báo `pull_policy: build`, để Docker luôn build từ Dockerfile trong repo, không tải nhầm một image trùng tên trên mạng.

#### **3.2.3. Tổ chức Docker Compose**

File `docker-compose.yml` dùng **khối dùng chung** (YAML anchor) để không phải lặp cấu hình:

| Khối | Dùng cho | Nội dung |
|---|---|---|
| `x-logging` | Mọi service | Xoay vòng log: tối đa 5 file × 10 MB mỗi container |
| `x-s3-env` | Airflow, Spark worker, Iceberg REST, Trino | Khoá truy cập MinIO của user ứng dụng |
| `x-airflow-common` | 3 service Airflow | Image, biến môi trường, thư mục mount, mạng |
| `x-superset-common` | 4 service Superset | Image, biến môi trường, file cấu hình, mạng |
| `x-spark-common` | Spark master, worker | Image, chính sách khởi động lại, mạng |

**Thứ tự khởi động** dùng `depends_on` với hai điều kiện:
- `service_healthy`: chờ dịch vụ kia **thật sự sẵn sàng** (healthcheck đạt), không chỉ là "đã chạy".
- `service_completed_successfully`: chờ job khởi tạo **thoát với mã 0**.

```
postgres (healthy) ──> airflow-init (xong) ──> airflow-webserver
                                          └──> airflow-scheduler <── iceberg-rest (healthy)
                                                                 <── spark-master (healthy)
postgres (healthy) ──> superset-init (xong) ──> superset
                                            └──> superset-worker, superset-beat <── redis (healthy)
minio (healthy) ──> minio-init (xong) ──┐
postgres (healthy) ─────────────────────┴──> iceberg-rest (healthy) ──> trino
spark-master (healthy) ──> spark-worker
postgres (healthy) ──> pg-backup
```

Nhờ vậy chỉ cần một lệnh để bật cả hệ thống, và không dịch vụ nào chạy trước khi thứ nó cần đã sẵn sàng:

```powershell
docker compose up -d --build
docker compose ps -a
```

#### **3.2.4. Cấu hình Network và kết nối dịch vụ**

**Hai mạng tách theo chức năng:**

| Mạng | Thành viên | Mục đích |
|---|---|---|
| `lakehouse_net` (lớp dữ liệu) | Oracle, MinIO, Postgres, Iceberg REST, Spark, Airflow, Trino, Mailpit | Các dịch vụ xử lý dữ liệu gọi nhau |
| `bi_net` (lớp khai thác) | Superset (web, worker, beat), Redis; cùng Trino, Postgres, Mailpit | Superset chỉ thấy đúng 3 dịch vụ nó cần |

**Ý nghĩa bảo mật:** Superset **không gọi thẳng được** MinIO, Oracle, Iceberg REST hay Spark. Mọi truy vấn của người dùng bắt buộc đi qua Trino, nơi có xác thực và phân quyền (xem 3.6.2).

Trong cùng một mạng, container gọi nhau bằng **tên service**, ví dụ `http://minio:9000` hay `jdbc:oracle:thin:@oracle-db:1521/XEPDB1`. Docker tự phân giải tên, không cần địa chỉ IP.

**Cổng mở ra máy chủ:** tất cả **chỉ mở trên `127.0.0.1`** (chỉ máy đó truy cập được, máy khác trong mạng LAN không vào được).

| Cổng máy | Dịch vụ | Ghi chú |
|---|---|---|
| 1521 | Oracle | |
| 9000 / 9001 | MinIO API / Console | |
| 5432 | PostgreSQL | Đổi được bằng `POSTGRES_HOST_PORT` nếu máy đã có Postgres |
| 8080 / 8081 | Spark master / worker (giao diện web) | |
| 8082 | Trino (HTTPS) | Trong mạng Docker là cổng 8443 |
| 8083 | Airflow | |
| 8088 | Superset | |
| 8025 / 1025 | Mailpit web / SMTP | |

**Cố ý không mở ra ngoài:**
- Cổng 7077 của Spark master: Spark standalone không có xác thực, ai gửi được job là chạy được mã.
- Cổng 8181 của Iceberg REST: catalog không có xác thực, ai gọi được là xoá được bảng.

#### **3.2.5. Quản lý Volume và dữ liệu bền vững**

Container có thể bị xoá và tạo lại bất cứ lúc nào. Dữ liệu cần giữ được đặt ở **volume**, nằm ngoài vòng đời container.

| Volume (Docker quản lý) | Gắn vào | Chứa |
|---|---|---|
| `oracle_data` | `oracle-db` | Datafile Oracle (dữ liệu nguồn) |
| `minio_data` | `minio` | Toàn bộ file dữ liệu và metadata của bảng Iceberg |
| `postgres_data` | `postgres` | Catalog Iceberg, metadata Airflow, metadata Superset |
| `superset_home` | Superset | Dữ liệu chạy của Superset |
| `airflow_ivy` | Airflow | Bộ nhớ đệm thư viện (dự phòng) |

| Thư mục trên máy (bind mount) | Gắn vào | Quyền |
|---|---|---|
| `infrastructure/airflow/{dags,plugins,config,logs}`, `src/` | Airflow | Đọc/ghi |
| `data/` | Airflow (driver), Spark worker (executor) | **Chỉ đọc** |
| `infrastructure/trino/etc` | Trino | **Chỉ đọc** |
| `infrastructure/spark/conf` | Airflow, Spark master | Đọc |
| `backups/postgres` | `pg-backup` | Ghi |

**Sao lưu:**
- **PostgreSQL** (catalog Iceberg, Airflow, Superset): service `pg-backup` chạy `pg_dump` mỗi 24 giờ, ghi ra `backups/postgres/` trên máy, giữ 14 ngày. Lỗi thì 5 phút sau thử lại. Healthcheck báo `unhealthy` nếu bản thành công gần nhất cũ hơn 36 giờ.
- **Catalog là phần quan trọng nhất:** mất catalog thì file trên MinIO vẫn còn, nhưng không ai biết file nào thuộc bảng nào.
  - Diễn tập 06/12/2026: khôi phục bản sao lưu vào một database tạm, số bảng theo từng namespace khớp hoàn toàn với bản thật, mất dưới 2 giây.
  - Diễn tập 08/12/2026 trên stack thử: cố ý xoá bảng `gold.dim_stores` khỏi catalog, Trino báo không tìm thấy bảng. Chạy `pg_restore`, bảng trở lại đủ 36 dòng. Bảng khác không đổi. Tổng thời gian 113 giây.
- **MinIO:** bucket bật versioning. Ghi đè hay xoá nhầm file thì vẫn lấy lại được bản cũ trong 7 ngày.
- **Oracle:** không nằm trong `pg-backup`. Nhóm chốt dữ liệu nguồn thật chỉ nằm trên máy DE (xem 3.7.2). DE sao lưu bằng Oracle Data Pump (`expdp`) theo hướng dẫn trong `docs/platform/van-hanh-platform.md`. Hướng dẫn này đã diễn tập trên stack thử: 4 bảng, 3.425 dòng, xuất mất 91 giây, nhập lại khớp số dòng.

**Lưu ý vận hành:** dừng hệ thống bằng `docker compose stop`, dữ liệu được giữ. Lệnh `docker compose down -v` **xoá luôn volume**, tức xoá dữ liệu.

#### **3.2.6. Cấu hình tài nguyên và Health Check**

**Giới hạn RAM.** Mỗi container có `mem_limit`, để một dịch vụ dùng quá tay không kéo sập cả máy:

| Service | Giới hạn | Đỉnh đo được (06/12, WSL 8 GB) | Ghi chú |
|---|---|---|---|
| `spark-worker` | 3,5 GB | 2,8 GB | Executor 2 GB |
| `airflow-scheduler` | 3 GB | 1,8 GB | Chứa Spark driver 1 GB |
| `oracle-db` | 2,5 GB | 2,0 GB | |
| `trino` | 1,5 GB | 0,7 GB | Heap Java 1 GB |
| `airflow-webserver` | 1,5 GB | 0,7 GB | 2 tiến trình web |
| `superset` | 1,5 GB | 0,9 GB (cả 3 service Superset) | |
| `minio` | 1 GB | 0,9 GB | `GOMEMLIMIT=512MiB` |
| `postgres` | 1 GB | Không đáng kể | |
| `iceberg-rest` | 640 MB | 0,2 GB | Heap 384 MB |
| `spark-master` | 512 MB | 0,2 GB | Heap 256 MB |
| `superset-worker` / `superset-beat` | 1 GB / 512 MB | (tính chung ở dòng `superset`) | |
| `redis`, `pg-backup`, `mailpit`, `airflow-log-cleanup` | 256 / 256 / 128 / 64 MB | Không đáng kể | |

**Healthcheck.** Mỗi service chạy lâu đều có lệnh tự kiểm tra định kỳ. Docker dùng kết quả này để biết service đã thật sự sẵn sàng chưa (`healthy`):

| Service | Cách kiểm | Chu kỳ |
|---|---|---|
| `oracle-db` | Script `healthcheck.sh` của image | 15 giây |
| `minio` | `mc ready local` | 10 giây |
| `postgres` | `pg_isready` qua TCP | 10 giây |
| `iceberg-rest` | Gọi `GET /v1/config`, phải trả HTTP 200 | 10 giây |
| `spark-master`, `spark-worker` | Gọi trang web UI, phải trả HTTP 200 | 15 giây |
| `trino` | Healthcheck có sẵn của image (`/v1/info`) | Mặc định của image |
| `airflow-webserver` | `GET /health` | 30 giây |
| `airflow-scheduler` | `GET :8974/health` | 30 giây |
| `superset` | `GET /health` | 30 giây |
| `redis` | `valkey-cli ping` | 10 giây |
| `superset-worker` | `celery inspect ping` | 60 giây |
| `superset-beat` | Tiến trình trong file pid còn sống | 60 giây |
| `pg-backup` | Bản sao lưu thành công gần nhất chưa quá 36 giờ | 5 phút |
| `mailpit` | Healthcheck có sẵn của image | Mặc định của image |

Một số image không có `curl`. Khi đó healthcheck dùng `bash` mở kết nối TCP và gửi yêu cầu HTTP trực tiếp, không phải cài thêm gói.

**Dừng an toàn.** Đo ngày 08/12/2026 cho thấy Docker Desktop trên máy nhóm chỉ chờ khoảng 3 giây rồi buộc dừng (SIGKILL). Oracle cần lâu hơn để đóng dữ liệu an toàn. Vì vậy các service có `stop_grace_period`: Oracle 60 giây; Postgres, `pg-backup`, Airflow, Superset và `superset-worker` 30 giây. Sau khi sửa, dừng cả hệ thống mất khoảng 10 giây: 14 container thoát mã 0, 5 container thoát mã 143 (dừng bình thường khi nhận tín hiệu), không còn container nào bị buộc dừng (mã 137).

### **3.3. Triển khai hệ thống lưu trữ MinIO**

**Mục tiêu:** có một kho lưu trữ chuẩn S3 chạy tại chỗ (on-premise) để chứa toàn bộ file của các bảng Iceberg.

#### **3.3.1. Triển khai và cấu hình MinIO Server**

- **Image:** `bitnamilegacy/minio:2025.4.22-debian-12-r2`. Từ năm 2025, MinIO Inc. đã khoá tải công khai image chính thức `minio/minio`, nên nhóm dùng bản do Bitnami lưu trữ. Phiên bản được ghim cố định.
- **Cổng:** 9000 là API S3, dùng cho Spark, Trino và Iceberg REST; 9001 là Console, giao diện web để xem bucket.
- **Bộ nhớ:** `GOMEMLIMIT=512MiB` bảo MinIO (viết bằng Go) dọn bộ nhớ sớm khi chạm 512 MB, thay vì giữ khoảng 700 MB làm bộ nhớ đệm. Dữ liệu bài tập nhỏ nên không ảnh hưởng tốc độ.
- **Console:** biến `MINIO_BROWSER: "on"`. Image Bitnami mặc định tắt giao diện web.
- **Dữ liệu:** volume `minio_data` gắn vào `/bitnami/minio/data`.

#### **3.3.2. Khởi tạo Bucket và Warehouse**

Việc khởi tạo chia làm hai bước:
1. **`MINIO_DEFAULT_BUCKETS: lakehouse`:** image tự tạo bucket `lakehouse` khi khởi động. Đây đúng là bucket đề bài yêu cầu.
2. **Job `minio-init`** chạy một lần sau khi MinIO `healthy`, bằng script `infrastructure/minio/init-minio.sh`:
   - bật **versioning** cho bucket: mỗi lần ghi đè hay xoá đều giữ lại bản cũ;
   - đặt **luật tự xoá bản cũ sau 7 ngày (ILM)**, để versioning không làm đầy đĩa;
   - tạo **user ứng dụng** với policy `lakehouse-rw` (xem 3.3.4).

Script chạy lại nhiều lần vẫn an toàn: bucket hay user nào đã có thì bỏ qua.

**Warehouse** của Iceberg là `s3://lakehouse/`, khai báo một lần duy nhất ở Iceberg REST (`CATALOG_WAREHOUSE`). Spark và Trino không khai báo lại; catalog cấp đường dẫn cho từng bảng.

#### **3.3.3. Tổ chức vùng lưu trữ dữ liệu**

Mỗi bảng Iceberg là một thư mục trong bucket, gồm hai phần:

```
lakehouse/                         (bucket)
├── bronze/                        (namespace = vùng dữ liệu)
│   └── <bảng>/
│       ├── data/                  file Parquet chứa dữ liệu
│       └── metadata/              file metadata.json, manifest, snapshot
├── silver/
├── gold/
├── quarantine/                    dòng không qua được kiểm tra chất lượng
└── audit/                         nhật ký chạy và kết quả kiểm tra chất lượng
```

| Namespace | Vai trò |
|---|---|
| `bronze` | Dữ liệu thô từ Oracle và CSV, giữ nguyên như nguồn |
| `silver` | Dữ liệu đã làm sạch, chuẩn hoá, khử trùng lặp |
| `gold` | Bảng dimension và fact phục vụ phân tích |
| `quarantine` | Các dòng bị loại kèm lý do, để tra cứu và sửa |
| `audit` | `etl_run_log` (mỗi lần chạy job) và `dq_check_results` (mỗi kiểm tra chất lượng) |

Theo biên bản diễn tập ngày 06/12/2026, catalog có 5 bảng `bronze`, 5 `silver`, 6 `gold`, 1 `quarantine` và 2 `audit`.

Ngoài ra còn hai namespace `legacy_20261206` và `legacy_20261206b`. Đây là các bảng cũ được **đổi tên, không xoá** khi nhóm đổi mô hình dữ liệu ngày 06/12, giữ lại để đối chiếu. Pipeline không dùng chúng.

#### **3.3.4. Cấu hình kết nối và quyền truy cập**

**Hai loại tài khoản MinIO:**

| Tài khoản | Ai dùng | Quyền |
|---|---|---|
| Root (`MINIO_ROOT_USER`) | Console quản trị và job `minio-init` | Toàn quyền |
| User ứng dụng (`MINIO_APP_ACCESS_KEY`) | Spark, Trino, Iceberg REST | Policy `lakehouse-rw`: chỉ đọc, ghi, xoá object **trong bucket `lakehouse`** |

Ứng dụng không dùng khoá root. Nếu khoá ứng dụng bị lộ, người có khoá vẫn không tạo được user mới, không đổi được cấu hình MinIO và không đụng được bucket khác.

**Cấp khoá cho ứng dụng:** khối `x-s3-env` đưa khoá vào container qua biến môi trường chuẩn của AWS SDK:

```yaml
x-s3-env: &s3-env
  AWS_ACCESS_KEY_ID: ${MINIO_APP_ACCESS_KEY}
  AWS_SECRET_ACCESS_KEY: ${MINIO_APP_SECRET_KEY}
  AWS_REGION: us-east-1
```

Spark, Trino và Iceberg REST đều tự đọc ba biến này, nên khoá không phải ghi vào file cấu hình nào.

**Kiểu địa chỉ:** mọi client đặt `path-style-access=true`. Đường dẫn có dạng `http://minio:9000/lakehouse/...`, thay vì kiểu `lakehouse.minio:9000` của AWS (kiểu này cần DNS riêng cho từng bucket).

#### **3.3.5. Kiểm chứng khả năng đọc, ghi dữ liệu**

| Kiểm tra | Lệnh / cách làm | Kết quả (08/12/2026) |
|---|---|---|
| Bucket tồn tại, versioning bật | `platform_check.py` mục 2 | PASS: "co bucket, versioning bat" |
| Ghi được | Pipeline Spark ghi Bronze, Silver, Gold | `success`; MinIO có thư mục `data/` và `metadata/` cho mọi bảng |
| Đọc được | Trino đọc bảng gold | `fact_sales` 1.000.000 dòng |
| Phân quyền | Ứng dụng chạy bằng user `lakehouse-rw`, không dùng root | Toàn bộ pipeline chạy được với quyền hẹp |

### **3.4. Triển khai Iceberg REST Catalog**

**Mục tiêu:** có một "mục lục" bảng chung, để Spark ghi bảng nào thì Trino thấy đúng bảng đó.

#### **3.4.1. Kiến trúc và vai trò của REST Catalog**

Một bảng Iceberg gồm rất nhiều file trên MinIO. **Catalog** chỉ lưu một thứ cho mỗi bảng: con trỏ tới file `metadata.json` mới nhất. Mỗi lần ghi, Spark tạo file metadata mới, rồi nhờ catalog đổi con trỏ trong **một giao dịch**. Nhờ vậy người đọc luôn thấy bảng ở trạng thái trọn vẹn, không bao giờ thấy bản ghi dở.

```
   Spark (ghi)                    Trino (đọc)
        \                            /
         \   HTTP, cổng 8181        /
          v                        v
        +------------------------------+
        |    Iceberg REST Catalog      |
        +------------------------------+
           |                     |
   con trỏ bảng (JDBC)      metadata.json (S3)
           v                     v
     PostgreSQL              MinIO
 iceberg_catalog_lakehouse   s3://lakehouse/
```

**Vì sao chọn REST Catalog:**
- Một giao thức chuẩn mà cả Spark lẫn Trino đều hỗ trợ.
- Nhẹ hơn Hive Metastore: không cần Hadoop, heap chỉ 384 MB.

#### **3.4.2. Triển khai PostgreSQL làm Metadata Backend**

Một container `postgres:16.16-alpine` phục vụ ba hệ thống. Mỗi hệ thống có **database và user riêng**, nên không hệ thống nào đọc được dữ liệu của hệ thống khác:

| Database | User | Dùng cho |
|---|---|---|
| `iceberg_catalog_lakehouse` | `iceberg` | Iceberg REST Catalog |
| `airflow` | `airflow` | Metadata Airflow (DAG run, task, connection) |
| `superset` | `superset` | Metadata Superset (người dùng, truy vấn đã lưu) |

- **Khởi tạo:** script `infrastructure/postgres/init/01-init-databases.sh` chạy lần đầu khi volume còn trống. Mật khẩu từng user lấy từ `.env`. Script kiểm tra "đã có chưa" trước khi tạo, nên chạy lại vẫn an toàn.
- **Healthcheck qua TCP:** `pg_isready -h 127.0.0.1`. Kiểm qua TCP, không qua socket, vì lần khởi tạo đầu image chạy một server tạm chỉ nghe socket. Kiểm qua socket sẽ báo `healthy` quá sớm, khi server thật chưa lên.
- **Sao lưu:** cả ba database được `pg-backup` sao lưu hằng ngày (xem 3.2.5).

#### **3.4.3. Triển khai và cấu hình Iceberg REST Catalog**

Image `tabulario/iceberg-rest:1.6.0`. Cấu hình hoàn toàn bằng biến môi trường `CATALOG_*`:

| Biến | Giá trị | Ý nghĩa |
|---|---|---|
| `CATALOG_CATALOG__IMPL` | `org.apache.iceberg.jdbc.JdbcCatalog` | Lưu catalog trong Postgres (bền vững), không lưu trong RAM |
| `CATALOG_URI` | `jdbc:postgresql://postgres:5432/iceberg_catalog_lakehouse` | Database của catalog |
| `CATALOG_JDBC_USER` / `CATALOG_JDBC_PASSWORD` | `iceberg` / `${ICEBERG_CATALOG_DB_PASSWORD}` | Tài khoản riêng của catalog |
| `CATALOG_WAREHOUSE` | `s3://lakehouse/` | Thư mục gốc chứa mọi bảng |
| `CATALOG_IO__IMPL` | `org.apache.iceberg.aws.s3.S3FileIO` | Ghi file theo chuẩn S3 |
| `JAVA_TOOL_OPTIONS` | `-Xmx384m` | Heap Java tối đa 384 MB |

- **Thứ tự khởi động:** catalog chỉ bật khi Postgres và MinIO đều `healthy` và `minio-init` đã xong (bucket và user ứng dụng đã có).
- **Healthcheck:** gọi `GET /v1/config`; `healthy` khi trả HTTP 200.
- **Không mở cổng 8181 ra máy chủ**, vì catalog không có xác thực.

#### **3.4.4. Khởi tạo Catalog và Namespace**

- **Catalog** có sẵn ngay khi `iceberg-rest` chạy. Không cần bước tạo riêng.
- **Namespace** do mã ETL tự tạo trước khi tạo bảng: `CREATE NAMESPACE IF NOT EXISTS` (`src/common/ddl.py`). Chạy lại nhiều lần vẫn an toàn.
- **Cùng một catalog, hai tên gọi:**

| Engine | Tên catalog | Ví dụ |
|---|---|---|
| Spark | `lakehouse` | `SELECT * FROM lakehouse.gold.fact_sales` |
| Trino | `iceberg` | `SELECT * FROM iceberg.gold.fact_sales` |

Tên gọi chỉ là tên đặt trong cấu hình của mỗi engine. Cả hai cùng trỏ tới một REST Catalog và một bucket, nên luôn thấy cùng một dữ liệu (kiểm chứng ở 3.9.3).

#### **3.4.5. Cấu hình liên kết với MinIO**

Catalog cũng phải ghi file lên MinIO (file `metadata.json` khi tạo bảng), nên cần cấu hình S3 riêng:
- `CATALOG_S3_ENDPOINT=http://minio:9000`
- `CATALOG_S3_PATH__STYLE__ACCESS=true`
- Khoá truy cập lấy từ khối `x-s3-env` (user ứng dụng, không phải root).

Lưu ý khi triển khai: endpoint `/v1/config` của image này **không** gửi cấu hình S3 xuống client. Vì vậy Spark và Trino vẫn phải tự khai báo endpoint và path-style (xem 3.5.4 và 3.6.4).

#### **3.4.6. Kiểm chứng khả năng quản lý bảng Iceberg**

| Kiểm tra | Kết quả |
|---|---|
| `platform_check.py` mục 3: liệt kê namespace qua REST | PASS: `audit, bronze, gold, legacy_20261206, legacy_20261206b, quarantine, silver` |
| Spark tạo và ghi bảng qua catalog | Pipeline `success` (3.5.6) |
| Trino đọc bảng qua cùng catalog | 5 bảng gold đọc được (3.6.5) |
| Khôi phục catalog từ bản sao lưu | Khớp hoàn toàn; 113 giây (3.2.5) |

### **3.5. Triển khai Apache Spark**

**Mục tiêu:** có một cụm Spark chạy job ETL, đọc từ Oracle và CSV, ghi vào bảng Iceberg.

#### **3.5.1. Mô hình triển khai Spark**

- **Chế độ standalone:** 1 master và 1 worker. Worker được cấp 2 core và 2 GB cho executor.
- **Deploy mode `client`:** **driver** (phần điều khiển job) chạy ngay trong container `airflow-scheduler`, không chạy trên cụm. **Executor** (phần xử lý dữ liệu) chạy trên `spark-worker`.

```
+-------- airflow-scheduler --------+          +---- spark-master ----+
|  Airflow task                     |  đăng ký  |  phân phối tài       |
|  └─ spark-submit                  |---------->|  nguyên (cổng 7077)  |
|      └─ Spark DRIVER (1 GB)       |          +----------------------+
|           |                       |                     |
+-----------|-----------------------+                     | cấp executor
            |  gửi task, jar                              v
            |                          +---- spark-worker (2 core, 2 GB) ----+
            +------------------------->|  EXECUTOR: đọc Oracle / CSV,         |
                                       |  biến đổi, ghi Parquet lên MinIO     |
                                       +--------------------------------------+
```

**Vì sao chọn client mode:** Airflow theo dõi được job trực tiếp, và log của driver nằm ngay trong log task Airflow, nên dễ đọc lỗi. Đổi lại, container `airflow-scheduler` được cấp 3 GB RAM để chứa driver.

#### **3.5.2. Cấu hình môi trường và tài nguyên xử lý**

Cấu hình Spark nằm trong một file duy nhất, `infrastructure/spark/conf/spark-defaults.conf`. File được gắn vào container Airflow qua biến `SPARK_CONF_DIR`. Mã ETL không đặt cấu hình riêng.

| Cấu hình | Giá trị | Lý do |
|---|---|---|
| `spark.executor.memory` | `2g` | Bằng RAM worker cấp cho executor |
| `spark.driver.memory` | `1g` | Driver nằm trong `airflow-scheduler` (giới hạn 3 GB); để dư cho Airflow |
| `SPARK_DAEMON_MEMORY` (master, worker) | `256m` | Master và worker chỉ điều phối, mặc định 1 GB là thừa |
| `spark.worker.cleanup.*` | Bật, dọn sau 24 giờ | Thư mục tạm của job cũ không làm đầy đĩa |
| `spark.sql.debug.maxToStringFields` | `200` | Bảng 30–40 cột; tránh cảnh báo cắt chuỗi kế hoạch thực thi |

**Một job chạy một lúc:** Airflow có pool `spark` 1 slot, tạo bởi `airflow-init`. Mọi task Spark xếp hàng vào pool này. Worker chỉ có 2 core và 2 GB, nên hai job chạy song song sẽ tranh RAM và dễ bị dừng vì thiếu bộ nhớ. Xếp hàng chậm hơn, nhưng ổn định.

#### **3.5.3. Tích hợp Apache Iceberg**

```properties
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog
spark.sql.iceberg.vectorization.enabled=false
```

- **Extensions:** cho Spark SQL hiểu các lệnh riêng của Iceberg như `MERGE INTO` (ghi kiểu cập nhật hoặc chèn) và các thủ tục bảo trì.
- **`SparkCatalog` tên `lakehouse`:** mọi bảng được gọi dạng `lakehouse.<namespace>.<bảng>`.
- **Tắt đọc vector hoá (vectorization):** khi bật, bộ đọc vector hoá của Iceberg trên môi trường này làm hỏng cột chuỗi, có lúc làm sập JVM. Tắt đi đọc chậm hơn một chút nhưng đúng dữ liệu. Bộ kiểm thử của DE (`tests/testkit.py`) cũng tắt giống vậy.

Jar Iceberg (`iceberg-spark-runtime` và `iceberg-aws-bundle` bản 1.6.1) được nạp qua `spark.jars` từ `/opt/spark-jars` có sẵn trong image Airflow. Spark không tải thêm gì từ Internet lúc chạy.

#### **3.5.4. Cấu hình kết nối REST Catalog và MinIO**

```properties
spark.sql.catalog.lakehouse.catalog-impl=org.apache.iceberg.rest.RESTCatalog
spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181
spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000
spark.sql.catalog.lakehouse.s3.path-style-access=true
```

- **Không khai báo khoá MinIO trong file này.** AWS SDK tự đọc `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` và `AWS_REGION` từ khối `x-s3-env`. Khối này gắn cho cả container Airflow (driver) và `spark-worker` (executor), vì cả hai đều thao tác file.
- **Không khai báo warehouse**, vì catalog cấp đường dẫn cho từng bảng.
- **Dùng `S3FileIO`** của Iceberg (AWS SDK v2), không dùng `hadoop-aws` (s3a), nên cần ít jar hơn.

#### **3.5.5. Cơ chế thực thi Spark Job**

1. Airflow chạy task kiểu `SparkSubmitOperator` với Connection `spark_default` (`spark://spark-master:7077`) và pool `spark`.
2. `spark-submit` khởi động **driver** trong container `airflow-scheduler`. Driver đọc `spark-defaults.conf`.
3. Driver đăng ký với **master**. Master yêu cầu worker tạo **executor** 2 GB.
4. Driver gửi các jar (Iceberg, AWS, Oracle JDBC) và mã Python cho executor.
5. Executor đọc nguồn, biến đổi, rồi ghi file Parquet lên MinIO. Driver nhờ catalog chốt bảng mới.
6. Mỗi job nhận thêm thông tin lần chạy (`--batch-code`, `--dag-id`, `--task-id`, `--try-number`) để ghi vào bảng `audit.etl_run_log`.

**Python phải trùng nhau ở hai đầu.** PySpark bắt buộc driver và executor cùng phiên bản Python. Image Spark gốc có Python 3.10, còn Airflow dùng 3.12. Vì vậy image Spark được cài thêm Python 3.12.4, và cấu hình `spark.pyspark.python=/usr/local/bin/python3.12`. Kiểm ngày 08/12/2026: cả `airflow-scheduler` và `spark-worker` đều in `Python 3.12.4`.

#### **3.5.6. Kiểm chứng khả năng đọc và ghi dữ liệu**

| Kiểm tra | Kết quả |
|---|---|
| `platform_check.py` mục 4: worker đăng ký với master | PASS: 1 worker ALIVE |
| Pipeline đầy đủ Bronze → Silver → Gold, dựng mới, dữ liệu thử (08/12/2026) | `success`, 27,7 phút |
| Chạy lại cùng dữ liệu (tính idempotent) | 8/8 task bronze bỏ qua vì không có dữ liệu mới; **0 snapshot mới** ở mọi bảng; số dòng không đổi |
| Nạp thêm đợt 2 (incremental) | Bronze, Silver, quarantine của bảng sales tăng đúng số dòng kỳ vọng; tổng `quantity` khớp |
| Dữ liệu trên stack chính (1 triệu khách hàng) | Gold `fact_sales` 1.000.000 dòng, `dim_customers` 1.009.846 dòng |

### **3.6. Triển khai Trino**

**Mục tiêu:** cho người dùng truy vấn bảng Iceberg bằng SQL, an toàn: có mã hoá, có đăng nhập và có phân quyền.

#### **3.6.1. Kiến trúc và mô hình triển khai Trino**

- **Image:** `trinodb/trino:455`.
- **Mô hình:** một node vừa làm coordinator vừa làm worker (`node-scheduler.include-coordinator=true`). Dữ liệu bài tập nhỏ, một node là đủ.
- **Hai catalog:**

| Catalog Trino | Kết nối tới | Dùng để |
|---|---|---|
| `iceberg` | Iceberg REST + MinIO | Truy vấn Bronze, Silver, Gold |
| `oracle` | Oracle `XEPDB1` | Đối chiếu dữ liệu nguồn (chỉ đọc) |

```
 Superset (bi_net) ─┐                       ┌─> iceberg-rest ─> MinIO
 hocvien (máy)     ─┼─ HTTPS 8443 ─> Trino ─┤
 Airflow (DAG)     ─┘  + mật khẩu           └─> oracle-db (chỉ đọc)
                       + phân quyền
```

#### **3.6.2. Cấu hình các thành phần Trino**

Cấu hình nằm ở `infrastructure/trino/etc/`, gắn vào container ở chế độ chỉ đọc.

**Tài nguyên** (`jvm.config`, `config.properties`):
- Heap Java 1 GB (`-Xmx1G`), dùng G1GC; tự thoát khi hết bộ nhớ (`ExitOnOutOfMemoryError`), để Docker bật lại sạch sẽ.
- Mỗi truy vấn dùng tối đa 640 MB (`query.max-memory`). Một truy vấn quá nặng chỉ làm hỏng chính nó, không kéo sập Trino.

**Bảo mật, lớp 1: mã hoá kết nối (HTTPS).**

```properties
http-server.https.enabled=true
http-server.https.port=8443
http-server.https.keystore.path=/run/trino-auth/tls/trino.pem
http-server.authentication.type=PASSWORD
http-server.authentication.allow-insecure-over-http=false
internal-communication.shared-secret=${ENV:TRINO_INTERNAL_SHARED_SECRET}
```

- Trino chỉ cho bật đăng nhập bằng mật khẩu khi chạy HTTPS. Mật khẩu vì vậy không bao giờ đi trên đường truyền dạng chữ thường.
- Cổng HTTP 8080 vẫn mở **trong container**, chỉ để Trino tự kiểm tra sức khoẻ. Đăng nhập qua HTTP bị cấm.
- Chứng chỉ được tạo một lần bằng script `infrastructure/trino/init-auth.sh` (dùng `openssl`): tạo một CA riêng của nhóm, rồi ký chứng chỉ cho Trino. Client tin CA này là kết nối được.

**Bảo mật, lớp 2: đăng nhập (xác thực).** Mật khẩu lưu dạng băm bcrypt trong file `password.db`, tạo bằng cùng script. Có 3 tài khoản:

| Tài khoản | Ai dùng |
|---|---|
| `hocvien` | Thành viên nhóm tự gõ SQL |
| `superset_service` | Superset SQL Lab |
| `airflow_service` | Các DAG cần đọc Trino (Connection `trino_default`) |

File mật khẩu, khoá riêng và chứng chỉ nằm trong `infrastructure/trino/.auth/` (không đưa lên git). Chỉ chứng chỉ CA công khai được chép sang `.auth/public/` để container khác dùng kiểm tra kết nối.

**Bảo mật, lớp 3: phân quyền.** `access-control.properties` bật phân quyền theo file `rules.json`. Trino tự đọc lại file mỗi 60 giây, nên sửa quyền không cần khởi động lại.

| Tài khoản | Catalog `iceberg` | Catalog `oracle` |
|---|---|---|
| `superset_service`, `airflow_service` | **Chỉ đọc** | **Không có quyền** |
| Tài khoản khác (`hocvien`) | Toàn quyền | Chỉ đọc |

Tài khoản dịch vụ được cấp quyền hẹp nhất. Nếu mật khẩu Superset bị lộ, người có nó cũng chỉ đọc được bảng lakehouse, không sửa được bảng nào và không đọc được dữ liệu cá nhân trong Oracle.

#### **3.6.3. Cấu hình Iceberg Connector**

File `etc/catalog/iceberg.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest:8181
fs.native-s3.enabled=true
```

- `iceberg.catalog.type=rest`: dùng chung REST Catalog với Spark.
- `fs.native-s3.enabled=true`: dùng bộ đọc S3 có sẵn của Trino, không cần thư viện Hadoop.

#### **3.6.4. Kết nối REST Catalog và MinIO**

```properties
s3.endpoint=http://minio:9000
s3.region=${ENV:AWS_REGION}
s3.path-style-access=true
s3.aws-access-key=${ENV:AWS_ACCESS_KEY_ID}
s3.aws-secret-key=${ENV:AWS_SECRET_ACCESS_KEY}
```

Khoá truy cập được viết dạng `${ENV:...}`: Trino đọc giá trị từ biến môi trường của container lúc khởi động. File cấu hình trong git vì vậy không chứa bí mật nào. Catalog `oracle` làm tương tự: URL `jdbc:oracle:thin:@oracle-db:1521/XEPDB1`, tài khoản `${ENV:ORACLE_APP_USER}`.

Trino chỉ khởi động khi `iceberg-rest` đã `healthy`.

#### **3.6.5. Kiểm chứng khả năng truy vấn dữ liệu**

| Kiểm tra (`platform_check.py`, 08/12/2026) | Kết quả |
|---|---|
| Mục 5: đọc 5 bảng gold qua HTTPS + CA | PASS: `fact_sales` 1.000.000, `dim_customers` 1.009.846, `dim_products` 34.285, `dim_stores` 599, `dim_date` 7.305 |
| Mục 6: `airflow_service` thử đọc Oracle | PASS: bị chặn (Access Denied), đúng thiết kế |
| Mục 7: kết nối khi không có CA | PASS: bị từ chối vì chứng chỉ, đúng thiết kế |
| Mục 10: hạn chứng chỉ | PASS: chứng chỉ server còn 359 ngày, CA còn 360 ngày |

Câu truy vấn mẫu:

```sql
SELECT d.year, d.month, sum(f.quantity) AS so_luong
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_date d ON f.order_date_key = d.date_key
GROUP BY d.year, d.month
ORDER BY d.year, d.month;
```

*(Tên cột theo mô hình Gold ở Chương 4. Câu này đã chạy thử trên stack chính ngày 08/12/2026 bằng tài khoản chỉ đọc `airflow_service`.)*

### **3.7. Thiết lập môi trường xử lý dữ liệu**

**Mục tiêu:** chuẩn bị đủ thư viện, kết nối và dữ liệu nguồn để mã ETL của DE chạy được mà không phải cài gì thêm.

#### **3.7.1. Thiết lập môi trường Python và Spark**

Mã ETL chạy trong image Airflow, vì Spark driver nằm ở đó (xem 3.5.1):
- Python 3.12.4, `pyspark==3.5.5`, JDK 17 (`JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`).
- Thư mục `src/` của repo được gắn vào `/opt/airflow/src`, và `PYTHONPATH=/opt/airflow/src`. DE sửa mã là container dùng ngay, không phải build lại image.
- `get_spark_session()` (`src/common/spark_session.py`) chỉ đặt tên ứng dụng. Mọi cấu hình khác lấy từ `spark-defaults.conf`, nên mã và hạ tầng tách bạch.

#### **3.7.2. Cấu hình kết nối Oracle Database**

**Oracle XE 21c** đóng vai hệ thống nguồn (OLTP) của doanh nghiệp:
- **Image:** `lakehouse-oracle-xe:21-slim` (xem 3.2.2); service name `XEPDB1`; dữ liệu ở volume `oracle_data`.
- **Tài khoản:**
  - `SYSTEM`, mật khẩu `${ORACLE_PASSWORD}`, chỉ để quản trị;
  - user ứng dụng `${ORACLE_APP_USER}`, do image tự tạo lần đầu, là tài khoản duy nhất pipeline dùng.
- **Ổn định:**
  - `cap_add: SYS_NICE` kết hợp image dẫn xuất cho phép tiến trình đồng hồ nội bộ của Oracle nâng độ ưu tiên, hết lỗi `ORA-00800`;
  - script `infrastructure/oracle/startdb/01-cau-hinh-container.sql` chạy mỗi lần khởi động, tắt hai cơ chế không phù hợp với container.

**Kết nối từ Spark:**

```
URL     : jdbc:oracle:thin:@oracle-db:1521/XEPDB1
Driver  : oracle.jdbc.OracleDriver   (jar ojdbc11 23.4 có sẵn trong image)
Tài khoản: biến ORACLE_APP_USER / ORACLE_APP_USER_PASSWORD (từ .env)
fetchsize: 10000 dòng mỗi lượt
```

**Dữ liệu nguồn (phương án C, nhóm chốt ngày 08/12/2026):**
- Dữ liệu Oracle thật (khoảng 1 triệu khách hàng) chỉ nằm trên máy của DE. Buổi demo chạy trên máy này.
- Máy khác dựng mới sẽ có Oracle trống. Để chạy pipeline, máy đó dùng bộ dữ liệu thử do Platform sinh (`infrastructure/testdata/sinh_du_lieu_thu.py`). Bộ này có kết quả kỳ vọng biết trước.
- DE sao lưu Oracle bằng Data Pump (xem 3.2.5).

#### **3.7.3. Cấu hình xử lý dữ liệu CSV**

- File CSV đặt theo quy ước `data/<bảng>/YYYY-MM-DD.csv`, ví dụ `data/customers/2026-11-23.csv`. Ngày trong tên file làm mốc nạp tăng dần: lần sau chỉ đọc file có ngày mới hơn.
- Thư mục `data/` được gắn **chỉ đọc** vào **cả hai nơi**:
  - `airflow-scheduler` (driver): để liệt kê file;
  - `spark-worker` (executor): để đọc nội dung.
  
  Cùng đường dẫn `/opt/airflow/data` ở hai container, vì executor đọc file theo đường dẫn driver gửi xuống.
- Định dạng: có dòng tiêu đề, mã hoá UTF-8 (`src/config/bronze_tables.yaml`).
- File đặt tên sai quy ước bị bỏ qua và ghi cảnh báo.
- `data/` nằm trong `.gitignore`: dữ liệu không đưa lên git.

#### **3.7.4. Cấu hình các thư viện và thành phần phục vụ ETL**

| Thành phần | Nằm ở | Vai trò |
|---|---|---|
| JDK 17 | Image Airflow, Spark | Chạy JVM của Spark |
| `pyspark` 3.5.5 | Image Airflow | API Spark cho Python |
| `iceberg-spark-runtime` 1.6.1 | `/opt/spark-jars` | Đọc/ghi bảng Iceberg |
| `iceberg-aws-bundle` 1.6.1 | `/opt/spark-jars` | Ghi file lên MinIO |
| `ojdbc11` 23.4 | `/opt/spark-jars` | Đọc Oracle |
| `apache-airflow-providers-apache-spark` 5.2.1 | Image Airflow | `SparkSubmitOperator` |
| `trino` 0.328.0 | Image Airflow | DAG đọc Trino (báo cáo) |
| `pyyaml` | Image Airflow | Đọc cấu hình bảng `src/config/*.yaml` |

Jar không được tải lúc chạy (`spark.jars` trỏ vào file có sẵn). Driver tự gửi jar sang executor. Cách cũ (`spark.jars.packages` tải từ Maven) vẫn được ghi trong comment để quay lại khi cần.

#### **3.7.5. Kiểm chứng khả năng kết nối với các nguồn dữ liệu**

| Kiểm tra | Kết quả |
|---|---|
| `platform_check.py` mục 13: user ứng dụng đăng nhập Oracle, có đủ 4 bảng nguồn | PASS (stack chính, 08/12/2026) |
| Trino catalog `oracle` | Theo `rules.json`, tài khoản `hocvien` chỉ được đọc, tài khoản dịch vụ bị chặn (mục 6 đã kiểm việc chặn) |
| Nạp Bronze từ Oracle và CSV, bộ dữ liệu thử | Số dòng Bronze, Silver, quarantine khớp kỳ vọng cho cả hai nguồn, ví dụ sales Oracle 3.003 = 3.000 + 3 dòng lỗi |

Trên máy mới chưa có dữ liệu Oracle, mục 13 báo FAIL. Đây là kết quả đúng kỳ vọng theo phương án C.

### **3.8. Triển khai Apache Airflow**

**Mục tiêu:** tự động chạy pipeline theo lịch, đúng thứ tự, có thử lại và có báo lỗi.

#### **3.8.1. Kiến trúc triển khai Airflow**

Cả bốn container dùng chung image `lakehouse-airflow:2.9.3`, nhưng mỗi container một vai trò:

| Container | Vai trò | Chạy |
|---|---|---|
| `airflow-init` | Tạo/nâng cấp schema DB, tạo pool `spark`, tạo tài khoản admin | Một lần, rồi thoát |
| `airflow-webserver` | Giao diện web (cổng 8083) | Luôn chạy |
| `airflow-scheduler` | Đọc DAG, lập lịch, chạy task, **chứa Spark driver** | Luôn chạy |
| `airflow-log-cleanup` | Xoá log task cũ hơn 30 ngày | Một lần mỗi lần bật stack, hoặc gọi tay |

```
                 PostgreSQL (DB airflow)
                   ^            ^
                   |            |
 trình duyệt ─> webserver    scheduler ──> LocalExecutor ──> task
   :8083        (đọc DB)     (ghi DB)                         └─ spark-submit ─> Spark
                                 ^
                 dags/, plugins/, src/ (gắn từ repo)
```

#### **3.8.2. Cấu hình các thành phần và Executor**

| Cấu hình | Giá trị | Lý do |
|---|---|---|
| `AIRFLOW__CORE__EXECUTOR` | `LocalExecutor` | Task chạy ngay trong container scheduler. Một máy thì không cần Celery hay Kubernetes |
| `AIRFLOW__SCHEDULER__PARSING_PROCESSES` | `1` | Phân tích DAG tuần tự. Khi dựng mới, 2 tiến trình song song cùng ghi một Dataset gây lỗi trùng khoá |
| `AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER` | `True` | Mỗi task một tiến trình Python mới, tránh cảnh báo `fork()` của Python 3.12 |
| `AIRFLOW__WEBSERVER__WORKERS` | `2` | Mặc định 4 tiến trình tốn khoảng 1,2 GB; 2 là đủ |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | `false` | Không nạp DAG mẫu |
| `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK` | `true` | Scheduler mở `/health` (cổng 8974, chỉ trong container) cho healthcheck |
| `AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE` | `Asia/Ho_Chi_Minh` | Giao diện hiển thị giờ Việt Nam |

**Tắt êm khi dừng:** webserver và scheduler chạy qua `dumb-init --single-child`. Khi dừng, chỉ tiến trình chính nhận tín hiệu, rồi tự đóng các tiến trình con theo đúng thứ tự. Trước khi sửa, mỗi lần dừng đều có lỗi `Executor.end` và `BrokenPipeError`.

#### **3.8.3. Cấu hình Metadata Database**

- Airflow lưu trạng thái (DAG run, task, connection, variable) trong database `airflow` trên Postgres, user `airflow`.
- **Chuỗi kết nối sinh bằng script:** `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD` gọi `infrastructure/airflow/config/render_db_conn.py`. Script mã hoá mật khẩu trước khi ghép chuỗi:

```python
password = quote_plus(os.environ["AIRFLOW_DB_PASSWORD"])
print(f"postgresql+psycopg2://airflow:{password}@postgres:5432/airflow", end="")
```

  Nếu ghép thẳng trong YAML, mật khẩu có ký tự `@` hay `:` sẽ làm hỏng chuỗi kết nối. Nhóm đã gặp lỗi thật: `could not translate host name`.
- `airflow-init` chạy `airflow db migrate` mỗi lần bật stack. Schema đã mới thì lệnh không làm gì.

#### **3.8.4. Thiết lập môi trường thực thi Spark Job**

| Thành phần | Cấu hình |
|---|---|
| Cấu hình Spark | `SPARK_CONF_DIR=/opt/spark/conf`, gắn từ `infrastructure/spark/conf` |
| Kết nối tới cụm | Connection `spark_default` = `spark://spark-master:7077` |
| Hàng đợi | Pool `spark` 1 slot (kiểm 08/12: `spark 1 Worker Spark 2 core: chay lan luot`) |
| Jar | `/opt/spark-jars` trong image |
| Dữ liệu CSV | `data/` gắn chỉ đọc tại `/opt/airflow/data` |
| Khoá MinIO | Khối `x-s3-env` |
| Khởi động | Scheduler chỉ bật khi `iceberg-rest` và `spark-master` đã `healthy` |

#### **3.8.5. Quản lý Connections và biến cấu hình**

**Connection khai báo bằng biến môi trường `AIRFLOW_CONN_*`**, không tạo tay trên giao diện. Dựng lại máy là có ngay, không phải nhớ bước nào.

| Connection | Trỏ tới | Ghi chú |
|---|---|---|
| `spark_default` | `spark://spark-master:7077` | Gửi job Spark |
| `trino_default` | `trino:8443`, user `airflow_service` | HTTPS; tin CA tại `TRINO_CA_CERT=/opt/airflow/trino-ca/ca.crt`; mật khẩu từ `${TRINO_AIRFLOW_PASSWORD}` |
| `smtp_default` | `mailpit:1025` | Email báo task thành công/thất bại tới hộp thư nội bộ Mailpit (`http://localhost:8025`) |

**Bảo vệ bí mật trong Airflow:**
- **Fernet key bắt buộc** (`AIRFLOW__CORE__FERNET_KEY`). Airflow dùng key này mã hoá mật khẩu của Connection và Variable trước khi lưu vào Postgres. Thiếu key, Compose dừng ngay và báo lỗi.
- `AIRFLOW__WEBSERVER__SECRET_KEY` ký phiên đăng nhập web.
- Mật khẩu admin được truyền qua biến môi trường và đọc lúc chạy, không nằm trong nội dung lệnh khởi tạo.

#### **3.8.6. Kiểm chứng khả năng điều phối Task**

| Kiểm tra | Kết quả |
|---|---|
| Webserver và scheduler `healthy` | Đạt (`platform_check.py` mục 1: 19/19 đúng trạng thái) |
| DAG nạp không lỗi (`airflow dags list-import-errors`) | Không có lỗi; 9 DAG: `bronze`, `silver`, `gold`, `full_pipeline_DAG`, `customers_pipeline`, `products_pipeline`, `stores_pipeline`, `sales_pipeline`, `alert_smoke_test` |
| Pipeline đầy đủ chạy theo thứ tự | `full_pipeline_DAG` `success` (3.5.6) |
| Email cảnh báo | Mailpit nhận email của Airflow, không có cảnh báo SMTP |
| Log task | Mỗi task có log riêng trong `infrastructure/airflow/logs`; `platform_check.py` mục 12 theo dõi dung lượng (100 MB, ngưỡng 1 GB) |

### **3.9. Tích hợp và kiểm chứng nền tảng**

**Mục tiêu:** chứng minh các dịch vụ không chỉ chạy riêng lẻ, mà phối hợp đúng như một hệ thống.

#### **3.9.1. Ma trận kết nối giữa các dịch vụ**

| Từ | Tới | Địa chỉ trong mạng Docker | Giao thức | Xác thực |
|---|---|---|---|---|
| Airflow scheduler | Spark master | `spark-master:7077` | Spark RPC | Không (cổng không mở ra ngoài) |
| Spark (driver, executor) | Iceberg REST | `iceberg-rest:8181` | HTTP REST | Không (cổng không mở ra ngoài) |
| Spark, Trino, Iceberg REST | MinIO | `minio:9000` | S3 | Khoá user ứng dụng `lakehouse-rw` |
| Spark executor | Oracle | `oracle-db:1521/XEPDB1` | JDBC | User ứng dụng Oracle |
| Iceberg REST | PostgreSQL | `postgres:5432/iceberg_catalog_lakehouse` | JDBC | User `iceberg` |
| Airflow | PostgreSQL | `postgres:5432/airflow` | PostgreSQL | User `airflow` |
| Superset | PostgreSQL | `postgres:5432/superset` | PostgreSQL | User `superset` |
| Superset | Trino | `trino:8443` | **HTTPS** | `superset_service` + CA |
| Airflow (DAG báo cáo) | Trino | `trino:8443` | **HTTPS** | `airflow_service` + CA |
| Trino | Oracle | `oracle-db:1521/XEPDB1` | JDBC | User ứng dụng Oracle |
| Superset worker, beat | Redis | `redis:6379` | Redis | Mật khẩu `${REDIS_PASSWORD}` |
| Airflow, Superset | Mailpit | `mailpit:1025` | SMTP | Không (hộp thư nội bộ) |
| `pg-backup` | PostgreSQL | `postgres:5432` | PostgreSQL | Tài khoản quản trị Postgres |

#### **3.9.2. Kiểm tra khả năng tương tác giữa Spark, Trino và Catalog**

Luồng kiểm tra: **Spark ghi** bảng qua catalog → **catalog** lưu con trỏ trong Postgres, file nằm trên MinIO → **Trino đọc** cùng bảng qua cùng catalog.

```
Spark ──CREATE/MERGE──> lakehouse.gold.fact_sales ──> REST Catalog ──> Postgres + MinIO
                                                          ^
Trino ──SELECT──────────> iceberg.gold.fact_sales ────────┘
```

Kết quả: pipeline Spark ghi đủ 5 bảng gold. Ngay sau đó Trino đọc được cả 5 bảng mà không cần khai báo thêm gì (bảng ở 3.6.5). Catalog là điểm chung duy nhất: Spark và Trino không biết đến nhau.

#### **3.9.3. Kiểm tra tính nhất quán dữ liệu giữa các Engine**

Đếm số dòng cùng một bảng bằng hai engine trên stack chính, ngày 08/12/2026:
- **Spark:** job chỉ đọc chạy chế độ local; không chiếm pool, không ghi gì.
- **Trino:** `platform_check.py` mục 5.

| Bảng gold | Spark (`lakehouse.gold.*`) | Trino (`iceberg.gold.*`) | Khớp |
|---|---|---|---|
| `fact_sales` | 1.000.000 | 1.000.000 | Có |
| `dim_customers` | 1.009.846 | 1.009.846 | Có |
| `dim_products` | 34.285 | 34.285 | Có |
| `dim_stores` | 599 | 599 | Có |
| `dim_date` | 7.305 | 7.305 | Có |

Hai engine đọc cùng snapshot của cùng bảng Iceberg, nên kết quả trùng khớp tuyệt đối.

Ngoài ra, script `infrastructure/scripts/doi_soat_du_lieu_thu.py` đối chiếu từng tầng với kết quả kỳ vọng của bộ dữ liệu thử: số dòng, mã lỗi chất lượng, tổng `quantity`, không trùng khoá. Kết quả ở 3.9.5.

#### **3.9.4. Kiểm tra khả năng duy trì dữ liệu sau khi khởi động lại**

| Kiểm tra | Cách làm | Kết quả |
|---|---|---|
| Dừng toàn bộ stack (08/12/2026) | `docker compose stop` | Khoảng 10 giây; 14 container thoát mã 0, 5 container thoát mã 143 (dừng bình thường); không container nào bị buộc dừng (137); Oracle ghi `ORACLE instance shut down` |
| Bật lại | `docker compose start` | Ổn định sau 177 giây; quét log khung dừng và khởi động: 0 dòng lạ |
| Dữ liệu còn nguyên | `platform_check.py` trước và sau | Gold `fact_sales` vẫn 1.000.000, `dim_customers` vẫn 1.009.846; 13/13 PASS |
| Chạy lại pipeline sau khởi động | Chạy lại cùng dữ liệu | Không tạo snapshot mới, không nhân đôi dòng (3.5.6) |

Dữ liệu còn nguyên vì mọi thứ cần giữ đều nằm trong volume (3.2.5). Container chỉ là phần chạy.

#### **3.9.5. Tổng hợp kết quả triển khai nền tảng**

**Script nghiệm thu một lệnh:** `python infrastructure/scripts/platform_check.py`. Script chỉ đọc, không ghi gì. Kết quả trên stack chính ngày 08/12/2026:

| # | Mục kiểm tra | Kết quả |
|---|---|---|
| 1 | 19 service đúng trạng thái (healthy / đã thoát 0) | PASS |
| 2 | MinIO có bucket `lakehouse`, bật versioning | PASS |
| 3 | Iceberg REST trả danh sách namespace | PASS |
| 4 | Spark có worker ALIVE | PASS |
| 5 | Trino đọc 5 bảng gold qua HTTPS + CA | PASS |
| 6 | Trino chặn `airflow_service` đọc Oracle | PASS |
| 7 | Trino từ chối kết nối thiếu CA | PASS |
| 8 | Superset SQL Lab đọc `fact_sales`, bị chặn Oracle | PASS |
| 9 | Có bản sao lưu Postgres trong 36 giờ | PASS |
| 10 | Chứng chỉ TLS Trino còn hạn hơn 30 ngày | PASS |
| 11 | RAM cấp cho Docker từ 7,5 GB | PASS (11,7 GB) |
| 12 | Dung lượng log Airflow dưới 1 GB | PASS (100 MB) |
| 13 | Oracle nguồn: user ứng dụng đăng nhập được, đủ 4 bảng | PASS |
| | **Tổng** | **13/13 PASS** |

**Kiểm tra log:** script `quet_log.py` đọc log của mọi service, alert log Oracle và log task Airflow. Mỗi dòng cảnh báo hay lỗi phải nằm trong danh sách đã được giải thích (`canh_bao_chap_nhan.txt`); có dòng lạ thì kết quả là KHÔNG ĐẠT. Kết quả trên stack chính từ lúc bật lại: **ĐẠT, 0 dòng lạ**.

**Đối chiếu với yêu cầu đề bài:**

| Hạng mục đề bài | Đáp ứng | Mục |
|---|---|---|
| Tất cả container cần thiết hoạt động | 19/19 đúng trạng thái | 3.2, 3.9.5 |
| MinIO có bucket `lakehouse` | Có, kèm versioning và user ứng dụng | 3.3 |
| Có Bronze, Silver, Gold | Có, kèm `quarantine` và `audit` | 3.3.3 |
| Tạo được bảng Iceberg | Có, qua REST Catalog | 3.4 |
| Spark chạy thành công pipeline | Có | 3.5.6 |
| Trino truy vấn được bảng Iceberg | Có, qua HTTPS và có phân quyền | 3.6.5 |
| Chạy lại không nhân đôi dữ liệu | Có, 0 snapshot mới khi chạy lại | 3.5.6, 3.9.4 |

**Hạn chế còn mở** (ghi đúng thực tế):
- Đối soát bộ dữ liệu thử đạt 39/42 mục. Ba mục lệch đều do DAG `gold` chưa build bảng `gold.dim_customers`. Đây là việc của DataOps; bản sửa đang chờ hoàn thiện. Trên stack chính, bảng này có dữ liệu từ lần chạy trước.
- Mỗi task bronze còn một cảnh báo `IngestOperator.execute cannot be called outside TaskInstance!` từ mã của DataOps. Đã bàn giao, kèm cách sửa đã kiểm.
- Máy 12 GB chạy được nhưng phải dùng swap khi Spark chạy, và log Oracle có cảnh báo về swap. Cấu hình khuyến nghị là máy 16 GB.

### **3.10. Triển khai Apache Superset**

**Mục tiêu:** cung cấp công cụ mở rộng của nhóm, Superset SQL Lab, để người dùng nghiệp vụ truy vấn dữ liệu Gold một cách an toàn.

#### **3.10.1. Vai trò và mô hình triển khai**

- **Vai trò:** Superset là công cụ mở rộng mà đề bài giao cho nhóm 5. Đề bài ghi chú "bỏ dashboard". Nhóm dùng **SQL Lab**: viết truy vấn, xem kết quả, lưu truy vấn.
- **Thành phần:**

| Container | Vai trò |
|---|---|
| `superset-init` | `superset db upgrade`, tạo admin, `superset init`; chạy một lần |
| `superset` | Web và SQL Lab, cổng 8088 |
| `redis` (Valkey), `superset-worker`, `superset-beat` | Hàng đợi và lịch chạy cho Alerts & Reports (xem 3.10.4) |

- **Mạng:** chỉ nằm trong `bi_net`, nên chỉ thấy Trino, Postgres (DB `superset`) và Mailpit (xem 3.2.4).

#### **3.10.2. Xây dựng image và cấu hình**

**Image `lakehouse-superset:3.1.0`** thêm vào image gốc:
- `trino==0.340.0` và `sqlalchemy-trino==0.5.0`: driver để Superset nói chuyện với Trino. Image gốc không có.
- `google-auth==2.45.0`: image gốc có sẵn driver Google Sheets nhưng thiếu thư viện này, nên mỗi lần liệt kê driver Superset báo lỗi. Bản 2.45.0 được chọn vì các bản mới hơn in cảnh báo Python 3.9 hết hỗ trợ.
- Thêm `exec` trước `gunicorn` trong script chạy: Superset nhận tín hiệu dừng và tắt êm, không bị buộc dừng.

**`superset_config.py`** (gắn vào `/app/pythonpath`, Superset tự nạp):

| Cấu hình | Ý nghĩa |
|---|---|
| `SECRET_KEY` | Lấy từ `${SUPERSET_SECRET_KEY}`; mã hoá mật khẩu các kết nối database lưu trong Superset |
| `SQLALCHEMY_DATABASE_URI` | DB metadata `superset` trên Postgres |
| `DBS_AVAILABLE_DENYLIST = {"gsheets": ...}` | Không cho tạo kết nối Google Sheets (ra Internet, dự án không dùng) |
| `RATELIMIT_STORAGE_URI` | Bộ đếm giới hạn đăng nhập sai lưu trên Redis, dùng chung cho mọi tiến trình web |
| `SMTP_HOST = "mailpit"` | Email gửi vào hộp thư nội bộ |

Lưu ý: `SUPERSET_DB_PASSWORD` không được chứa `@ : / ? #`. Công cụ nâng cấp schema của Superset tự ghép lại chuỗi kết nối và không mã hoá mật khẩu, nên ký tự đặc biệt sẽ làm hỏng chuỗi.

#### **3.10.3. Kết nối Trino an toàn**

Superset chỉ có **một** kết nối dữ liệu:

```
trino://superset_service@trino:8443/iceberg
  + mật khẩu của superset_service
  + chứng chỉ CA của Trino (root certificate)
  + bật "Expose in SQL Lab"
```

- Tạo kết nối tự động bằng `python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env`. Script đọc mật khẩu từ file env và không in ra màn hình. Đã có kết nối thì bỏ qua, chạy lại vẫn an toàn.
- **Vì sao chỉ đi qua Trino:** Superset không kết nối thẳng MinIO hay Oracle. Mọi truy vấn đi qua Trino, nên chịu đủ ba lớp bảo vệ: mã hoá HTTPS, đăng nhập và phân quyền (3.6.2). Người dùng SQL Lab chỉ **đọc** được bảng lakehouse, không sửa được dữ liệu và không đọc được dữ liệu cá nhân ở Oracle nguồn.

#### **3.10.4. Thành phần Alerts & Reports**

- **Thành phần:**
  - `redis` (image Valkey 8.1.9, bản mã nguồn mở tương thích Redis) làm hàng đợi;
  - `superset-worker` (Celery, 2 tiến trình) chạy việc;
  - `superset-beat` đặt lịch;
  - email gửi qua Mailpit.
- **Bảo mật Redis:** bắt buộc mật khẩu `${REDIS_PASSWORD}`. Mật khẩu ghi vào file cấu hình quyền 600 trong container, không nằm trên dòng lệnh, nên không lộ qua danh sách tiến trình.
- **Trạng thái:** SQL Lab không cần ba service này. Chúng phục vụ tính năng gửi cảnh báo và báo cáo định kỳ của DataOps. Nhóm đang thống nhất có tiếp tục dùng tính năng này không. Nếu không, có thể gỡ cả ba để tiết kiệm khoảng 1,75 GB giới hạn RAM.

#### **3.10.5. Kiểm chứng**

| Kiểm tra | Kết quả (08/12/2026) |
|---|---|
| `superset` `healthy` (`GET /health`) | Đạt |
| `platform_check.py` mục 8: đăng nhập bằng `superset_service`, truy vấn `iceberg.gold.fact_sales` | PASS: đọc được 1.000.000 dòng |
| Cùng tài khoản thử đọc catalog `oracle` | Bị chặn, đúng thiết kế |
| Danh sách loại database trên giao diện | Có Trino; không có Google Sheets; không còn lỗi driver trong log |

Hướng dẫn dùng SQL Lab cho người dùng cuối: `docs/luong-superset-chi-tiet.md`.

## **CHƯƠNG 4\. THIẾT KẾ VÀ XÂY DỰNG DATA PIPELINE**

### **4.1. Thiết kế tổng thể Data Pipeline**

* 4.1.1. Phân chia các giai đoạn xử lý dữ liệu  
* 4.1.2. Thiết kế luồng dữ liệu đầu vào và đầu ra  
* 4.1.3. Chiến lược Full Load và Incremental Load  
* 4.1.4. Thiết kế Batch Processing  
* 4.1.5. Quản lý trạng thái và Metadata xử lý

### **4.2. Thiết kế và quản lý bảng Apache Iceberg**

* 4.2.1. Quy tắc đặt tên Catalog, Namespace và Table  
* 4.2.2. Thiết kế Schema và kiểu dữ liệu  
* 4.2.3. Ánh xạ kiểu dữ liệu giữa các hệ thống  
* 4.2.4. Chiến lược phân vùng dữ liệu  
* 4.2.5. Lựa chọn định dạng lưu trữ và thuộc tính bảng  
* 4.2.6. Cơ chế quản lý Snapshot và Metadata  
* 4.2.7. Chiến lược ghi và cập nhật dữ liệu  
* 4.2.8. Cơ chế thay đổi Schema

### **4.3. Xây dựng Data Ingestion Pipeline – Oracle và CSV đến Bronze**

#### **4.3.1. Thiết kế tầng Bronze**

* Mục tiêu và phạm vi lưu trữ  
* Danh sách bảng và cấu trúc dữ liệu  
* Nguyên tắc lưu trữ dữ liệu nguồn  
* Các trường Metadata phục vụ theo dõi quá trình nạp

#### **4.3.2. Thiết kế kiến trúc Ingestion**

* Mô hình tiếp nhận dữ liệu từ các nguồn  
* Cơ chế cấu hình theo bảng dữ liệu  
* Các bước Extract, Validate và Load

#### **4.3.3. Tiếp nhận dữ liệu từ Oracle**

* Thiết lập kết nối Oracle  
* Cơ chế trích xuất dữ liệu  
* Đọc dữ liệu theo phân vùng hoặc batch  
* Ánh xạ kiểu dữ liệu nguồn

#### **4.3.4. Tiếp nhận dữ liệu từ CSV**

* Quy ước tổ chức file dữ liệu  
* Cơ chế phát hiện file mới  
* Đọc và chuẩn hóa dữ liệu đầu vào  
* Kiểm tra cấu trúc và kiểu dữ liệu

#### **4.3.5. Xây dựng cơ chế Full Load và Incremental Load**

* Khởi tạo dữ liệu ban đầu  
* Xác định tiêu chí nhận diện dữ liệu thay đổi  
* Quản lý Watermark  
* Xử lý dữ liệu mới và dữ liệu cập nhật theo phạm vi hỗ trợ

#### **4.3.6. Ghi dữ liệu vào Bronze bằng Spark và Iceberg**

* Khởi tạo và truy cập bảng Iceberg  
* Chuẩn bị dữ liệu đầu vào  
* Thực hiện ghi dữ liệu  
* Quản lý trạng thái sau khi ghi

#### **4.3.7. Đảm bảo tính nhất quán khi Ingestion**

* Kiểm soát dữ liệu trùng lặp  
* Cơ chế xử lý khi chạy lại batch  
* Xử lý khi quá trình nạp bị gián đoạn

#### **4.3.8. Kết quả triển khai Ingestion**

* Danh sách bảng Bronze  
* Thống kê số lượng bản ghi nguồn và đích  
* Kết quả đối soát  
* Thời gian và trạng thái thực thi

### **4.4. Xây dựng Data Processing Pipeline – Bronze đến Silver**

#### **4.4.1. Thiết kế tầng Silver**

* Mục tiêu chuẩn hóa và hợp nhất dữ liệu  
* Danh sách bảng và cấu trúc dữ liệu  
* Quy tắc chuyển đổi dữ liệu  
* Thiết kế khóa định danh và quan hệ dữ liệu

#### **4.4.2. Thiết kế Spark Application**

* Kiến trúc xử lý dữ liệu  
* Cơ chế đọc và ghi bảng Iceberg  
* Quản lý cấu hình và tham số thực thi

#### **4.4.3. Extract – Đọc dữ liệu từ Bronze**

* Truy cập dữ liệu Bronze  
* Xác định phạm vi dữ liệu xử lý  
* Lọc dữ liệu theo batch

#### **4.4.4. Transform – Làm sạch và chuẩn hóa**

* Chuẩn hóa tên cột và kiểu dữ liệu  
* Xử lý giá trị NULL và dữ liệu thiếu  
* Xử lý bản ghi trùng lặp  
* Chuẩn hóa dữ liệu sai định dạng  
* Áp dụng quy tắc nghiệp vụ  
* Kiểm tra tính toàn vẹn tham chiếu  
* Phân loại dữ liệu hợp lệ và không hợp lệ

#### **4.4.5. Load – Ghi dữ liệu vào Silver**

* Chiến lược ghi dữ liệu theo từng bảng  
* Cơ chế Append và MERGE  
* Quản lý dữ liệu cập nhật và xóa  
* Quản lý SCD Type 2 đối với các thực thể áp dụng  
* Lưu trữ dữ liệu không hợp lệ vào Quarantine

#### **4.4.6. Đảm bảo tính nhất quán và Idempotency**

* Quản lý khóa định danh  
* Kiểm soát điều kiện cập nhật  
* Xử lý chạy lại batch  
* Xử lý dữ liệu đến muộn nếu có

#### **4.4.7. Tối ưu quá trình xử lý Spark**

* Tối ưu đọc và lọc dữ liệu  
* Quản lý Partition và Shuffle  
* Tối ưu Join và Transformation  
* Quản lý tài nguyên xử lý

#### **4.4.8. Kết quả triển khai Silver**

* Danh sách bảng Silver và Quarantine  
* Kết quả làm sạch và chuẩn hóa  
* Thống kê bản ghi hợp lệ và không hợp lệ  
* Kết quả kiểm tra tính toàn vẹn dữ liệu

### **4.5. Xây dựng Data Transformation Pipeline – Silver đến Gold**

#### **4.5.1. Thiết kế mô hình dữ liệu Gold**

* Mục tiêu khai thác dữ liệu  
* Xác định Grain  
* Thiết kế Dimension và Fact  
* Thiết kế khóa và quan hệ giữa các bảng  
* Sơ đồ mô hình dữ liệu Gold

#### **4.5.2. Thiết kế quy trình chuyển đổi dữ liệu**

* Kiến trúc Spark Application  
* Xác định dữ liệu đầu vào từ Silver  
* Xác định thứ tự và quan hệ phụ thuộc giữa các bảng  
* Tổ chức các bước chuyển đổi

#### **4.5.3. Xây dựng Dimension Table**

* Logic chuyển đổi dữ liệu Dimension  
* Ánh xạ Business Key và Surrogate Key  
* Xử lý dữ liệu lịch sử từ Silver  
* Chiến lược cập nhật Dimension

#### **4.5.4. Xây dựng Fact Table**

* Xác định Grain và khóa của Fact  
* Kết hợp dữ liệu từ các bảng Dimension  
* Xử lý các chỉ số nghiệp vụ  
* Đảm bảo tính nhất quán giữa Fact và Dimension

#### **4.5.5. Xây dựng mô hình khai thác dữ liệu**

* Tổ chức Data Mart  
* Xây dựng các bảng tổng hợp  
* Ánh xạ chỉ số với yêu cầu nghiệp vụ

#### **4.5.6. Chiến lược ghi và cập nhật dữ liệu Gold**

* Chiến lược ghi dữ liệu theo từng loại bảng  
* Cơ chế cập nhật dữ liệu Incremental  
* Quản lý Watermark  
* Đảm bảo tính nhất quán khi chạy lại

#### **4.5.7. Kết quả triển khai Gold**

* Danh sách Dimension và Fact  
* Sơ đồ mô hình dữ liệu  
* Kết quả đối soát dữ liệu nghiệp vụ  
* Thống kê số lượng bản ghi và thời gian xử lý

### **4.6. Khai thác và truy vấn dữ liệu**

* 4.6.1. Truy vấn dữ liệu trên các tầng Medallion bằng Trino  
* 4.6.2. Xây dựng truy vấn phục vụ phân tích nghiệp vụ  
* 4.6.3. Truy vấn kết hợp nhiều bảng dữ liệu  
* 4.6.4. Khai thác dữ liệu thông qua Apache Superset  
* 4.6.5. Đánh giá khả năng truy vấn và khai thác dữ liệu

## **CHƯƠNG 5\. ĐIỀU PHỐI VÀ VẬN HÀNH HỆ THỐNG DATAOPS**

### **5.1. Thiết kế mô hình vận hành Pipeline**

* 5.1.1. Quy trình vận hành End-to-End  
* 5.1.2. Phân chia các giai đoạn và điểm kiểm soát  
* 5.1.3. Quản lý trạng thái thực thi Pipeline  
* 5.1.4. Nguyên tắc đảm bảo độ tin cậy

### **5.2. Điều phối Pipeline với Apache Airflow**

* 5.2.1. Thiết kế kiến trúc DAG  
* 5.2.2. Tổ chức Task và quan hệ phụ thuộc  
* 5.2.3. Điều phối Ingestion Pipeline  
* 5.2.4. Điều phối Spark ETL  
* 5.2.5. Quản lý tham số và lịch thực thi  
* 5.2.6. Cơ chế chạy thủ công và Backfill  
* 5.2.7. Kết quả thực thi Pipeline trên Airflow

### **5.3. Kiểm soát chất lượng dữ liệu**

* 5.3.1. Chiến lược kiểm soát Data Quality  
* 5.3.2. Các tiêu chí đánh giá chất lượng dữ liệu  
* 5.3.3. Kiểm tra chất lượng tại tầng Bronze  
* 5.3.4. Kiểm tra chất lượng tại tầng Silver  
* 5.3.5. Kiểm tra chất lượng tại tầng Gold  
* 5.3.6. Đối soát dữ liệu giữa các tầng  
* 5.3.7. Xử lý dữ liệu không đạt yêu cầu

### **5.4. Logging và Monitoring**

* 5.4.1. Quản lý Log và Audit Metadata  
* 5.4.2. Theo dõi trạng thái hạ tầng và dịch vụ  
* 5.4.3. Theo dõi quá trình Ingestion và Spark Job  
* 5.4.4. Theo dõi trạng thái DAG và Task  
* 5.4.5. Theo dõi chỉ số Data Quality và hiệu năng  
* 5.4.6. Cơ chế cảnh báo sự cố nếu được triển khai

### **5.5. Quản lý lỗi và khôi phục Pipeline**

* 5.5.1. Phân loại lỗi trong hệ thống  
* 5.5.2. Cơ chế Retry và Timeout  
* 5.5.3. Xử lý lỗi tại từng giai đoạn  
* 5.5.4. Chạy lại Task và Pipeline thất bại  
* 5.5.5. Đảm bảo tính nhất quán sau khi khôi phục  
* 5.5.6. Quản lý trạng thái Incremental Load khi xảy ra lỗi

### **5.6. Bảo trì và quản lý vòng đời dữ liệu**

* 5.6.1. Quản lý Snapshot và Metadata Iceberg  
* 5.6.2. Kiểm soát Small Files  
* 5.6.3. Compaction và tối ưu Data Files  
* 5.6.4. Quản lý Snapshot và Orphan Files  
* 5.6.5. Quản lý dung lượng Object Storage

### **5.7. Quản lý thay đổi và phiên bản**

* 5.7.1. Quản lý Source Code và cấu hình  
* 5.7.2. Quy trình thay đổi Data Pipeline  
* 5.7.3. Kiểm thử trước khi triển khai thay đổi  
* 5.7.4. Quản lý phiên bản và phương án Rollback

## **CHƯƠNG 6\. KIỂM THỬ VÀ ĐÁNH GIÁ KẾT QUẢ TRIỂN KHAI**

### **6.1. Phương pháp và phạm vi kiểm thử**

* 6.1.1. Mục tiêu kiểm thử  
* 6.1.2. Môi trường và dữ liệu kiểm thử  
* 6.1.3. Thiết kế kịch bản kiểm thử  
* 6.1.4. Tiêu chí đánh giá kết quả

### **6.2. Kiểm thử nền tảng dữ liệu**

* 6.2.1. Kiểm thử trạng thái hoạt động của dịch vụ  
* 6.2.2. Kiểm thử kết nối giữa các thành phần  
* 6.2.3. Kiểm thử khả năng đọc và ghi Object Storage  
* 6.2.4. Kiểm thử quản lý bảng Iceberg thông qua REST Catalog  
* 6.2.5. Kiểm thử khả năng truy cập dữ liệu giữa Spark và Trino

### **6.3. Kiểm thử Data Pipeline End-to-End**

* 6.3.1. Kiểm thử Full Load dữ liệu ban đầu  
* 6.3.2. Kiểm thử Ingestion từ Oracle và CSV vào Bronze  
* 6.3.3. Kiểm thử xử lý Bronze đến Silver  
* 6.3.4. Kiểm thử chuyển đổi Silver đến Gold  
* 6.3.5. Kiểm thử truy vấn và khai thác dữ liệu  
* 6.3.6. Tổng hợp kết quả thực thi toàn bộ Pipeline

### **6.4. Kiểm thử Incremental Load và Idempotency**

* 6.4.1. Kịch bản nạp dữ liệu mới  
* 6.4.2. Kịch bản cập nhật dữ liệu nguồn  
* 6.4.3. Kịch bản chạy lại cùng một batch  
* 6.4.4. Kiểm tra trùng lặp sau khi chạy lại  
* 6.4.5. Kiểm tra tính nhất quán dữ liệu giữa các lần thực thi

### **6.5. Kiểm thử chất lượng dữ liệu**

* 6.5.1. Kiểm thử Completeness  
* 6.5.2. Kiểm thử Uniqueness  
* 6.5.3. Kiểm thử Validity  
* 6.5.4. Kiểm thử Consistency  
* 6.5.5. Kiểm thử Referential Integrity  
* 6.5.6. Kiểm thử xử lý dữ liệu không hợp lệ  
* 6.5.7. Tổng hợp kết quả Data Quality

### **6.6. Kiểm thử xử lý và phục hồi sự cố**

* 6.6.1. Kịch bản lỗi kết nối nguồn dữ liệu  
* 6.6.2. Kịch bản thất bại trong quá trình ETL  
* 6.6.3. Kịch bản Retry và chạy lại Task  
* 6.6.4. Kịch bản khởi động lại dịch vụ  
* 6.6.5. Kiểm tra dữ liệu sau phục hồi

### **6.7. Đánh giá hiệu năng hệ thống**

* 6.7.1. Khối lượng dữ liệu xử lý  
* 6.7.2. Thời gian thực thi Ingestion  
* 6.7.3. Hiệu năng xử lý Spark ETL  
* 6.7.4. Hiệu năng truy vấn Trino  
* 6.7.5. Mức sử dụng tài nguyên hệ thống  
* 6.7.6. Các điểm nghẽn và giới hạn của hệ thống

### **6.8. Tổng hợp kết quả triển khai**

* 6.8.1. Kết quả xây dựng Data Platform  
* 6.8.2. Kết quả xây dựng Data Pipeline  
* 6.8.3. Kết quả triển khai DataOps  
* 6.8.4. Đánh giá mức độ đáp ứng yêu cầu  
* 6.8.5. Ma trận đối chiếu yêu cầu và minh chứng triển khai

## **CHƯƠNG 7\. KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN**

### **7.1. Tổng kết kết quả thực hiện**

* 7.1.1. Các mục tiêu đã hoàn thành  
* 7.1.2. Các kết quả kỹ thuật đạt được  
* 7.1.3. Giá trị của nền tảng dữ liệu đã xây dựng

### **7.2. Đánh giá giải pháp triển khai**

* 7.2.1. Ưu điểm của kiến trúc  
* 7.2.2. Đánh đổi trong lựa chọn công nghệ  
* 7.2.3. Khả năng bảo trì và mở rộng

### **7.3. Hạn chế của hệ thống**

* 7.3.1. Hạn chế về hạ tầng và tài nguyên  
* 7.3.2. Hạn chế về xử lý và quản lý dữ liệu  
* 7.3.3. Hạn chế về giám sát và vận hành

### **7.4. Hướng phát triển**

* 7.4.1. Mở rộng hạ tầng và khả năng xử lý phân tán  
* 7.4.2. Tích hợp CDC và Real-time Data Processing  
* 7.4.3. Hoàn thiện CI/CD cho Data Pipeline  
* 7.4.4. Nâng cao Data Observability và Data Governance  
* 7.4.5. Hoàn thiện High Availability và Disaster Recovery  
* 7.4.6. Mở rộng các ứng dụng khai thác dữ liệu

### **7.5. Bài học kinh nghiệm**

