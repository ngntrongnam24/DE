"""Pipeline tổng hợp (Medallion Architecture): Bronze -> Silver -> Gold cho cả 4 bảng.

Gom 4 DAG riêng lẻ (customers, products, stores, sales) thành 1 DAG duy nhất `full_pipeline_DAG`
với 3 TaskGroup theo từng tầng dữ liệu:
    1. bronze: Nạp dữ liệu thô từ Oracle & CSV vào tầng Bronze cho cả 4 bảng.
    2. silver: Làm sạch, kiểm tra DQ (src/config/dq_rules.yaml), áp dụng SCD2/SCD1.
               - 3 bảng master (customers, products, stores) chạy trước.
               - sales chạy sau vì cần tra mã tham chiếu trên Silver của 3 bảng master (DQ-05).
    3. gold:   Tạo các bảng chiều (dim) và bảng sự kiện (fact) phục vụ báo cáo/serving.
               - dim_products, dim_stores chạy ngay sau silver tương ứng.
               - dim_date -> fact_sales -> dim_customers chạy tuần tự sau silver_sales
                 (vì fact_sales cần đủ các dim, còn dim_customers tính phân khúc BR-12 từ fact_sales).

Lưu ý vận hành:
    - Mọi Spark job đều dùng chung pool="spark" (1 slot trong dag_common.py), nên các task cùng tầng
      sẽ xếp hàng chạy tuần tự để không quá tải Spark worker.
    - Cuối pipeline gọi done_task("sales", "gold") để phát Dataset `lakehouse://gold`,
      giúp DAG `daily_report` tự động chạy sau khi full_pipeline_DAG hoàn tất.
"""

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from dag_common import DAG_ARGS, bronze_task, done_task, gold_task, silver_task


with DAG(
    dag_id="full_pipeline_DAG",
    schedule="@daily",
    tags=["medallion", "full_pipeline", "bronze", "silver", "gold"],
    doc_md=__doc__,
    **DAG_ARGS,
):
    # =========================================================================
    # TẦNG 1: BRONZE — Nạp dữ liệu thô (Oracle & CSV)
    # - Với mỗi bảng, Oracle chạy trước rồi mới tới CSV (nối tiếp) vì 2 nguồn ghi
    #   chung vào 1 bảng Iceberg bronze.<table>.
    # - 4 bảng độc lập nhau ở tầng Bronze (sales chưa cần tra cứu master ở bước này).
    # - Truyền task_id riêng (bronze_<table>_<source>) để không bị trùng ID trong TaskGroup.
    # =========================================================================
    with TaskGroup(group_id="bronze", tooltip="Tầng Bronze: Nạp dữ liệu thô từ Oracle và CSV"):
        bronze_customers_oracle = bronze_task("customers", "oracle", task_id="bronze_customers_oracle")
        bronze_customers_csv = bronze_task("customers", "csv", task_id="bronze_customers_csv")
        bronze_customers_oracle >> bronze_customers_csv

        bronze_products_oracle = bronze_task("products", "oracle", task_id="bronze_products_oracle")
        bronze_products_csv = bronze_task("products", "csv", task_id="bronze_products_csv")
        bronze_products_oracle >> bronze_products_csv

        bronze_stores_oracle = bronze_task("stores", "oracle", task_id="bronze_stores_oracle")
        bronze_stores_csv = bronze_task("stores", "csv", task_id="bronze_stores_csv")
        bronze_stores_oracle >> bronze_stores_csv

        bronze_sales_oracle = bronze_task("sales", "oracle", task_id="bronze_sales_oracle")
        bronze_sales_csv = bronze_task("sales", "csv", task_id="bronze_sales_csv")
        bronze_sales_oracle >> bronze_sales_csv

    # =========================================================================
    # TẦNG 2: SILVER — Làm sạch, chuẩn hóa, kiểm tra DQ (src/config/dq_rules.yaml)
    # - customers, products, stores (SCD2) chạy ngay khi tầng Bronze của bảng đó xong.
    # - sales (SCD1) phải đợi cả:
    #     + Bronze của chính nó (bronze_sales_oracle, bronze_sales_csv)
    #     + Silver của 3 bảng master (customers, products, stores) để kiểm tra
    #       toàn vẹn tham chiếu DQ-05 (mã khách/cửa hàng/sản phẩm phải tồn tại).
    # =========================================================================
    with TaskGroup(group_id="silver", tooltip="Tầng Silver: Làm sạch, kiểm tra DQ và SCD"):
        silver_customers = silver_task("customers")
        silver_products = silver_task("products")
        silver_stores = silver_task("stores")
        silver_sales = silver_task("sales")

        # Luồng phụ thuộc từ Bronze -> Silver cho 3 bảng master
        [bronze_customers_oracle, bronze_customers_csv] >> silver_customers
        [bronze_products_oracle, bronze_products_csv] >> silver_products
        [bronze_stores_oracle, bronze_stores_csv] >> silver_stores

        # Silver sales chỉ chạy khi Bronze sales VÀ 3 bảng Silver master đã hoàn thành
        [
            bronze_sales_oracle,
            bronze_sales_csv,
            silver_customers,
            silver_products,
            silver_stores,
        ] >> silver_sales

    # =========================================================================
    # TẦNG 3: GOLD — Mô hình hóa Star Schema (Dim & Fact) phục vụ BI / Serving
    # - gold_dim_products: chạy sau silver_products
    # - gold_dim_stores:   chạy sau silver_stores
    # - gold_dim_date:     chạy sau silver_sales (và silver_stores) để phủ đủ lịch
    #                      ngày đặt hàng & ngày khai trương cửa hàng
    # - gold_fact_sales:   chạy sau khi dim_products, dim_stores, dim_date đã sẵn sàng
    # - gold_dim_customers: đặt SAU gold_fact_sales vì phân khúc khách hàng (BR-12)
    #                       được tính toán dựa trên dữ liệu mua hàng trong fact_sales
    # =========================================================================
    with TaskGroup(group_id="gold", tooltip="Tầng Gold: Tạo các bảng Dim và Fact"):
        gold_dim_products = gold_task("dim_products")
        gold_dim_stores = gold_task("dim_stores")
        gold_dim_date = gold_task("dim_date")
        gold_fact_sales = gold_task("fact_sales")
        gold_dim_customers = gold_task("dim_customers")

        silver_products >> gold_dim_products
        silver_stores >> gold_dim_stores
        silver_sales >> gold_dim_date

        # fact_sales cần đủ các bảng dim để tham chiếu khóa ngoại (surrogate keys)
        [gold_dim_products, gold_dim_stores, gold_dim_date] >> gold_fact_sales

        # dim_customers tính phân khúc (BR-12) từ fact_sales nên chạy sau fact_sales
        gold_fact_sales >> gold_dim_customers

    # =========================================================================
    # KẾT THÚC PIPELINE: Phát tín hiệu Dataset `lakehouse://gold` cho daily_report DAG
    # =========================================================================
    done = done_task("sales", "gold")
    [gold_dim_products, gold_dim_stores, gold_dim_customers] >> done
