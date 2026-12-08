"""Pipeline bảng sales: Oracle + CSV -> bronze.sales -> silver.sales (SCD1) -> gold (dim_date, fact_sales, dim_customers).

Không chạy theo giờ mà chờ cả 3 bảng master (customers, stores, products) xong trong ngày,
vì silver.sales tra mã khách / cửa hàng / sản phẩm trên bảng Silver của chúng (DQ-05).
Một bảng master lỗi thì sales_pipeline chưa chạy, đợi bảng đó chạy lại thành công.
"""

from airflow import DAG
from airflow.datasets import Dataset

from dag_common import DAG_ARGS, bronze_task, done_task, gold_task, silver_task

MASTERS = [Dataset("lakehouse://customers"), Dataset("lakehouse://stores"), Dataset("lakehouse://products")]

with DAG(dag_id="sales_pipeline", schedule=MASTERS, tags=["sales"], doc_md=__doc__, **DAG_ARGS):
    (
        bronze_task("sales", "oracle")
        >> bronze_task("sales", "csv")  # nối tiếp: 2 nguồn ghi chung bảng bronze.sales
        >> silver_task("sales")
        >> gold_task("dim_date")  # lịch phủ ngày đặt hàng và ngày khai trương cửa hàng
        >> gold_task("fact_sales")
        >> gold_task("dim_customers")  # phân khúc khách (BR-12) tính trên fact_sales
        >> done_task("sales", "gold")  # lakehouse://gold: Gold xong trong ngày -> daily_report_dag chạy
    )
