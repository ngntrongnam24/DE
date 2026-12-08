"""Pipeline bảng products: Oracle + CSV -> bronze.products -> silver.products (SCD2) -> gold.dim_products.

Chạy hằng ngày. Xong thì báo Dataset lakehouse://products cho sales_pipeline.
"""

from airflow import DAG

from dag_common import DAG_ARGS, bronze_task, done_task, gold_task, silver_task

with DAG(
    dag_id="products_pipeline", 
    schedule="@daily", 
    tags=["products"], 
    doc_md=__doc__, 
    **DAG_ARGS):
    
    (
        [bronze_task("products", "oracle"),bronze_task("products", "csv")] >>  # nối tiếp: 2 nguồn ghi chung bảng bronze.products
        silver_task("products")
        >> gold_task("dim_products")
        >> done_task("products")
    ) 
