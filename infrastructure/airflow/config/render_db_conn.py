import os
from urllib.parse import quote_plus

# quote_plus de password chua ky tu URL-reserved (@ : / ...) khong lam vo URI
password = quote_plus(os.environ["AIRFLOW_DB_PASSWORD"])

print(f"postgresql+psycopg2://airflow:{password}@postgres:5432/airflow", end="")
