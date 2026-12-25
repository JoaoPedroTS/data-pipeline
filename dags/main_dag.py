from datetime import datetime
import sys
import os

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow/src")

from extract import Extractor
from transform import Transformer
from load import Loader

from pyspark.sql import SparkSession

API_URL = os.getenv("API_URL", "http://host.docker.internal:5000")

default_args = {
    "owner": "airflow",
    "retries": 1,
}

def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("pipeline")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )

#=======================
# Fetch API
#=======================
def task_extract():
    extractor = Extractor(base_url=API_URL)
    extractor.fetch_api()

#=======================
# Transform + Load cafe
#=======================
def process_cafe():
    spark = get_spark()
    transformer = Transformer(spark)
    loader = Loader()

    df = transformer.transform_cafe_table("/opt/airflow/data/cafes.csv")
    loader.truncate_data("cafes_table", df)

#===========================
# Transform + Load menu item
#===========================
def process_menu():
    spark = get_spark()
    transformer = Transformer(spark)
    loader = Loader()

    df = transformer.transform_menu_items_table("/opt/airflow/data/menu_items.csv")
    loader.truncate_data("menu_items_table", df)

#========================
# Transform + Load Orders
#========================
def process_orders():
    spark = get_spark()
    transformer = Transformer(spark)
    loader = Loader()

    df = transformer.transform_orders_table("/opt/airflow/data/orders_data.json")
    loader.append_data("orders_table", df)

#==============================
# Transform + Load Orders Items
#==============================
def process_order_items():
    spark = get_spark()
    transformer = Transformer(spark)
    loader = Loader()

    df = transformer.transform_orders_items_table("/opt/airflow/data/orders_items_data.json")
    loader.append_data("orders_items_table", df)

with DAG(
    dag_id = "cafe_pipeline",
    description = "Pipeline de ingestão do sistema de cafés",
    default_args = default_args,
    start_date = datetime(2024, 1, 1),
    schedule = None,
    tags = ["cafe", "pipeline"]
) as dag:
        extract = PythonOperator(
            task_id = "extract",
            python_callable = task_extract
        )

        load_cafes = PythonOperator(
            task_id = "process_cafes",
            python_callable = process_cafe
        )
        
        load_menu = PythonOperator(
            task_id = "process_menu_items",
            python_callable = process_menu
        )
        
        load_orders = PythonOperator(
            task_id = "process_orders",
            python_callable = process_orders
        )
        
        load_order_items = PythonOperator(
            task_id = "process_order_items",
            python_callable = process_order_items
        )

extract >> [load_cafes, load_menu, load_orders]
load_orders >> load_order_items