import logging
import yaml
import psycopg2
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable

# ── Logging ──────────────────────────────────────────────────
logger = logging.getLogger(__name__)

def log_to_db(dag_id, task_id, event, message):
    try:
        conn = psycopg2.connect(
            host="airflow-postgres",
            dbname="airflow",
            user="airflow",
            password="airflow"
        )
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO pipeline_logs (dag_id, task_id, event, message)
            VALUES (%s, %s, %s, %s)
        """, (dag_id, task_id, event, str(message)))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB logging gagal: {e}")

# ── Load Config ───────────────────────────────────────────────
def load_config():
    config_path = Variable.get("config_path", default_var="/opt/airflow/config/config.yaml")
    with open(config_path, "r") as f:
        return yaml.safe_load(f)

# ── Task Functions ────────────────────────────────────────────
def extract_dim_tables():
    import os
    from pyspark.sql import SparkSession
    log_to_db("dag_ingestion_case3_fakhri", "extract_dim_tables", "start", "Memulai extract dimensi")

    cfg = load_config()
    logger.info("Starting extract_dim_tables")

    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--jars {cfg['spark']['jars']} pyspark-shell"

    spark = SparkSession.builder \
        .master(cfg["spark"]["master"]) \
        .appName(cfg["spark"]["app_ingestion"]) \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()

    jdbc_url   = cfg["postgres"]["jdbc_url"]
    jdbc_props = {
        "user":     cfg["postgres"]["user"],
        "password": cfg["postgres"]["password"],
        "driver":   cfg["postgres"]["driver"],
    }
    hdfs_base = cfg["hdfs"]["base"]

    dim_tables = [
        ("Sales",  "Customer"),
        ("Person", "Person"),
        ("Sales",  "SalesTerritory"),
    ]

    for schema, table in dim_tables:
        df = spark.read.jdbc(url=jdbc_url, table=f'"{schema}"."{table}"', properties=jdbc_props)
        path = f"{hdfs_base}/{schema}/{table}"
        df.write.mode("overwrite").parquet(path)
        logger.info({"event": "extract_dim", "table": f"{schema}.{table}", "rows": df.count(), "path": path})
        log_to_db("dag_ingestion_case3_fakhri", "extract_dim_tables", "extract_dim", f"Selesai extract {schema}.{table}")

    spark.stop()
    logger.info("extract_dim_tables done")
    log_to_db("dag_ingestion_case3_fakhri", "extract_dim_tables", "done", f"Selesai extract {len(dim_tables)} tabel")


def extract_fact_orders():
    import os
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    cfg = load_config()
    logger.info("Starting extract_fact_orders")

    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--jars {cfg['spark']['jars']} pyspark-shell"

    spark = SparkSession.builder \
        .master(cfg["spark"]["master"]) \
        .appName(cfg["spark"]["app_ingestion"]) \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()

    jdbc_url   = cfg["postgres"]["jdbc_url"]
    jdbc_props = {
        "user":     cfg["postgres"]["user"],
        "password": cfg["postgres"]["password"],
        "driver":   cfg["postgres"]["driver"],
    }
    hdfs_base = cfg["hdfs"]["base"]

    df = spark.read.jdbc(url=jdbc_url, table='"Sales"."SalesOrderHeader"', properties=jdbc_props)
    df = df.withColumn("order_year",  F.year("orderdate")) \
           .withColumn("order_month", F.month("orderdate"))

    path = f"{hdfs_base}/Sales/SalesOrderHeader"
    df.write.mode("overwrite").partitionBy("order_year", "order_month").parquet(path)

    logger.info({"event": "extract_fact", "table": "Sales.SalesOrderHeader", "rows": df.count(), "path": path})
    spark.stop()
    logger.info("extract_fact_orders done")


def setup_hive_tables():
    from pyspark.sql import SparkSession
    
    log_to_db("dag_ingestion_case3_fakhri", "setup_hive_tables", "start", "Memulai setup Hive External Tables")

    cfg = load_config()
    logger.info("Starting setup_hive_tables")

    hdfs_base = cfg["hdfs"]["base"]

    spark = SparkSession.builder \
        .master(cfg["spark"]["master"]) \
        .appName("RFM-HiveSetup") \
        .config("spark.jars", cfg["spark"]["jars"]) \
        .config("hive.metastore.uris", cfg["spark"]["hive_metastore_uri"]) \
        .config("spark.sql.warehouse.dir", cfg["spark"]["warehouse_dir"]) \
        .config("spark.sql.catalogImplementation", "hive") \
        .config("spark.hadoop.hive.metastore.uris", cfg["spark"]["hive_metastore_uri"]) \
        .enableHiveSupport() \
        .getOrCreate()

    spark.sql("CREATE DATABASE IF NOT EXISTS adventureworks")
    spark.sql("USE adventureworks")

    dim_tables = [
        ("dim_customer",  f"{hdfs_base}/Sales/Customer"),
        ("dim_person",    f"{hdfs_base}/Person/Person"),
        ("dim_territory", f"{hdfs_base}/Sales/SalesTerritory"),
    ]

    for tname, path in dim_tables:
        spark.sql(f"DROP TABLE IF EXISTS adventureworks.{tname}")
        spark.sql(f"""
            CREATE EXTERNAL TABLE adventureworks.{tname}
            USING PARQUET
            LOCATION '{path}'
        """)
        count = spark.sql(f"SELECT COUNT(*) FROM adventureworks.{tname}").collect()[0][0]
        logger.info({"event": "hive_external_table", "table": tname, "rows": count})
        log_to_db("dag_ingestion_case3_fakhri", "setup_hive_tables", "create_table", f"Tabel {tname} dibuat, {count} rows")

    # Fact table dengan partisi
    orders_path = f"{hdfs_base}/Sales/SalesOrderHeader"
    spark.sql("DROP TABLE IF EXISTS adventureworks.fact_sales_orders")
    spark.sql(f"""
        CREATE EXTERNAL TABLE adventureworks.fact_sales_orders (
            SalesOrderID     INT,
            OrderDate        TIMESTAMP,
            DueDate          TIMESTAMP,
            ShipDate         TIMESTAMP,
            CustomerID       INT,
            SalesPersonID    INT,
            TerritoryID      INT,
            SubTotal         DECIMAL(19,4),
            TaxAmt           DECIMAL(19,4),
            Freight          DECIMAL(19,4),
            TotalDue         DECIMAL(19,4),
            ModifiedDate     TIMESTAMP
        )
        PARTITIONED BY (order_year INT, order_month INT)
        STORED AS PARQUET
        LOCATION '{orders_path}'
    """)
    spark.sql("MSCK REPAIR TABLE adventureworks.fact_sales_orders")
    count = spark.sql("SELECT COUNT(*) FROM adventureworks.fact_sales_orders").collect()[0][0]
    logger.info({"event": "hive_external_table", "table": "fact_sales_orders", "rows": count})

    spark.stop()
    logger.info("setup_hive_tables done")
    log_to_db("dag_ingestion_case3_fakhri", "setup_hive_tables", "done", "Setup Hive External Tables selesai")


# ── DAG Definition ────────────────────────────────────────────
default_args = {
    "owner": "fakhri_maulana",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_ingestion_case3_fakhri",
    default_args=default_args,
    description="Ingestion Pipeline - PostgreSQL ke HDFS ke Hive (Case 3 RFM)",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ingestion", "hdfs", "hive", "rfm", "case3"],
) as dag:

    start = DummyOperator(task_id="start")
    end   = DummyOperator(task_id="end")

    t1 = PythonOperator(task_id="extract_dim_tables",  python_callable=extract_dim_tables)
    t2 = PythonOperator(task_id="extract_fact_orders", python_callable=extract_fact_orders)
    t3 = PythonOperator(task_id="setup_hive_tables",   python_callable=setup_hive_tables)

    start >> [t1, t2] >> t3 >> end