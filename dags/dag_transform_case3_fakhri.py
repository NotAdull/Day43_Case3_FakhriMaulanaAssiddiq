import logging
import yaml
import psycopg2
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable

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


def load_config():
    config_path = Variable.get("config_path", default_var="/opt/airflow/config/config.yaml")
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def compute_rfm():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    log_to_db("dag_transform_case3_fakhri", "compute_rfm", "start", "Memulai RFM")

    cfg = load_config()
    logger.info("Starting compute_rfm")

    spark = SparkSession.builder \
        .master(cfg["spark"]["master"]) \
        .appName(cfg["spark"]["app_transform"]) \
        .config("spark.jars", cfg["spark"]["jars"]) \
        .config("hive.metastore.uris", cfg["spark"]["hive_metastore_uri"]) \
        .config("spark.sql.warehouse.dir", cfg["spark"]["warehouse_dir"]) \
        .enableHiveSupport() \
        .getOrCreate()

    ref_date = cfg["rfm"]["reference_date"]
    logger.info({"event": "rfm_start", "reference_date": ref_date})
    log_to_db("dag_transform_case3_fakhri", "compute_rfm", "load_tables", f"Reference date: {ref_date}")

    # Load tabel dari Hive
    df_orders    = spark.table("adventureworks.fact_sales_orders")
    df_customer  = spark.table("adventureworks.dim_customer")
    df_person    = spark.table("adventureworks.dim_person")
    df_territory = spark.table("adventureworks.dim_territory")

    logger.info({"event": "tables_loaded",
                 "orders": df_orders.count(),
                 "customers": df_customer.count()})
    log_to_db("dag_transform_case3_fakhri", "compute_rfm", "tables_loaded", f"Orders: {df_orders.count()}, Customers: {df_customer.count()}")

    # Hitung RFM raw
    df_rfm = df_orders.groupBy("customerid").agg(
        F.datediff(F.lit(ref_date), F.max("orderdate")).alias("recency_days"),
        F.countDistinct("salesorderid").alias("frequency"),
        F.round(F.sum("totaldue"), 2).alias("monetary"),
        F.max("orderdate").alias("last_order_date"),
    )

    # Scoring dengan NTILE
    win_r = Window.orderBy(F.desc("recency_days"))
    win_f = Window.orderBy(F.asc("frequency"))
    win_m = Window.orderBy(F.asc("monetary"))

    df_scored = df_rfm \
        .withColumn("r_raw",   F.ntile(4).over(win_r)) \
        .withColumn("f_score", F.ntile(4).over(win_f)) \
        .withColumn("m_score", F.ntile(4).over(win_m)) \
        .withColumn("r_score", F.lit(5) - F.col("r_raw")) \
        .withColumn("rfm_score", F.concat(
            F.col("r_score").cast("string"),
            F.col("f_score").cast("string"),
            F.col("m_score").cast("string")
        ))

    # Segmentasi
    r = F.col("r_score")
    f = F.col("f_score")
    m = F.col("m_score")

    df_segmented = df_scored.withColumn(
        "rfm_segment",
        F.when((r >= 3) & (f >= 3) & (m >= 3), "Champion")
         .when((f >= 3) & (m >= 3), "Loyal")
         .when((r >= 3) & (f >= 2), "Potential Loyal")
         .when((r <= 2) & (f >= 3) & (m >= 3), "At Risk")
         .when((r == 1) & (f <= 2), "Lost")
         .when((r == 4) & (f == 1), "New Customer")
         .otherwise("Others")
    )

    # Join dimensi
    df_final = df_segmented \
        .join(df_customer.select("customerid", "personid", "territoryid"), "customerid", "left") \
        .join(
            df_person.select(
                F.col("businessentityid").alias("personid"),
                F.concat_ws(" ", "firstname", "lastname").alias("customer_name")
            ), "personid", "left") \
        .join(F.broadcast(
            df_territory.select("territoryid", F.col("name").alias("territory_name"))
        ), "territoryid", "left") \
        .select(
            "customerid", "customer_name", "territory_name",
            "last_order_date", "recency_days", "frequency", "monetary",
            "r_score", "f_score", "m_score", "rfm_score", "rfm_segment"
        ) \
        .withColumn("load_timestamp", F.current_timestamp())

    total = df_final.count()
    logger.info({"event": "rfm_computed", "total_customers": total})
    log_to_db("dag_transform_case3_fakhri", "compute_rfm", "rfm_computed", f"Total customers: {total}")

    # Simpan ke Hive Curated
    spark.sql("CREATE DATABASE IF NOT EXISTS adventureworks_curated")
    df_final.write.mode("overwrite").saveAsTable("adventureworks_curated.fact_customer_rfm")

    count = spark.table("adventureworks_curated.fact_customer_rfm").count()
    logger.info({"event": "load_done", "rows_loaded": count})
    log_to_db("dag_transform_case3_fakhri", "compute_rfm", "done", f"Load selesai, total rows: {count}")

    spark.stop()
    logger.info("compute_rfm done")


default_args = {
    "owner": "fakhri_maulana",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_transform_case3_fakhri",
    default_args=default_args,
    description="Transform Pipeline - Hive ke Curated RFM (Case 3)",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["transform", "hive", "rfm", "case3"],
) as dag:

    start = DummyOperator(task_id="start")
    end   = DummyOperator(task_id="end")

    t1 = PythonOperator(task_id="compute_rfm", python_callable=compute_rfm)

    start >> t1 >> end