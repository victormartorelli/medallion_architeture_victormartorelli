import argparse, os, glob, yaml
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
import sys

# sys.path.append("/opt/libs")
# from schema import BRONZE_SCHEMA
# from transforms import normalize_location, select_and_cast

from pyspark.sql.types import *

BRONZE_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("brewery_type", StringType(), True),
    StructField("address_1", StringType(), True),
    StructField("address_2", StringType(), True),
    StructField("address_3", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state_province", StringType(), True),
    StructField("country", StringType(), True),
    StructField("postal_code", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("website_url", StringType(), True),
    StructField("state", StringType(), True),
    StructField("street", StringType(), True),
])

def normalize_location(df):
    return (
        df.withColumn("country", F.coalesce(F.col("country"), F.lit("unknown")))
          .withColumn("state", F.coalesce(F.col("state"), F.col("county_province")))
          .withColumn("state", F.coalesce(F.col("state"), F.lit("unknown")))
          .withColumn("city", F.coalesce(F.col("city"), F.lit("unknown")))
    )

def select_and_cast(df):
    return (
        df.select(
            F.col("id").cast("string").alias("id"),
            F.col("name").cast("string").alias("name"),
            F.col("brewery_type").cast("string").alias("brewery_type"),
            F.col("street").cast("string").alias("street"),
            F.col("city").cast("string").alias("city"),
            F.col("state").cast("string").alias("state"),
            F.col("postal_code").cast("string").alias("postal_code"),
            F.col("country").cast("string").alias("country"),
            F.col("longitude").cast("double").alias("longitude"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("phone").cast("string").alias("phone"),
            F.col("website_url").cast("string").alias("website_url"),
            F.col("updated_at").cast("timestamp").alias("updated_at"),
            F.col("created_at").cast("timestamp").alias("created_at"),
        )
        .withColumn("name", F.trim(F.col("name")))
        .withColumn("brewery_type", F.lower(F.col("brewery_type")))
    )




CONF_PATH = "/opt/airflow/dags/config.yaml"


def read_ndjson(spark: SparkSession, path_glob: str):
    # Verificar arquivos primeiro
    paths = sorted(glob.glob(path_glob))
    print(f"Looking for files: {path_glob}")
    print(f"Found {len(paths)} files: {paths}")
    
    if not paths:
        raise FileNotFoundError(f"No files found for {path_glob}")
    
    # Primeiro ler sem schema para debug
    print("Reading data without schema for inspection...")
    test_df = spark.read.json(paths)
    print(f"Dataframe schema: {test_df.schema}")
    print(f"Sample data:")
    test_df.show(5, truncate=False)
    
    # Agora ler com schema
    print("Reading with defined schema...")
    return spark.read.json(paths)

def main(exec_date: str):
    with open(CONF_PATH) as f:
        conf = yaml.safe_load(f)

    lake_root = conf["lake_root"]
    bronze_dir = os.path.join(lake_root, conf["task"]["bronze_output_dir"], f"ingestion_date={exec_date}")
    silver_dir = os.path.join(lake_root, conf["task"]["silver_output_dir"])

    spark_master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")

    spark = SparkSession.builder \
            .appName("BronzeToSilver") \
            .master(spark_master) \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()


    df = read_ndjson(spark, os.path.join(bronze_dir, "*.jsonl"))

    # Clean + normalize
    df = normalize_location(df)
    df = select_and_cast(df)

    # Basic de-dup (keep latest updated_at)
    w = Window.partitionBy("id").orderBy(F.col("updated_at").desc_nulls_last())
    df = (df.withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") == 1)
            .drop("rn"))

    # Write partitioned by location
    (df.write
       .mode("overwrite")
       .partitionBy("country","state","city")
       .parquet(silver_dir))

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    args = p.parse_args()
    main(args.date)
