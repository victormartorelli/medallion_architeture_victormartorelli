import argparse, os, yaml
from pyspark.sql import SparkSession, functions as F

CONF_PATH = "/opt/airflow/dags/config.yaml"

def main(exec_date: str):
    with open(CONF_PATH) as f:
        conf = yaml.safe_load(f)

    lake_root = conf["lake_root"]
    silver_dir = os.path.join(lake_root, conf["task"]["silver_output_dir"])
    gold_dir = os.path.join(lake_root, conf["task"]["gold_output_dir"], f"dt={exec_date}")

    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()
    df = spark.read.parquet(silver_dir)

    agg = (
        df.groupBy("country","state","city","brewery_type")
          .agg(F.countDistinct("id").alias("brewery_count"))
    )

    # Optional: small DQ guardrail
    if agg.count() == 0:
        raise ValueError("Gold aggregate is empty; aborting.")

    agg.write.mode("overwrite").parquet(gold_dir)
    spark.stop()

if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    args = p.parse_args()
    main(args.date)
