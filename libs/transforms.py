from pyspark.sql import functions as F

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
