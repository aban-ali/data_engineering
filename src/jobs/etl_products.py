from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)

def run(spark):
    """
    Full ETL pipeline for Products Dimension
    """

    print("🚀 Starting Products ETL")

    # Schema Definition
    schema = StructType([
        StructField("product_id", IntegerType(), False),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
    ])

    # Raw Data reading
    df_raw = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv("data/raw/products.csv")
    )

    # ACTION: trigger read
    print(f"📊 Raw count: {df_raw.count()}")
    print(f"📦 Raw partitions: {df_raw.rdd.getNumPartitions()}")

    # basic data cleaning
    df_clean = df_raw.withColumn(
        "category",
        F.lower(F.col("category"))
    )

    # Invalid data handling
    invalid_data = df_clean.filter(
        F.col("price").isNull() | (F.col("price") < 0) | F.col("product_id").isNull()
    )
    invalid_count = invalid_data.count()
    if invalid_count > 0:
        print(f"❌ Found {invalid_count} invalid products")
        invalid_data.write.mode("overwrite").parquet(
            "data/processed/defective/products_invalid"
        )

    # Remove invalid data from main dataframe
    df_clean = df_clean.filter(
        F.col("price").isNotNull() & (F.col("price") >= 0)
    )
    print(f"🧹 After removing invalid data count: {df_clean.count()}")

    # Handle missing category
    df_clean = df_clean.fillna({
        "category": "uncategorized"
    })

    # product_id should be unique
    df_clean = df_clean.dropDuplicates(["product_id"])

    print(f"🧹 After deduplication count: {df_clean.count()}")


    # Write the cleaned data to Parquet
    df_clean.write.mode("overwrite").parquet(
        "data/processed/dim_products"
    )

    print("✅ Products ETL completed successfully")