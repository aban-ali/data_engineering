from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

def run(spark):
    """
    Full ETL pipeline for Customers Dimension
    """

    print("🚀 Starting Customer ETL")

    # Schema Definition
    schema = StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("created_at", StringType(), True),
    ])

    # Raw Data reading
    df_raw = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv("data/raw/customers.csv")
    )

    # ACTION: trigger read
    print(f"📊 Raw count: {df_raw.count()}")
    print(f"📦 Raw partitions: {df_raw.rdd.getNumPartitions()}")

    # Converting email to lowercase
    df_clean = df_raw.withColumn(
        "email",
        F.lower(F.col("email"))
    )

    # Handle missing city/state
    df_clean = df_clean.fillna({
        "city": "unknown",
        "state": "unknown"
    })

    # customer_id should be unique
    df_clean = df_clean.dropDuplicates(["customer_id"])

    print(f"🧹 After deduplication count: {df_clean.count()}")

    # Check for null primary keys (should never happen)
    invalid_customers = df_clean.filter(F.col("customer_id").isNull())

    invalid_count = invalid_customers.count()

    if invalid_count > 0:
        print(f"❌ Found {invalid_count} invalid customers")
        invalid_customers.write.mode("overwrite").parquet(
            "data/processed/defective/customers_invalid"
        )

    # Keep only valid records
    df_valid = df_clean.filter(F.col("customer_id").isNotNull())

    # 6️⃣ SELECT FINAL DIMENSION COLUMNS
    dim_customers = df_valid.select(
        "customer_id",
        "name",
        "email",
        "city",
        "state",
        "created_at"
    )

    # 7️⃣ LOAD TO PARQUET (LOAD)
    (
        dim_customers
        .write
        .mode("overwrite")
        .parquet("data/processed/dim_customers")
    )

    print("✅ dim_customers written successfully")
    print(f"📦 Final customer count: {dim_customers.count()}")

    print("🎉 Customer ETL completed")
