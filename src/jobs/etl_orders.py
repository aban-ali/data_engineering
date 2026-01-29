from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    TimestampType,
)

def run(spark):
    # Define the schema for the orders data
    schema = StructType([
        StructField("order_id", IntegerType(), nullable=False),
        StructField("customer_id", IntegerType(), nullable=True),
        StructField("product_id", IntegerType(), nullable=True),
        StructField("quantity", IntegerType(), nullable=True),
        StructField("order_timestamp", TimestampType(), nullable=True),
    ])

    # Read the raw orders data
    orders_raw = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv("data/raw/orders.csv")
    )

    print("✅ Raw orders loaded")
    print(f"📊 Raw order count: {orders_raw.count()}")

    # reading customers and products processed data
    customers = spark.read.parquet("data/processed/dim_customers/")
    products = spark.read.parquet("data/processed/dim_products/")
    print("Related data loaded")

    all_orders = (
        orders_raw
        .join(customers, on="customer_id", how="left")
        .join(products, on="product_id", how="left")
    )
    print("🔗 Orders joined with customers and products")

    # Feature engineering
    all_orders = all_orders.withColumn(
        "order_date",
        F.to_date(F.col("order_timestamp"))
    )
    all_orders = all_orders.withColumn(
        "total_amount",
        F.col("quantity") * F.col("price")
    )
    print("🛠️ Feature engineering completed")

    # Invalid data handling
    invalid_orders = all_orders.filter(
        F.col("customer_id").isNull() | F.col("product_id").isNull() | 
        (F.col("price") <= 0) | F.col("price").isNull()
    )

    invalid_count = invalid_orders.count()
    if invalid_count > 0:
        invalid_orders.write.mode("overwrite").parquet("data/processed/defective/orders_invalid/")
        print(f"🧹 {invalid_count} Invalid orders filtered")

    valid_orders = all_orders.subtract(invalid_orders)

    orders = valid_orders.select(
        "order_id",
        "customer_id",
        "product_id",
        "order_date",
        "quantity",
        "price",
        "total_amount"
    )

    orders.write.mode("overwrite").parquet("data/processed/fact_orders/")
    print("✅ Processed orders saved")
    print(f"📊 Processed order count: {orders.count()}")