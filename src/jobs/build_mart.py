from pyspark.sql import functions as F

def run(spark):
    """
    Build Daily Sales Analytics Mart
    """

    print("🚀 Starting Daily Sales Mart")

    # Read the fact_orders table
    fact_orders = spark.read.parquet(
        "data/processed/fact_orders"
    )

    print("✅ fact_orders loaded")
    print(f"📊 Fact row count: {fact_orders.count()}")

    # Arrange the data by order_date and aggregate metrics
    daily_sales = (
        fact_orders
        .groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value")
        )
        .orderBy("order_date")
    )

    print("📈 Daily aggregation completed")

    # Write the mart_daily_sales table
    (
        daily_sales
        .write
        .mode("overwrite")
        .parquet("data/processed/mart_daily_sales")
    )

    print("✅ mart_daily_sales written successfully")
    print(f"📦 Mart row count: {daily_sales.count()}")

    print("Daily Sales Mart completed")
