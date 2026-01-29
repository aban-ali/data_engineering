from src.utils.spark import get_spark_session
from src.jobs.etl_customers import run as etl_customer
from src.jobs.etl_products import run as etl_products
from src.jobs.etl_orders import run as etl_orders
from src.jobs.build_mart import run as build_mart

def main():
    spark = get_spark_session()
    print("Spark session started......")
    etl_customer(spark)
    etl_products(spark)
    etl_orders(spark)
    build_mart(spark)
    # later we will call ETL jobs here
    spark.stop()

if __name__ == "__main__":
    main()
