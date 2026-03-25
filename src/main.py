from pyspark.sql import SparkSession

from src.config import load
from src.ingest import run as ingest
from src.transform.sales import run as transform_sales
from src.transform.windowing import run as windowing
from src.transform.returns import run as transform_returns
from src.transform.dim_date import run as build_dim_date
from src.quality import run as quality
from src.model import run as model

def main():
    cfg = load()
    spark = SparkSession.builder \
        .master("local-cluster[2, 2, 1024]") \
        .appName("spark-etl-tutorial-complex") \
        .config("spark.driver.memory", "512m") \
        .getOrCreate()

    orders, products, customers, returns = ingest(spark, cfg["raw_path"])

    sales = transform_sales(orders, products)
    sales = windowing(sales)
    sales = quality(sales, ["order_id", "product_id", "customer_id"], "fact_sales")

    returns_df = transform_returns(returns, orders, products)
    returns_df = quality(returns_df, ["return_id", "order_id"], "fact_returns")

    min_date = sales.agg({"order_date": "min"}).collect()[0][0].strftime("%Y-%m-%d")
    max_date = sales.agg({"order_date": "max"}).collect()[0][0].strftime("%Y-%m-%d")
    dim_date = build_dim_date(spark, min_date, max_date)

    dim_product = sales.select("product_id", "name", "category", "price").distinct()
    customers = customers.withColumn("customer_id", customers["customer_id"].cast("int"))
    dim_customer = customers

    model(sales, returns_df, dim_product, dim_customer, dim_date, cfg["mart_path"])
    spark.stop()

if __name__ == "__main__":
    main()
