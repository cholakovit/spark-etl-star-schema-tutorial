from pathlib import Path
from pyspark.sql import DataFrame

# model the data into a star schema
def run(fact_sales: DataFrame, fact_returns: DataFrame, dim_product: DataFrame,
        dim_customer: DataFrame, dim_date: DataFrame, mart_path: Path):
    mart_path.mkdir(parents=True, exist_ok=True)
    # write the fact_sales table to the mart_path
    fact_cols = ["order_id", "customer_id", "product_id", "quantity", "amount", "order_date", "revenue"]
    fact_sales.select(*fact_cols).write.mode("overwrite") \
        .partitionBy("order_date").parquet(str(mart_path / "fact_sales"))
    # write the fact_returns table to the mart_path
    fact_returns.select("return_id", "order_id", "product_id", "return_date", "reason") \
        .write.mode("overwrite").parquet(str(mart_path / "fact_returns"))
    # write the dim_product table to the mart_path
    dim_product.write.mode("overwrite").parquet(str(mart_path / "dim_product"))
    # write the dim_customer table to the mart_path
    dim_customer.write.mode("overwrite").parquet(str(mart_path / "dim_customer"))
    # write the dim_date table to the mart_path
    dim_date.write.mode("overwrite").parquet(str(mart_path / "dim_date"))