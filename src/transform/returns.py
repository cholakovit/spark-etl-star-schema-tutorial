from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

# transform the returns data into a fact_returns table
def run(returns: DataFrame, orders: DataFrame, products: DataFrame) -> DataFrame:
    # cast the return_id to int
    returns = returns.withColumn("return_id", F.col("return_id").cast("int"))
    # cast the return_date to date
    returns = returns.withColumn("return_date", F.col("return_date").cast("date"))
    # cast the order_id to int
    orders = orders.withColumn("order_id", F.col("order_id").cast("int"))
    # cast the price to double
    products = products.withColumn("price", F.col("price").cast("double"))
    # join the returns and orders on order_id
    return returns.join(orders, "order_id", "left") \
        .join(broadcast(products), "product_id", "left")