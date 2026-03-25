from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

# transform the orders and products data into a fact_sales table
def run(orders: DataFrame, products: DataFrame) -> DataFrame:
    # cast the quantity to int
    orders = orders.withColumn("quantity", F.col("quantity").cast("int"))
    orders = orders.withColumn("amount", F.col("amount").cast("double"))
    orders = orders.withColumn("order_date", F.col("order_date").cast("date"))
    orders = orders.withColumn("order_id", F.col("order_id").cast("int"))
    orders = orders.withColumn("customer_id", F.col("customer_id").cast("int"))
    products = products.withColumn("price", F.col("price").cast("double"))
    joined = orders.join(broadcast(products), "product_id", "left")
    # calculate the revenue
    return joined.withColumn("revenue", F.col("quantity") * F.col("price"))
    # return the joined dataframe with the revenue column
    return joined