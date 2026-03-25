from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window # for windowing functions like rank() and running totals

# transform the sales data into a fact_sales table with windowing functions
def run(sales: DataFrame) -> DataFrame:
    # create a window specification for the product_id column
    product_window = Window.partitionBy("product_id").orderBy(F.col("revenue").desc())

    customer_window = Window.partitionBy("customer_id").orderBy("order_date", "order_id")
    # add the revenue_rank and running_total columns to the sales dataframe
    # add the running_total column to the sales dataframe
    return sales.withColumn("revenue_rank", F.row_number().over(product_window)) \
        .withColumn("running_total", F.sum("revenue").over(customer_window))