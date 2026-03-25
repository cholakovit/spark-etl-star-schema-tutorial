from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timedelta

# transform the sales data into a dim_date table
def run(spark: SparkSession, min_date: str, max_date: str) -> DataFrame:
    start = datetime.strptime(min_date, "%Y-%m-%d")
    end = datetime.strptime(max_date, "%Y-%m-%d")
    date = [(start + timedelta(days=i)).strftime("%Y-%m-%d") for i in range((end - start).days + 1)]
    df = spark.createDataFrame([(d,) for d in dates], ["order_date"])
    return df.withColumn("date_id", F.col("order_date")) \
        .withColumn("year", F.year(F.col("order_date"))) \
        .withColumn("month", F.month(F.col("order_date"))) \
        .withColumn("week", F.weekofyear(F.col("order_date")))

