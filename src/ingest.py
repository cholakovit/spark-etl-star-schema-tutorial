from pathlib import Path
from pyspark.sql import SparkSession

# ingest the data from the raw path
def run(spark: SparkSession, raw_path: Path):
    # read the data from the raw path
    read = lambda name: spark.read.option("header", True).csv(raw_path / f"{name}.csv")
    # return the data as a tuple of DataFrames
    return read("orders.csv"), read("products.csv"), read("customers.csv"), read("returns.csv")