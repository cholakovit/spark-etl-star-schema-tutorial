from pyspark.sql import DataFrame

# check the quality of the data
def run(df: DataFrame, key_cols: list[str], name: str) -> DataFrame:
    # count the number of rows before dropping the null values
    before = df.count()
    # drop the rows with null values in the key_cols
    df = df.dropna(subset=key_cols)
    after = df.count()
    if before > after:
        print(f"{name}: dropped {before - after} rows with null values in {key_cols}")
    return df