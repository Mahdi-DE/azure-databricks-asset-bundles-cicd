
from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog_name = spark.conf.get("catalog_name")


# Silver Layer
@dp.materialized_view(name=f"{catalog_name}.silver.exchange_rates_silver")

def exchange_rates_silver():
    return (
        spark.read.table(
            f"{catalog_name}.bronze.exchange_rates"
        )
        .select(
            F.col("TIME_PERIOD").cast("date").alias("rate_date"),
            F.col("CURRENCY").alias("currency"),
            F.col("OBS_VALUE").cast("double").alias("exchange_rate")
        )
        .dropDuplicates()
    )
