from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog_name = spark.conf.get("catalog_name")


# Gold Layer
@dp.materialized_view(name=f"{catalog_name}.gold.exchange_rates_gold")

def exchange_rates_gold():
    return (
        spark.read.table(
            f"{catalog_name}.silver.exchange_rates_silver"
        )
        .withColumn(
            "rate_to_eur",
            F.round(1 / F.col("exchange_rate"), 6)
        )
    )








































