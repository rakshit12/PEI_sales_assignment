# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

def test_profit_aggregation():
    source = spark.createDataFrame(
        [(2016, "Furniture", "Chairs", "C1", "rakshit", 100.0),(2016, "Furniture", "Chairs", "C1", "rakshit", 50.0),(2016, "Furniture", "Chairs", "C1", "rakshit", -20.0)],
        ["year","product_category","product_sub_category","customer_id","customer_name","profit"]
    )
    actual = aggregate_profit(source)
    assert actual.count() == 1
    assert actual.first()["total_profit"] == 130.0

    print("Profit aggregation test passed")

# COMMAND ----------

