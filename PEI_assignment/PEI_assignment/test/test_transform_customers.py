# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

from pyspark.testing.utils import assertDataFrameEqual

def test_transform_customers():
    source = spark.createDataFrame([("C1", None, "USA"),("C2", " rakshit ", "India")],["customer_id", "customer_name", "country"])
    expected = spark.createDataFrame([("C1", "Unknown", "USA"),("C2", "rakshit", "India")],["customer_id", "customer_name", "country"])

    actual = transform_customers(source)
    assertDataFrameEqual(actual, expected)

    print("transform Customer test passed")

# COMMAND ----------

