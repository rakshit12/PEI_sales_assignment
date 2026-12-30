# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

def test_transform_products():

    source = spark.createDataFrame([("P1", "Furniture", "Chairs"),("P1", "Furniture", "Chairs"),("P2", "Technology", "Phones")],["product_id", "category", "sub_category"])

    actual = transform_products(source)
    assert actual.count() == 2

    print("Product dedup test passed")

# COMMAND ----------

