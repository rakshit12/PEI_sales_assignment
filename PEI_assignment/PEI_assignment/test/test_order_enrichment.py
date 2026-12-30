# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

from decimal import Decimal

def test_order_enrichment():

    orders = spark.createDataFrame([("O1", "C1", "P1", "21/8/2016","25/8/2016", 10.567),
    ("O2", "C1", "P2", "21/8/2016","25/8/2016", -5.678)],["order_id", "customer_id", "product_id","order_date", "ship_date", "profit"])
    customers = spark.createDataFrame([("C1", "Rakshit", "INDIA")],["customer_id", "customer_name", "country"])

    products = spark.createDataFrame([("P1", "Furniture", "Chairs")],["product_id","product_category","product_sub_category"])

    actual = transform_orders(orders, customers, products)

    rows = actual.orderBy("order_id").collect()

    assert actual.count() == 2
    assert rows[0]["profit"] == Decimal("10.57")
    assert rows[0]["customer_name"] == "Rakshit"
    assert rows[0]["country"] == "INDIA"
    assert rows[0]["product_category"] == "Furniture"
    assert rows[0]["product_sub_category"] == "Chairs"
    assert rows[0]["year"] == 2016

    # Missing product and negative profit
    assert rows[1]["product_category"] == "Unknown"
    assert rows[1]["profit"] == Decimal("-5.68")

    print("Order enrichment test passed")

# COMMAND ----------

