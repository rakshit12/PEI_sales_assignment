# Databricks notebook source
import logging
import pandas as pd
from pyspark.sql import functions as F

def rename_columns(df):
    return df.toDF(*[c.lower().replace(" ", "_").replace("-", "_")for c in df.columns])

def write_table(df, table_name):
    try:
        logger.info(f"writing table: {table_name}")
        df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true")\
        .saveAsTable(table_name)
        logger.info(f"done {table_name}")
    except Exception:
        logger.exception(f"failed to write table{table_name}")
        raise

# COMMAND ----------

def transform_customers(df):
    return df.select("customer_id","customer_name","country").withColumn("customer_name",F.when(F.col("customer_name").isNull() |(F.trim("customer_name") == ""),"Unknown").otherwise(F.trim("customer_name"))).dropDuplicates()

def transform_products(df):
    return df.select("product_id",F.col("category").alias("product_category"),F.col("sub_category").alias("product_sub_category")).dropDuplicates()


def transform_orders(orders, customers, products):
    return orders.withColumn("order_date",F.to_date("order_date", "d/M/yyyy")).withColumn("ship_date",F.to_date("ship_date", "d/M/yyyy")).withColumn("profit",F.round("profit", 2).cast("decimal(18,2)")).withColumn("year", F.year("order_date")).join(customers, "customer_id", "left").join(products, "product_id", "left").fillna({"customer_name": "Unknown","country": "Unknown","product_category": "Unknown","product_sub_category": "Unknown"})

# COMMAND ----------

def aggregate_profit(df):
    return df.groupBy("year","product_category","product_sub_category","customer_id","customer_name").agg(F.sum("profit").alias("total_profit"))

# COMMAND ----------

def check_not_empty(df, rule):
    return df.count() > 0
def check_not_null(df, rule):
    for column in rule["columns"]:
        if df.filter(F.col(column).isNull()).count() > 0:
            return False
        return True
    
def check_unique(df, rule):
    duplicates = df.groupBy(*rule["columns"]).count().filter(F.col("count") > 1)
    return duplicates.count() == 0

def check_data_type(df, rule):
    actual_type = (df.schema[rule["column"]].dataType.simpleString())
    return actual_type == rule["expected_type"]

# COMMAND ----------

