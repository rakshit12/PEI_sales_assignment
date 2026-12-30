# Databricks notebook source
import logging
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("transform_sales")

logger.setLevel(logging.INFO)
schema = "pei_sales.master"

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

try:
    logger.info("Starting sales enrichment")

    customers = spark.table("pei_sales.master.raw_customers")
    products = spark.table("pei_sales.master.raw_products")
    orders = spark.table("pei_sales.master.raw_orders")
    logger.info("transform_customers")
    tf_customers = transform_customers(customers)
    logger.info("transform products")
    tf_products = transform_products(products)
    tf_customers.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("pei_sales.master.enriched_customers")

    tf_products.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("pei_sales.master.enriched_products")

    logger.info("creating sales master table")

    sales_master = transform_orders(orders,tf_customers,tf_products)
    sales_master.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("pei_sales.master.sales_master")
    logger.info("sales transform done")
except Exception:
    logger.exception("failed sales transform")
    raise

# COMMAND ----------

