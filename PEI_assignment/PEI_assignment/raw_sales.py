# Databricks notebook source
# MAGIC %pip install openpyxl

# COMMAND ----------

# DBTITLE 1,Run common helpers notebook
# MAGIC %run ./common

# COMMAND ----------

import pandas as pd
import logging
from pyspark.sql import functions as F
from pyspark.sql.types import StructType,StructField,StringType,IntegerType,DecimalType

logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")

logger = logging.getLogger("raw_sales")
logger.setLevel(logging.INFO)
#for production all this volumne path can be parameterized o our databricks notebooks
path = "/Volumes/pei_sales/master/sales/"
schema = "pei_sales.master"

# COMMAND ----------

#read customer data
#since there are some excel file so used pandas to create datarame i could also used spark connector to read excel
try:
    logger.info("reading customer excel file")
    customer_pdf = pd.read_excel(path + "Customer.xlsx",dtype=str,keep_default_na=False)
    customers = spark.createDataFrame(customer_pdf)
    customers = rename_columns(customers)
    write_table(customers, "pei_sales.master.raw_customers")
except Exception:
    logger.exception("Failed to load customers")
    raise

# COMMAND ----------

#reading poduct data
try:
    logger.info("Reading product CSV file")
    #since there are some corrupt record in our csv so adding _corrupt_record feild
    product_schema = StructType([
    StructField("Product ID", StringType(), True),
    StructField("Category", StringType(), True),
    StructField("Sub-Category", StringType(), True),
    StructField("Product Name", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Price per product", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
    ])
    #since there are some malformed record with double quotes used below option to fix those 
    
    products = spark.read.option("header", True).option("mode", "FAILFAST").option("enforceSchema", True).option("encoding", "UTF-8").option("quote", '"').option("escape", '"').option("multiLine", True).schema(product_schema).csv(path + "Products.csv")

    products = rename_columns(products)

    record_count = products.count()
    logger.info(f"total product recordsare{record_count}")
    products = products.cache()
    products.count()
    # Check for bad records intitally
    bad_records = products.filter(F.col("_corrupt_record").isNotNull())
    display(bad_records)

    print("corrupted records are", bad_records.count())
    write_table(products, "pei_sales.master.raw_products")
    logger.info("Product ingestion completed successfullyy")
except Exception:
    logger.exception("Failedto load products")
    raise

# COMMAND ----------

#reading orders data
try:
    logger.info("Reading orders JSON file")
    order_schema = StructType([
    StructField("Row ID", IntegerType(), True),
    StructField("Order ID", StringType(), True),
    StructField("Order Date", StringType(), True),
    StructField("Ship Date", StringType(), True),
    StructField("Ship Mode", StringType(), True),
    StructField("Customer ID", StringType(), True),
    StructField("Product ID", StringType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("Price", DecimalType(18, 4), True),
    StructField("Discount", DecimalType(10, 4), True),
    StructField("Profit", DecimalType(28, 8), True)])
    
    orders = (spark.read.option("multiLine", True).option("mode", "FAILFAST").schema(order_schema).json(path + "Orders.json"))

    orders = rename_columns(orders)
    logger.info(f"Order records:{orders.count()}")
    write_table(orders, "pei_sales.master.raw_orders")
except Exception:
    logger.exception("failed toload orders")
    raise

# COMMAND ----------

