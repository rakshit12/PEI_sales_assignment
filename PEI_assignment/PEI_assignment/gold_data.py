# Databricks notebook source
# MAGIC %run ./common

# COMMAND ----------

import logging
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")

logger = logging.getLogger("sales_aggregation")
logger.setLevel(logging.INFO)
schema = "pei_sales.master"
try:
    logger.info("Starting profit aggregation")
    sales_master = spark.table(f"{schema}.sales_master")
    profit_agg = aggregate_profit(sales_master)

    profit_agg.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{schema}.profit_aggregate")
    logger.info("rofit aggregation completed successfully")
except Exception:
    logger.exception("Profit aggregation failed")
    raise

# COMMAND ----------

##SQL queries for output

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Profit by Year
# MAGIC select year, round(sum(total_profit), 2) AS profit from pei_sales.master.profit_aggregate
# MAGIC group by year
# MAGIC order by year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Profit by Year + Product Category
# MAGIC select year, product_category,round(sum(total_profit), 2) AS profit
# MAGIC from pei_sales.master.profit_aggregate
# MAGIC group by year, product_category
# MAGIC order by year,product_category;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Profit by Customer
# MAGIC select customer_id,customer_name,round(sum(total_profit), 2) AS profit
# MAGIC from pei_sales.master.profit_aggregate
# MAGIC group by customer_id,customer_name order by profit DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Profit by Customer + Year
# MAGIC select customer_id,customer_name,year,round(sum(total_profit), 2) AS profit
# MAGIC from pei_sales.master.profit_aggregate
# MAGIC group by customer_id,customer_name,year
# MAGIC order by customer_id,year;

# COMMAND ----------

