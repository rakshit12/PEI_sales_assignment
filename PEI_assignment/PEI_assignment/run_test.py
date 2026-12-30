# Databricks notebook source
# MAGIC %run ./test/test_transform_customers

# COMMAND ----------

# MAGIC %run ./test/test_transform_products

# COMMAND ----------

# MAGIC %run ./test/test_order_enrichment

# COMMAND ----------

# MAGIC %run ./test/test_profit_aggregation

# COMMAND ----------

import logging

logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("running_sales_unit_tests")
logger.setLevel(logging.INFO)
tests = [test_transform_customers,test_transform_products,test_order_enrichment,test_profit_aggregation]
failed_tests = []

#for all the test cases i have not created any fixture since databricks already have a spark sessions
for test in tests:
    try:
        logger.info(f"running {test.__name__}")
        test()
        logger.info(f"passes {test.__name__}")
    except Exception:
        logger.exception(f"failed {test.__name__}")
        failed_tests.append(test.__name__)
if failed_tests:
    raise AssertionError(f"failedtests {failed_tests}")
logger.info("All unit tests done")

# COMMAND ----------

