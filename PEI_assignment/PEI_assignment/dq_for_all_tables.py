# Databricks notebook source
# MAGIC %run ./common

# COMMAND ----------

import json
import logging
from functools import reduce
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("data_quality")
logger.setLevel(logging.INFO)

config_path = "/Volumes/pei_sales/master/sales/dq_contracts.json"
#for this i have used some basic checks like not_null and empty but we can also add some bussiness specfic rules in our data contract as well

#also for assignment i have added this dq to last but we could also add this check before every transformation step

mapping_rules = {
    "not_empty": check_not_empty,
    "not_null": check_not_null,
    "unique": check_unique,
    "data_type": check_data_type
}

#under volumne we have create data quality contracts in format 
#   {
#           "catalog":"name of the catalog",
#           "schema": "name of the schema",
#           "tables":[list of table name with format check type and columne to check as 
#           "check":"check type","columns": "[list of columns]"]
# currently four checks are supported for this assignment "not_empty","not_null","unique","data_type"
#    }
try:
    logger.info("loading data quality contract")
    with open(config_path, "r") as file:
        config = json.load(file)
    schema = f"{config['catalog']}.{config['schema']}"
    logger.info("dq contract loaded")
except Exception:
    logger.exception("failed to load dq contract")
    raise

# COMMAND ----------

results = []
for table_name, rules in config["tables"].items():
    full_table_name = f"{schema}.{table_name}"
    logger.info(f"validating table {full_table_name}")
    try:
        df = spark.table(full_table_name)
        for rule in rules:
            check_typ = rule["check"]
            try:
                check_f = mapping_rules[check_typ]
                passed = check_f(df, rule)
                if passed:
                    status = "Passsed"
                    message = "validation done"
                    logger.info(f"Passed for {table_name} with {check_f}")
                else:
                    status = "Failed"
                    message = "validation failed"
                    logger.error(f"Failed for {table_name} withh {check_f}")
            except Exception as e:
                status = "Failed"
                message = str(e)
                logger.exception(f"error {check_f}")
            results.append((table_name,check_f,json.dumps(rule),status,message))
    except Exception as e:
        logger.exception(f"unable to validate Table: {table_name}")
        results.append((table_name,"table_read","{}","FAILED",str(e)))

# COMMAND ----------

import uuid

run_id = str(uuid.uuid4())
result_schema = """
    table_name STRING,
    check_type STRING,
    rule STRING,
    status STRING,
    message STRING
"""
dq_results = (spark.createDataFrame(results, result_schema).withColumn("run_id", F.lit(run_id))
    .withColumn("execution_timestamp", F.current_timestamp())
)
try:
    dq_results.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(f"{schema}.dq_results")
    logger.info("dq results have been saved ")
except Exception:
    logger.exception("failed to Save dq results")
    raise
display(dq_results)

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table pei_sales.master.dq_results

# COMMAND ----------

