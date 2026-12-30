Sales Data Processing
This project processes customer, product and order data in Databricks. The main objective is to prepare a sales master table and calculate profit across different years, product categories and customers.

PySpark is used for ingestion, transformation, aggregation and data quality checks. SQL is used for the final reporting queries.
Source files
The input files are stored in the Unity Catalog volume:

/Volumes/pei_sales/master/sales/
File	Description
Customer.xlsx	Customer details
Products.csv	Product details, category and subcategory
Orders.json	Order details, quantity, discount and profit
All output tables are stored in the pei_sales.master schema as Delta tables.
Notebook structure
Notebook	Description
raw_sales	Reads the source files and creates raw tables from above input files.
transform_sales	Cleans customer and product data and joins it with orders.
gold_data	Calculates profit by year, category, subcategory and customer.
test/*	Tests the transformation functions using sample data.
run_test This is single file to run all test file under test/ folder
dq_for_all_tables	Validates tables based on rules defined in a JSON file.
Data processing
Raw tables
The source files are loaded into raw_customers, raw_products and raw_orders. Explicit schemas are used for CSV and JSON ingestion. The Excel file is read using pandas and openpyxl before converting it into a Spark DataFrame.

Column names are converted to lowercase with underscores for consistency. The product CSV reader is configured to handle commas and escaped double quotes inside product names.
Enriched tables
- transform_customers: Contains customer ID, name and country. Missing customer names are replaced with Unknown.
- transform_products: Contains product ID, category and subcategory. Duplicate category mappings are removed to avoid duplicate order records during joins.
- sales_master: Contains order information along with customer and product details. Profit is rounded to two decimal places and year is derived from the order date.
Left joins are used to retain all order records. Missing product or customer descriptions are assigned Unknown. Negative profit values are retained as they represent losses.
Gold table
The profit_aggregate table contains total profit grouped by year, product category, product subcategory, customer ID and customer name.

Customer ID is included in the grouping to avoid combining different customers with the same name.
Data quality
Dq rules are maintained separately in:

/Volumes/pei_sales/master/sales/config/dq_contract.json

The data quality notebook reads this file and runs the corresponding PySpark validation functions. The checks include:
- Null and blank values in mandatory columns.
- Duplicate keys in enriched tables.
- Valid quantity, discount and date values.


Validation results are appended to pei_sales.master.dq_results for each run, including failed checks.
Unit testing
Unit tests use small sample Spark DataFrames to check customer cleaning, product deduplication, order enrichment, profit rounding and aggregation. The tests also cover missing product references and negative profit values.

Transformation functions should be imported from a common notebook so that running unit tests does not write or overwrite actual tables. Any failed assertion causes the test notebook to fail.
SQL reporting
The following reports are generated from the profit_aggregate table:
1. Profit by year.
2. Profit by year and product category.
3. Profit by customer.
4. Profit by customer and year.
Running the project
1. Create the pei_sales.master schema and the sales volume if they do not already exist.
2. Upload the three source files and the JSON contract to the paths mentioned above.
3. Import the notebooks into Databricks and install openpyxl for Excel ingestion.
4. Create a Databricks job and configure the notebook dependencies as shown below.
5. Run the job and review the logs, unit test results and data quality results.
raw_sales
    -> transform_sales
    -> gold_data
    -> run_test
    -> dq_for_all_tables
Each task should run only after the previous task succeeds. Python logging is used throughout the pipeline, and exceptions are raised after logging so that failures are visible in the Databricks job.

The pipeline uses a full refresh approach since the input files are static. Output tables are overwritten on each run, except for the data quality results table, which maintains run history.