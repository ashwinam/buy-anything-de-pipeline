# Databricks notebook source
# MAGIC %md
# MAGIC # Import Pyspark
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create a widget

# COMMAND ----------

dbutils.widgets.text("Incremental Pipeline", "0")

# COMMAND ----------

dbutils.widgets.get("Incremental Pipeline")

# COMMAND ----------

# MAGIC %md
# MAGIC # Establishing an connection

# COMMAND ----------

spark.conf.set("fs.azure.account.key.storageaccountadlsv2.dfs.core.windows.net", "")

# COMMAND ----------

# MAGIC %md 
# MAGIC # Load all Dimensions

# COMMAND ----------

# MAGIC %md
# MAGIC ## load customer dimension

# COMMAND ----------

customer_dim_df = spark.sql(
    """
    SELECT * FROM delta.`abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Customer`
    """
)

customer_dim_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load product dimension

# COMMAND ----------

product_dim_df = spark.sql(
    """
    SELECT * FROM delta.`abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Product`
    """
)

product_dim_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load date dimension

# COMMAND ----------

date_dim_df = spark.sql(
    """
    SELECT * FROM delta.`abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Date`
    """
)

date_dim_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Region dimension

# COMMAND ----------

region_dim_df = spark.sql(
    """
    SELECT * FROM delta.`abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Region`
    """
)

region_dim_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Load silver data

# COMMAND ----------

sales_data_df = spark.sql(
    """
    SELECT * FROM parquet.`abfss://silver@storageaccountadlsv2.dfs.core.windows.net/silverdata`
    """
)

sales_data_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join sales data with all dimensions dfs

# COMMAND ----------

fact_df = spark.sql(
    """
    SELECT 
        {customer_dim_df}.dim_Customer_Key,
        {product_dim_df}.dim_Product_key,
        {date_dim_df}.dim_Date_key,
        {region_dim_df}.dim_Region_key,
        sales.UnitPrice,
        sales.Quantity,
        sales.TotalPrice
    FROM parquet.`abfss://silver@storageaccountadlsv2.dfs.core.windows.net/silverdata` AS sales
    LEFT JOIN {customer_dim_df}
        On {customer_dim_df}.CustomerID = Sales.CustomerID
    LEFT JOIN {product_dim_df}
        On {product_dim_df}.ProductID = Sales.ProductID
    LEFT JOIN {date_dim_df}
        ON {date_dim_df}.OrderDate = Sales.OrderDate
    LEFT JOIN {region_dim_df}
        ON {region_dim_df}.SalesRegion = Sales.SalesRegion;
    """, 
    customer_dim_df = customer_dim_df,
    product_dim_df = product_dim_df,
    date_dim_df = date_dim_df,
    region_dim_df = region_dim_df
) 

fact_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # SCD Type 1 - UPSERT

# COMMAND ----------

from delta.tables import DeltaTable

path = 'abfss://gold@storageaccountadlsv2.dfs.core.windows.net/fact-sales'

if DeltaTable.isDeltaTable(spark, path):
    delta_table = DeltaTable.forPath(spark, path)
    delta_table.alias('target').merge(fact_df.alias('source'), \
    """
    target.dim_Customer_key = source.dim_Customer_key AND
    target.dim_Product_key = source.dim_Product_key AND
    target.dim_Date_key = source.dim_Date_key AND
    target.dim_Region_key = source.dim_Region_key
    """).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    print("Table is updated.")
else:
    fact_df.write.format('delta').mode('overwrite').option('mergeSchema', 'true').save(path)

    print('Table is created.')

# COMMAND ----------

