# Databricks notebook source
# MAGIC %md
# MAGIC # Create an dimension table for Date

# COMMAND ----------

# MAGIC %md
# MAGIC ## import pyspark
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create an widget to check the count of incremental pipeline, how many times it ran

# COMMAND ----------

dbutils.widgets.text("Incremental Pipeline", "0")

# COMMAND ----------

# Get the widget value
dbutils.widgets.get("Incremental Pipeline")

# COMMAND ----------

# MAGIC %md
# MAGIC # Establish an connection

# COMMAND ----------

spark.conf.set("fs.azure.account.key.storageaccountadlsv2.dfs.core.windows.net", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check connection

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://silver@storageaccountadlsv2.dfs.core.windows.net/silverdata`

# COMMAND ----------

df = spark.sql(
    """
    SELECT DISTINCT(OrderDate) as OrderDate FROM parquet.`abfss://silver@storageaccountadlsv2.dfs.core.windows.net/silverdata`
    """
)

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Work on Date dimension

# COMMAND ----------

df_src = df.withColumns({
    "year": year(col("OrderDate")),
    "month": month(col("OrderDate")),
    "day": day(col("OrderDate"))
                         })


df_src.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # SCD Type - 1 (Slowly Changing Dimension)

# COMMAND ----------

# MAGIC %md
# MAGIC ## get the gold layer data as a df_sink

# COMMAND ----------

from delta.tables import DeltaTable

path = 'abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Date'

if DeltaTable.isDeltaTable(spark, path):
    # This throws an error
    df_sink = spark.sql(
        """
        SELECT * FROM delta.`abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Date`
        """
    )
else:
    df_sink = spark.createDataFrame([], schema='OrderDate date, year integer, month integer, day integer, dim_Date_key integer')

df_sink.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Old & new records - left join

# COMMAND ----------

df = spark.sql(
    """
    SELECT * 
    FROM {df_src}
    LEFT JOIN {df_sink}
        ON {df_src}.OrderDate = {df_sink}.OrderDate;
    """, df_src=df_src, df_sink=df_sink
)

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### we can do joins using pyspark

# COMMAND ----------

df = df_src.join(df_sink, df_src.OrderDate == df_sink.OrderDate, how="left")
# Select only Order date, Year, Month, Day from source and dim date key from sink
df = df.select(df_src.OrderDate, df_src.year, df_src.month, df_src.day, df_sink.dim_Date_key)
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Seperate the old and new datas

# COMMAND ----------

# MAGIC %md
# MAGIC ## Old Data

# COMMAND ----------

df_old = df.filter(df['dim_Date_key'].isNotNull())

df_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## New Data

# COMMAND ----------

df_new = df.filter(df['dim_Date_key'].isNull())

df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Get the maximum Product key

# COMMAND ----------

from delta.tables import DeltaTable

path = 'abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Date'

if DeltaTable.isDeltaTable(spark, path):
    max_row = df.select(max(df_sink['dim_Date_key']))
    max_value = max_row.show()
else:
    max_value = 0

# COMMAND ----------

# MAGIC %md
# MAGIC # Creating surrogate key
# MAGIC

# COMMAND ----------

df_new = df_new.withColumn('dim_Date_key', max_value + monotonically_increasing_id() + 1)
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Union the old and new

# COMMAND ----------

df = df_old.union(df_new)
df.display()

#  This is new table with updated values

# COMMAND ----------

# MAGIC %md
# MAGIC # Upsert the data into gold

# COMMAND ----------

from delta.tables import DeltaTable

path = 'abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Date'

if DeltaTable.isDeltaTable(spark, path):
    delta_table = DeltaTable.forPath(spark, path)
    delta_table.alias('target').merge(df.alias('source'), 'target.dim_Date_key = source.dim_Date_key').whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print("Table is updated.")
else:
    # new data overwriting
    df.write.format('delta').mode('overwrite').option('mergeSchema', 'true').save(path)
    print("Table is created.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Check the data for verification

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM delta.`abfss://gold@storageaccountadlsv2.dfs.core.windows.net/dim_Date`

# COMMAND ----------

