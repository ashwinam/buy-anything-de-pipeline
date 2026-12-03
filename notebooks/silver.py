# Databricks notebook source
from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC # Establishing Connection

# COMMAND ----------

# Add configuration
spark.conf.set("fs.azure.account.key.storageaccountadlsv2.dfs.core.windows.net", "")

# COMMAND ----------

# Get the list of files
files = dbutils.fs.ls("abfss://bronze@storageaccountadlsv2.dfs.core.windows.net")

# First object of file
parquet_file = files[0]

# get the file name
file_name = parquet_file.name

# get the path
file_path = parquet_file.path

# COMMAND ----------

df = spark.read.parquet(file_path)
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Schema

# COMMAND ----------

df.printSchema()

# COMMAND ----------


# Convert the data into title case

# COMMAND ----------

df = df.withColumn("CustomerName", initcap(col("CustomerName")))

# Doing it for multiple columns
df = df.withColumns({
    "ProductCategory": initcap(col("ProductCategory")),
    "ProductName": initcap(col("ProductName")),
    "Country": initcap(col("Country")),
    "SalesRegion": initcap(col("SalesRegion"))
})

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Remove rows where all of the values are missing

# COMMAND ----------

df = df.dropna(how="all")
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Check duplicates and remove them

# COMMAND ----------

df = df.dropDuplicates()

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Store the file into silver

# COMMAND ----------

df.write.format('parquet').mode('overwrite').option('path', 'abfss://silver@storageaccountadlsv2.dfs.core.windows.net/silverdata/').save()

# COMMAND ----------

