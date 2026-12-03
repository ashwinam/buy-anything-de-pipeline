# Buy Anything – Azure Data Lakehouse Project

An end-to-end Azure Data Engineering project demonstrating incremental data ingestion, Medallion Architecture, PySpark transformations, dimensional modeling, Delta Lake upserts, and workflow orchestration using Azure Data Factory and Azure Databricks.

## Project Overview

This project implements a cloud-based Data Lakehouse solution using Microsoft Azure services. The objective is to build a scalable data pipeline that ingests data from Azure SQL Database, processes it through Bronze, Silver, and Gold layers, and prepares analytics-ready datasets.

The project also demonstrates how to orchestrate dependent data processing tasks using both Databricks Jobs and Azure Data Factory.

## Architecture

The solution follows the Medallion Architecture:

![alt text](docs/images/image.png)

### Technology Stack

| Category | Technologies |
|---|---|
| Cloud Platform | Microsoft Azure |
| Data Ingestion | Azure Data Factory |
| Data Storage | Azure Data Lake Storage Gen2 |
| Source Database | Azure SQL Database |
| Data Processing | Azure Databricks, PySpark |
| Storage Formats | Parquet, Delta Lake |
| Data Modeling | Dimensional Modeling, Star Schema |
| Incremental Processing | Watermark-based Loading |
| Upsert Operations | Delta Lake MERGE |
| Orchestration | Databricks Jobs, Azure Data Factory |

## Data Pipeline Implementation

### 1. Data Ingestion – Bronze Layer

**Objective:** Extract source data from Azure SQL Database and store it in the Bronze layer.

Implementation:

- Configured Azure Data Factory pipelines to connect to Azure SQL Database.
- Implemented incremental data ingestion using watermark-based processing.
- Used the Last Modified Timestamp to identify records that were created or modified since the previous load.
- Stored ingested data in Azure Data Lake Storage Gen2 in Parquet format.

### 2. Data Transformation – Silver Layer

**Objective:** Clean and prepare the ingested data for analytical processing.

Implementation:

- Read Bronze-layer Parquet files using PySpark in Azure Databricks.
- Performed data cleaning and preprocessing.
- Standardized source data and prepared the datasets for downstream transformations.
- Persisted the transformed datasets in the Silver layer.

### 3. Dimensional Modeling – Gold Layer

**Objective:** Transform cleaned Silver-layer data into analytics-ready fact and dimension tables.

Implemented the following dimension tables:

| Dimension | Description |
|---|---|
| Dim_Customer | Stores customer-related attributes |
| Dim_Product | Stores product-related attributes |
| Dim_Date | Stores date-related attributes |
| Dim_Region | Stores sales region attributes |

**Fact Table: Fact_Sales**

Created a Sales fact table containing numerical business measures and foreign keys referencing the dimension tables.

The Gold layer follows a Star Schema approach, allowing analytical queries to combine business measures with descriptive dimension attributes.

### 4. Incremental Upsert – Delta Lake

Implemented SCD Type 1 upsert logic using Delta Lake MERGE operations.

- Matched existing records using business keys.
- Updated existing records when matching records were found.
- Inserted new records when no matching record existed.
- Used Delta Lake MERGE to handle insert and update operations within the target dimension tables.

This approach supports incremental dimension loading without requiring a complete reload of the target tables.

### 5. Pipeline Orchestration – Databricks Jobs

Created a Databricks Job to orchestrate the notebook execution workflow.

The execution follows these dependencies:

1. Run the Silver transformation notebook.
2. Execute the Customer, Product, Date, and Region dimension notebooks in parallel after Silver completes.
3. Execute the Fact Sales notebook after all dimension notebooks complete.

This dependency-based execution ensures that the fact table is processed only after its required dimension tables are ready.

### 6. Pipeline Orchestration – Azure Data Factory

To demonstrate orchestration using Azure Data Factory, recreated the same notebook execution structure using ADF pipelines.

- Configured Azure Databricks notebook activities.
- Established activity dependencies.
- Executed dimension notebooks in parallel after Silver processing.
- Triggered Fact Sales processing after all dimension activities succeeded.

Both Databricks Jobs and Azure Data Factory were used to demonstrate alternative approaches to orchestrating the same data processing workflow.

## Key Concepts Demonstrated

- Medallion Architecture (Bronze, Silver, and Gold).
- Incremental data ingestion using watermark-based processing.
- PySpark DataFrame transformations.
- Dimensional modeling and Star Schema.
- Fact and dimension table creation.
- SCD Type 1 implementation using Delta Lake MERGE.
- Delta Lake transaction logs and ACID transaction concepts.
- Parquet file storage.
- Databricks Jobs and task dependencies.
- Azure Data Factory pipeline orchestration.

---

**Project:** Buy Anything – Azure Data Lakehouse Pipeline  
**Focus:** Azure Data Engineering | PySpark | Databricks | Delta Lake | Data Modeling