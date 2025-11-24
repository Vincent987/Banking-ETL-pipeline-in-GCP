# Data Pipeline Documentation
This document outlines the core data pipeline tasks for the banking ETL project, including synchronization, ingestion, processing, and end-to-end risk assessment workflows.

## Task 1: Daily Transaction Table Synchronization
**Objective**: Perform daily scheduled synchronization of the transaction tables (Account, Transaction, Payment) from the relational database to BigQuery.

### Workflow
1. Initialize Spark
2. Determine the load type (full/incremental) per table
3. Calculate partitioning information
4. Read database data in parallel
5. Add load timestamps (load_dt & load_ts)
6. Write to BigQuery (raw layer)
7. Update checkpoints for subsequent incremental loads

## Task 2: API Data Ingestion
**Objective**: Ingest procurement-related data via API and process it through the raw-to-curated pipeline.

### Key Notes
- No asynchronous data retrieval; relies on a simple `for` loop for data fetching.
- `bq_full_load` acts as an end-to-end "data transporter" to deliver stage outputs to the data warehouse.

### Workflow
1. **Data Structuring**: Create DataFrames based on the predefined schema
2. **Raw Data Storage**: Persist data to the raw table
3. **Data Processing**:
   - Risk classification
   - Currency detail extraction
   - Identification of the country with the largest population
4. **Curated Data Storage**: Persist processed data to the analytics/curated table

## Task 3: Data Processing (SCD Implementation)
**Objective**: Implement Slowly Changing Dimension (SCD) logic to manage master data updates and historical tracking.

### Sub-tasks
1. **Develop `branch scd1.sql` & `cust scd1.sql`**
   - Implement SCD Type 1 (overwrite update)
   - Handle synchronization of basic information for branch offices and customers
   - Business logic is straightforward, laying the groundwork for subsequent complex processing

2. **Develop `loan scd2.sql`**
   - Focus on SCD Type 2 (historical version retention)
   - Process historical trajectory of loan data:
     - Effective time
     - Expiration time
     - Version number

## Task 4: Loan Risk Assessment Pipeline (`loan_risk_pipeline_parallel`)
**Objective**: Build an end-to-end loan data processing pipeline to support reliable loan risk assessment.

### Core Capabilities
- Leverages Airflow's task scheduling for full automation
- Key steps executed in parallel to optimize efficiency

### Workflow
Extract → Upload → Load → Transform → Validate → Notify
