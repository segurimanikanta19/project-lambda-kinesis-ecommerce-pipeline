# System Architecture Documentation

## Document Purpose

This document provides detailed technical architecture diagrams and design documentation for the Serverless E-Commerce Clickstream Analytics Platform. It complements the main README.md with visual system design representations and component interaction flows.

## Table of Contents

1. High-Level Architecture Diagram
2. Detailed Component Interaction Flow
3. Data Flow Architecture
4. Infrastructure Dependency Graph
5. Deployment Architecture
6. Security Architecture

---

## 1. High-Level Architecture Diagram

```
+---------------------------------------------------------------------------------+
|                          E-COMMERCE CLICKSTREAM ANALYTICS                        |
|                           Serverless Data Processing Pipeline                    |
+---------------------------------------------------------------------------------+

+------------------+
| Event Producer   |  Simulates real-time user clickstream events
| (Docker)         |  - page_view, add_to_cart, purchase
+--------+---------+  - Continuous event generation with randomized timing
         |            - Nested JSON structure with user, product, device metadata
         | JSON events via Boto3 SDK
         v
+------------------+
| Amazon Kinesis   |  Managed streaming ingestion service
| Data Firehose    |  - Buffer: 60 seconds OR 1 MB (whichever first)
+--------+---------+  - GZIP compression
         |            - Error handling and retry logic
         | Batched delivery
         v
+------------------+
| S3 RAW Zone      |  Immutable landing zone (System of Record)
| Landing Layer    |  - Format: Newline-delimited JSON (NDJSON)
+------------------+  - Compression: GZIP
| Partitioning:    |  - Encryption: SSE-S3
| year=YYYY/       |  - Lifecycle: Configurable retention
| month=MM/        |
| day=DD/          |
+--------+---------+
         |
         | EventBridge scheduled trigger (every 15 minutes)
         v
+------------------+
| AWS Glue ETL Job |  Batch transformation using Apache Spark
| (PySpark)        |  - Schema validation and enforcement
+------------------+  - Deduplication on event_id
| Transformations: |  - JSON to Parquet conversion
| - Parse JSON     |  - Time-based partition derivation
| - Validate       |  - Nested structure preservation
| - Deduplicate    |  - Data quality checks with quarantine
| - Convert        |
| - Partition      |
+--------+---------+
         |
         | Writes processed data
         v
+------------------+
| S3 PROCESSED     |  Curated analytics-optimized zone
| Zone             |  - Format: Apache Parquet (columnar)
| Curated Layer    |  - Compression: Snappy
+------------------+  - Partitioning: year/month/day (from event_time)
| Partitioning:    |  - 70-90% storage reduction vs JSON
| year=YYYY/       |
| month=MM/        |
| day=DD/          |
+--------+---------+
         |
         | Glue Crawler metadata discovery
         v
+------------------+
| AWS Glue Data    |  Centralized metadata catalog
| Catalog          |  - Database: clickstream_db
+------------------+  - Table schema with nested structures
| Schema Registry: |  - Partition metadata
| - Tables         |  - Schema versioning
| - Partitions     |
| - Statistics     |
+--------+---------+
         |
         | Metadata for query execution
         v
+------------------+
| Amazon Athena    |  Serverless SQL query engine
| Query Engine     |  - Standard SQL:2016
+------------------+  - Presto-based execution
| Query Features:  |  - Partition pruning
| - SQL analytics  |  - Columnar scan optimization
| - Ad-hoc queries |  - Pay per TB scanned
| - BI integration |
+--------+---------+
         |
         | Query results
         v
+------------------+
| Business         |  Data consumers
| Intelligence     |  - Dashboards
| / Consumers      |  - Reports
+------------------+  - ML pipelines
```

---

## 2. Detailed Component Interaction Flow

```
+---------------------------------------------------------------------------------+
|                         DETAILED COMPONENT INTERACTIONS                          |
+---------------------------------------------------------------------------------+

PHASE 1: EVENT GENERATION AND INGESTION
+----------------------------------------+
|                                        |
|  +-------------+    HTTP/TLS           |    +----------------------+
|  | Event       |-----------------+     |    | Kinesis Firehose     |
|  | Producer    |    PutRecord    |     |    | Buffer Manager       |
|  | Container   |    PutRecordBatch     |    +----------------------+
|  +-------------+                 |     |            |
|       |                          v     |            | Time: 60s OR
|       | Generates events   +----+------+------+     | Size: 1 MB
|       | at 0.3-3s intervals| Firehose API      |    |
|       |                    | Endpoint          |    v
|       |                    +-------------------+    +----------------------+
|       |                            |                | Batch Aggregator     |
|       |                            v                +----------------------+
|       |                    +-------------------+            |
|       +----JSON Event----> | Record Validation |            | GZIP compression
|                            +-------------------+            |
|                                    |                        v
|                                    |                +----------------------+
|                                    |                | S3 PUT Object        |
|                                    v                +----------------------+
|                            +-------------------+            |
|                            | Delivery Guarantees|           |
|                            | - Retry on failure |           v
|                            | - Error logging    |    s3://raw-bucket/
|                            +-------------------+    year=YYYY/month=MM/day=DD/
|                                                     filename.gz
+----------------------------------------+


PHASE 2: SCHEDULED BATCH PROCESSING
+----------------------------------------+
|                                        |
|  +------------------+                  |
|  | EventBridge Rule |  Cron: rate(15 minutes)
|  +--------+---------+                  |
|           |                            |
|           | Trigger at :00, :15, :30, :45
|           v                            |
|  +------------------+                  |    +------------------------+
|  | Glue Job         |                  |    | Execution Environment  |
|  | StartJobRun API  |----------------->|    | - Spark cluster        |
|  +------------------+                  |    | - 2x G.1X workers      |
|                                        |    | - Python 3 / Glue 3.0  |
|                                        |    +------------------------+
|  +------------------+                  |            |
|  | S3 RAW Zone      |                  |            | Read via Spark
|  +--------+---------+                  |            |
|           |                            |            v
|           | Glue DynamicFrame read     |    +------------------------+
|           | with bookmarks             |    | Data Processing Steps  |
|           |                            |    +------------------------+
|           v                            |    1. Read NDJSON from S3
|  +------------------+                  |    2. Decompress GZIP
|  | Transformation   |                  |    3. Parse JSON schema
|  | Logic Execution  |                  |    4. Validate required fields
|  +------------------+                  |    5. Deduplicate on event_id
|       |                                |    6. Derive partition columns
|       | Process batch                  |    7. Convert to Parquet
|       |                                |    8. Write partitioned output
|       v                                |
|  +------------------+                  |            |
|  | Quality Checks   |                  |            v
|  +--------+---------+                  |    +------------------------+
|           |                            |    | Output Targets         |
|           +-- Valid records ---------->|    +------------------------+
|           |                            |    | PROCESSED Zone:        |
|           +-- Invalid records -------->|    |   s3://processed/      |
|                                        |    |   clickstream/         |
|  +------------------+                  |    |   year=Y/month=M/day=D |
|  | S3 PROCESSED     |                  |    |                        |
|  | Zone             |                  |    | Quarantine Zone:       |
|  +------------------+                  |    |   s3://processed/      |
|           |                            |    |   quarantine/          |
|           v                            |    +------------------------+
|  +------------------+                  |
|  | Glue Catalog     |                  |
|  | Update           |                  |
|  +------------------+                  |
|       | Register new partitions        |
|       | Update table statistics        |
|       |                                |
+-------+--------------------------------+


PHASE 3: ANALYTICAL QUERY EXECUTION
+----------------------------------------+
|                                        |
|  +------------------+                  |
|  | Athena Query     |  SELECT * FROM table WHERE year=2025
|  | Submission       |                  |
|  +--------+---------+                  |
|           |                            |
|           | Query planning             |
|           v                            |
|  +------------------+                  |    +------------------------+
|  | Glue Catalog     |----------------->|    | Metadata Retrieval     |
|  | Metadata Lookup  |                  |    | - Table schema         |
|  +------------------+                  |    | - Partition list       |
|                                        |    | - Column statistics    |
|           |                            |    +------------------------+
|           | Return metadata            |
|           v                            |
|  +------------------+                  |
|  | Query Optimizer  |  Partition pruning based on WHERE clause
|  +--------+---------+                  |
|           |                            |
|           | Generate execution plan    |
|           v                            |
|  +------------------+                  |    +------------------------+
|  | Presto Engine    |  Distributed query execution
|  | Execution        |                  |    | Worker Nodes           |
|  +--------+---------+                  |    | - Read S3 files        |
|           |                            |    | - Columnar scan        |
|           | Parallel S3 reads          |    | - Pushdown filters     |
|           v                            |    +------------------------+
|  +------------------+                  |
|  | S3 PROCESSED     |  Read only required partitions and columns
|  | Zone             |                  |
|  +--------+---------+                  |
|           |                            |
|           | Return result set          |
|           v                            |
|  +------------------+                  |
|  | Query Result     |  Write to S3 result bucket
|  | Output           |                  |
|  +------------------+                  |
|                                        |
+----------------------------------------+
```

---

## 3. Data Flow Architecture

```
+---------------------------------------------------------------------------------+
|                              DATA FLOW ARCHITECTURE                              |
+---------------------------------------------------------------------------------+

EVENT STRUCTURE TRANSFORMATION:

[1] RAW Event (JSON - Producer Output)
+------------------------------------------------------------------+
| {                                                                |
|   "event_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",          |
|   "event_type": "add_to_cart",                                 |
|   "event_time": "2025-01-15T14:32:18.123456Z",                 |
|   "user": {                                                     |
|     "user_id": "user_12345",                                   |
|     "session_id": "session_67890",                             |
|     "is_logged_in": true                                       |
|   },                                                            |
|   "product": {                                                  |
|     "product_id": "sku-10001",                                 |
|     "name": "Noise Cancelling Headphones",                     |
|     "brand": "sony",                                           |
|     "category": "electronics",                                 |
|     "price": 299.99,                                           |
|     "currency": "USD"                                          |
|   },                                                            |
|   "page": { "url": "/product", "referrer": "/" },              |
|   "device": {                                                   |
|     "device_type": "mobile",                                   |
|     "browser": "Chrome",                                       |
|     "os": "iOS",                                               |
|     "user_agent": "Mozilla/5.0..."                            |
|   },                                                            |
|   "geo": {                                                      |
|     "city": "Seattle",                                         |
|     "region": "Washington",                                    |
|     "country": "United States"                                |
|   },                                                            |
|   "network": { "ip_address": "203.0.113.42" }                 |
| }                                                               |
+------------------------------------------------------------------+
         |
         | Firehose delivery
         v
[2] S3 RAW Zone (GZIP compressed NDJSON)
+------------------------------------------------------------------+
| s3://megazone-clickstream-raw-demo/                             |
|   year=2025/month=01/day=15/                                    |
|     clickstream-1-2025-01-15-14-30-00-xyz.gz                   |
|                                                                  |
| File contents (after decompression):                            |
| {"event_id":"...","event_type":"...","event_time":"...",...}    |
| {"event_id":"...","event_type":"...","event_time":"...",...}    |
| {"event_id":"...","event_type":"...","event_time":"...",...}    |
|                                                                  |
| Characteristics:                                                |
| - Compression ratio: 75-80%                                     |
| - Partitioned by Firehose ingestion time                        |
| - Append-only, immutable                                        |
+------------------------------------------------------------------+
         |
         | Glue ETL job processing
         v
[3] Transformation Layer (Spark DataFrame operations)
+------------------------------------------------------------------+
| Step 1: Read and parse                                          |
|   df = spark.read.json("s3://raw-bucket/...")                  |
|                                                                  |
| Step 2: Schema validation                                       |
|   df = df.filter(col("event_id").isNotNull())                  |
|   df = df.filter(col("event_time").isNotNull())                |
|                                                                  |
| Step 3: Timestamp normalization                                 |
|   df = df.withColumn("event_time_parsed",                      |
|                      to_timestamp(col("event_time")))          |
|                                                                  |
| Step 4: Derive partition columns                                |
|   df = df.withColumn("year", year(col("event_time_parsed")))   |
|   df = df.withColumn("month", month(col("event_time_parsed"))) |
|   df = df.withColumn("day", dayofmonth(col("event_time...")))  |
|                                                                  |
| Step 5: Deduplication                                           |
|   window = Window.partitionBy("event_id")                      |
|            .orderBy(col("event_time").desc())                   |
|   df = df.withColumn("row_num", row_number().over(window))     |
|   df = df.filter(col("row_num") == 1).drop("row_num")          |
|                                                                  |
| Step 6: Data quality checks                                     |
|   valid_df = df.filter(data_quality_conditions)                |
|   invalid_df = df.filter(~data_quality_conditions)             |
+------------------------------------------------------------------+
         |
         | Write Parquet with partitioning
         v
[4] S3 PROCESSED Zone (Snappy-compressed Parquet)
+------------------------------------------------------------------+
| s3://megazone-clickstream-processed-demo/clickstream/           |
|   year=2025/                                                    |
|     month=01/                                                   |
|       day=15/                                                   |
|         part-00000-uuid.snappy.parquet                         |
|         part-00001-uuid.snappy.parquet                         |
|                                                                  |
| File structure (columnar format):                               |
| +------------------+------------------+------------------+       |
| | event_id column  | event_type col  | event_time col  |       |
| | (compressed)     | (compressed)    | (compressed)    |       |
| +------------------+------------------+------------------+       |
| | user struct      | product struct  | device struct   |       |
| | (nested columns) | (nested columns)| (nested columns)|       |
| +------------------+------------------+------------------+       |
|                                                                  |
| Benefits:                                                       |
| - Columnar storage: Read only required columns                  |
| - Snappy compression: Fast decompression                        |
| - Nested structure preserved: No denormalization loss           |
| - Partition pruning: Skip irrelevant date partitions           |
+------------------------------------------------------------------+
         |
         | Glue Crawler catalog update
         v
[5] Glue Data Catalog (Metadata layer)
+------------------------------------------------------------------+
| Database: clickstream_db                                        |
| Table: clickstream_megazone_clickstream_processed_demo          |
|                                                                  |
| Schema Definition:                                              |
| +---------------------------+--------------------------------+   |
| | Column Name               | Data Type                      |   |
| +---------------------------+--------------------------------+   |
| | event_id                  | STRING                         |   |
| | event_type                | STRING                         |   |
| | event_time                | TIMESTAMP                      |   |
| | user                      | STRUCT<user_id:STRING,...>     |   |
| | product                   | STRUCT<product_id:STRING,...>  |   |
| | page                      | STRUCT<url:STRING,...>         |   |
| | device                    | STRUCT<device_type:STRING,...> |   |
| | geo                       | STRUCT<city:STRING,...>        |   |
| | network                   | STRUCT<ip_address:STRING>      |   |
| +---------------------------+--------------------------------+   |
|                                                                  |
| Partition Keys:                                                 |
| - year (INT)                                                    |
| - month (INT)                                                   |
| - day (INT)                                                     |
|                                                                  |
| Registered Partitions:                                          |
| - year=2025/month=01/day=15                                     |
| - year=2025/month=01/day=16                                     |
| - ...                                                           |
+------------------------------------------------------------------+
         |
         | Query via Athena
         v
[6] Query Result (Athena output)
+------------------------------------------------------------------+
| Query: SELECT product.brand, COUNT(*) as events                 |
|        FROM clickstream_db.table                                |
|        WHERE year=2025 AND month=1 AND event_type='purchase'    |
|        GROUP BY product.brand;                                  |
|                                                                  |
| Execution Plan:                                                 |
| 1. Partition pruning: Only scan year=2025/month=01/            |
| 2. Column pruning: Only read event_type, product.brand columns  |
| 3. Pushdown filter: Filter event_type at scan time             |
| 4. Aggregation: Distributed GROUP BY                            |
|                                                                  |
| Result Set:                                                     |
| +-------------+--------+                                         |
| | brand       | events |                                         |
| +-------------+--------+                                         |
| | sony        | 1247   |                                         |
| | apple       | 2301   |                                         |
| | samsung     | 1893   |                                         |
| +-------------+--------+                                         |
|                                                                  |
| Data Scanned: 45 MB (vs 890 MB for full table scan)            |
| Cost: $0.000225 (at $5/TB scanned)                             |
+------------------------------------------------------------------+
```

---

## 4. Infrastructure Dependency Graph

```
+---------------------------------------------------------------------------------+
|                          INFRASTRUCTURE DEPENDENCIES                             |
+---------------------------------------------------------------------------------+

AWS CDK Stack: AwsClickstreamAnalysisStack
+------------------------------------------------------------------+
|                                                                  |
|  IAM Roles and Policies                                         |
|  +------------------+        +------------------+                |
|  | FirehoseRole     |        | GlueJobRole      |                |
|  | (Service: FH)    |        | (Service: Glue)  |                |
|  +--------+---------+        +--------+---------+                |
|           |                           |                          |
|           | Assumed by                | Assumed by               |
|           | firehose.amazonaws.com    | glue.amazonaws.com       |
|           |                           |                          |
|           | Grants                    | Grants                   |
|           | - S3 PutObject (RAW)      | - S3 Read (RAW)          |
|           | - S3 PutObjectACL         | - S3 Write (PROCESSED)   |
|           |                           | - CloudWatch Logs        |
|           |                           | - Glue Catalog access    |
|           |                           |                          |
+-----------+---------------------------------------------------------+
            |                           |
            v                           v
+------------------------------------------------------------------+
|  S3 Buckets                                                      |
|  +-------------------------+      +-------------------------+    |
|  | RAW Bucket              |      | PROCESSED Bucket        |    |
|  | megazone-clickstream-   |      | megazone-clickstream-   |    |
|  | raw-demo                |      | processed-demo          |    |
|  +-------------------------+      +-------------------------+    |
|  | - SSE-S3 encryption     |      | - SSE-S3 encryption     |    |
|  | - Block public access   |      | - Block public access   |    |
|  | - RemovalPolicy: RETAIN |      | - RemovalPolicy: RETAIN |    |
|  | - Versioning: Disabled  |      | - Versioning: Disabled  |    |
|  +-------------------------+      +-------------------------+    |
|           ^                                   ^                  |
|           | Writes to                         | Writes to        |
|           |                                   | Reads from       |
+-----------+-----------------------------------+------------------+
            |                                   |
            |                                   |
+------------------------------------------------------------------+
|  Stream Ingestion                                                |
|  +--------------------------+                                     |
|  | Kinesis Data Firehose    |                                     |
|  | megazone-clickstream-fh  |                                     |
|  +--------------------------+                                     |
|  | Configuration:           |                                     |
|  | - Type: DirectPut        |  Destination: RAW Bucket            |
|  | - Buffer: 60s / 1MB      |-------------------------------->    |
|  | - Compression: GZIP      |                                     |
|  | - Role: FirehoseRole     |                                     |
|  | - Error prefix: errors/  |                                     |
|  +--------------------------+                                     |
|           ^                                                       |
|           | PutRecord/PutRecordBatch                              |
|           |                                                       |
+------------------------------------------------------------------+
            |
            |
+------------------------------------------------------------------+
|  Event Generation                                                |
|  +--------------------------+                                     |
|  | Docker Container         |                                     |
|  | clickstream-producer     |  boto3.client('firehose')           |
|  +--------------------------+------------------------------------>|
|  | - Image: Python 3.11     |                                     |
|  | - AWS credentials mounted|                                     |
|  | - Continuous execution   |                                     |
|  +--------------------------+                                     |
+------------------------------------------------------------------+


+------------------------------------------------------------------+
|  Batch Processing                                                |
|  +--------------------------+                                     |
|  | AWS Glue Job             |                                     |
|  | clickstream-json-to-     |                                     |
|  | parquet                  |                                     |
|  +--------------------------+                                     |
|  | Configuration:           |  Reads: RAW Bucket                  |
|  | - Type: glueetl          |  Writes: PROCESSED Bucket           |
|  | - Python: 3              |  Catalog: Glue Data Catalog         |
|  | - Glue version: 3.0      |                                     |
|  | - Workers: 2x G.1X       |<-----------+                        |
|  | - Role: GlueJobRole      |            |                        |
|  | - Script: S3 location    |            | Reads script           |
|  | - Bookmarks: Enabled     |            |                        |
|  +--------------------------+            |                        |
|           ^                              |                        |
|           | Triggered by                 |                        |
|           |                              |                        |
+------------------------------------------------------------------+
            |                              |
            |                              v
+------------------------------------------------------------------+
|  Orchestration                   S3 Script Location              |
|  +--------------------------+    +---------------------------+   |
|  | EventBridge Rule         |    | s3://processed-bucket/    |   |
|  | Glue job scheduler       |    | glue-scripts/             |   |
|  +--------------------------+    | glue_clickstream_json_    |   |
|  | - Schedule: rate(15 min) |    | to_parquet.py             |   |
|  | - Target: Glue Job       |    +---------------------------+   |
|  | - State: ENABLED         |                                    |
|  +--------------------------+                                    |
+------------------------------------------------------------------+


+------------------------------------------------------------------+
|  Metadata and Analytics                                          |
|  +--------------------------+                                     |
|  | AWS Glue Data Catalog    |                                     |
|  +--------------------------+                                     |
|  | Database:                |  Table: clickstream_...             |
|  |   clickstream_db         |  - Schema definition                |
|  |                          |  - Partition metadata               |
|  | Updated by:              |  - Column statistics                |
|  | - Glue job (dynamic      |                                     |
|  |   frame writes)          |                                     |
|  | - Manual DDL (optional)  |                                     |
|  +--------------------------+                                     |
|           |                                                       |
|           | Metadata consumed by                                  |
|           v                                                       |
|  +--------------------------+                                     |
|  | Amazon Athena            |                                     |
|  +--------------------------+                                     |
|  | - Workgroup: primary     |  Queries: PROCESSED Bucket          |
|  | - Engine: Presto         |  Catalog: Glue Data Catalog         |
|  | - Result location: S3    |                                     |
|  +--------------------------+                                     |
+------------------------------------------------------------------+


DEPENDENCY CHAIN:
1. Docker Producer -> Kinesis Firehose (via SDK)
2. Kinesis Firehose -> S3 RAW Bucket (via IAM role)
3. EventBridge -> Glue Job (schedule trigger)
4. Glue Job -> S3 RAW Bucket (read via IAM role)
5. Glue Job -> S3 PROCESSED Bucket (write via IAM role)
6. Glue Job -> Glue Data Catalog (metadata registration)
7. Athena -> Glue Data Catalog (metadata retrieval)
8. Athena -> S3 PROCESSED Bucket (query execution)
```

---

## 5. Deployment Architecture

```
+---------------------------------------------------------------------------------+
|                            DEPLOYMENT ARCHITECTURE                               |
+---------------------------------------------------------------------------------+

DEPLOYMENT PHASES:

Phase 1: Prerequisites Setup
+------------------------------------------------------------------+
| Developer Workstation                                            |
| +-----------------------------+                                  |
| | Tools Installed:            |                                  |
| | - AWS CLI 2.x               |  Configure with                  |
| | - Python 3.8+               |  aws configure                   |
| | - Node.js 14+ (for CDK CLI) |                                  |
| | - Docker Desktop            |                                  |
| | - Git                       |                                  |
| +-----------------------------+                                  |
|                                                                  |
| +-----------------------------+                                  |
| | AWS Account Setup:          |                                  |
| | - IAM user with permissions |                                  |
| | - Access key configured     |                                  |
| | - Default region set        |                                  |
| +-----------------------------+                                  |
+------------------------------------------------------------------+

Phase 2: CDK Infrastructure Deployment
+------------------------------------------------------------------+
| Step 1: CDK Bootstrap (one-time per account/region)             |
|   $ cdk bootstrap aws://ACCOUNT-ID/REGION                       |
|                                                                  |
|   Creates:                                                      |
|   - CDKToolkit CloudFormation stack                             |
|   - S3 staging bucket for CDK assets                            |
|   - IAM roles for CloudFormation execution                      |
|   - ECR repository for Docker assets (if needed)                |
+------------------------------------------------------------------+
         |
         | Bootstrap complete
         v
+------------------------------------------------------------------+
| Step 2: CDK Synthesis                                           |
|   $ cdk synth                                                   |
|                                                                  |
|   Generates:                                                    |
|   - CloudFormation template (cdk.out/)                          |
|   - Asset manifests                                             |
|   - Template validation                                         |
+------------------------------------------------------------------+
         |
         | Template generated
         v
+------------------------------------------------------------------+
| Step 3: CDK Deployment                                          |
|   $ cdk deploy                                                  |
|                                                                  |
|   Execution flow:                                               |
|   1. Upload assets to CDK staging bucket                        |
|   2. Create CloudFormation change set                           |
|   3. Request user confirmation (if changes detected)            |
|   4. Execute change set                                         |
|                                                                  |
|   Resources created (in dependency order):                      |
|   a. IAM roles (FirehoseRole, GlueJobRole)                      |
|   b. S3 buckets (RAW, PROCESSED)                                |
|   c. Kinesis Data Firehose delivery stream                      |
|   d. Glue job definition                                        |
|   e. EventBridge rule with target                               |
+------------------------------------------------------------------+
         |
         | Infrastructure deployed
         v
+------------------------------------------------------------------+
| AWS Account - Deployed Resources                                |
|                                                                  |
|   CloudFormation Stack: AwsClickstreamAnalysisStack             |
|   +------------------------------------------------------------+ |
|   | Status: CREATE_COMPLETE                                   | |
|   | Resources: 7 (S3 x2, IAM x2, Firehose x1,                | |
|   |                Glue x1, EventBridge x1)                   | |
|   +------------------------------------------------------------+ |
+------------------------------------------------------------------+

Phase 3: Post-Deployment Configuration
+------------------------------------------------------------------+
| Step 1: Upload Glue Script                                      |
|   $ aws s3 cp glue-job-script/glue_clickstream_json_to_parquet.py
|       s3://megazone-clickstream-processed-demo/glue-scripts/    |
|                                                                  |
|   Script location referenced in Glue job definition             |
+------------------------------------------------------------------+
         |
         v
+------------------------------------------------------------------+
| Step 2: Build Event Producer Container                          |
|   $ cd event-producer                                           |
|   $ docker build -t clickstream-producer:latest .               |
|                                                                  |
|   Container image ready for local execution                     |
+------------------------------------------------------------------+
         |
         v
+------------------------------------------------------------------+
| Step 3: Run Event Producer                                      |
|   $ docker run --rm \                                           |
|       -e AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID \                 |
|       -e AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY \         |
|       -e AWS_SESSION_TOKEN=$AWS_SESSION_TOKEN \                 |
|       clickstream-producer:latest                               |
|                                                                  |
|   Producer begins sending events to Firehose                    |
+------------------------------------------------------------------+

Phase 4: Pipeline Activation
+------------------------------------------------------------------+
| Automatic Pipeline Flow:                                        |
|                                                                  |
| T+0min:  Event producer sends first batch                       |
| T+1min:  Firehose delivers first file to S3 RAW                 |
| T+15min: EventBridge triggers first Glue job run                |
| T+18min: Glue job completes, data in PROCESSED zone             |
| T+19min: Glue Crawler updates catalog (if configured)           |
| T+20min: Athena queries executable                              |
+------------------------------------------------------------------+

Phase 5: Validation
+------------------------------------------------------------------+
| Validation Checklist:                                           |
|                                                                  |
| [ ] S3 RAW bucket contains GZIP files                           |
|     $ aws s3 ls s3://megazone-clickstream-raw-demo/year=2025/   |
|                                                                  |
| [ ] Glue job execution history shows successful runs            |
|     $ aws glue get-job-runs --job-name clickstream-json-to-...  |
|                                                                  |
| [ ] S3 PROCESSED bucket contains Parquet files                  |
|     $ aws s3 ls s3://megazone-clickstream-processed-demo/       |
|                                                                  |
| [ ] Glue Data Catalog contains table metadata                   |
|     $ aws glue get-table --database-name clickstream_db         |
|                                                                  |
| [ ] Athena query returns results                                |
|     SELECT COUNT(*) FROM clickstream_db.table;                  |
+------------------------------------------------------------------+
```

---

## 6. Security Architecture

```
+---------------------------------------------------------------------------------+
|                              SECURITY ARCHITECTURE                               |
+---------------------------------------------------------------------------------+

DATA SECURITY LAYERS:

Layer 1: Network Security
+------------------------------------------------------------------+
| Internet                                                         |
|    |                                                              |
|    | HTTPS/TLS 1.2+                                               |
|    v                                                              |
| AWS API Gateway (Regional)                                       |
| +-----------------------------+                                  |
| | TLS Termination             |                                  |
| | AWS SigV4 authentication    |                                  |
| +-----------------------------+                                  |
|    |                                                              |
|    v                                                              |
| AWS Service Endpoints                                            |
| - Kinesis Firehose endpoint                                      |
| - S3 endpoint                                                    |
| - Glue endpoint                                                  |
| - Athena endpoint                                                |
|                                                                  |
| Optional: VPC Endpoints (PrivateLink)                            |
| - Eliminates internet gateway traversal                          |
| - Traffic remains within AWS network                             |
+------------------------------------------------------------------+

Layer 2: Identity and Access Management
+------------------------------------------------------------------+
| IAM Role: FirehoseDeliveryRole                                  |
| +-----------------------------------------------------------+    |
| | Principal: firehose.amazonaws.com                         |    |
| | Trust Policy: Allow AssumeRole from Firehose service      |    |
| +-----------------------------------------------------------+    |
| | Permissions:                                              |    |
| | {                                                         |    |
| |   "Effect": "Allow",                                      |    |
| |   "Action": [                                             |    |
| |     "s3:PutObject",                                       |    |
| |     "s3:PutObjectAcl"                                     |    |
| |   ],                                                      |    |
| |   "Resource": "arn:aws:s3:::megazone-clickstream-raw-*/*" |    |
| | }                                                         |    |
| +-----------------------------------------------------------+    |
|                                                                  |
| IAM Role: GlueJobRole                                           |
| +-----------------------------------------------------------+    |
| | Principal: glue.amazonaws.com                             |    |
| | Trust Policy: Allow AssumeRole from Glue service          |    |
| +-----------------------------------------------------------+    |
| | Permissions:                                              |    |
| | 1. AWSGlueServiceRole (managed policy)                    |    |
| | 2. S3 Read: arn:aws:s3:::raw-bucket/*                     |    |
| | 3. S3 Write: arn:aws:s3:::processed-bucket/*              |    |
| | 4. CloudWatch Logs: logs:CreateLogGroup, PutLogEvents     |    |
| | 5. Glue Catalog: glue:GetTable, CreateTable, UpdateTable  |    |
| +-----------------------------------------------------------+    |
|                                                                  |
| Principle: Least Privilege Access                               |
| - Roles scoped to specific resources                            |
| - No wildcard permissions on production resources               |
| - Deny public access by default                                 |
+------------------------------------------------------------------+

Layer 3: Data Encryption
+------------------------------------------------------------------+
| Encryption at Rest:                                             |
|                                                                  |
| S3 Buckets:                                                     |
| +-----------------------------+                                  |
| | RAW Bucket                  |  SSE-S3 (AES-256)               |
| | - Server-side encryption    |  Automatic key management       |
| | - Encryption mandatory      |                                  |
| +-----------------------------+                                  |
|                                                                  |
| +-----------------------------+                                  |
| | PROCESSED Bucket            |  SSE-S3 (AES-256)               |
| | - Server-side encryption    |  Automatic key management       |
| | - Encryption mandatory      |                                  |
| +-----------------------------+                                  |
|                                                                  |
| Enhanced Option: SSE-KMS                                        |
| - Customer-managed keys                                         |
| - Key rotation policies                                         |
| - CloudTrail audit of key usage                                 |
|                                                                  |
| Encryption in Transit:                                          |
| +-----------------------------+                                  |
| | TLS 1.2+ enforced           |  All AWS API calls              |
| | - Firehose API calls        |  Certificate validation         |
| | - S3 operations             |  Perfect forward secrecy        |
| | - Glue job execution        |                                  |
| | - Athena queries            |                                  |
| +-----------------------------+                                  |
+------------------------------------------------------------------+

Layer 4: Access Control
+------------------------------------------------------------------+
| S3 Bucket Policies:                                             |
|                                                                  |
| RAW Bucket Policy:                                              |
| +-----------------------------------------------------------+    |
| | {                                                         |    |
| |   "Effect": "Deny",                                       |    |
| |   "Principal": "*",                                       |    |
| |   "Action": "s3:*",                                       |    |
| |   "Resource": "arn:aws:s3:::raw-bucket/*",                |    |
| |   "Condition": {                                          |    |
| |     "Bool": { "aws:SecureTransport": "false" }            |    |
| |   }                                                       |    |
| | }                                                         |    |
| +-----------------------------------------------------------+    |
|   Enforces HTTPS-only access                                    |
|                                                                  |
| Block Public Access:                                            |
| +-----------------------------------------------------------+    |
| | All S3 buckets:                                           |    |
| | - BlockPublicAcls: true                                   |    |
| | - IgnorePublicAcls: true                                  |    |
| | - BlockPublicPolicy: true                                 |    |
| | - RestrictPublicBuckets: true                             |    |
| +-----------------------------------------------------------+    |
+------------------------------------------------------------------+

Layer 5: Audit and Compliance
+------------------------------------------------------------------+
| AWS CloudTrail:                                                 |
| +-----------------------------+                                  |
| | Management Events:          |  All API calls logged           |
| | - IAM role assumptions      |  S3 bucket for log storage      |
| | - S3 bucket operations      |  Log file integrity validation  |
| | - Glue job executions       |                                  |
| +-----------------------------+                                  |
|                                                                  |
| S3 Access Logging:                                              |
| +-----------------------------+                                  |
| | Server Access Logs:         |  Track all object-level access  |
| | - Requester identity        |  Delivered to logging bucket    |
| | - Request time              |                                  |
| | - Request action            |                                  |
| +-----------------------------+                                  |
|                                                                  |
| CloudWatch Logs:                                                |
| +-----------------------------+                                  |
| | Glue Job Logs:              |  Execution output and errors    |
| | - Standard output           |  Retained for 30 days (default) |
| | - Error output              |  Queryable via CloudWatch       |
| | - CloudWatch metrics        |  Insights                       |
| +-----------------------------+                                  |
+------------------------------------------------------------------+

Layer 6: Data Protection
+------------------------------------------------------------------+
| S3 Object Lock (Optional):                                      |
| - WORM compliance mode                                          |
| - Prevents deletion/modification for retention period           |
| - Regulatory compliance (FINRA, SEC, HIPAA)                     |
|                                                                  |
| S3 Versioning:                                                  |
| - Protects against accidental deletion                          |
| - Enables point-in-time recovery                                |
| - Disabled by default (append-only pattern sufficient)          |
|                                                                  |
| MFA Delete (Production):                                        |
| - Requires multi-factor authentication for:                     |
|   - Changing versioning state                                   |
|   - Permanently deleting object versions                        |
+------------------------------------------------------------------+

SECURITY BEST PRACTICES IMPLEMENTED:

1. Defense in Depth: Multiple security layers
2. Least Privilege: Minimal IAM permissions
3. Encryption Everywhere: At rest and in transit
4. Audit Trail: Comprehensive logging
5. Network Isolation: Optional VPC endpoints
6. Immutable Infrastructure: Infrastructure as Code
7. Automated Compliance: Policy-as-code validation
8. Separation of Duties: Role-based access control
```

---

## Design Decision Log

### Decision 1: Kinesis Data Firehose vs Kinesis Data Streams

Decision: Kinesis Data Firehose
Rationale:
- Fully managed service reduces operational burden
- Automatic S3 delivery with buffering and compression
- No consumer management required
- Cost-effective for batch analytics use case
- Built-in error handling and retry logic

Trade-offs:
- Higher latency (60 seconds minimum) vs real-time streaming
- Less flexibility in consumer patterns
- Acceptable for business intelligence requirements (15-minute refresh)

### Decision 2: AWS Glue vs AWS Lambda for Transformation

Decision: AWS Glue (PySpark)
Rationale:
- Native support for large-scale data processing
- Built-in support for Parquet and complex transformations
- Automatic scaling for variable data volumes
- Integration with Glue Data Catalog
- Job bookmarks prevent reprocessing

Trade-offs:
- Higher cold start time vs Lambda
- Minimum billing increment (10 minutes)
- Acceptable for micro-batch processing patterns

### Decision 3: Parquet vs ORC vs Avro

Decision: Apache Parquet with Snappy compression
Rationale:
- Industry standard for analytics workloads
- Excellent compression and query performance
- Native Athena support with pushdown optimizations
- Nested structure preservation
- Broad ecosystem compatibility

Performance:
- 70-90% storage reduction vs JSON
- 80-95% query cost reduction via column pruning

### Decision 4: Partition Strategy

Decision: Time-based partitioning (year/month/day)
Rationale:
- Aligns with analytical query patterns (time-range filters)
- Enables efficient partition pruning
- Balances partition count and granularity
- Standard pattern for event data
- Supports data lifecycle management

Alternative considered: User-based or product-based partitioning
Rejected due to high cardinality and skewed distributions

### Decision 5: Infrastructure as Code Tool

Decision: AWS CDK (Python)
Rationale:
- Type-safe infrastructure definitions
- Programmatic resource generation
- Native AWS service abstractions
- Unit testing capabilities
- Familiar language for data engineers

Alternative: Terraform
Trade-off: CDK chosen for deeper AWS integration and L2 constructs

---

## Appendix: Glossary

- CDK: AWS Cloud Development Kit, infrastructure-as-code framework
- DPU: Data Processing Unit, Glue pricing/compute metric
- ETL: Extract, Transform, Load data processing pattern
- IAM: Identity and Access Management
- NDJSON: Newline-delimited JSON format
- Parquet: Columnar storage format for analytical workloads
- PySpark: Python API for Apache Spark distributed processing
- SSE-S3: S3-managed server-side encryption
- TLS: Transport Layer Security protocol

---

Document Version: 1.0
Last Updated: 2025-01-15
Author: Technical Architecture Team
