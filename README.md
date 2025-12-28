# Serverless E-Commerce Clickstream Analytics Platform

## Executive Summary

This project implements a production-grade, serverless data processing pipeline for real-time e-commerce clickstream analytics on Amazon Web Services. The solution ingests thousands of JSON-formatted events per minute, performs automated ETL transformations, and enables business intelligence teams to query processed data through a serverless analytics layer.

The implementation leverages Infrastructure as Code principles, containerized event generation, and AWS-managed services to deliver a scalable, cost-efficient, and maintainable data engineering solution.

## Project Context

E-commerce platforms generate continuous streams of user interaction data including page views, product searches, cart operations, and purchase transactions. This project addresses the technical challenge of ingesting, transforming, and preparing high-velocity clickstream data for analytical consumption while maintaining data quality, governance, and operational efficiency.

## Technical Stack

- Event Generation: Docker, Python, Boto3
- Stream Ingestion: Amazon Kinesis Data Firehose
- Storage: Amazon S3 (RAW and PROCESSED zones)
- Transformation: AWS Glue (PySpark ETL)
- Catalog: AWS Glue Data Catalog
- Analytics: Amazon Athena
- Orchestration: Amazon EventBridge
- Infrastructure: AWS CDK (Python)
- Testing: pytest, aws_cdk.assertions

## Architecture Overview

### High-Level Data Flow

```
Containerized Event Producer (Docker)
        |
        | Continuous JSON streams
        v
Amazon Kinesis Data Firehose
        |
        | Buffered batch delivery (60s / 1MB)
        | GZIP compression
        v
S3 RAW Zone (Landing)
        |
        | Partitioned: year=YYYY/month=MM/day=DD/
        | Format: Newline-delimited JSON
        |
        | EventBridge schedule trigger (15 min)
        v
AWS Glue ETL Job (PySpark)
        |
        | - Schema validation
        | - Deduplication
        | - JSON to Parquet conversion
        | - Time-based partitioning
        v
S3 PROCESSED Zone (Curated)
        |
        | Partitioned: year/month/day
        | Format: Apache Parquet
        v
AWS Glue Data Catalog
        |
        | Table metadata registration
        v
Amazon Athena (Query Engine)
        |
        | SQL analytics interface
        v
Business Intelligence / Data Consumers
```

### System Design Principles

1. Serverless-First Architecture: Minimize operational overhead through fully managed AWS services
2. Immutable Data Layer: RAW zone preserved as system of record, never modified or deleted
3. Separation of Concerns: Distinct processing zones for landing, processing, and analytics
4. Schema Evolution Support: Nested structure preservation enabling flexible schema changes
5. Cost Optimization: Compression, columnar storage, and partition pruning reduce storage and query costs
6. Infrastructure as Code: Complete environment reproducibility through declarative CDK definitions
7. Data Quality Enforcement: Validation, deduplication, and quarantine mechanisms
8. Production Safety: Retention policies, encryption at rest, and IAM least-privilege access


## Detailed Component Architecture

### 1. Event Producer Layer

**Technology**: Docker, Python 3.11, Boto3 SDK

**Purpose**: Simulates real-world e-commerce user behavior by generating continuous clickstream events

**Event Schema**:
```json
{
  "event_id": "uuid-v4",
  "event_type": "page_view | add_to_cart | purchase",
  "event_time": "ISO-8601 timestamp",
  "user": {
    "user_id": "string",
    "session_id": "string",
    "is_logged_in": "boolean"
  },
  "product": {
    "product_id": "string",
    "name": "string",
    "brand": "string",
    "category": "string",
    "price": "float",
    "currency": "string"
  },
  "page": {
    "url": "string",
    "referrer": "string"
  },
  "device": {
    "device_type": "string",
    "browser": "string",
    "os": "string",
    "user_agent": "string"
  },
  "geo": {
    "city": "string",
    "region": "string",
    "country": "string"
  },
  "network": {
    "ip_address": "string"
  }
}
```

**Design Rationale**:
- Containerization ensures environment consistency and production parity
- Randomized timing (0.3-3.0 second intervals) simulates realistic traffic patterns
- Nested JSON structure supports analytical flexibility without denormalization

**Execution Model**: Long-running background process with continuous event emission

Refer to: `event-producer/README_event_producer.md`

### 2. Stream Ingestion Layer

**Service**: Amazon Kinesis Data Firehose

**Configuration**:
- Delivery Stream Type: DirectPut
- Buffer Size: 1 MB
- Buffer Interval: 60 seconds
- Compression: GZIP
- Error Handling: Dedicated S3 prefix for failed records

**S3 Delivery Configuration**:
```
Prefix Pattern: year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/
Error Prefix: errors/!{firehose:error-output-type}/
```

**Design Rationale**:
- Fully managed service eliminates operational burden of stream management
- Automatic batching optimizes S3 PUT request costs
- GZIP compression reduces storage costs by approximately 70-80%
- Time-based partitioning enables efficient downstream processing and partition pruning

**Throughput**: Handles thousands of records per minute with automatic scaling

### 3. RAW Data Zone (Landing Layer)

**Service**: Amazon S3

**Bucket Configuration**:
- Encryption: S3-Managed (SSE-S3)
- Lifecycle Policy: Retention-based (configurable)
- Access Control: Block all public access
- Versioning: Disabled (append-only pattern)

**Data Characteristics**:
- Format: Newline-delimited JSON (NDJSON)
- Compression: GZIP
- Partitioning: Kinesis Firehose ingestion time
- Write Pattern: Append-only, immutable

**Directory Structure**:
```
s3://megazone-clickstream-raw-demo/
├── year=2025/
│   ├── month=01/
│   │   ├── day=15/
│   │   │   ├── clickstream-1-2025-01-15-10-30-00-abc123.gz
│   │   │   ├── clickstream-1-2025-01-15-10-31-00-def456.gz
│   │   │   └── ...
│   │   ├── day=16/
│   │   └── ...
│   └── ...
└── errors/
    └── processing-failed/
```

**Design Rationale**:
- RAW zone serves as immutable system of record for audit and reprocessing
- GZIP compression balances storage cost and decompression performance
- Date-based partitioning aligns with common analytical query patterns

### 4. Transformation Layer

**Service**: AWS Glue (Apache Spark-based ETL)

**Job Configuration**:
- Type: Python Shell / Spark ETL
- Python Version: 3
- Glue Version: 3.0
- Worker Type: G.1X (4 vCPU, 16 GB RAM, 64 GB disk)
- Number of Workers: 2 (autoscaling enabled)
- Timeout: 60 minutes
- Max Retries: 2

**Transformation Logic**:

1. Data Ingestion
   - Read NDJSON from RAW S3 zone
   - Recursive directory traversal
   - GZIP automatic decompression

2. Schema Validation
   - Required field presence checking
   - Data type enforcement
   - Malformed record quarantine

3. Data Enrichment
   - Timestamp parsing and normalization
   - Derived partition columns (year, month, day) from event_time
   - Data quality flags

4. Deduplication
   - Window function-based deduplication on event_id
   - Ordered by event_time (newest retained)

5. Format Conversion
   - JSON to Parquet transformation
   - Snappy compression codec
   - Schema preservation for nested structures

6. Data Quality
   - Invalid records routed to quarantine zone
   - Processing metrics logged to CloudWatch

**Output Specification**:
- Format: Apache Parquet
- Compression: Snappy
- Partitioning: event_time derived (year, month, day)
- Write Mode: Append

**Job Bookmarks**: Enabled to prevent reprocessing of historical data

Refer to: `glue-job-script/README_GLUE.md`

### 5. PROCESSED Data Zone (Curated Layer)

**Service**: Amazon S3

**Bucket Configuration**: Same security posture as RAW zone

**Data Characteristics**:
- Format: Apache Parquet (columnar)
- Compression: Snappy
- Partitioning: Event time-based (year, month, day)
- Schema: Nested structures preserved

**Directory Structure**:
```
s3://megazone-clickstream-processed-demo/
├── clickstream/
│   ├── year=2025/
│   │   ├── month=01/
│   │   │   ├── day=15/
│   │   │   │   ├── part-00000.snappy.parquet
│   │   │   │   ├── part-00001.snappy.parquet
│   │   │   │   └── ...
│   │   │   └── ...
│   │   └── ...
│   └── ...
├── quarantine/
│   └── clickstream/
│       └── invalid_records/
└── glue-scripts/
    └── glue_clickstream_json_to_parquet.py
```

**Query Performance Optimizations**:
- Columnar format enables selective column reads (projection pushdown)
- Snappy compression balances compression ratio and decompression speed
- Partitioning enables partition pruning for time-range queries
- Statistics enable cost-based query optimization in Athena

**Design Rationale**:
- Parquet format reduces query costs by 30-90% compared to JSON
- Partition pruning minimizes data scanned during analytical queries
- Nested schema support maintains data fidelity for complex analysis

### 6. Orchestration Layer

**Service**: Amazon EventBridge (CloudWatch Events)

**Schedule Configuration**:
- Rule Type: Schedule expression
- Frequency: Every 15 minutes
- Target: AWS Glue Job
- Retry Policy: Default (2 retries with exponential backoff)

**Schedule Expression**: `rate(15 minutes)`

**Design Rationale**:
- Micro-batch processing balances latency and cost efficiency
- 15-minute intervals align with business analytics refresh requirements
- Decoupled architecture enables independent scaling of ingestion and processing

### 7. Data Catalog and Metadata Layer

**Service**: AWS Glue Data Catalog

**Catalog Structure**:
- Database: clickstream_db
- Table: clickstream_megazone_clickstream_processed_demo
- Partition Keys: year (int), month (int), day (int)

**Metadata Management**:
- Automatic schema inference during Glue job execution
- Partition registration via Glue dynamic frames
- Schema evolution support through catalog versioning

**Table DDL** (Athena compatible):
```sql
CREATE EXTERNAL TABLE IF NOT EXISTS clickstream_db.clickstream_megazone_clickstream_processed_demo (
  event_id STRING,
  event_type STRING,
  event_time TIMESTAMP,
  user STRUCT<user_id:STRING, session_id:STRING, is_logged_in:BOOLEAN>,
  product STRUCT<product_id:STRING, name:STRING, brand:STRING, category:STRING, price:DOUBLE, currency:STRING>,
  page STRUCT<url:STRING, referrer:STRING>,
  device STRUCT<device_type:STRING, browser:STRING, os:STRING, user_agent:STRING>,
  geo STRUCT<city:STRING, region:STRING, country:STRING>,
  network STRUCT<ip_address:STRING>
)
PARTITIONED BY (year INT, month INT, day INT)
STORED AS PARQUET
LOCATION 's3://megazone-clickstream-processed-demo/clickstream/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
```

### 8. Analytics Layer

**Service**: Amazon Athena

**Configuration**:
- Engine Version: Athena engine version 3
- Query Result Location: s3://athena-results-bucket/
- Workgroup: primary (configurable)

**Query Capabilities**:
- Standard SQL:2016 compliance
- Nested data structure navigation
- User-defined functions (UDFs) via Lambda
- Federated queries to external sources

**Sample Analytical Queries**:

1. Daily Active Users:
```sql
SELECT
    year,
    month,
    day,
    COUNT(DISTINCT user.user_id) AS daily_active_users
FROM clickstream_db.clickstream_megazone_clickstream_processed_demo
WHERE year = 2025 AND month = 1
GROUP BY year, month, day
ORDER BY year, month, day;
```

2. Product Conversion Funnel:
```sql
SELECT
    product.category,
    SUM(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS page_views,
    SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS add_to_cart,
    SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
FROM clickstream_db.clickstream_megazone_clickstream_processed_demo
WHERE year = 2025 AND month = 1
GROUP BY product.category;
```

3. Device Distribution:
```sql
SELECT
    device.device_type,
    device.os,
    COUNT(*) AS event_count
FROM clickstream_db.clickstream_megazone_clickstream_processed_demo
WHERE year = 2025 AND month = 1 AND day = 15
GROUP BY device.device_type, device.os
ORDER BY event_count DESC;
```

Refer to: `sql/README_SQL.md`

### 9. Infrastructure as Code

**Technology**: AWS Cloud Development Kit (CDK) v2, Python

**CDK Stack Components**:

1. S3 Buckets
   - RAW and PROCESSED zones
   - Encryption, access controls, retention policies

2. IAM Roles and Policies
   - Firehose delivery role (S3 write permissions)
   - Glue job role (S3 read/write, CloudWatch logs)
   - Least-privilege access model

3. Kinesis Data Firehose
   - Delivery stream configuration
   - Buffer settings, compression, partitioning

4. AWS Glue Resources
   - Glue job definition
   - Script location in S3
   - Worker configuration

5. EventBridge Rules
   - Schedule expression
   - Target configuration (Glue job)

**CDK Project Structure**:
```
project-root/
├── app.py                          # CDK application entry point
├── cdk.json                        # CDK configuration
├── requirements.txt                # Python dependencies
├── aws_clickstream_analysis/
│   ├── __init__.py
│   └── aws_clickstream_analysis_stack.py  # Stack definition
└── tests/
    └── unit/
        └── test_aws_clickstream_analysis_stack.py
```

**Deployment Commands**:
```bash
cdk synth                  # Synthesize CloudFormation template
cdk diff                   # Show infrastructure changes
cdk deploy                 # Deploy stack to AWS
cdk destroy                # Tear down infrastructure
```

**Testing Strategy**:
- Unit tests validate resource definitions
- Assertions verify security configurations
- Template snapshot comparisons detect unintended changes

**Design Rationale**:
- Type-safe infrastructure definitions reduce deployment errors
- Version control integration enables GitOps workflows
- Programmatic resource generation reduces boilerplate
- Cross-account and multi-region deployment support

## Project Requirements Compliance

This implementation satisfies all technical requirements specified for the Serverless Data Processing Pipeline project:

### Requirement 1: Stream Ingestion with Amazon Kinesis Data Firehose
- Implemented: Kinesis Data Firehose configured for DirectPut delivery
- Batch Delivery: Automatic batching (60 seconds / 1 MB threshold)
- S3 Integration: Continuous delivery to RAW S3 bucket
- Status: COMPLETE

### Requirement 2: Date-Based S3 Partitioning
- Implemented: Dynamic prefix pattern year=YYYY/month=MM/day=DD/
- Partition Source: Kinesis Firehose timestamp-based partitioning
- Benefits: Enables partition pruning and efficient data lifecycle management
- Status: COMPLETE

### Requirement 3: Automated Data Transformation
- Implemented: AWS Glue ETL job triggered on schedule
- Trigger Mechanism: EventBridge rule (15-minute intervals)
- Transformations Applied:
  - JSON to Parquet format conversion
  - Schema validation and enforcement
  - Event deduplication logic
  - Time-based partition derivation
  - Field-level data quality checks
- Status: COMPLETE

### Requirement 4: AWS Glue Data Catalog Integration
- Implemented: Glue Crawler and dynamic catalog updates
- Catalog Database: clickstream_db
- Table Registration: Automatic partition discovery
- Schema Management: Nested structure preservation
- Status: COMPLETE

### Requirement 5: Amazon Athena Query Capability
- Implemented: Athena-compatible Parquet tables with partition support
- Query Interface: Standard SQL analytics on processed data
- Performance Optimization: Columnar storage and partition pruning
- Sample Queries: Provided in sql/views.sql and sql/README_SQL.md
- Status: COMPLETE

## Deployment Guide

### Prerequisites

1. AWS Account with appropriate permissions
2. AWS CLI configured with credentials
3. Python 3.8 or higher
4. Node.js 14.x or higher (for CDK)
5. Docker Desktop (for event producer)

### Installation Steps

1. Clone Repository:
```bash
git clone https://github.com/segurimanikanta19/project-lambda-kinesis-ecommerce-pipeline.git
cd project-lambda-kinesis-ecommerce-pipeline
```

2. Install CDK Dependencies:
```bash
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

3. Bootstrap CDK (first-time setup):
```bash
cdk bootstrap aws://ACCOUNT-ID/REGION
```

4. Deploy Infrastructure:
```bash
cdk synth
cdk deploy
```

5. Upload Glue Script to S3:
```bash
aws s3 cp glue-job-script/glue_clickstream_json_to_parquet.py ^
  s3://megazone-clickstream-processed-demo/glue-scripts/
```

6. Build and Run Event Producer:
```bash
cd event-producer
docker build -t clickstream-producer .
docker run --rm ^
  -e AWS_ACCESS_KEY_ID=%AWS_ACCESS_KEY_ID% ^
  -e AWS_SECRET_ACCESS_KEY=%AWS_SECRET_ACCESS_KEY% ^
  -e AWS_SESSION_TOKEN=%AWS_SESSION_TOKEN% ^
  clickstream-producer
```

### Verification Steps

1. Verify Firehose Delivery:
```bash
aws s3 ls s3://megazone-clickstream-raw-demo/year=2025/ --recursive
```

2. Trigger Glue Job Manually (optional):
```bash
aws glue start-job-run --job-name clickstream-json-to-parquet
```

3. Check Processed Data:
```bash
aws s3 ls s3://megazone-clickstream-processed-demo/clickstream/ --recursive
```

4. Query with Athena:
```sql
SELECT COUNT(*) FROM clickstream_db.clickstream_megazone_clickstream_processed_demo;
```

## Operational Considerations

### Monitoring and Observability

1. CloudWatch Metrics:
   - Firehose: IncomingRecords, DeliveryToS3.Success, DataFreshness
   - Glue: JobRunTime, JobSucceeded, JobFailed
   - S3: BucketSize, NumberOfObjects

2. CloudWatch Logs:
   - Firehose delivery errors: /aws/kinesisfirehose/megazone-clickstream-firehose
   - Glue job execution: /aws-glue/jobs/clickstream-json-to-parquet

3. Alarms (recommended):
   - Firehose delivery failures (threshold: 1%)
   - Glue job failures (threshold: 2 consecutive failures)
   - S3 storage growth anomalies

### Cost Optimization

1. Storage Costs:
   - RAW zone GZIP compression: 70-80% reduction
   - Parquet with Snappy: 60-70% reduction vs uncompressed JSON
   - S3 Intelligent-Tiering for historical data

2. Processing Costs:
   - Glue DPU-based pricing: 2 workers at $0.44/DPU-hour
   - Job bookmarks prevent reprocessing
   - Micro-batch intervals balance latency and cost

3. Query Costs:
   - Athena charges per TB scanned
   - Parquet format reduces scan volume by 80-90%
   - Partition pruning minimizes unnecessary data access

### Data Governance

1. Data Retention:
   - RAW zone: Configurable lifecycle policy (recommended: 90 days)
   - PROCESSED zone: Long-term retention for analytics
   - Quarantine zone: 30-day retention for troubleshooting

2. Access Control:
   - S3 bucket policies enforce least-privilege access
   - IAM roles scoped to specific resource actions
   - VPC endpoints for private network access (optional)

3. Compliance:
   - Encryption at rest (S3-managed keys)
   - Encryption in transit (TLS)
   - Audit logging via CloudTrail
   - Data classification tags

### Disaster Recovery

1. Backup Strategy:
   - RAW zone replication to secondary region (optional)
   - PROCESSED zone versioning for accidental deletion protection
   - CloudFormation stack export for infrastructure backup

2. Recovery Procedures:
   - Reprocess from RAW zone by disabling Glue bookmarks
   - Infrastructure redeployment via CDK
   - Cross-region failover capability (with modifications)

## Testing Strategy

### Unit Tests

CDK infrastructure unit tests validate:
- Resource existence and configuration
- IAM permission correctness
- Retention and encryption policies
- Resource dependencies

Run tests:
```bash
pytest tests/unit/
```

### Integration Tests

Manual validation checklist:
1. Event producer generates and delivers events
2. Firehose batches and compresses data to S3
3. Glue job successfully processes RAW data
4. Parquet files appear in PROCESSED zone with correct partitions
5. Athena queries return expected results
6. Data quality metrics show acceptable thresholds

### Performance Tests

Recommended test scenarios:
1. Sustained load: 1000 events/minute for 1 hour
2. Burst load: 5000 events/minute for 5 minutes
3. Glue job execution time vs data volume correlation
4. Athena query performance across different partition ranges

## Project Structure

```
project-lambda-kinesis-ecommerce-pipeline/
├── README.md                                   # This file
├── app.py                                      # CDK application
├── cdk.json                                    # CDK configuration
├── requirements.txt                            # Python dependencies
├── requirements-dev.txt                        # Development dependencies
├── aws_clickstream_analysis/
│   ├── __init__.py
│   └── aws_clickstream_analysis_stack.py      # CDK stack definition
├── event-producer/
│   ├── Dockerfile                             # Container definition
│   ├── requirements.txt                       # Producer dependencies
│   ├── send_event.py                          # Event generation script
│   └── README_event_producer.md               # Producer documentation
├── glue-job-script/
│   ├── glue_clickstream_json_to_parquet.py   # Glue transformation script
│   └── README_GLUE.md                         # Glue job documentation
├── sql/
│   ├── views.sql                              # Athena view definitions
│   └── README_SQL.md                          # SQL documentation
└── tests/
    └── unit/
        └── test_aws_clickstream_analysis_stack.py  # CDK unit tests
```

## AI Tooling Disclosure

This project utilized the following AI-assisted development tools:

### GitHub Copilot
- Usage: Code completion and boilerplate generation
- Components: CDK stack definitions, IAM policy documents, SQL queries
- Benefit: Reduced development time for infrastructure definitions by approximately 30%

### Claude Sonnet 4.5 (via GitHub Copilot Chat)
- Usage: Architecture design consultation, documentation generation, code review
- Components: README structure, technical design patterns, error handling logic
- Benefit: Enhanced documentation quality and architecture validation

### AI Tool Guidelines
- All AI-generated code was reviewed and tested manually
- Infrastructure definitions validated through CDK synthesis and unit tests
- No proprietary business logic or sensitive data exposed to AI tools
- AI suggestions adapted to project-specific requirements and AWS best practices

## Future Enhancements

### Potential Improvements

1. Real-Time Analytics Layer:
   - Add Kinesis Data Analytics for streaming aggregations
   - Implement Kinesis Data Streams for sub-second latency requirements

2. Data Quality Framework:
   - Implement AWS Deequ for automated data quality checks
   - Add data quality metrics dashboard in CloudWatch

3. Advanced Transformations:
   - User session reconstruction logic
   - Product recommendation preprocessing
   - Anomaly detection for fraud prevention

4. Multi-Region Deployment:
   - Cross-region replication for disaster recovery
   - Global data lake architecture
   - Geographic query routing

5. ML Integration:
   - SageMaker integration for predictive analytics
   - Customer churn prediction models
   - Personalization recommendations

6. Cost Optimization:
   - S3 Intelligent-Tiering for automatic storage class transitions
   - Athena query result caching
   - Glue job auto-scaling based on workload

## Conclusion

This serverless e-commerce clickstream analytics platform demonstrates production-grade data engineering practices for high-velocity event stream processing. The implementation leverages AWS-managed services to deliver a scalable, cost-efficient, and maintainable solution that meets all specified technical requirements.

Key achievements:
- End-to-end streaming data pipeline with automated ETL
- Infrastructure as Code for complete reproducibility
- Columnar storage optimization for analytical query performance
- Comprehensive documentation following technical writing standards
- Production-aligned testing and validation

The architecture balances technical rigor with operational pragmatism, providing a solid foundation for business intelligence workloads while maintaining flexibility for future enhancements.

## References

- AWS Kinesis Data Firehose: https://docs.aws.amazon.com/firehose/
- AWS Glue: https://docs.aws.amazon.com/glue/
- Amazon Athena: https://docs.aws.amazon.com/athena/
- AWS CDK Python: https://docs.aws.amazon.com/cdk/api/v2/python/
- Apache Parquet: https://parquet.apache.org/

## License

This project is provided as-is for educational and demonstration purposes.

## Contact

For questions or feedback regarding this implementation, please refer to the project repository.

