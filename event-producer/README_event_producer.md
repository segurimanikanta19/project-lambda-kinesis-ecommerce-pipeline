# Event Producer Component

## Component Overview

The Event Producer is a containerized application that simulates real-time e-commerce user behavior by generating synthetic clickstream events. This component serves as the data ingestion source for the serverless analytics pipeline, continuously emitting JSON-formatted events to Amazon Kinesis Data Firehose.

## Purpose and Scope

### Primary Functions

1. Synthetic Event Generation: Creates realistic user interaction events with randomized attributes
2. Continuous Stream Emission: Maintains persistent connection to Kinesis Firehose for event delivery
3. Traffic Simulation: Mimics real-world user behavior patterns with variable timing
4. Schema Compliance: Ensures all emitted events conform to predefined JSON schema

### Use Cases

- Load testing of downstream data pipeline components
- Development and validation of ETL transformation logic
- Demonstration of end-to-end streaming data architecture
- Performance benchmarking of ingestion and processing layers

## Technical Implementation

### Technology Stack

- Runtime: Python 3.11
- Container: Docker (python:3.11-slim base image)
- AWS SDK: Boto3 (Kinesis Firehose client)
- Deployment: Docker container on local or cloud compute

### Event Types and Schema

The producer generates five distinct event types representing e-commerce user journeys:

1. page_view: User navigates to application page
2. product_view: User views specific product details
3. add_to_cart: User adds product to shopping cart
4. checkout_start: User initiates checkout process
5. purchase: User completes transaction

### Complete Event Schema

```json
{
  "event_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "event_type": "add_to_cart",
  "event_time": "2025-01-15T14:32:18.123456Z",
  "user": {
    "user_id": "user_12345",
    "session_id": "session_67890",
    "is_logged_in": true
  },
  "product": {
    "product_id": "sku-10001",
    "name": "Noise Cancelling Headphones",
    "brand": "sony",
    "category": "electronics",
    "price": 299.99,
    "currency": "USD"
  },
  "page": {
    "url": "/product",
    "referrer": "/"
  },
  "device": {
    "device_type": "mobile",
    "browser": "Chrome",
    "os": "iOS",
    "user_agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 15_0 like Mac OS X)"
  },
  "geo": {
    "city": "Seattle",
    "region": "Washington",
    "country": "United States"
  },
  "network": {
    "ip_address": "203.0.113.42"
  }
}
```

### Schema Fields Reference

| Field Path | Data Type | Description | Example |
|------------|-----------|-------------|---------|
| event_id | string (UUID v4) | Unique event identifier | a1b2c3d4-e5f6-7890-abcd-ef1234567890 |
| event_type | string (enum) | Event classification | page_view, add_to_cart, purchase |
| event_time | string (ISO 8601) | Event timestamp in UTC | 2025-01-15T14:32:18.123456Z |
| user.user_id | string | Unique user identifier | user_12345 |
| user.session_id | string | Session identifier | session_67890 |
| user.is_logged_in | boolean | Authentication status | true, false |
| product.product_id | string | Product SKU identifier | sku-10001 |
| product.name | string | Product display name | Noise Cancelling Headphones |
| product.brand | string | Product brand | sony, apple, samsung |
| product.category | string | Product category | electronics, audio, wearables |
| product.price | float | Product price | 299.99 |
| product.currency | string (ISO 4217) | Currency code | USD |
| page.url | string | Current page path | /product, /cart, /checkout |
| page.referrer | string | Previous page path | /, /search |
| device.device_type | string | Device classification | mobile, desktop, tablet |
| device.browser | string | Browser name | Chrome, Safari, Firefox |
| device.os | string | Operating system | iOS, Android, Windows |
| device.user_agent | string | Full user agent string | Mozilla/5.0... |
| geo.city | string | City name | Seattle, New York, London |
| geo.region | string | State or region | Washington, California |
| geo.country | string | Country name | United States, Canada |
| network.ip_address | string (IPv4) | Client IP address | 203.0.113.42 |

## Architecture and Design

### Containerization Rationale

The event producer is containerized to achieve the following objectives:

1. Environment Consistency: Eliminates "works on my machine" issues
2. Dependency Isolation: Self-contained runtime with explicit dependencies
3. Production Parity: Mirrors real-world deployment patterns
4. Portability: Deployable across local, cloud, and orchestrated environments
5. Reproducibility: Deterministic builds with versioned base images

### Container Specification

```dockerfile
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY send_event.py .

CMD ["python", "-u", "send_event.py"]
```

Key Dockerfile Decisions:
- Base Image: python:3.11-slim provides minimal footprint (45 MB vs 900+ MB for full image)
- Unbuffered Output: -u flag ensures real-time log visibility
- Non-Root User: Not implemented (acceptable for development; recommended for production)
- Multi-Stage Build: Not required (single-layer simplicity for Python script)

### Event Generation Algorithm

```
WHILE container is running:
  1. Generate random event_type from EVENT_TYPES list
  2. Create UUID v4 for event_id
  3. Generate current timestamp in ISO 8601 format
  4. Randomly select user attributes (user_id, session_id, is_logged_in)
  5. Randomly select product from PRODUCTS catalog
  6. Randomly assign page URLs and referrer
  7. Randomly generate device metadata (type, browser, OS)
  8. Randomly assign geographic location
  9. Generate synthetic IP address
  10. Serialize event object to JSON
  11. Send JSON to Kinesis Firehose via boto3.put_record()
  12. Log event summary to stdout
  13. Sleep for random duration (MIN_DELAY_SECONDS to MAX_DELAY_SECONDS)
  14. Repeat
```

### Timing Configuration

- Minimum Inter-Event Delay: 0.3 seconds (200 events/minute theoretical maximum)
- Maximum Inter-Event Delay: 3.0 seconds (20 events/minute theoretical minimum)
- Average Event Rate: Approximately 60-80 events/minute
- Distribution: Uniform random distribution simulates variable user activity

### AWS Integration

The producer uses Boto3 SDK to interact with Kinesis Data Firehose:

```python
import boto3

REGION = "us-east-1"
FIREHOSE_STREAM_NAME = "megazone-clickstream-firehose"

firehose = boto3.client("firehose", region_name=REGION)

response = firehose.put_record(
    DeliveryStreamName=FIREHOSE_STREAM_NAME,
    Record={'Data': json.dumps(event).encode('utf-8')}
)
```

Credential Resolution Order (Boto3 default chain):
1. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)
2. Shared credentials file (~/.aws/credentials)
3. AWS config file (~/.aws/config)
4. IAM role (when running on EC2, ECS, Lambda)

## Component Files

### Directory Structure

```
event-producer/
├── Dockerfile                    # Container image definition
├── requirements.txt              # Python dependencies
├── send_event.py                 # Event generation script
└── README_event_producer.md      # This documentation
```

### send_event.py

Primary script implementing event generation and delivery logic.

Key Functions:
- generate_event(): Creates synthetic event with randomized attributes
- send_to_firehose(): Delivers event to Kinesis Firehose
- main(): Infinite loop orchestrating event generation and delivery

Script Characteristics:
- No external configuration files (hardcoded constants for simplicity)
- Stateless execution (no persistence or state management)
- Error handling via exception logging (continues on transient failures)
- Graceful shutdown on SIGTERM/SIGINT

### requirements.txt

Single dependency specification:

```
boto3>=1.26.0
```

Boto3 version rationale:
- 1.26.0+ includes Kinesis Data Firehose PutRecord enhancements
- Automatic retry logic for transient failures
- Compatible with Python 3.11

## Deployment and Execution

### Prerequisites

1. Docker Engine installed (Docker Desktop on Windows)
2. AWS account with Kinesis Data Firehose deployed
3. AWS credentials configured with permissions:
   - firehose:PutRecord
   - firehose:PutRecordBatch
4. Network connectivity to AWS us-east-1 region

### Build Instructions

```powershell
cd event-producer
docker build -t clickstream-producer:latest .
```

Build output verification:
- Image size: Approximately 150-200 MB
- Build time: 30-60 seconds (depends on network speed)
- Layers: 5-7 layers (base image + dependencies + application)

### Execution Methods

#### Method 1: Environment Variables (Recommended for CI/CD)

```powershell
docker run --rm `
  -e AWS_ACCESS_KEY_ID=$env:AWS_ACCESS_KEY_ID `
  -e AWS_SECRET_ACCESS_KEY=$env:AWS_SECRET_ACCESS_KEY `
  -e AWS_SESSION_TOKEN=$env:AWS_SESSION_TOKEN `
  -e AWS_REGION=us-east-1 `
  clickstream-producer:latest
```

#### Method 2: Mounted Credentials (Recommended for Local Development)

```powershell
docker run --rm `
  -v "$env:USERPROFILE\.aws:/root/.aws:ro" `
  -e AWS_REGION=us-east-1 `
  clickstream-producer:latest
```

#### Method 3: IAM Role (Recommended for AWS Compute)

When running on EC2, ECS, or EKS, the container automatically assumes the instance/task IAM role.

```powershell
docker run --rm clickstream-producer:latest
```

### Expected Runtime Behavior

#### Console Output Example

```
Starting clickstream event producer...
Target: Kinesis Data Firehose stream 'megazone-clickstream-firehose'
Region: us-east-1

[2025-01-15 14:32:18] Sent page_view | user_12345 | session_67890 | /product
[2025-01-15 14:32:19] Sent add_to_cart | user_45678 | session_23456 | sku-10001 | sony
[2025-01-15 14:32:22] Sent purchase | user_78901 | session_34567 | sku-20003 | sennheiser
[2025-01-15 14:32:25] Sent product_view | user_23456 | session_78901 | sku-30002 | belkin
```

#### Performance Indicators

- Steady log output at 1-3 second intervals
- No error messages or exceptions
- Consistent event delivery confirmation
- CPU usage: <5% (single core)
- Memory usage: ~50-80 MB

### Validation Procedures

#### Step 1: Verify Firehose Delivery

```powershell
aws firehose describe-delivery-stream --delivery-stream-name megazone-clickstream-firehose
```

Check IncomingRecords metric in response.

#### Step 2: Confirm S3 Landing

```powershell
aws s3 ls s3://megazone-clickstream-raw-demo/year=2025/ --recursive --human-readable
```

Expected output: GZIP-compressed files with increasing timestamps.

#### Step 3: Inspect Event Content

```powershell
aws s3 cp s3://megazone-clickstream-raw-demo/year=2025/month=01/day=15/file.gz - | gunzip
```

Verify JSON structure matches schema definition.

## Operational Considerations

### Monitoring

Recommended monitoring metrics:
1. Container health: docker ps status
2. Log output rate: Events per minute
3. Firehose IncomingRecords: CloudWatch metric
4. Firehose DeliveryToS3.Success: CloudWatch metric
5. Network errors: Exception rate in logs

### Error Handling

The producer implements basic error handling:

```python
try:
    response = firehose.put_record(...)
    print(f"Sent {event_type} | {product_id} | {brand}")
except Exception as e:
    print(f"Error sending event: {str(e)}")
    # Continue operation (transient failures tolerated)
```

Failure Scenarios:
- Network timeout: Boto3 automatic retry (3 attempts)
- Throttling: Exponential backoff built into SDK
- Invalid credentials: Container exits with error
- Firehose not found: Container exits with error

### Performance Tuning

#### Increase Event Rate

Modify timing constants in send_event.py:

```python
MIN_DELAY_SECONDS = 0.1  # Faster minimum
MAX_DELAY_SECONDS = 1.0  # Faster maximum
```

#### Batch Delivery (Advanced)

Replace put_record with put_record_batch for higher throughput:

```python
records = [{'Data': json.dumps(generate_event()).encode('utf-8')} 
           for _ in range(100)]
response = firehose.put_record_batch(
    DeliveryStreamName=FIREHOSE_STREAM_NAME,
    Records=records
)
```

### Security Best Practices

1. Credential Management:
   - Never hardcode AWS credentials
   - Use environment variables or IAM roles
   - Rotate credentials regularly

2. Network Security:
   - All communication via TLS (AWS SDK default)
   - Consider VPC endpoints for private connectivity
   - Implement network egress filtering in production

3. Container Security:
   - Run as non-root user in production
   - Scan image for vulnerabilities (docker scan)
   - Use minimal base images (slim, alpine)
   - Pin dependency versions

4. Secrets Management:
   - Use AWS Secrets Manager for credentials
   - Implement secret rotation
   - Avoid logging sensitive data

## Testing Strategy

### Unit Testing

Test event generation logic independently:

```python
def test_generate_event():
    event = generate_event()
    assert 'event_id' in event
    assert 'event_type' in event
    assert event['event_type'] in EVENT_TYPES
    assert 'user' in event
    assert 'product' in event
```

### Integration Testing

1. Mock Firehose endpoint for offline testing
2. Verify JSON serialization correctness
3. Validate schema compliance
4. Test error handling scenarios

### Load Testing

Deployment scenarios:
- Single container: 60-80 events/minute
- 10 parallel containers: 600-800 events/minute
- Kubernetes deployment: Horizontal scaling to thousands of events/minute

## Production Deployment Considerations

### Orchestration Platforms

#### Docker Compose

```yaml
version: '3.8'
services:
  event-producer:
    build: ./event-producer
    environment:
      - AWS_REGION=us-east-1
    env_file:
      - .env
    restart: unless-stopped
```

#### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: clickstream-producer
spec:
  replicas: 3
  selector:
    matchLabels:
      app: clickstream-producer
  template:
    metadata:
      labels:
        app: clickstream-producer
    spec:
      serviceAccountName: clickstream-producer-sa
      containers:
      - name: producer
        image: clickstream-producer:latest
        resources:
          requests:
            memory: "128Mi"
            cpu: "100m"
          limits:
            memory: "256Mi"
            cpu: "200m"
```

#### Amazon ECS Task Definition

```json
{
  "family": "clickstream-producer",
  "taskRoleArn": "arn:aws:iam::ACCOUNT:role/clickstream-producer-role",
  "containerDefinitions": [{
    "name": "producer",
    "image": "ACCOUNT.dkr.ecr.us-east-1.amazonaws.com/clickstream-producer:latest",
    "memory": 256,
    "cpu": 256,
    "essential": true,
    "logConfiguration": {
      "logDriver": "awslogs",
      "options": {
        "awslogs-group": "/ecs/clickstream-producer",
        "awslogs-region": "us-east-1",
        "awslogs-stream-prefix": "ecs"
      }
    }
  }]
}
```

### High Availability

- Deploy multiple container replicas
- Distribute across availability zones
- Implement health checks and auto-restart
- Monitor delivery success rates
- Configure alerting for sustained failures

## Troubleshooting Guide

### Issue: Container exits immediately

Diagnosis:
```powershell
docker logs <container-id>
```

Common causes:
- Missing AWS credentials
- Firehose stream not found
- Network connectivity issues
- Python dependency errors

Resolution:
- Verify credentials: aws sts get-caller-identity
- Check Firehose: aws firehose describe-delivery-stream
- Test network: ping dynamodb.us-east-1.amazonaws.com

### Issue: No events appearing in S3

Diagnosis:
1. Check Firehose metrics in CloudWatch
2. Verify buffer interval (60 seconds minimum)
3. Check S3 bucket permissions
4. Review Firehose error logs

Resolution:
- Wait 60-120 seconds for initial delivery
- Verify IAM role permissions
- Check S3 bucket policy

### Issue: High error rate in logs

Diagnosis:
```powershell
docker logs <container-id> | Select-String "Error"
```

Common errors:
- Throttling: Rate limiting by Firehose
- Timeout: Network latency issues
- Authentication: Credential expiration

Resolution:
- Reduce event generation rate
- Increase timeout settings in Boto3
- Refresh credentials

## Summary

The Event Producer component successfully demonstrates:

1. Realistic event simulation with comprehensive schema
2. Containerized deployment for portability
3. Secure AWS service integration
4. Production-ready architecture patterns
5. Operational monitoring and troubleshooting capabilities

This component serves as the foundational data source for the entire serverless analytics pipeline, enabling validation of downstream ETL transformations and analytical query performance.

## References

- Boto3 Kinesis Firehose Documentation: https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/firehose.html
- Docker Best Practices: https://docs.docker.com/develop/dev-best-practices/
- AWS Kinesis Data Firehose: https://docs.aws.amazon.com/firehose/
- Python 3.11 Release Notes: https://www.python.org/downloads/release/python-3110/

---

Document Version: 1.0
Component Validation: Executed and validated in live AWS environment
Last Updated: 2025-01-15
  
