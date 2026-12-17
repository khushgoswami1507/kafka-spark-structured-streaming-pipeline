# Real-Time E-Commerce Data Pipeline
### Apache Kafka | Spark Structured Streaming | AWS EC2

An end-to-end event-driven data engineering pipeline for real-time
e-commerce order processing, data quality validation, event-time
analytics, stateful deduplication, payment reconciliation and
checkpoint-based failure recovery.

## Project Highlights

- Kafka-based event ingestion using KRaft architecture
- Spark Structured Streaming with PySpark
- Schema validation and malformed event quarantine
- Tumbling and sliding window aggregations
- Event-time watermarking and state eviction
- Stateful streaming deduplication
- Stream-to-stream joins with temporal constraints
- Parquet-based persistent storage
- Checkpoint-based application crash recovery
- Kafka backlog and offset reconciliation

## System Architecture

```mermaid
flowchart TD
    A[Python Event Producer] --> B[Kafka Orders Topic]
    A --> C[Kafka Payments Topic]
    B --> D[Spark Structured Streaming]
    D --> E{Data Quality Validation}
    E -->|Invalid| F[Quarantine Parquet]
    E -->|Valid| G[Clean Orders Parquet]
    G --> H[Tumbling Window Analytics]
    G --> I[Sliding Window Analytics]
    G --> J[Watermark and Deduplication]
    J --> K[Unique Orders Parquet]
    K --> L[Stateful Stream Join]
    C --> L
    L --> M[Payment Reconciliation]
    M --> N[Realized Revenue Analytics]
```

## Technology Stack

| Technology | Purpose |
|---|---|
| AWS EC2 | Cloud infrastructure |
| Ubuntu 24.04 | Operating system |
| Apache Kafka 4.0.0 | Distributed event streaming |
| Apache Spark 4.0.1 | Streaming data processing |
| PySpark | Pipeline implementation |
| Python 3.12 | Event generation and validation |
| Java 17 | Kafka and Spark runtime |
| Apache Parquet | Columnar data storage |
| Spark Checkpoints | Offset and state recovery |
| Git and GitHub | Version control |

## Infrastructure

- AWS EC2 t3.medium
- 2 vCPUs
- 4 GiB RAM instance specification
- 2 GiB swap
- Single-node Kafka KRaft broker
- Spark local execution with two worker threads
- Kafka services restricted to localhost

## Kafka Topics

| Topic | Partitions | Purpose |
|---|---:|---|
| orders_stream | 3 | E-commerce order events |
| payments_stream | 3 | Payment events |
| watermark_test | 1 | Controlled watermark experiment |
| recovery_test | 3 | Application recovery testing |

All topics use replication factor 1 in this learning environment.

## Data Quality and Reconciliation

The synthetic order dataset includes valid records, malformed JSON,
invalid quantities, duplicate events and delayed events.

| Metric | Result |
|---|---:|
| Total ingested order events | 100 |
| Valid events before deduplication | 94 |
| Rejected events | 6 |
| Invalid JSON events | 4 |
| Invalid quantity events | 2 |
| Duplicate valid events | 4 |
| Unique valid orders | 90 |
| Data acceptance rate | 94% |
| Gross order value before deduplication | 6,548,457 |

Rejected events are stored separately for investigation.

## Event-Time Window Analytics

### Tumbling Windows

One-minute non-overlapping windows calculate:

- Order count
- Total order value
- Average order value
- High-value order count

### Sliding Windows

Two-minute windows with a one-minute sliding interval calculate
category-wise order counts and order value.

The initial sliding-window experiment generated 188 event
contributions from 94 valid records.

The combined window value was 13,096,914 because each event
contributed to two overlapping windows.

These window totals are calculated before deduplication and
payment reconciliation. They are not realized sales revenue.

## Watermarking and Stateful Deduplication

A controlled Kafka experiment demonstrates event-time watermarking
with a two-minute delay.

| Metric | Result |
|---|---:|
| Input events | 8 |
| Accepted unique events | 5 |
| Final watermark | 10:08 UTC |
| State rows before final eviction | 3 |
| State rows after final eviction | 1 |
| State rows removed | 2 |
| Accepted event value | 17,000 |

The final accepted records exclude the deliberately late event
and repeated event IDs.

Reported current-version state size decreased from 816 bytes
to 448 bytes during the final state eviction batch.

This represents approximately 45.1% reduction in the reported
state metric, not total application memory usage.

The main order pipeline uses a separate 15-minute watermark
to preserve the synthetic delayed orders.

## Stream-to-Stream Payment Reconciliation

Orders and payments are joined using:

- Matching order identifiers
- Event-time watermarks on both streams
- Payment timestamp greater than or equal to order timestamp
- Payment timestamp within 15 minutes of order timestamp

Realized revenue is calculated only when payment status is
SUCCESS and the payment amount matches the order value.

| Metric | Result |
|---|---:|
| Unique input orders | 90 |
| Matched orders | 90 |
| Unique matched order IDs | 90 |
| Unmatched orders | 0 |
| Payment amount mismatches | 0 |
| Join match rate | 100% |

## Checkpoint-Based Failure Recovery

A separate deterministic Kafka workload was used to simulate
an unexpected Spark driver termination.

```mermaid
flowchart LR
    A[Produce 20 Events] --> B[Commit 20 Events]
    B --> C[Terminate Spark Driver]
    C --> D[Produce 30 More Events]
    D --> E[Kafka Backlog: 30]
    E --> F[Restart Spark]
    F --> G[Restore Existing Checkpoint]
    G --> H[Commit Remaining 30 Events]
    H --> I[Total Committed: 50]
```

| Metric | Before Failure | During Downtime | After Recovery |
|---|---:|---:|---:|
| Kafka events | 20 | 50 | 50 |
| Committed records | 20 | 20 | 50 |
| Pending records | 0 | 30 | 0 |

Final committed Kafka offsets:

- Partition 0: 15
- Partition 1: 18
- Partition 2: 17

A separate validation script checks output record counts,
unique event IDs, unique partition-offset pairs, missing
records and deterministic revenue.

See the consolidated project report for execution results.

## Failure Scenarios and Debugging

### Hadoop Filesystem Configuration Conflict

Spark initially inherited an HDFS default filesystem
configuration while Hadoop services were stopped.

This caused a connection failure on localhost:9000.

Resolution:

    spark.hadoop.fs.defaultFS=file:///

The pipeline was restarted using the local filesystem.

### Incomplete Progress Logging

Polling Spark's lastProgress reported only 11 processed records,
although 20 records had been committed.

The actual committed Kafka offsets were inspected directly
from Spark checkpoint metadata.

This demonstrated why progress log counts should not be used
as the sole source of reconciliation.

### Spark Driver Failure

The Spark driver was intentionally terminated after committed
batches. Kafka remained available and retained incoming events.

Restarting with the existing checkpoint recovered all 30
pending messages.

## Repository Structure

```text
kafka-spark-structured-streaming-pipeline/
├── config/
│   ├── env.sh
│   ├── kafka-server.properties
│   └── spark-defaults.conf
├── scripts/
│   ├── event_producer.py
│   ├── test_kafka_connection.py
│   ├── stream_validation.py
│   ├── validate_stream_output.py
│   ├── window_analytics.py
│   ├── watermark_producer.py
│   ├── watermark_dedup.py
│   ├── run_watermark.sh
│   ├── deduplicate_orders.py
│   ├── order_payment_join.py
│   ├── validate_payment_join.py
│   ├── recovery_producer.py
│   ├── recovery_stream.py
│   └── validate_recovery.py
├── results/
├── screenshots/
├── requirements.txt
├── .gitignore
└── README.md
```

## Reproducing the Pipeline

### 1. Prerequisites

Install Java 17, Python 3.12, Kafka 4.0.0 and Spark 4.0.1.

The configuration assumes installation directories
/opt/kafka and /opt/spark.

Adjust local paths and memory settings in config/env.sh
and config/kafka-server.properties as necessary.

### 2. Python Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
source config/env.sh

mkdir -p data output checkpoints logs results
```

### 3. Initialize Kafka

Run storage formatting only for a fresh broker.

```bash
CLUSTER_ID=$(kafka-storage.sh random-uuid)

kafka-storage.sh format \
  -t "$CLUSTER_ID" \
  -c config/kafka-server.properties

nohup kafka-server-start.sh \
  config/kafka-server.properties \
  > logs/kafka-server.log 2>&1 &
```

### 4. Create Kafka Topics

```bash
for topic in orders_stream payments_stream recovery_test
do
    kafka-topics.sh --create \
      --bootstrap-server localhost:9092 \
      --topic "$topic" \
      --partitions 3 \
      --replication-factor 1
done

kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic watermark_test \
  --partitions 1 \
  --replication-factor 1
```

### 5. Produce Synthetic Events

```bash
python scripts/event_producer.py \
  --count 100 --interval 0.2
```

### 6. Execute Streaming Validation

```bash
spark-submit \
  --master 'local[2]' \
  --driver-memory 1g \
  --conf spark.hadoop.fs.defaultFS=file:/// \
  --conf spark.sql.shuffle.partitions=3 \
  --conf spark.sql.ansi.enabled=false \
  --conf spark.ui.enabled=false \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  scripts/stream_validation.py
```

### 7. Execute Analytics and Deduplication

```bash
spark-submit --master 'local[2]' --driver-memory 1g \
  scripts/validate_stream_output.py

spark-submit --master 'local[2]' --driver-memory 1g \
  scripts/window_analytics.py --mode tumbling

spark-submit --master 'local[2]' --driver-memory 1g \
  scripts/window_analytics.py --mode sliding

spark-submit --master 'local[2]' --driver-memory 1g \
  scripts/deduplicate_orders.py
```

### 8. Watermark Experiment

Execute each phase separately, preserving the same checkpoint.

```bash
for phase in 1 2 3 4
do
    python scripts/watermark_producer.py --phase "$phase"
    bash scripts/run_watermark.sh
done
```

### 9. Execute Payment Join

```bash
spark-submit \
  --master 'local[2]' \
  --driver-memory 1g \
  --conf spark.sql.shuffle.partitions=2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  scripts/order_payment_join.py

spark-submit --master 'local[2]' --driver-memory 1g \
  scripts/validate_payment_join.py
```

### 10. Recovery Experiment

Run recovery_stream.py using spark-submit with the Kafka
connector package. Produce the first 20 events, confirm their
committed offsets, terminate the Spark driver, and produce
30 additional events.

Restart the application using the same checkpoint and output
directory. Once all 50 events are committed, stop the
application and execute validate_recovery.py.

Do not repeat producer phases against existing test topics
unless intentionally testing additional events.

## Execution Evidence

The screenshots directory contains evidence of infrastructure
setup, streaming execution, data quality checks, window
analytics, stateful processing, payment joins and recovery.

### Data Quality Validation

![Data Quality](screenshots/09_streaming_data_quality_validation.png)

### Sliding Window Analytics

![Sliding Windows](screenshots/14_sliding_window_analytics.png)

### Stateful Deduplication

![Deduplication](screenshots/15_streaming_duplicate_event_rejection.png)

### State Eviction

![State Eviction](screenshots/18_streaming_state_eviction.png)

### Payment Reconciliation

![Payment Join](screenshots/21_order_payment_join_validation.png)

### Kafka Backlog

![Kafka Backlog](screenshots/25_kafka_backlog_during_spark_downtime.png)

### Checkpoint Recovery

![Recovery](screenshots/27_duplicate_free_checkpoint_recovery.png)

## Limitations and Production Considerations

- Single-node Kafka and local-mode Spark deployment.
- Synthetic datasets rather than production traffic.
- Replication factor 1 does not provide broker fault tolerance.
- Initial window analytics use complete mode without watermarking.
- Watermark-based deduplication provides bounded state,
  not permanent global uniqueness.
- Most pipeline stages use availableNow micro-batch execution.
- The recovery experiment uses a recurring processing-time trigger.
- Recovery was tested after committed batches, not during
  every possible failure point.
- Multiple payment attempts, refunds and unmatched payment
  handling require additional business logic.
- Production deployment would require distributed compute,
  durable checkpoint storage, monitoring, authentication,
  encryption and operational alerting.

## Future Enhancements

- Kafka Schema Registry
- Avro or Protobuf serialization
- Delta Lake or Apache Iceberg
- Amazon S3 data lake integration
- Distributed Spark deployment
- Prometheus and Grafana monitoring
- Automated integration testing
- CI/CD pipeline

## Author

Khush Puri Goswami

Data Engineering | Big Data | Distributed Systems | Machine Learning

GitHub: https://github.com/khushgoswami1507
