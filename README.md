# Real-Time Streaming Analytics with Apache Flink

A comprehensive real-time data streaming and analytics platform using Apache Flink, Kafka, PostgreSQL, and the ELK Stack for processing and visualizing e-commerce transaction data.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Project Structure](#project-structure)
- [Quick Start](#quick-start)
- [Detailed Setup](#detailed-setup)
- [Monitoring & Visualization](#monitoring--visualization)
- [Data Pipeline](#data-pipeline)
- [Troubleshooting](#troubleshooting)
- [Performance Tuning](#performance-tuning)

## 🎯 Overview

This project demonstrates a complete real-time streaming analytics pipeline that processes e-commerce transaction data in real-time. It showcases modern data engineering practices using:

- **Apache Flink** for stream processing and real-time analytics
- **Apache Kafka** for high-throughput data ingestion
- **PostgreSQL** for persistent data storage
- **Elasticsearch & Kibana** for search and visualization
- **Docker** for containerized deployment

The system processes millions of transactions per day, generating real-time insights including sales aggregations by category, daily/monthly summaries, and interactive dashboards.

## 🏗️ Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Python    │───▶│   Apache    │───▶│   Apache    │───▶│ PostgreSQL  │
│ Data Producer│    │    Kafka    │    │    Flink    │    │  Database   │
│  (main.py)  │    │  (Streams)  │    │ (Processing)│    │ (Storage)   │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
                                              │
                                              ▼
                           ┌─────────────┐    ┌─────────────┐
                           │Elasticsearch│───▶│   Kibana    │
                           │  (Search)   │    │(Visualization)│
                           └─────────────┘    └─────────────┘
```

### Data Flow

1. **Data Generation**: Python script generates realistic e-commerce transactions
2. **Ingestion**: Kafka receives and buffers streaming transaction data
3. **Processing**: Flink processes streams in real-time with multiple aggregations
4. **Storage**: PostgreSQL stores processed results for persistence
5. **Visualization**: Elasticsearch and Kibana provide search and dashboards

## ✨ Features

- **Real-time Transaction Processing**: Handle high-velocity transaction streams
- **Multiple Aggregations**: Category-wise, daily, and monthly sales summaries
- **Fault Tolerance**: Checkpointing and exactly-once processing guarantees
- **Scalable Architecture**: Horizontal scaling with Docker Compose
- **Interactive Dashboards**: Real-time visualization with Kibana
- **Monitoring**: Flink Web UI for job monitoring and metrics
- **Data Persistence**: PostgreSQL for reliable data storage

## 🔧 Prerequisites

### System Requirements
- **Docker**: 20.10+ with Docker Compose
- **Memory**: Minimum 8GB RAM (16GB recommended)
- **Python**: 3.8+ (for data generation)
- **Storage**: 5GB+ available disk space

### Platform Support
- ✅ macOS (Intel & Apple Silicon)
- ✅ Linux (Ubuntu 18.04+, CentOS 7+)
- ✅ Windows 10/11 with WSL2

## 📁 Project Structure

```
Streaming with Apache Flink/
│
├── docker-compose.yaml           # Container orchestration
├── main.py                      # Transaction data generator
├── pyproject.toml              # Python dependencies
├── init_postgres.sql           # Database schema
│
├── jobs/
│   └── data_stream_job_continuous.py  # Flink streaming job
│
├── Dto/
│   └── dto_transformation.py    # Data transformation utilities
│
└── README.md                   # This file
```

## 🚀 Quick Start

### 1. Clone and Setup
```bash
# Navigate to project directory
cd "Streaming with Apache Flink"

# Verify Docker is running
docker --version
docker-compose --version
```

### 2. Start the Platform
```bash
# Start all services
docker-compose up -d

# Wait for services to be healthy (2-3 minutes)
docker-compose ps
```

### 3. Deploy Streaming Job
```bash
# Submit the Flink streaming job
docker exec jobmanager /opt/flink/bin/flink run \
  --jarfile /opt/flink/lib/flink-connector-jdbc-3.2.0-1.18.jar \
  --jarfile /opt/flink/lib/postgresql-42.6.0.jar \
  -py /opt/flink/jobs/data_stream_job_continuous.py \
  --detached
```

### 4. Generate Data
```bash
# Install Python dependencies (using uv)
uv venv .venv
source .venv/bin/activate
uv pip install faker confluent-kafka

# Start transaction data generation
uv run python main.py
```

### 5. Monitor and Visualize
- **Flink UI**: http://localhost:8081
- **Kibana**: http://localhost:5601
- **Elasticsearch**: http://localhost:9200

## 📊 Detailed Setup

### Service Configuration

| Service | Port | Purpose | Health Check |
|---------|------|---------|--------------|
| Kafka | 9092 | Message streaming | `nc -z localhost 9092` |
| Zookeeper | 2181 | Kafka coordination | `nc -z localhost 2181` |
| PostgreSQL | 5433 | Data storage | `pg_isready -p 5433` |
| Flink JobManager | 8081 | Job coordination | `curl localhost:8081` |
| Elasticsearch | 9200 | Search engine | `curl localhost:9200` |
| Kibana | 5601 | Visualization | `curl localhost:5601` |

### Environment Variables

```bash
# PostgreSQL
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=postgres

# Kafka
KAFKA_BROKER_ID=1
KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181

# Elasticsearch
ES_JAVA_OPTS=-Xms1g -Xmx1g
discovery.type=single-node
```

### Volume Mounts

- `./init_postgres.sql:/docker-entrypoint-initdb.d/init_postgres.sql`
- `./jobs:/opt/flink/jobs`

## 📈 Data Pipeline

### 1. Transaction Schema
```json
{
  "transactionId": "uuid",
  "productId": "string",
  "productName": "string",
  "productCategory": "string",
  "productPrice": "decimal",
  "productQuantity": "integer",
  "totalAmount": "decimal",
  "customerId": "string",
  "transactionDate": "timestamp",
  "paymentMethod": "string"
}
```

### 2. Processing Jobs

- **Raw Transactions**: Stream → PostgreSQL `transactions` table
- **Category Aggregations**: Group by category → `sales_per_category`
- **Daily Summaries**: Group by date → `sales_per_day`
- **Monthly Summaries**: Group by month → `sales_per_month`

### 3. Database Tables

```sql
-- Raw transactions
CREATE TABLE transactions (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR UNIQUE,
    product_name VARCHAR,
    product_category VARCHAR,
    total_amount DECIMAL(15,2),
    transaction_date TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Category aggregations
CREATE TABLE sales_per_category (
    id SERIAL PRIMARY KEY,
    transaction_date DATE,
    category VARCHAR,
    total_sales DECIMAL(15,2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## 📊 Monitoring & Visualization

### Flink Web UI (http://localhost:8081)

- **Jobs**: Monitor streaming job status and metrics
- **Task Managers**: Resource utilization and performance
- **Checkpoints**: Fault tolerance and state management
- **Metrics**: Throughput, latency, and error rates

### Kibana Dashboard (http://localhost:5601)

- **Transaction Analytics**: Real-time transaction volumes
- **Sales Trends**: Category and temporal analysis
- **Performance Metrics**: System health and throughput
- **Custom Visualizations**: Business KPI dashboards

### Database Monitoring

```sql
-- Check transaction counts
SELECT COUNT(*) FROM transactions;

-- Recent sales by category
SELECT category, SUM(total_sales) as revenue
FROM sales_per_category
WHERE transaction_date >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY category
ORDER BY revenue DESC;

-- Daily trends
SELECT transaction_date, SUM(total_sales) as daily_revenue
FROM sales_per_day
WHERE transaction_date >= CURRENT_DATE - INTERVAL '30 days'
ORDER BY transaction_date;
```

## 🔧 Troubleshooting

### Common Issues

#### 1. Flink Job Status: RESTARTING
```bash
# Check job exceptions
curl -s http://localhost:8081/jobs | jq '.jobs[0].id' | \
xargs -I {} curl -s "http://localhost:8081/jobs/{}/exceptions"

# Verify JAR dependencies
docker exec jobmanager ls -la /opt/flink/lib/
```

#### 2. Elasticsearch Memory Errors
```yaml
# In docker-compose.yaml
elasticsearch:
  environment:
    - "ES_JAVA_OPTS=-Xms2g -Xmx2g"
  mem_limit: 4g
```

#### 3. Kafka Connection Issues
```bash
# Verify Kafka connectivity
docker exec broker kafka-topics --list --bootstrap-server localhost:29092

# Check consumer lag
docker exec broker kafka-consumer-groups --bootstrap-server localhost:29092 --describe --group flink-continuous-streaming-group
```

#### 4. PostgreSQL Connection Errors
```bash
# Test database connectivity
docker exec postgres psql -U postgres -c "SELECT version();"

# Check table schemas
docker exec postgres psql -U postgres -c "\d+ transactions"
```

### Performance Optimization

#### Memory Configuration
```yaml
# Flink TaskManager
taskmanager:
  environment:
    - JOB_MANAGER_RPC_ADDRESS=jobmanager
    - TASK_MANAGER_MEMORY_PROCESS_SIZE=2g
    - TASK_MANAGER_MEMORY_FLINK_SIZE=1536m
```

#### Parallelism Tuning
```python
# In data_stream_job_continuous.py
env.set_parallelism(2)  # Adjust based on CPU cores
env.enable_checkpointing(30000)  # 30-second checkpoints
```

### Log Monitoring
```bash
# Flink logs
docker logs jobmanager --tail 100
docker logs streamingwithapacheflink-taskmanager-2 --tail 100

# Kafka logs
docker logs broker --tail 100

# Database logs
docker logs postgres --tail 100
```

## ⚡ Performance Tuning

### Scaling Guidelines

| Component | Scale Factor | Configuration |
|-----------|-------------|---------------|
| TaskManager | CPU cores | `parallelism: 2-4` |
| Kafka | Topic partitions | `3-6 partitions` |
| PostgreSQL | Connection pool | `max_connections: 200` |
| Elasticsearch | Heap size | `ES_JAVA_OPTS: 2-4GB` |

### Production Recommendations

- **Checkpointing**: 30-60 second intervals
- **State Backend**: RocksDB for large state
- **Kafka Retention**: 7 days minimum
- **Database Indexing**: On query columns
- **Monitoring**: Prometheus + Grafana integration

## 📝 Commands Reference

### Docker Operations
```bash
# Rebuild Flink image with dependencies
docker build -t my-pyflink:1.18.0 .

# Start services with scaling
docker-compose up -d --scale taskmanager=2

# Check service health
docker-compose ps

# View logs
docker logs <service-name> --tail 50
```

### Kafka Operations
```bash
# Access Kafka broker
docker exec -it broker /bin/bash

# List topics
docker exec broker kafka-topics --list --bootstrap-server localhost:29092

# Console consumer
docker exec broker kafka-console-consumer --topic sales_transactions --bootstrap-server broker:29092
```

### Flink Operations
```bash
# Submit streaming job
docker exec jobmanager flink run -py /opt/flink/jobs/data_stream_job_continuous.py

# List running jobs
docker exec jobmanager flink list

# Cancel job
docker exec jobmanager flink cancel <job-id>
```

### Database Operations
```bash
# Connect to PostgreSQL
docker exec postgres psql -U postgres

# Run SQL script
docker exec postgres psql -U postgres -f /docker-entrypoint-initdb.d/init_postgres.sql

# Check table data
docker exec postgres psql -U postgres -c "SELECT COUNT(*) FROM transactions;"
```

## 🎯 Next Steps

1. **Add More Aggregations**: Customer segments, product trends
2. **Implement Alerts**: Real-time anomaly detection
3. **Scale Out**: Multi-node cluster deployment
4. **ML Integration**: Predictive analytics with Apache Flink ML
5. **CDC Integration**: Change data capture from operational databases

## 📝 License

This project is licensed under the MIT License.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

---

**Built with ❤️ for real-time analytics**

