# PyFlink Streaming Environment Setup

## Quick Start

### 1. Build the Custom PyFlink Docker Image
```bash
# Navigate to project directory
cd "/Users/abidakunabisoye/Streaming with Apache Flink"

# Build the custom image with all dependencies
docker build -t my-pyflink:1.18.0 .
```

### 2. Start All Services
```bash
# Start entire infrastructure with 2 taskmanagers
docker compose up -d --scale taskmanager=2
```

### 3. Verify Services Are Running
```bash
# Check all containers are healthy
docker ps

# Verify Flink UI is accessible
open http://localhost:8081

# Check Kafka is ready
docker exec -it broker kafka-topics --list --bootstrap-server localhost:9092
```

### 4. Test PyFlink Jobs

#### Simple Test Job:
```bash
docker exec -it jobmanager flink run -py /opt/flink/simple_test.py
```

#### Kafka Streaming Job:
```bash
docker exec -it jobmanager flink run -py /opt/flink/jobs/kafka_stream.py
```

## Complete Environment

### Services Included:
- **Apache Flink**: JobManager + 2 TaskManagers with PyFlink support
- **Apache Kafka**: Broker + Zookeeper
- **PostgreSQL**: Database for results
- **Elasticsearch + Kibana**: Analytics and visualization
- **Custom PyFlink Image**: All dependencies pre-installed

### Ports:
- Flink UI: `http://localhost:8081`
- Kafka: `localhost:9092`
- PostgreSQL: `localhost:5433`
- Elasticsearch: `localhost:9200`
- Kibana: `localhost:5601`

## Development Workflow

### Local Python Development:
```bash
# For simple Python scripts (no PyFlink)
uv run python main.py

# For PyFlink jobs - must run in Docker
# Local development only supports syntax checking:
python3 -m py_compile jobs/kafka_stream.py  # Check syntax
```

**Note**: PyFlink jobs require the full Flink runtime and must be executed in Docker.

### Docker Environment:
```bash
# Submit jobs to Flink cluster
docker exec -it jobmanager flink run -py /opt/flink/jobs/your_job.py

# Scale taskmanagers if needed
docker compose up -d --scale taskmanager=3

# View logs
docker logs jobmanager
docker logs streamingwithapacheflink-taskmanager-1
```

## Stopping Services

### Stop All:
```bash
docker compose down
```

### Stop with Volume Cleanup:
```bash
docker compose down -v
```

## Troubleshooting

### Rebuild After Code Changes:
```bash
# If you modify jobs or Dockerfile
docker build -t my-pyflink:1.18.0 .
docker compose down
docker compose up -d --scale taskmanager=2

or
docker build -t my-pyflink:1.18.0 .
docker compose restart jobmanager
```

### Test Complex Job

#### Direct Python execution (for development/testing):
```bash
docker exec jobmanager bash -c 'cd /opt/flink/jobs && python3 data_stream_job.py'
```

#### Submit to Flink cluster (production):
```bash
# Submit job in detached mode (recommended)
docker exec jobmanager flink run -d -py /opt/flink/jobs/data_stream_job.py

# Or submit interactively
docker exec -it jobmanager flink run -py /opt/flink/jobs/data_stream_job.py

# Test Job RUN and copy changes to the docker container from local (once changes are made)
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker cp jobs/data_stream_job.py jobmanager:/opt/flink/jobs/data_stream_job.py
# Submit job - WORKING! ✅
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker exec jobmanager flink run -d -py /opt/flink/jobs/data_stream_job.py

# Check name of container
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker ps --format "table {{.Names}}\t{{.Status}}"

# check task manager
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker logs streamingwithapacheflink-taskmanager-2 --tail 50

# Check running jobs - Multiple jobs running successfully! ✅
docker exec jobmanager flink list

# Monitor PostgreSQL data flow ✅
docker exec postgres psql -U postgres -c "SELECT COUNT(*) FROM transactions;"
docker exec postgres psql -U postgres -c "SELECT * FROM transactions ORDER BY created_at DESC LIMIT 5;"



#ADD Messages to the kafka topic
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker exec broker bash -c 'echo "{\"user_id\":5,\"product_id\":505,\"product_category\":\"Sports\",\"quantity\":1,\"price\":89.99,\"total_amount\":89.99,\"timestamp\":\"2024-01-01T14:00:00Z\"}" | kafka-console-producer --bootstrap-server localhost:9092 --topic financial_transactions'


# Check running jobs
docker exec jobmanager flink list

#debug job run
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker logs jobmanager --since="30s" | grep -A3 -B3 "Exception\|Error\|Failed" | tail -15
cd "/Users/abidakunabisoye/Streaming with Apache Flink" && docker logs jobmanager --since="30s" | tail -20

# Check job details
docker exec jobmanager flink info <job-id>
```

**Note**: For `flink run` submission, remove `env.execute()` from your job file. For direct Python execution, keep `env.execute()`.

### Quick JAR Verification
```bash
docker exec jobmanager ls -la /opt/flink/lib/ | grep kafka
# ✅ Shows permanently cached JARs
```


### Check Dependencies:
```bash
# Verify Kafka JARs are present
docker exec -it jobmanager ls -la /opt/flink/lib/ | grep kafka

# Verify Python dependencies
docker exec -it jobmanager python3 -c "import avro; print('avro available')"
```

### Common Issues:
- **Resource errors**: Scale up taskmanagers with `--scale taskmanager=3`
- **Topic not found**: Create with `docker exec -it broker kafka-topics --create --topic your-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1`
- **JAR missing**: Rebuild the Docker image to ensure all dependencies

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   JobManager    │    │  TaskManager-1  │    │  TaskManager-2  │
│   (Control)     │◄──►│   (Workers)     │    │   (Workers)     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Data Sources & Sinks                        │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────────┐ │
│  │    Kafka    │  │ PostgreSQL  │  │    Elasticsearch        │ │
│  │ (Streaming) │  │ (Database)  │  │    + Kibana            │ │
│  └─────────────┘  └─────────────┘  └─────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

All dependencies are permanently baked into the Docker image, ensuring consistent deployments across environments.

/
├── Dockerfile (✅ JAR caching optimized)
├── docker-compose.yaml
├── jobs/
│   ├── Dto/                    # ✅ Now properly accessible
│   │   ├── __init__.py
│   │   └── dto_transformation.py
│   ├── data_stream_job.py      # ✅ Working with clean imports
│   ├── json_value_deserialization_schema.py
│   ├── kafka_stream.py
│   └── __init__.py
├── Dto/ (original)
└── SETUP.md (✅ Updated)