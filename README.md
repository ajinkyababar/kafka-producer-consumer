# kafka-producer-consumer

A simple demonstration project to understand how **Apache Kafka** works with **Python producers and consumers**. This project uses **Docker Compose** to spin up a single-node Kafka broker running in KRaft mode (without ZooKeeper).

---

## 🎯 Overview

This project demonstrates the core concepts of Apache Kafka:

- **Message Publishing**: Send order events to Kafka topics
- **Message Consumption**: Subscribe and process messages in real-time
- **Event Streaming**: Handle continuous data flows between services
- **KRaft Mode**: Modern Kafka deployment without ZooKeeper dependency

Perfect for learning Kafka basics and testing event-driven architectures locally.

---

## 📂 Project Structure

```
kafka-demo-project/
│
├── docker-compose.yaml       # Kafka container configuration
├── producer_orders.py         # Python producer sending order messages
├── consumer_orders.py         # Python consumer reading order messages
├── kafka-data/                # Kafka logs directory (auto-created)
├── requirements.txt           # Python dependencies
├── .gitignore                 # Git ignore rules
└── README.md                  # This file
```

---

## 📦 Prerequisites

Before you begin, ensure you have the following installed:

### Required Software

- **Docker**: Version 20.10 or higher
  - [Install Docker](https://docs.docker.com/get-docker/)
- **Docker Compose**: Version 2.0 or higher
  - [Install Docker Compose](https://docs.docker.com/compose/install/)
- **Python**: Version 3.8 or higher
  - [Download Python](https://www.python.org/downloads/)

### Verify Installation

```bash
# Check Docker version
docker --version

# Check Docker Compose version
docker-compose --version

# Check Python version
python --version
```

---

## 🚀 Getting Started

Follow these steps to run the Kafka demo:

### Step 1: Clone the Repository

```bash
git clone https://github.com/ajinkyababar/kafka-producer-consumer.git
cd kafka-producer-consumer
```

### Step 2: Install Python Dependencies

Create a virtual environment (recommended):

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate
```

Install required packages:

```bash
pip install confluent-kafka
# OR
pip install kafka-python
```

Alternatively, if you have a `requirements.txt`:

```bash
pip install -r requirements.txt
```

### Step 3: Start Kafka with Docker Compose

```bash
docker-compose up -d
```

This command will:
- Pull the Confluent Kafka image (if not already downloaded)
- Start a Kafka broker in detached mode
- Create a `kafka-data` directory for persistent storage

**Kafka will be accessible at:**
- `localhost:9092` → External access (for producers/consumers)
- `localhost:9093` → Controller quorum (internal use)

**Verify Kafka is running:**

```bash
docker-compose ps
```

You should see the Kafka container running.

### Step 4: Run the Producer

Open a new terminal window and run:

```bash
python producer_orders.py
```

**Expected Output:**

```
Producer started...
Sent: {"order_id": 1, "item": "Laptop", "qty": 2}
Sent: {"order_id": 2, "item": "Mouse", "qty": 5}
Sent: {"order_id": 3, "item": "Keyboard", "qty": 1}
...
```

The producer will continuously send order messages to the Kafka topic.

### Step 5: Run the Consumer

Open another terminal window and run:

```bash
python consumer_orders.py
```

**Expected Output:**

```
Consumer started, listening to topic: orders
Received: {"order_id": 1, "item": "Laptop", "qty": 2}
Received: {"order_id": 2, "item": "Mouse", "qty": 5}
Received: {"order_id": 3, "item": "Keyboard", "qty": 1}
...
```

The consumer will print all messages received from the Kafka topic in real-time.

---

## 🔧 How It Works

### Producer (`producer_orders.py`)

The producer script:

1. Connects to the Kafka broker at `localhost:9092`
2. Creates JSON-formatted order messages
3. Publishes messages to the `orders` topic
4. Uses callbacks to confirm successful delivery

**Key Features:**
- Asynchronous message sending
- Delivery confirmation callbacks
- Error handling for failed sends
- Configurable message generation

### Consumer (`consumer_orders.py`)

The consumer script:

1. Connects to the Kafka broker
2. Subscribes to the `orders` topic
3. Polls for new messages continuously
4. Processes and displays received messages

**Key Features:**
- Real-time message consumption
- Automatic offset management
- Consumer group support
- Graceful shutdown handling

### Kafka Broker (`docker-compose.yaml`)

The Docker Compose configuration:

- Runs Kafka in **KRaft mode** (no ZooKeeper needed)
- Uses Confluent's official Kafka image
- Configures both internal and external listeners
- Persists data to local `kafka-data` directory

**KRaft Mode Benefits:**
- Simplified architecture (no ZooKeeper dependency)
- Faster startup and recovery
- Better scalability
- Modern Kafka standard

---

## 📖 Example Flow

### Complete Workflow

**1. Start Kafka Infrastructure**

```bash
docker-compose up -d
```

**2. Producer Sends Messages**

```bash
python producer_orders.py
```

Output:
```
Sent: {"order_id": 1, "item": "Laptop", "qty": 2}
Sent: {"order_id": 2, "item": "Mouse", "qty": 5}
```

**3. Consumer Receives Messages**

```bash
python consumer_orders.py
```

Output:
```
Received: {"order_id": 1, "item": "Laptop", "qty": 2}
Received: {"order_id": 2, "item": "Mouse", "qty": 5}
```

### Message Format

Messages follow this JSON structure:

```json
{
  "order_id": 1,
  "item": "Laptop",
  "qty": 2,
  "timestamp": "2025-09-29T10:30:00Z",
  "customer_id": "CUST-123"
}
```

---

## ⚙️ Configuration

### Docker Compose Settings

Key configuration in `docker-compose.yaml`:

```yaml
environment:
  KAFKA_NODE_ID: 1
  KAFKA_PROCESS_ROLES: 'broker,controller'
  KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT'
```

### Producer Configuration

Modify these settings in `producer_orders.py`:

```python
config = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'order-producer',
    'acks': 'all',  # Wait for all replicas
    'retries': 3,
    'compression.type': 'snappy'
}
```

### Consumer Configuration

Modify these settings in `consumer_orders.py`:

```python
config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True
}
```

---

## 🛠️ Troubleshooting

### Common Issues

#### 1. Kafka Container Won't Start

**Problem**: Port 9092 already in use

**Solution**:

```bash
# Check what's using port 9092
lsof -i :9092  # macOS/Linux
netstat -ano | findstr :9092  # Windows

# Stop conflicting service or change Kafka port in docker-compose.yaml
```

#### 2. Producer Can't Connect

**Problem**: Connection refused error

**Solution**:

```bash
# Check if Kafka is running
docker-compose ps

# Check Kafka logs
docker-compose logs kafka

# Restart Kafka
docker-compose restart
```

#### 3. Consumer Not Receiving Messages

**Problem**: Consumer starts but receives no messages

**Solution**:
- Ensure producer is running and sending messages
- Check topic name matches in both scripts
- Try resetting consumer offset:

```python
# In consumer_orders.py, set:
'auto.offset.reset': 'earliest'  # Read from beginning
```

#### 4. Module Not Found Error

**Problem**: `ModuleNotFoundError: No module named 'confluent_kafka'`

**Solution**:

```bash
# Ensure virtual environment is activated
source venv/bin/activate  # macOS/Linux
venv\Scripts\activate     # Windows

# Reinstall dependencies
pip install confluent-kafka
```

#### 5. Permission Denied on kafka-data

**Problem**: Docker can't write to `kafka-data` directory

**Solution**:

```bash
# Fix permissions
sudo chown -R $(whoami) kafka-data/

# Or remove and recreate
rm -rf kafka-data
docker-compose up -d
```

### Useful Commands

**Check Kafka Topics:**

```bash
docker exec -it <container_name> kafka-topics --bootstrap-server localhost:9092 --list
```

**Describe Topic:**

```bash
docker exec -it <container_name> kafka-topics --bootstrap-server localhost:9092 --describe --topic orders
```

**View Topic Messages:**

```bash
docker exec -it <container_name> kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
```

**Check Consumer Group:**

```bash
docker exec -it <container_name> kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-consumer-group
```

---

## 🧹 Cleanup

### Stop Kafka

```bash
# Stop containers but keep data
docker-compose stop

# Stop and remove containers
docker-compose down
```

### Remove All Data

```bash
# Complete cleanup (removes volumes and data)
docker-compose down -v
rm -rf kafka-data/
```

### Remove Docker Images

```bash
# List Kafka images
docker images | grep kafka

# Remove specific image
docker rmi confluentinc/cp-kafka:latest
```

---

## 🚀 Advanced Usage

### Multiple Consumers

Run multiple consumer instances for parallel processing:

```bash
# Terminal 1
python consumer_orders.py

# Terminal 2
python consumer_orders.py

# Terminal 3
python consumer_orders.py
```

Messages will be distributed across consumers in the same consumer group.

### Custom Topics

Create additional topics:

```bash
docker exec -it <container_name> kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic inventory \
  --partitions 3 \
  --replication-factor 1
```

### JSON Schema Validation

Add schema validation to your messages:

```python
from jsonschema import validate

schema = {
    "type": "object",
    "properties": {
        "order_id": {"type": "integer"},
        "item": {"type": "string"},
        "qty": {"type": "integer"}
    },
    "required": ["order_id", "item", "qty"]
}

validate(instance=message, schema=schema)
```

### Monitoring with Kafka UI

Add a web UI for easier monitoring:

```yaml
# Add to docker-compose.yaml
kafka-ui:
  image: provectuslabs/kafka-ui:latest
  ports:
    - "8080:8080"
  environment:
    KAFKA_CLUSTERS_0_NAME: local
    KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
```

Access at: `http://localhost:8080`

---

## 📝 Notes

### Important Considerations

- **Single-Node Setup**: This configuration is designed for local development and learning. It's not suitable for production use.
- **No Replication**: With a single broker, there's no data replication. In production, use multiple brokers with `replication-factor > 1`.
- **Data Persistence**: Kafka data is stored in `./kafka-data`. Delete this folder to reset all topics and messages.
- **KRaft Mode**: This setup uses Kafka's new KRaft mode, eliminating the need for ZooKeeper.

### Production Recommendations

For production deployments, consider:
- Multi-broker cluster (at least 3 brokers)
- Replication factor of 3 for critical data
- Monitoring tools (Prometheus, Grafana)
- Security (SSL/TLS, SASL authentication)
- Resource tuning for optimal performance

---


## 📚 Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Kafka Python Client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Docker Compose Documentation](https://docs.docker.com/compose/)

---
