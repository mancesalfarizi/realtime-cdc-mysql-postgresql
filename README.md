# Near Real-Time CDC Pipeline: MySQL → PostgreSQL
### Using Debezium, Apache Kafka, and Kafka Connect

A fully containerized **Change Data Capture (CDC)** pipeline that syncs data from a MySQL operational database to PostgreSQL in near real-time — enabling analytics and AI workloads without touching production.

---

## 🧩 The Problem

Running reporting and AI queries directly on a production MySQL database creates two major risks:

- **Performance degradation** — heavy analytical queries compete with live transactions
- **Data coupling** — any schema change or outage impacts both operational and analytical systems

This project solves that by maintaining a continuously synced PostgreSQL replica, keeping data fresh within **seconds** while keeping production MySQL untouched.

---

## 🏗️ Architecture

![CDC Pipeline Architecture](./architecture.svg)

**Components:**
| Component | Role |
|---|---|
| **Debezium** | Reads MySQL binlog and emits change events |
| **Apache Kafka** | Durable message broker for change events |
| **Zookeeper** | Kafka cluster coordination |
| **Kafka Connect** | Manages source & sink connectors |
| **Schema Registry** | Manages event schema evolution |
| **PostgreSQL** | Analytics-ready replica database |

---

## ⚙️ How It Works

### 1. Binlog Reading (Source)
Debezium connects to MySQL and reads the **binary log (binlog)** — a built-in MySQL feature that records every INSERT, UPDATE, and DELETE in commit order. No triggers, no polling, no impact on MySQL performance.

### 2. Event Streaming (Kafka)
Every change is published as a structured event to a dedicated Kafka topic per table (e.g., `dbserver1.inventory.customers`). Kafka ensures events are durable, ordered, and replayable.

### 3. Transformation (SMT)
Before landing in PostgreSQL, events pass through **Single Message Transformations (SMTs)**:
- `RegexRouter` — simplifies topic naming for cleaner table mapping
- `ExtractNewRecordState` — unwraps Debezium's envelope format into a flat record PostgreSQL can consume

### 4. Sink to PostgreSQL
The JDBC Sink Connector writes events to PostgreSQL using **upsert mode** — inserts new rows, updates existing ones, and propagates deletes. Tables are auto-created if they don't exist.

---

## 🛠️ Tech Stack

- **Debezium 1.9** — MySQL CDC connector
- **Apache Kafka 1.9** — Event streaming
- **Kafka Connect** — Connector framework
- **Confluent JDBC Sink 5.3.2** — PostgreSQL writer
- **PostgreSQL 9.6** — Analytics sink
- **MySQL 8.0** — Operational source
- **Docker & Docker Compose** — Container orchestration

---

## 📋 Prerequisites

Make sure you have the following installed:

- [Docker](https://docs.docker.com/get-docker/) (v20+)
- [Docker Compose](https://docs.docker.com/compose/install/) (v3.7+)
- `curl` (for Kafka Connect REST API calls)

---

## 🚀 Getting Started

### 1. Clone the repository
```bash
git clone https://github.com/mancesalfarizi/realtime-cdc-mysql-postgresql.git
cd realtime-cdc-mysql-postgresql
```

### 2. Start all containers
```bash
docker-compose -f docker-compose-mysql-dbz-postgres.yml up -d
```

This spins up 5 containers: Zookeeper, Kafka, MySQL, PostgreSQL, and Kafka Connect.

```bash
docker ps
# You should see: zookeeper, kafka, mysql, postgres, connect
```

### 3. Register the MySQL Source Connector

**Linux / Mac / Git Bash:**
```bash
curl -i -X POST -H "Accept:application/json" \
  -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @mysql-source-config.json
```

**Windows CMD:**
```cmd
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d @mysql-source-config.json
```

**Windows PowerShell:**
```powershell
curl.exe -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d '@mysql-source-config.json'
```

### 4. Register the PostgreSQL Sink Connector

**Linux / Mac / Git Bash:**
```bash
curl -i -X POST -H "Accept:application/json" \
  -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @postgres-sink-config.json
```

**Windows CMD:**
```cmd
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d @postgres-sink-config.json
```

**Windows PowerShell:**
```powershell
curl.exe -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d '@postgres-sink-config.json'
```

### 5. Verify both connectors are running

**Linux / Mac / Git Bash:**
```bash
curl -H "Accept:application/json" localhost:8083/connectors/
# Expected: ["inventory-connector", "jdbc-sink"]
```

**Windows CMD:**
```cmd
curl -H "Accept:application/json" localhost:8083/connectors/
```

**Windows PowerShell:**
```powershell
curl.exe -H "Accept:application/json" localhost:8083/connectors/
```

---

## 🔧 Configuration Breakdown

### MySQL Source (`mysql-source-config.json`)
```json
{
  "name": "inventory-connector",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "tasks.max": "1",
    "database.hostname": "mysql",
    "database.port": "3306",
    "database.user": "debezium",
    "database.password": "dbz",
    "database.server.id": "184054",
    "database.server.name": "dbserver1",
    "database.include.list": "inventory",
    "database.history.kafka.bootstrap.servers": "kafka:9092",
    "database.history.kafka.topic": "schema-changes.inventory",
    "transforms": "route",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "([^.]+)\\.([^.]+)\\.([^.]+)",
    "transforms.route.replacement": "$3"
  }
}
```
Key settings:
- `database.include.list` — limits CDC scope to the `inventory` database only
- `database.server.id` — unique ID for this MySQL client in the replication stream
- `database.server.name` — logical name prefix for all Kafka topics emitted by this connector
- `database.history.kafka.bootstrap.servers` — Kafka broker address for storing schema change history
- `database.history.kafka.topic` — dedicated topic for tracking schema changes separately from data events
- `RegexRouter` SMT — strips server/database prefix from topic names (e.g. `dbserver1.inventory.customers` → `customers`)
- `transforms.route.regex` + `transforms.route.replacement` — regex pattern that extracts only the table name as the final topic name

### PostgreSQL Sink (`postgres-sink-config.json`)
```json
{
  "name": "jdbc-sink",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "tasks.max": "1",
    "topics": "customers",
    "connection.url": "jdbc:postgresql://postgres:5432/inventory?user=postgresuser&password=postgrespw",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "auto.create": "true",
    "insert.mode": "upsert",
    "delete.enabled": "true",
    "pk.fields": "id",
    "pk.mode": "record_key"
  }
}
```
Key settings:
- `topics` — specifies which Kafka topic(s) this sink connector consumes from
- `connection.url` — JDBC connection string pointing to the target PostgreSQL database
- `insert.mode: upsert` — handles both inserts and updates idempotently using primary key
- `delete.enabled: true` — propagates DELETE operations from Kafka to PostgreSQL
- `auto.create: true` — automatically creates target tables in PostgreSQL if they don't exist
- `pk.fields: id` — specifies which field to use as the primary key
- `pk.mode: record_key` — uses Kafka message key as the source of the primary key value
- `ExtractNewRecordState` SMT — flattens Debezium's complex event envelope into a simple row format
- `transforms.unwrap.drop.tombstones: false` — ensures DELETE tombstone events are passed through and not dropped

---

## ✅ Testing the Pipeline

### Check existing data in MySQL
```bash
docker exec -it <mysql_container_id> bash
mysql -u mysqluser -p  # password: mysqlpw
mysql> USE inventory;
mysql> SELECT * FROM customers;
```

### Make a change in MySQL
```sql
mysql> UPDATE customers SET email = 'new@email.com' WHERE id = 1001;
```

### Verify it synced to PostgreSQL
```bash
docker exec -it <postgres_container_id> bash
psql -U postgresuser inventory
inventory=# SELECT * FROM customers WHERE id = 1001;
# Should reflect the updated email within seconds
```

---

## ⚠️ Limitations & Future Improvements

**Current Limitations:**
- Single-table sync (`customers` only) — multi-table requires additional sink connector configurations
- No monitoring dashboard — connector status only visible via REST API
- Debezium 1.9 / PostgreSQL 9.6 — older versions, not production-hardened configs
- No SSL/TLS — credentials passed in plain text (not suitable for production as-is)
- Credentials hardcoded in config files — for production, use Kafka Connect Secret Provider or `.env` file with Docker Compose

**Planned Improvements:**
- [ ] Expand to full database sync (all tables dynamically)
- [ ] Add Kafka UI (Redpanda Console or AKHQ) for topic monitoring
- [ ] Implement dead letter queue (DLQ) for failed events
- [ ] Add schema evolution handling with Schema Registry
- [ ] Upgrade to latest Debezium + PostgreSQL versions
- [ ] Add Docker health checks and restart policies

---

## 📁 Project Structure

```
├── docker-compose-mysql-dbz-postgres.yml  # Full stack container setup
├── mysql-source-config.json               # Debezium MySQL connector config
├── postgres-sink-config.json              # JDBC Sink connector config
├── debezium-jdbc/
│   ├── Dockerfile                         # Custom Kafka Connect image
│   ├── postgresql-42.2.8.jar             # PostgreSQL JDBC driver
│   └── kafka-connect-jdbc-5.3.2.jar      # Confluent JDBC connector
└── README.md
```

---

## 👤 Author

**Salman Alfarizi** — Senior Data Engineer  
[LinkedIn](https://linkedin.com/in/salmanalfarizii) · [Upwork](#)

---

*This project demonstrates hands-on implementation of CDC patterns using industry-standard open-source tooling. Built as a technical proof of concept for near real-time database replication use cases.*
