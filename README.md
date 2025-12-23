# Patient Health Monitoring System
**Real-time Streaming Pipeline: Kafka → Spark → MongoDB**

---

## Project Overview
Real-time health monitoring system that:
- Reads patient health snapshots from CSV
- Routes data to Kafka topics (normal/emergency)
- Processes streams with Spark Streaming (windowed aggregations)
- Stores results in MongoDB
- Visualizes data with Dash dashboard

---

## Architecture
```
CSV Data → Gateway (Python) → Kafka → Spark Streaming → MongoDB → Dash Dashboard
```

**Components:**
- **Kafka**: Message broker with 2 topics (patient-health-normal, patient-health-emergency)
- **Spark Streaming**: Processes streams, calculates 5-second windowed aggregations
- **MongoDB**: Stores snapshots and aggregated metrics (health_db database)
- **Dash**: Real-time visualization dashboard

**MongoDB Collections:**
- `metric_windows`: Windowed aggregations (normal stream only)
- `normal_snapshots`: Raw normal health snapshots
- `alerts`: Emergency snapshots
- `merged_snapshots`: Combined normal + emergency snapshots
- `metric_windows_all`: Windowed aggregations (all streams)

---

## Health Status Determination

Gateway classifies patients as **normal** or **emergency** based on metric thresholds:

| Metric | Threshold | Status |
|--------|-----------|--------|
| Heart Rate | > 100 bpm | Emergency |
| Systolic BP | > 140 mmHg | Emergency |
| Diastolic BP | > 90 mmHg | Emergency |
| Temperature | > 38.5°C | Emergency |

If **any metric exceeds its threshold**, patient is routed to `patient-health-emergency` topic. Otherwise routed to `patient-health-normal`.

---

## Folder Structure
```
├── Data/
│   ├── iot_health_snapshots.csv    # Patient health dataset
│   └── auth_users.js               # MongoDB auth config
├── Docker/
│   └── docker-compose.yml          # Container orchestration
├── PyPrograms/
│   ├── gateway.py                  # Kafka producer (CSV → Kafka)
│   ├── alert.py                    # Emergency consumer
│   └── dash_app.py                 # Visualization dashboard
└── spark/
    └── streaming_health_monitor.py # Spark streaming job
```

---

## Setup & Execution

### **STEP 1: Start Docker Environment**
```powershell
cd Docker
docker-compose up -d --build
```

**Verify containers are running:**
```powershell
docker ps
```
You should see: `zookeeper`, `kafka`, `mongo`, `spark-master`, `spark-worker`, `spark-submit`

---

### **STEP 2: Create Kafka Topics**
```powershell
# Connect to Kafka container
docker exec -it kafka bash

# Create topics
./usr/bin/kafka-topics --create --topic patient-health-normal --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
./usr/bin/kafka-topics --create --topic patient-health-emergency --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Verify topics created
./usr/bin/kafka-topics --bootstrap-server localhost:9092 --list

# Exit container
exit
```

---

### **STEP 3: Start Spark Streaming Job**
```powershell
docker exec -it spark-submit bash -lc "cd /app && spark-submit --repositories https://repo.mongodb.org/maven2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.mongodb.spark:mongo-spark-connector_2.13:10.3.0 streaming_health_monitor.py"
```

**What it does:**
- Reads from Kafka topics
- Calculates windowed metrics (5s window, 2s slide)
- Writes to MongoDB (5s trigger interval)

**Logs to watch for:**
- `[Spark] ✓ MongoDB write stream STARTED for metric_windows`
- `[Spark] ✓ MongoDB write stream STARTED for normal_snapshots`

**Leave this terminal running** (background process)

---

### **STEP 4: Start Gateway Producer**
Open a new terminal:
```powershell
cd PyPrograms
python gateway.py
```

**What it does:**
- Reads `Data/iot_health_snapshots.csv`
- Routes snapshots to appropriate Kafka topic based on health thresholds
- Runs in infinite loop (tracks progress in `gateway_state.txt`)

**Expected output:**
```
Sent 10 messages (batch 1): 10 normal, 0 emergency
```

**Leave this terminal running**

---

### **STEP 5: Start Dashboard (Optional)**
Open another terminal:
```powershell
cd PyPrograms
python dash_app.py
```

**Access dashboard:** http://127.0.0.1:8050 (printed when dash_app starts)

**Features:**
- Scatter plot: Patient snapshots
- Bar chart: Latest windowed averages per patient
- Dropdown: Select metrics (Heart_Rate, Temperature, Blood_Pressure, etc.)

---

## Verification

### **Check MongoDB Data**
```powershell
# Connect to MongoDB
docker exec -it mongo mongo -u root -p root --authenticationDatabase admin

# List databases
show dbs

# Use health database
use health_db

# List collections
show collections

# View data samples
db.metric_windows.find().limit(5).pretty()
db.merged_snapshots.find().limit(5).pretty()

# Count documents
db.metric_windows_all.countDocuments({})
```

### **MongoDB Users (auth_users.js)**
Apply the bundled roles/users, then test with mongo shell:
```powershell
docker cp Data/auth_users.js mongo:/tmp/
docker exec mongo mongo /tmp/auth_users.js

# Verify users
docker exec -it mongo mongo health_db -u root -p root --authenticationDatabase admin
db.getUsers()

# Test dashboard user (read-only)
docker exec -it mongo mongo health_db -u dashboard -p dashboard123 --authenticationDatabase health_db
db.metric_windows_all.find().limit(1)

# Test spark writer (write perms)
docker exec -it mongo mongo health_db -u spark_writer -p spark123 --authenticationDatabase health_db
db.metric_windows.insertOne({test: 'ok'})
```

### **Check Kafka Messages**
```powershell
docker exec -it kafka bash

# Consume from normal topic
./usr/bin/kafka-console-consumer --bootstrap-server localhost:9092 --topic patient-health-normal --from-beginning --max-messages 5

# Consume from emergency topic
./usr/bin/kafka-console-consumer --bootstrap-server localhost:9092 --topic patient-health-emergency --from-beginning --max-messages 5
```

---

## Stopping the System

```powershell
# Stop Python programs (Ctrl+C in each terminal)

# Stop Spark job (Ctrl+C in Spark terminal)

# Stop Docker containers
cd Docker
docker-compose down

# Optional: Remove volumes (clears all data)
docker-compose down -v
```

---

## Troubleshooting

### **Gateway not sending data:**
- Check `gateway_state.txt` is writable
- Verify CSV path: `Data/iot_health_snapshots.csv`
- Check Kafka is running: `docker ps | grep kafka`

### **Spark not writing to MongoDB:**
- Verify MongoDB is accessible: `docker exec mongo mongo --eval "db.version()"`
- Check Spark logs: `docker logs spark-submit --tail 100`
- Ensure checkpoints exist: `docker exec spark-submit ls /tmp/spark_checkpoint_*`

### **Dashboard shows no data:**
- Confirm MongoDB has data: `docker exec mongo mongo health_db --eval "db.metric_windows_all.countDocuments({})"`
- Check dashboard terminal for PyMongo connection errors
- Restart dashboard after Spark has written data

### **Clear checkpoint state (if write issues persist):**
```powershell
docker exec spark-submit rm -rf /tmp/spark_checkpoint_*
docker exec mongo mongo health_db --eval "db.dropDatabase()"
```

---

## MongoDB Security (Optional)

### **Apply Access Control Policies**
The project includes MongoDB user roles for secure access:

```powershell
docker cp Data/auth_users.js mongo:/tmp/
docker exec mongo mongo /tmp/auth_users.js
```

**What it creates:**
- **Users:**
  - `health_analyst` (read-only): View all health data
  - `spark_writer`: Write metrics and snapshots to MongoDB
  - `alert_system`: Manage alerts and read emergency data
  - `dashboard`: Read-only access for visualization
  
- **Roles:**
  - `healthDataWriter`: Write access to metric_windows, normal_snapshots, merged_snapshots, metric_windows_all
  - `emergencyMonitor`: Manage alerts collection, read merged snapshots
  - `dashboardViewer`: Read-only across all collections

**Connect with specific user:**
```powershell
docker exec -it mongo mongo -u dashboard -p dashboard123 --authenticationDatabase health_db
```

---

## Requirements
- Docker & Docker Compose
- Python 3.8+
- Python packages: See `requirements.txt`

**Install Python dependencies:**
```powershell
pip install -r requirements.txt
```
