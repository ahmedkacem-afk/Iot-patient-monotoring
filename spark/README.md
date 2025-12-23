# Patient Health Monitoring - Spark Streaming Setup

## Overview
This directory contains the Spark Streaming application for real-time patient health data processing.

## Files
- `streaming_health_monitor.py` - Main Spark streaming application

## Architecture

### Data Flow
```
Gateway (Python)
  ↓ (sends snapshots)
Kafka Topics
  ├─ patient-health-normal
  └─ patient-health-emergency
  ↓
Spark Streaming
  ├─ Process normal data (5-sec windows, averages)
  ├─ Flag emergency events
  ↓
MongoDB (storage)
  ├─ metric_windows (aggregated normal data)
  └─ alerts (emergency events)
  ↓
Dashboard/Visualization (optional)
```

## Running the Spark Application

### Prerequisites
- Docker Compose running (Kafka, Zookeeper, Mongo, Spark services)
- Python dependencies installed in Spark container

### Start the Application

From the Spark container:
```bash
spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.mongodb.spark:mongo-spark-connector:10.0.0 \
  /app/streaming_health_monitor.py
```

Or with local mode (for testing):
```bash
spark-submit \
  --master local[*] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  /app/streaming_health_monitor.py
```

## Output

### Console Output
- Real-time metric aggregations from patient-health-normal topic
- Emergency alerts from patient-health-emergency topic
- 5-second windows with AVG, MIN, MAX calculations

### MongoDB Collections
- `health_db.metric_windows` - Aggregated metrics (normal patients)
- `health_db.alerts` - Emergency events with full snapshot data

## Kafka Topics

### patient-health-normal
- Contains snapshots from healthy patients
- Processed with 5-second windowing
- Metrics aggregated: avg, min, max

### patient-health-emergency
- Contains snapshots with critical conditions
- Stored immediately without windowing
- Includes all vital signs at time of alert

## Critical Thresholds (defined in gateway.py)
- Heart Rate > 100 bpm
- SpO2 < 95%
- Systolic BP > 140 mmHg
- Diastolic BP > 90 mmHg
- Temperature > 38.5°C

## Troubleshooting

### Kafka Connection Issues
```
Ensure Kafka is running and accessible at localhost:9092
```

### MongoDB Connection Issues
```
Ensure MongoDB is running: docker-compose ps | grep mongo
Default credentials: root:root on port 27017
```

### Spark Driver Issues
```
Check Spark Master UI at http://localhost:8080
Verify executors are connected and ready
```

## Next Steps
1. Start Kafka cluster: `docker-compose up -d`
2. Run gateway: `python gateway.py`
3. Run alert system (optional): `python alert.py` (in separate terminal)
4. Run Spark application: `spark-submit ...` (in Docker Spark container)
5. Monitor output on console and Kafka topics
