
from kafka import KafkaProducer
import json
import datetime
import pandas as pd
from time import sleep
import uuid
import os


# State file to track progress
STATE_FILE = "gateway_state.txt"


def load_last_row():
    """Load the last processed row index from state file."""
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                return int(f.read().strip())
        except:
            return 0
    return 0


def save_last_row(row_index):
    """Save the last processed row index to state file."""
    with open(STATE_FILE, "w") as f:
        f.write(str(row_index))


def build_snapshot(row, snapshot_id, health_status):
    """
    Build a snapshot JSON from the iot_health_snapshots.csv format.
    The CSV already contains Snapshot_ID, Timestamp, Device_ID, and Metrics as a string.
    """
    import ast
    
    # Parse the metrics string (it's a Python dict literal)
    try:
        metrics = ast.literal_eval(row['Metrics']) if isinstance(row['Metrics'], str) else row['Metrics']
    except:
        metrics = {}
    
    snapshot = {
        "snapshot_id": str(row.get('Snapshot_ID', snapshot_id)),
        # Normalize timestamp to ISO8601 with 'T' so Spark parsing is consistent
        "timestamp": str(pd.to_datetime(row.get('Timestamp', datetime.datetime.now())).isoformat()),
        "patient_id": str(row.get('Patient_ID', 'P_UNKNOWN')),
        "device_id": str(row.get('Device_ID', 'DEV_UNKNOWN')),
        "health_status": health_status,
        "metrics": metrics
    }
    
    return snapshot


def determine_health_status(row):
    """
    Determine if patient is healthy or emergency based on thresholds.
    Reads from the Metrics column (pre-parsed dict).
    Critical thresholds:
    - Heart Rate: > 100 bpm (emergency)
    - Systolic BP: > 140 mmHg (emergency)
    - Diastolic BP: > 90 mmHg (emergency)
    - Temperature: > 38.5°C (emergency)
    """
    import ast
    
    try:
        metrics = ast.literal_eval(row['Metrics']) if isinstance(row['Metrics'], str) else row['Metrics']
    except:
        return 'normal'
    
    thresholds = {
        'Heart_Rate (bpm)': 100,
        'Systolic_BP (mmHg)': 140,
        'Diastolic_BP (mmHg)': 90,
        'Temperature (°C)': 38.5
    }
    
    # Check for emergency conditions
    for metric, threshold in thresholds.items():
        if metric in metrics:
            try:
                value = float(metrics[metric]['value'])
                if value > threshold:
                    return 'emergency'
            except (ValueError, TypeError, KeyError):
                pass
    
    return 'normal'


def data_to_kafka(nb=10, n=2, loop_forever=True):
    """
    Read patient health data and stream to Kafka topics.
    Routes to 'patient-health-normal' or 'patient-health-emergency' based on health status.
    
    Args:
        nb: number of rows to process per iteration
        n: sleep interval between records (seconds)
        loop_forever: if True, loop infinitely after reaching end; if False, stop after one pass
    """
    # Create Kafka producer
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    # Read the full dataset
    full_data = pd.read_csv('../Data/iot_health_snapshots.csv')
    total_rows = len(full_data)
    
    iteration = 0
    print(f"[Gateway] running • total rows={total_rows} • batch size={nb}")
    while True:
        iteration += 1
        print(f"[Gateway] batch {iteration} starting")
        
        # Load last processed row
        last_row = load_last_row()
        
        # Calculate next batch
        start_idx = last_row
        end_idx = min(last_row + nb, total_rows)
        
        if start_idx >= total_rows:
            if loop_forever:
                start_idx = 0
                end_idx = min(nb, total_rows)
                save_last_row(0)
            else:
                break
        
        # Process batch
        data = full_data.iloc[start_idx:end_idx, :]
        
        sent_normal = 0
        sent_emergency = 0
        for i, (idx, row) in enumerate(data.iterrows()):
            global_row_index = start_idx + i
            
            # Determine health status
            health_status = determine_health_status(row)
            
            # Build snapshot
            snapshot_id = f"SN_{str(global_row_index).zfill(6)}"
            snapshot = build_snapshot(row, snapshot_id, health_status)
            
            # Route to appropriate topic
            if health_status == 'emergency':
                topic_name = 'patient-health-emergency'
                sent_emergency += 1
            else:
                topic_name = 'patient-health-normal'
                sent_normal += 1
            
            # Send to Kafka
            producer.send(topic_name, snapshot)
            
            # Save progress after each record
            save_last_row(global_row_index + 1)
            
            sleep(n)
            producer.flush()
        
        print(f"[Gateway] batch {iteration} sent normal={sent_normal} emergency={sent_emergency} rows {start_idx}->{end_idx}")

        if not loop_forever:
            break
        
        sleep(5)
    
    producer.close()


if __name__ == "__main__":
    data_to_kafka(nb=10, n=2, loop_forever=True)




