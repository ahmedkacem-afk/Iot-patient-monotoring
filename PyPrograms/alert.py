"""
Alert System: Monitors emergency health data from Kafka
Triggers alerts when critical thresholds are exceeded.
"""
from kafka import KafkaConsumer
import json
from datetime import datetime


def check_critical_thresholds(snapshot):
    """
    Check if snapshot metrics exceed critical thresholds.
    Returns tuple: (is_critical, alert_reason)
    """
    critical_alerts = []
    
    metrics = snapshot.get('metrics', {})
    
    # Define critical thresholds
    thresholds = {
        'Heart_Rate': {'max': 100, 'message': 'Heart rate critically high'},
        'SpO2': {'min': 95, 'message': 'Oxygen saturation critically low'},
        'Systolic_BP': {'max': 140, 'message': 'Systolic BP critically high'},
        'Diastolic_BP': {'max': 90, 'message': 'Diastolic BP critically high'},
        'Temperature': {'max': 38.5, 'message': 'Temperature critically high'}
    }
    
    for metric_name, threshold in thresholds.items():
        if metric_name in metrics:
            value = metrics[metric_name].get('value')
            
            if value is None:
                continue
            
            # Check max thresholds
            if 'max' in threshold and value > threshold['max']:
                critical_alerts.append(
                    f"{threshold['message']}: {value} {metrics[metric_name].get('unit', '')}"
                )
            
            # Check min thresholds
            if 'min' in threshold and value < threshold['min']:
                critical_alerts.append(
                    f"{threshold['message']}: {value} {metrics[metric_name].get('unit', '')}"
                )
    
    return len(critical_alerts) > 0, critical_alerts


def monitor_alerts():
    """
    Monitor 'patient-health-emergency' topic and trigger alerts.
    """
    consumer = KafkaConsumer(
        'patient-health-emergency',
        group_id='alert-system-group',
        auto_offset_reset='earliest',
        bootstrap_servers='localhost:9092',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    try:
        for msg in consumer:
            snapshot = msg.value
            
            # Extract key info
            patient_id = snapshot.get('patient_id', 'UNKNOWN')
            snapshot_id = snapshot.get('snapshot_id', 'UNKNOWN')
            health_status = snapshot.get('health_status', 'unknown')
            
            # Check for critical conditions
            is_critical, alerts = check_critical_thresholds(snapshot)
            
            # Display alert
            print("=" * 70)
            print(f"🚨 ALERT TRIGGERED - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("=" * 70)
            print(f"Patient ID:      {patient_id}")
            print(f"Snapshot ID:     {snapshot_id}")
            print(f"Health Status:   {health_status.upper()}")
            print(f"Timestamp:       {snapshot.get('timestamp', 'N/A')}")
            print(f"Device ID:       {snapshot.get('device_id', 'N/A')}")
            print("\nCritical Conditions Detected:")
            for i, alert in enumerate(alerts, 1):
                print(f"  {i}. {alert}")
            print("\nMetrics Summary:")
            for metric, data in snapshot.get('metrics', {}).items():
                print(f"  {metric}: {data.get('value')} {data.get('unit', '')}")
            print("=" * 70 + "\n")
            
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    monitor_alerts()

