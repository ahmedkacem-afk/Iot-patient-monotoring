import pandas as pd
import numpy as np
from datetime import datetime

def transform_to_snapshots(input_file):
    """
    Transform IoT health monitoring data to SNAPSHOT format.
    Each row becomes a complete patient observation with all metrics.
    
    Input (WIDE): Patient_ID, Timestamp, Sensor_ID, etc.
    Output: Each snapshot contains all metrics grouped together.
    """
    
    # Read the source data
    df = pd.read_csv(input_file)
    
    print(f"Original dataset shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}\n")
    
    # Remove Sensor_Type column if it exists
    if 'Sensor_Type' in df.columns:
        df = df.drop('Sensor_Type', axis=1)
    
    # Rename Sensor_ID to Device_ID for consistency
    if 'Sensor_ID' in df.columns:
        df = df.rename(columns={'Sensor_ID': 'Device_ID'})
    
    # Generate Snapshot_ID
    df['Snapshot_ID'] = ['SN_' + str(i).zfill(6) for i in range(1, len(df) + 1)]
    
    print(f"Processed dataset shape: {df.shape}")
    print(f"Number of snapshots: {len(df)}\n")
    
    return df


def create_snapshot_summary(df):
    """
    Create snapshot summaries with all metrics grouped together.
    This is the final format for Kafka and MongoDB storage.
    
    Output: List of dictionaries, each containing a complete observation.
    """
    
    summaries = []
    
    for _, row in df.iterrows():
        summary = {
            'Snapshot_ID': row.get('Snapshot_ID', 'UNKNOWN'),
            'Patient_ID': row.get('Patient_ID', 'UNKNOWN'),
            'Timestamp': row.get('Timestamp', ''),
            'Device_ID': row.get('Device_ID', 'UNKNOWN'),
        }
        
        # Add Target_Health_Status if present
        if 'Target_Health_Status' in df.columns:
            summary['Health_Status'] = row['Target_Health_Status']
        
        # Collect all metrics (non-ID columns)
        metrics = {}
        metric_units = {
            'Temperature': '°C',
            'Systolic_BP': 'mmHg',
            'Diastolic_BP': 'mmHg',
            'Heart_Rate': 'bpm',
            'SpO2': '%',
            'Respiratory_Rate': 'breaths/min',
            'Battery_Level': '%'
        }
        
        for col in df.columns:
            if col not in ['Patient_ID', 'Timestamp', 'Device_ID', 'Snapshot_ID', 'Target_Health_Status', 'Sensor_ID']:
                if pd.notna(row[col]):
                    # Extract metric name and unit
                    metric_name = col
                    unit = metric_units.get(metric_name, '')
                    
                    metrics[metric_name] = {
                        'value': float(row[col]) if pd.notna(row[col]) else None,
                        'unit': unit
                    }
        
        summary['Metrics'] = metrics
        summaries.append(summary)
    
    return pd.DataFrame(summaries)


def main():
    """
    Main function to transform healthcare data to snapshot format.
    Only generates snapshot output (no LONG format).
    """
    
    # Input file path
    input_file = '../Data/healthcare_iot_target_dataset.csv'
    
    print("="*70)
    print("IoT Health Data - Snapshot Format Generator")
    print("="*70 + "\n")
    
    try:
        # Transform to snapshot format
        df = transform_to_snapshots(input_file)
        
        # Create and save snapshot summary
        df_summary = create_snapshot_summary(df)
        output_summary = 'iot_health_snapshots.csv'
        df_summary.to_csv(output_summary, index=False)
        print(f"✓ Snapshot summary saved to: {output_summary}")
        
        # Display sample of snapshot summary
        print("\n" + "="*70)
        print("Sample of Snapshot Summary (first 3 rows):")
        print("="*70)
        print(df_summary.head(3).to_string(index=False))
        
        print("\n" + "="*70)
        print("Transformation completed successfully!")
        print(f"Total snapshots generated: {len(df_summary)}")
        print("="*70)
        
    except FileNotFoundError:
        print(f"ERROR: File '{input_file}' not found.")
        print("Please ensure the file exists in the current directory.")
    except Exception as e:
        print(f"ERROR: {str(e)}")


if __name__ == "__main__":
    main()