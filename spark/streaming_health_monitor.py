"""
Spark Streaming Application: Real-time Patient Health Monitoring
Processes health data snapshots from Kafka topics and calculates metrics:
- Average values over 5-second windows
- Patient counts in emergency state
- Metric anomalies
Stores results in MongoDB for visualization and monitoring.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, avg, min, max, count, window, 
    to_timestamp, try_to_timestamp, explode, get_json_object, lit, current_timestamp,
    when, concat, expr, first, coalesce, regexp_replace
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    MapType, IntegerType, BooleanType
)
import json
from datetime import datetime


def create_spark_session():
    """Create and configure Spark session with Kafka support."""
    spark = SparkSession.builder \
        .appName("PatientHealthMonitoring") \
        .config("spark.mongodb.connection.uri", "mongodb://root:root@mongo:27017") \
        .config("spark.sql.ansi.enabled", "false") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def define_snapshot_schema():
    """Define schema for incoming snapshot JSON from Kafka."""
    metrics_schema = MapType(
        StringType(),
        StructType([
            StructField("value", DoubleType(), True),
            StructField("unit", StringType(), True)
        ])
    )
    
    schema = StructType([
        StructField("snapshot_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("health_status", StringType(), True),
        StructField("metrics", metrics_schema, True)
    ])
    
    return schema


def process_normal_stream(spark):
    """
    Process 'patient-health-normal' topic.
    Calculate averages and aggregations over 5-second windows.
    """
    schema = define_snapshot_schema()
    
    # Read from Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "patient-health-normal") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Decode JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("snapshot")
    ).select(
        col("snapshot.snapshot_id"),
        col("snapshot.patient_id"),
        col("snapshot.device_id"),
        # Normalize T to space, then parse with a single format and fallback
        expr(
            "coalesce(" 
            "to_timestamp(regexp_replace(snapshot.timestamp, 'T', ' '), 'yyyy-MM-dd HH:mm:ss')," 
            "to_timestamp(snapshot.timestamp)" 
            ")"
        ).alias("timestamp"),
        col("snapshot.health_status"),
        col("snapshot.metrics")
    )
    
    # Flatten metrics for aggregation (explode map into metric_name, metric_data)
    flattened_df = parsed_df.selectExpr(
        "snapshot_id",
        "patient_id",
        "device_id",
        "timestamp",
        "health_status",
        "explode(metrics) as (metric_name, metric_data)"
    ).select(
        col("snapshot_id"),
        col("patient_id"),
        col("device_id"),
        col("timestamp"),
        col("health_status"),
        col("metric_name"),
        col("metric_data.value").alias("value"),
        col("metric_data.unit").alias("unit")
    )
    
    # Window aggregations: 5-second windows with 2-second slide
    windowed_avg = flattened_df \
        .withWatermark("timestamp", "10 seconds") \
        .groupBy(
            window(col("timestamp"), "5 seconds", "2 seconds"),
            col("metric_name"),
            col("patient_id")
        ) \
        .agg(
            avg("value").alias("avg_value"),
            min("value").alias("min_value"),
            max("value").alias("max_value"),
            count("*").alias("sample_count"),
            first("unit", ignorenulls=True).alias("unit")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("patient_id"),
            col("metric_name"),
            col("avg_value"),
            col("min_value"),
            col("max_value"),
            col("sample_count"),
            col("unit"),
            lit("normal").alias("status"),
            current_timestamp().alias("processed_at")
        )
    
    # Write to console (for development)
    query_console = windowed_avg.writeStream \
        .format("console") \
        .options(truncate=False) \
        .outputMode("update") \
        .start()
    
    # Write aggregates to MongoDB
    try:
        query_mongo = windowed_avg.writeStream \
            .format("mongodb") \
            .option("checkpointLocation", "/tmp/spark_checkpoint_normal") \
            .options(**{
                "spark.mongodb.connection.uri": "mongodb://root:root@mongo:27017",
                "spark.mongodb.database": "health_db",
                "spark.mongodb.collection": "metric_windows",
            }) \
            .outputMode("complete") \
            .trigger(processingTime='5 seconds') \
            .start()
    except Exception as e:
        import traceback
        traceback.print_exc()

    # Write raw normal snapshots to MongoDB
    raw_normal = parsed_df.withColumn("status", lit("normal"))
    try:
        query_normal_raw = raw_normal.writeStream \
            .format("mongodb") \
            .option("checkpointLocation", "/tmp/spark_checkpoint_normal_raw") \
            .options(**{
                "spark.mongodb.connection.uri": "mongodb://root:root@mongo:27017",
                "spark.mongodb.database": "health_db",
                "spark.mongodb.collection": "normal_snapshots",
            }) \
            .outputMode("append") \
            .trigger(processingTime='5 seconds') \
            .start()
    except Exception as e:
        import traceback
        traceback.print_exc()
    
    return query_console, raw_normal


def process_emergency_stream(spark):
    """
    Process 'patient-health-emergency' topic.
    Flag all emergency events and store for alert dashboard.
    """
    schema = define_snapshot_schema()
    
    # Read from Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "patient-health-emergency") \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Decode JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("snapshot")
    ).select(
        col("snapshot.snapshot_id"),
        col("snapshot.patient_id"),
        col("snapshot.device_id"),
        expr(
            "coalesce(" 
            "to_timestamp(regexp_replace(snapshot.timestamp, 'T', ' '), 'yyyy-MM-dd HH:mm:ss')," 
            "to_timestamp(snapshot.timestamp)" 
            ")"
        ).alias("timestamp"),
        col("snapshot.health_status"),
        col("snapshot.metrics")
    )
    
    # Enrich with alert info
    emergency_df = parsed_df.select(
        col("snapshot_id"),
        col("patient_id"),
        col("device_id"),
        col("timestamp"),
        col("health_status"),
        col("metrics"),
        lit(True).alias("alert_triggered"),
        current_timestamp().alias("alert_timestamp")
    )
    
    # Write to console
    query_console = emergency_df.writeStream \
        .format("console") \
        .options(truncate=False) \
        .outputMode("append") \
        .start()
    
    # Write to MongoDB
    try:
        query_mongo = emergency_df.writeStream \
            .format("mongodb") \
            .option("checkpointLocation", "/tmp/spark_checkpoint_alerts") \
            .options(**{
                "spark.mongodb.connection.uri": "mongodb://root:root@mongo:27017",
                "spark.mongodb.database": "health_db",
                "spark.mongodb.collection": "alerts",
            }) \
            .outputMode("append") \
            .trigger(processingTime='5 seconds') \
            .start()
    except Exception as e:
        pass

    # Prepare emergency rows for merged view
    raw_emergency = emergency_df.select(
        col("snapshot_id"),
        col("patient_id"),
        col("device_id"),
        col("timestamp"),
        col("health_status"),
        col("metrics"),
        lit("emergency").alias("status")
    )

    return query_console, raw_emergency


def main():
    """Main Spark Streaming application."""
    spark = create_spark_session()
    
    try:
        # Start both streams and capture raw snapshots
        query_normal, raw_normal = process_normal_stream(spark)
        query_emergency, raw_emergency = process_emergency_stream(spark)

        # Unified merged snapshots (normal + emergency) for dashboards
        merged_snapshots = raw_normal.unionByName(raw_emergency)
        try:
            query_merged = merged_snapshots.writeStream \
                .format("mongodb") \
                .option("checkpointLocation", "/tmp/spark_checkpoint_merged") \
                .options(**{
                    "spark.mongodb.connection.uri": "mongodb://root:root@mongo:27017",
                    "spark.mongodb.database": "health_db",
                    "spark.mongodb.collection": "merged_snapshots",
                }) \
                .outputMode("append") \
                .trigger(processingTime='5 seconds') \
                .start()
        except Exception as e:
            pass

        # Windowed aggregates across both normal + emergency streams
        merged_flat = merged_snapshots.selectExpr(
            "snapshot_id",
            "patient_id",
            "device_id",
            "timestamp",
            "status",
            "explode(metrics) as (metric_name, metric_data)"
        ).select(
            col("snapshot_id"),
            col("patient_id"),
            col("device_id"),
            col("timestamp"),
            col("status"),
            col("metric_name"),
            col("metric_data.value").alias("value"),
            col("metric_data.unit").alias("unit")
        )

        windowed_all = merged_flat \
            .withWatermark("timestamp", "10 seconds") \
            .groupBy(
                window(col("timestamp"), "5 seconds", "2 seconds"),
                col("metric_name"),
                col("patient_id"),
                col("status")
            ) \
            .agg(
                avg("value").alias("avg_value"),
                min("value").alias("min_value"),
                max("value").alias("max_value"),
                count("*").alias("sample_count"),
                first("unit", ignorenulls=True).alias("unit")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("patient_id"),
                col("metric_name"),
                col("avg_value"),
                col("min_value"),
                col("max_value"),
                col("sample_count"),
                col("unit"),
                col("status"),
                current_timestamp().alias("processed_at")
            )

        try:
            query_window_all = windowed_all.writeStream \
                .format("mongodb") \
                .option("checkpointLocation", "/tmp/spark_checkpoint_windows_all") \
                .options(**{
                    "spark.mongodb.connection.uri": "mongodb://root:root@mongo:27017",
                    "spark.mongodb.database": "health_db",
                    "spark.mongodb.collection": "metric_windows_all",
                }) \
                .outputMode("append") \
                .trigger(processingTime='5 seconds') \
                .start()
        except Exception as e:
            pass
        
        # Wait for all streams
        spark.streams.awaitAnyTermination()
        
    except KeyboardInterrupt:
        pass
    except Exception as e:
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
