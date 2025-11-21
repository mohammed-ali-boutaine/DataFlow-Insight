from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml import PipelineModel
import logging
import time

# Configuration
TCP_HOST = "websocket-bridge"  # Bridge service name in Docker
TCP_PORT = 9999
WINDOW_DURATION = "30 seconds"
SLIDE_DURATION = "10 seconds"
MODEL_PATH = "/home/jovyan/work/models/pipeline_random_forest"

# PostgreSQL configuration
POSTGRES_HOST = "postgres"
POSTGRES_PORT = "5432"
POSTGRES_DB = "dataflow_insight"
POSTGRES_USER = "dataflow_user"
POSTGRES_PASSWORD = "dataflow_pass"
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

# MongoDB configuration
MONGO_HOST = "mongodb"
MONGO_PORT = "27017"
MONGO_DB = "dataflow_insight"
MONGO_URI = f"mongodb://{MONGO_HOST}:{MONGO_PORT}"

# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_spark_session():
    """Create Spark session with necessary configurations"""
    
    return SparkSession.builder \
        .appName("DataFlowInsight-Streaming") \
        .master("local[*]") \
        .config("spark.sql.streaming.checkpointLocation", "/home/jovyan/work/checkpoints") \
        .config("spark.jars.packages", 
                "org.postgresql:postgresql:42.6.0,"
                "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0") \
        .config("spark.mongodb.read.connection.uri", MONGO_URI) \
        .config("spark.mongodb.write.connection.uri", MONGO_URI) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()


def define_schema():
    """Define schema for incoming JSON data from TCP stream"""
    
    return StructType([
        StructField("type", StringType(), True),
        StructField("bridge_timestamp", StringType(), True),
        StructField("message_id", IntegerType(), True),
        StructField("data", StructType([
            StructField("timestamp", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("Market", StringType(), True),
            StructField("Order Region", StringType(), True),
            StructField("Order Country", StringType(), True),
            StructField("Shipping Mode", StringType(), True),
            StructField("Days for shipment (scheduled)", DoubleType(), True),
            StructField("Latitude", DoubleType(), True),
            StructField("Longitude", DoubleType(), True)
        ]), True)
    ])


def read_stream_from_tcp(spark, schema):
    """Read streaming data from TCP socket"""
    
    logger.info(f"Reading stream from TCP socket: {TCP_HOST}:{TCP_PORT}")
    
    # Read raw stream
    lines = spark \
        .readStream \
        .format("socket") \
        .option("host", TCP_HOST) \
        .option("port", TCP_PORT) \
        .load()
    
    # Parse JSON
    parsed = lines.select(
        from_json(col("value"), schema).alias("json")
    ).select("json.*")
    
    return parsed


def transform_data(df):
    """Apply transformations to extract and prepare data"""
    
    logger.info("Applying data transformations...")
    
    # Extract nested fields from data column
    transformed = df.select(
        col("message_id"),
        col("bridge_timestamp"),
        col("data.timestamp").alias("order_timestamp"),
        col("data.order_id"),
        col("data.Market"),
        col("data.Order Region").alias("Order_Region"),
        col("data.Order Country").alias("Order_Country"),
        col("data.Shipping Mode").alias("Shipping_Mode"),
        col("data.Days for shipment (scheduled)").alias("Days_scheduled"),
        col("data.Latitude"),
        col("data.Longitude")
    )
    
    # Add processing timestamp
    transformed = transformed.withColumn(
        "processing_timestamp",
        current_timestamp()
    )
    
    return transformed


def apply_model_predictions(batch_df, batch_id, model):
    """Apply trained model to batch for predictions"""
    
    try:
        if batch_df.isEmpty():
            logger.warning(f"Batch {batch_id} is empty, skipping...")
            return
        
        logger.info(f"Processing batch {batch_id} with {batch_df.count()} records")
        
        # Prepare data for model (rename columns back to match training)
        model_input = batch_df.select(
            col("order_id"),
            col("order_timestamp"),
            col("Market"),
            col("Order_Region").alias("Order Region"),
            col("Order_Country").alias("Order Country"),
            col("Shipping_Mode").alias("Shipping Mode"),
            col("Days_scheduled").alias("Days for shipment (scheduled)"),
            col("Latitude"),
            col("Longitude")
        )
        
        # Make predictions
        predictions = model.transform(model_input)
        
        # Prepare final output with predictions
        output = batch_df.join(
            predictions.select("order_id", "prediction", "probability"),
            on="order_id",
            how="left"
        )
        
        # Add prediction labels
        output = output.withColumn(
            "prediction_label",
            when(col("prediction") == 1.0, "Late Delivery")
            .otherwise("On-Time Delivery")
        )
        
        # Extract probability scores
        output = output.withColumn(
            "probability_on_time",
            expr("probability[0]")
        ).withColumn(
            "probability_late",
            expr("probability[1]")
        )
        
        # Save to PostgreSQL
        save_to_postgres(output, batch_id)
        
        # Aggregate and save to MongoDB
        aggregate_and_save_to_mongo(output, batch_id)
        
        logger.info(f"✓ Batch {batch_id} processed successfully")
        
    except Exception as e:
        logger.error(f"Error processing batch {batch_id}: {str(e)}")
        import traceback
        traceback.print_exc()


def save_to_postgres(df, batch_id):
    """Save predictions to PostgreSQL"""
    
    try:
        # Prepare data for PostgreSQL (flatten probability column)
        postgres_df = df.select(
            "order_id",
            "order_timestamp",
            "Market",
            "Order_Region",
            "Order_Country",
            "Shipping_Mode",
            "Days_scheduled",
            "Latitude",
            "Longitude",
            "prediction",
            "prediction_label",
            "probability_on_time",
            "probability_late",
            "processing_timestamp"
        )
        
        # Write to PostgreSQL
        postgres_df.write \
            .format("jdbc") \
            .option("url", POSTGRES_URL) \
            .option("dbtable", "predictions") \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        
        logger.info(f"✓ Saved {postgres_df.count()} predictions to PostgreSQL")
        
    except Exception as e:
        logger.error(f"Error saving to PostgreSQL: {str(e)}")


def aggregate_and_save_to_mongo(df, batch_id):
    """Aggregate data and save insights to MongoDB"""
    
    try:
        spark = df.sparkSession
        
        # 1. Aggregations by Market
        market_agg = df.groupBy("Market", "prediction_label").agg(
            count("*").alias("count"),
            avg("probability_late").alias("avg_risk_score"),
            avg("Days_scheduled").alias("avg_days_scheduled")
        ).withColumn("batch_id", lit(batch_id)) \
         .withColumn("aggregation_type", lit("by_market")) \
         .withColumn("timestamp", current_timestamp())
        
        # 2. Aggregations by Shipping Mode
        shipping_agg = df.groupBy("Shipping_Mode", "prediction_label").agg(
            count("*").alias("count"),
            avg("probability_late").alias("avg_risk_score"),
            avg("Days_scheduled").alias("avg_days_scheduled")
        ).withColumn("batch_id", lit(batch_id)) \
         .withColumn("aggregation_type", lit("by_shipping_mode")) \
         .withColumn("timestamp", current_timestamp())
        
        # 3. Overall statistics
        overall_stats = df.agg(
            count("*").alias("total_orders"),
            sum(when(col("prediction") == 1.0, 1).otherwise(0)).alias("late_deliveries"),
            sum(when(col("prediction") == 0.0, 1).otherwise(0)).alias("on_time_deliveries"),
            avg("probability_late").alias("avg_risk_score"),
            max("probability_late").alias("max_risk_score"),
            min("probability_late").alias("min_risk_score")
        ).withColumn("batch_id", lit(batch_id)) \
         .withColumn("aggregation_type", lit("overall")) \
         .withColumn("timestamp", current_timestamp())
        
        # Save to MongoDB
        market_agg.write \
            .format("mongodb") \
            .option("database", MONGO_DB) \
            .option("collection", "market_insights") \
            .mode("append") \
            .save()
        
        shipping_agg.write \
            .format("mongodb") \
            .option("database", MONGO_DB) \
            .option("collection", "shipping_insights") \
            .mode("append") \
            .save()
        
        overall_stats.write \
            .format("mongodb") \
            .option("database", MONGO_DB) \
            .option("collection", "overall_statistics") \
            .mode("append") \
            .save()
        
        logger.info(f"✓ Saved aggregated insights to MongoDB")
        
    except Exception as e:
        logger.error(f"Error saving to MongoDB: {str(e)}")


def main():
    """Main streaming pipeline"""
    
    logger.info("=" * 80)
    logger.info("SPARK STRUCTURED STREAMING PIPELINE STARTING")
    logger.info("=" * 80)
    
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Load trained model
    logger.info(f"Loading model from: {MODEL_PATH}")
    model = PipelineModel.load(MODEL_PATH)
    logger.info("✓ Model loaded successfully")
    
    # Define schema and read stream
    schema = define_schema()
    raw_stream = read_stream_from_tcp(spark, schema)
    
    # Apply transformations
    transformed_stream = transform_data(raw_stream)
    
    # Process stream with windowing
    logger.info(f"Setting up windowed streaming (window={WINDOW_DURATION}, slide={SLIDE_DURATION})")
    
    # Write stream with foreachBatch to apply model and save
    query = transformed_stream.writeStream \
        .foreachBatch(lambda batch_df, batch_id: apply_model_predictions(batch_df, batch_id, model)) \
        .outputMode("append") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    logger.info("✓ Streaming query started successfully")
    logger.info("Waiting for data... (Press Ctrl+C to stop)")
    
    # Wait for termination
    query.awaitTermination()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("\nStreaming stopped by user")
    except Exception as e:
        logger.error(f"Fatal error: {str(e)}")
        import traceback
        traceback.print_exc()
