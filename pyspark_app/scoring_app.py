import os
import requests
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, struct, udf
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, IntegerType, FloatType

# --- Read credentials securely from environment variables ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = os.getenv("POSTGRES_PORT")
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
MINIO_ENDPOINT = "http://minio:9000"

# --- Define Kafka Input Schema ---
KAFKA_SCHEMA = StructType([
    StructField("Time", DoubleType(), True),
    StructField("V1", DoubleType(), True), StructField("V2", DoubleType(), True),
    StructField("V3", DoubleType(), True), StructField("V4", DoubleType(), True),
    StructField("V5", DoubleType(), True), StructField("V6", DoubleType(), True),
    StructField("V7", DoubleType(), True), StructField("V8", DoubleType(), True),
    StructField("V9", DoubleType(), True), StructField("V10", DoubleType(), True),
    StructField("V11", DoubleType(), True), StructField("V12", DoubleType(), True),
    StructField("V13", DoubleType(), True), StructField("V14", DoubleType(), True),
    StructField("V15", DoubleType(), True), StructField("V16", DoubleType(), True),
    StructField("V17", DoubleType(), True), StructField("V18", DoubleType(), True),
    StructField("V19", DoubleType(), True), StructField("V20", DoubleType(), True),
    StructField("V21", DoubleType(), True), StructField("V22", DoubleType(), True),
    StructField("V23", DoubleType(), True), StructField("V24", DoubleType(), True),
    StructField("V25", DoubleType(), True), StructField("V26", DoubleType(), True),
    StructField("V27", DoubleType(), True), StructField("V28", DoubleType(), True),
    StructField("Amount", DoubleType(), True),
    StructField("Class", LongType(), True)
])

# --- Define UDF for calling the FastAPI ---
API_URL = "http://inference_api:8000/predict"
# Define the return type of the UDF
prediction_schema = StructType([
    StructField("is_fraud", IntegerType(), True),
    StructField("fraud_probability", FloatType(), True)
])

@udf(prediction_schema)
def get_prediction(features):
    # This UDF takes a struct of features, calls the API, and returns the prediction
    try:
        # Convert the feature struct to a dictionary
        payload = features.asDict()
        response = requests.post(API_URL, json=payload, timeout=0.5)
        if response.status_code == 200:
            return response.json()
    except requests.exceptions.RequestException as e:
        # Handle connection errors, timeouts, etc.
        print(f"API request failed: {e}")
    return (None, None) # Return nulls on failure

def create_spark_session():
    """Create and configure the Spark Session for S3 (MinIO) access."""
    spark = SparkSession.builder \
        .appName("RealTimeScoring") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.postgresql:postgresql:42.6.0,io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
    return spark

def process_scoring_stream(spark, kafka_topic):
    """The main processing logic."""
    # Read raw transactions from Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", kafka_topic) \
        .load()

    parsed_df = kafka_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), KAFKA_SCHEMA).alias("data")) \
        .select("data.*")

    # Define a function to process each micro-batch
    def process_batch(batch_df, epoch_id):
        # 1. Read the feature table from PostgreSQL
        features_df = spark.read \
            .format("jdbc") \
            .option("url", JDBC_URL) \
            .option("dbtable", "user_features_realtime") \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .load()

        # 2. Join the live data with the dbt features (Stream-Table Join)
        enriched_df = batch_df.join(features_df, batch_df.Class == features_df.user_id, "left_outer")
        
        # 3. Call the FastAPI using the UDF to get predictions
        # We need to create a struct of the features the API expects
        api_features = struct(
            [col(c).alias(c.lower()) for c in ['V1', 'V2', 'V3', 'V4', 'V5', 'V6', 'V7', 'V8', 'V9', 'V10', 'V11', 'V12', 'V13', 'V14', 'V15', 'V16', 'V17', 'V18', 'V19', 'V20', 'V21', 'V22', 'V23', 'V24', 'V25', 'V26', 'V27', 'V28']]
            # We don't have scaled_amount/time yet, so we'll pass dummy values for now.
            # In a full project, you'd apply the scaler here.
            # This part needs to match the Pydantic model in the API.
        )
        # This part is simplified. A real project would apply the scaler here.
        # For simplicity, we'll pass some dummy columns for the API to work.
        # This is a placeholder for the actual scaling logic.
        temp_df = enriched_df.withColumn("scaled_amount", col("Amount")).withColumn("scaled_time", col("Time"))
        
        # Create a struct from all necessary columns for the API
        api_payload = struct([col(c) for c in ['V1', 'V2', 'V3', 'V4', 'V5', 'V6', 'V7', 'V8', 'V9', 'V10',
                                              'V11', 'V12', 'V13', 'V14', 'V15', 'V16', 'V17', 'V18', 'V19', 'V20',
                                              'V21', 'V22', 'V23', 'V24', 'V25', 'V26', 'V27', 'V28',
                                              'scaled_amount', 'scaled_time']])

        final_df = temp_df.withColumn("prediction", get_prediction(api_payload)) \
                          .select("*", "prediction.*") \
                          .drop("prediction")

        # 4. Write the final, enriched DataFrame to Delta Lake on MinIO
        final_df.write \
            .format("delta") \
            .mode("append") \
            .save("s3a://fraud-detection/scored-transactions")
            
        print(f"Batch {epoch_id} scored and written to Delta Lake.")

    # Apply the processing function to each batch of the stream
    query = parsed_df.writeStream \
        .foreachBatch(process_batch) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    spark_session = create_spark_session()
    process_scoring_stream(spark_session, "transactions")