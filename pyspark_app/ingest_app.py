import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# --- Read credentials securely from environment variables ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = os.getenv("POSTGRES_PORT")
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# Construct the JDBC URL from the environment variables
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

SCHEMA = StructType([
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

def create_spark_session():
    """Create and configure the Spark Session."""
    spark = SparkSession.builder \
        .appName("KafkaToPostgresIngestion") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.postgresql:postgresql:42.6.0") \
        .getOrCreate()
    return spark

def process_stream(spark, kafka_topic):
    """Read from Kafka, process, and write to PostgreSQL."""
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", "earliest") \
        .load()

    parsed_df = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), SCHEMA).alias("data")) \
        .select("data.*")

    def write_to_postgres(batch_df, epoch_id):
        batch_df.write \
            .format("jdbc") \
            .option("url", JDBC_URL) \
            .option("dbtable", "raw_transactions") \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        print(f"Batch {epoch_id} written to PostgreSQL.")

    query = parsed_df.writeStream \
        .foreachBatch(write_to_postgres) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    spark_session = create_spark_session()
    process_stream(spark_session, "transactions")