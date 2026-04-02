# --- STAGE 1: The Builder ---
FROM bitnami/spark:3.4.1 as builder

# --- CHANGE 1: Switch to the root user ---
# We will run the download as root to guarantee a valid home directory.
USER root

# Run the command to download all dependencies. Ivy will now use /root/.ivy2/ as its cache.
RUN /opt/bitnami/spark/bin/spark-shell --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.postgresql:postgresql:42.6.0,io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4,org.lz4:lz4-java:1.8.0


# --- STAGE 2: The Final Image ---
FROM bitnami/spark:3.4.1

WORKDIR /app
USER root

# Your fix: Idempotently create the 'spark' user if it doesn't exist.
RUN id -u spark &>/dev/null || useradd -m -u 1001 -s /bin/bash spark

# --- CHANGE 2: Update the COPY path ---
# Copy the JARs from the builder stage's root user cache.
COPY --from=builder /root/.ivy2/jars/ /opt/bitnami/spark/jars/

# Copy your application files
COPY pyspark_app/. .

# Install Python dependencies from the copied requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Switch back to the non-root 'spark' user for the final image
USER spark