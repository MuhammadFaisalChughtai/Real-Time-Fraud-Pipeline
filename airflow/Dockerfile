# Use the Python 3.11 version of the Airflow image to match Spark
FROM apache/airflow:2.8.0-python3.11

# The rest of the file is the same
USER root
RUN apt-get update && \
    apt-get install -y default-jre && \
    apt-get clean
ENV SPARK_VERSION=3.4.1
ENV HADOOP_VERSION=3
RUN apt-get install -y wget && \
    wget -q "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" && \
    tar -xzf "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" -C /opt && \
    rm "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz"
ENV SPARK_HOME=/opt/spark-3.4.1-bin-hadoop3
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/default-java
WORKDIR /app
COPY pyspark_app/. .
USER airflow
COPY airflow/requirements.txt .
RUN pip install --no-cache-dir --user -r requirements.txt