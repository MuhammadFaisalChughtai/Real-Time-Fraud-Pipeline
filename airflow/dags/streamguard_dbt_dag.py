from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
import pendulum

with DAG(
    dag_id='streamguard_dbt_dag',
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule_interval='@hourly',
    catchup=False,
    tags=['streamguard', 'dbt', 'spark'],
) as dag:
    
    dbt_run_task = BashOperator(
        task_id='run_dbt_feature_model',
        bash_command='dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt_profiles --target prod'
    )

    # Use a BashOperator to run spark-submit with all required packages
    spark_submit_task = BashOperator(
        task_id='submit_spark_scoring_job',
        bash_command=(
            'spark-submit --master spark://spark-master:7077 '
            '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,'
            'org.postgresql:postgresql:42.6.0,'
            'io.delta:delta-core_2.12:2.4.0,'
            'org.apache.hadoop:hadoop-aws:3.3.4,'
            'org.lz4:lz4-java:1.8.0 '
            '/app/scoring_app.py'
        )
    )

    # Define the dependency
    dbt_run_task >> spark_submit_task

