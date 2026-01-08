from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import os

# Configuración del DAG
default_args = {
    'owner': 'casino-fraud-detection',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

dag = DAG(
    'fraud_analysis_dag',
    default_args=default_args,
    description='Análisis de fraude en casino cada 5 minutos',
    schedule_interval='*/1 * * * *',  # Cada 1 minuto (testing)
    max_active_runs=1,
    catchup=False,
)


def log_start():
    """Log de inicio del DAG"""
    print(f"Iniciando análisis de fraude: {datetime.now()}")
    return True


def log_end():
    """Log de finalización del DAG"""
    print(f"Análisis de fraude completado: {datetime.now()}")
    return True


# Tarea 1: Log de inicio
start_task = PythonOperator(
    task_id='start_analysis',
    python_callable=log_start,
    dag=dag,
)

spark_job = SparkSubmitOperator(
    task_id='analyze_fraud_events',
    conn_id='spark_default',
    application='/opt/airflow/dags/fraud_analysis.py',
    packages='org.apache.hadoop:hadoop-aws:3.4.0,org.apache.hadoop:hadoop-common:3.4.0,software.amazon.awssdk:bundle:2.25.11',
    name='fraud_analysis',
    conf={
        'spark.master': 'local[*]',
        'spark.hadoop.fs.s3a.endpoint': 'http://minio:9000',
        'spark.hadoop.fs.s3a.access.key': 'minioadmin',
        'spark.hadoop.fs.s3a.secret.key': 'minioadmin',
        'spark.hadoop.fs.s3a.path.style.access': 'true',
        'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
        'spark.hadoop.fs.s3a.connection.ssl.enabled': 'false',
    },
    driver_memory="2g",
    dag=dag,
)

# Tarea 3: Log de finalización
end_task = PythonOperator(
    task_id='end_analysis',
    python_callable=log_end,
    dag=dag,
)

# Dependencias
start_task >> spark_job >> end_task
