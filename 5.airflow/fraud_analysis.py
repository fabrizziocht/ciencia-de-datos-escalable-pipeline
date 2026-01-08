from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, desc, from_json, schema_of_json
from datetime import datetime
import json
import os

# Configuración
MINIO_ENDPOINT = 'http://minio:9000'
MINIO_ACCESS = 'minioadmin'
MINIO_SECRET = 'minioadmin'
BUCKET = 's3a://fraud-events'
OUTPUT_DIR = '/tmp/fraud_reports'
OUTPUT_S3 = 's3a://fraud-events/reports'
TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S")


def read_all_fraud_events_from_s3(spark):
    print(f"\n{'='*60}\nLEYENDO EVENTOS DE FRAUDE DESDE S3\n{'='*60}")

    try:
        # Configurar S3 credentials en Spark
        spark.sparkContext._jsc.hadoopConfiguration().set(
            'fs.s3a.endpoint', MINIO_ENDPOINT)
        spark.sparkContext._jsc.hadoopConfiguration().set(
            'fs.s3a.access.key', MINIO_ACCESS)
        spark.sparkContext._jsc.hadoopConfiguration().set(
            'fs.s3a.secret.key', MINIO_SECRET)
        spark.sparkContext._jsc.hadoopConfiguration().set(
            'fs.s3a.path.style.access', 'true')
        spark.sparkContext._jsc.hadoopConfiguration().set(
            'fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')

        # Leer archivos JSON del bucket
        # Spark lee automáticamente todos los archivos *.json recursivamente
        df = spark.read.json(f"{BUCKET}/*")

        print(f"✓ Eventos leídos desde S3: {df.count()}")
        return df

    except Exception as e:
        print(f"✗ Error leyendo S3: {e}")
        return None


def generate_tableau_reports(df):
    """Genera reportes optimizados para Tableau"""

    print(f"\n{'='*60}\nGENERANDO REPORTES\n{'='*60}")

    # Crear output dir
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # Agregaciones principales
    total_events = df.count()
    print(f"Total de eventos: {total_events}")

    # Top 10 jugadores con fraude
    top_players = df.groupBy('player_id') \
        .agg(count('*').alias('fraud_count')) \
        .orderBy(desc('fraud_count')) \
        .limit(10)

    # Fraude por juego (si existe original_event)
    try:
        fraud_by_game = df.groupBy('original_event.game_name') \
            .agg(count('*').alias('fraud_count')) \
            .orderBy(desc('fraud_count'))
    except:
        fraud_by_game = None

    # Preparar datos para Tableau (Parquet es más eficiente)
    report_df = df.select(
        col('player_id'),
        col('timestamp'),
        col('fraud_score'),
        col('original_event.game_name').alias('game'),
        col('original_event.bet_amount').alias('amount'),
        col('original_event.session_id').alias('session_id')
    ).fillna('')  # Llenar valores nulos

    # Exportar JSON a S3
    json_file = f'{OUTPUT_S3}/fraud_report_{TIMESTAMP}.json'
    report_df.coalesce(1).write.mode('overwrite').json(json_file)
    print(f"✓ JSON: {json_file}")

    # Guardar como latest en S3
    report_df.coalesce(1).write.mode('overwrite').json(
        f'{OUTPUT_S3}/fraud_report_latest.json')
    print(f"✓ Latest JSON guardado en S3")

    # Resumen JSON
    avg_fraud_score = float(df.agg(avg('fraud_score')).collect()[0][0] or 0)

    summary = {
        'timestamp': datetime.now().isoformat(),
        'total_fraud_events': int(total_events),
        'avg_fraud_score': avg_fraud_score,
        'top_10_players': [
            {'player_id': row.player_id, 'fraud_count': int(row.fraud_count)}
            for row in top_players.collect()
        ],
        'fraud_by_game': [
            {'game': row[0], 'fraud_count': int(row[1])}
            for row in fraud_by_game.collect()
        ] if fraud_by_game else []
    }

    json_file = f'{OUTPUT_DIR}/fraud_report_{TIMESTAMP}.json'
    with open(json_file, 'w') as f:
        json.dump(summary, f, indent=2)
    print(f"✓ JSON: {json_file}")

    with open(f'{OUTPUT_DIR}/fraud_report_latest.json', 'w') as f:
        json.dump(summary, f, indent=2)
    print(f"✓ Latest JSON guardado")

    return summary


def main():
    print("\n" + "="*60)
    print("SPARK JOB: ANÁLISIS DE FRAUDE")
    print("="*60)

    # Spark Session con S3 support
    spark = SparkSession.builder \
        .appName("FraudAnalysis") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .getOrCreate()

    print("✓ Spark Session iniciada")

    # Leer eventos desde S3
    df = read_all_fraud_events_from_s3(spark)

    if df is None or df.count() == 0:
        print("\nNo hay eventos de fraude en MinIO")
        spark.stop()
        return

    # Generar reportes
    summary = generate_tableau_reports(df)

    print(f"\n{'='*60}\n✓ COMPLETADO\n{'='*60}")
    print(f"\nReportes en: {OUTPUT_S3}")
    print(f"  - fraud_report_{TIMESTAMP}.json")
    print(f"  - fraud_report_latest.json")
    print()

    spark.stop()


if __name__ == '__main__':
    main()
