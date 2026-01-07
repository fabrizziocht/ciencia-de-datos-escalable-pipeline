#!/usr/bin/env python3
"""
Productor de Kafka para cargar datos de casino
Usa confluent-kafka
Detecta automáticamente el archivo CSV
"""

import csv
import json
import time
import os
import sys
from confluent_kafka import Producer
from datetime import datetime


def delivery_report(err, msg):
    """Callback para reportar entrega de mensajes"""
    if err is not None:
        print(f'✗ Mensaje no entregado: {err}')


def find_csv_file():
    """Buscar archivo CSV en el directorio data/"""
    data_dir = os.path.join(os.path.dirname(__file__), '..', 'data')

    if os.path.exists(data_dir):
        for file in os.listdir(data_dir):
            if file.endswith('.csv'):
                return os.path.join(data_dir, file)

    return None


def load_and_produce(bootstrap_servers='localhost:9092', topic='bets_stream', csv_file=None):
    """Cargar CSV y producir eventos en Kafka"""

    # Si no se especifica CSV, buscar automáticamente
    if csv_file is None:
        csv_file = find_csv_file()
        if csv_file is None:
            print(f"✗ Error: No se encontró archivo CSV en data/")
            print(f"  Ejecuta primero: python3 data/generate_casino_data.py")
            return

    # Verificar que el archivo existe
    if not os.path.exists(csv_file):
        print(f"✗ Error: Archivo no encontrado: {csv_file}")
        return

    print(f"\n{'='*70}")
    print(f"KAFKA PRODUCER - CARGAR DATOS DE CASINO")
    print(f"{'='*70}\n")

    print(f"Conectando a Kafka: {bootstrap_servers}")
    print(f"Topic: {topic}")
    print(f"Archivo CSV: {csv_file}")
    print(f"Tamaño: {os.path.getsize(csv_file):,} bytes\n")

    # Configurar productor
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': 'casino-fraud-producer'
    }

    producer = Producer(conf)

    # Cargar datos
    record_count = 0
    error_count = 0
    start_time = time.time()

    try:
        with open(csv_file, 'r') as f:
            reader = csv.DictReader(f)

            for row in reader:
                # Convertir valores numéricos
                try:
                    row['bet_amount'] = float(row['bet_amount'])
                    row['fraud_score'] = float(row['fraud_score'])
                    row['is_fraud'] = int(row['is_fraud'])
                    row['winnings'] = float(row['winnings'])
                except (ValueError, KeyError):
                    error_count += 1
                    continue

                # Enviar a Kafka
                try:
                    producer.produce(
                        topic,
                        key=row.get('player_id', 'unknown').encode('utf-8'),
                        value=json.dumps(row).encode('utf-8'),
                        callback=delivery_report
                    )
                    record_count += 1

                    # Mostrar progreso
                    if record_count % 10000 == 0:
                        elapsed = time.time() - start_time
                        rate = record_count / elapsed
                        print(
                            f"  {record_count:,} registros enviados ({rate:.0f} msg/s)")

                    # Procesar callbacks
                    producer.poll(0)

                except Exception:
                    error_count += 1

        # Esperar a que se envíen todos
        print("\nEsperando confirmación de entrega...")
        producer.flush()

        elapsed = time.time() - start_time
        rate = record_count / elapsed if elapsed > 0 else 0

        print()
        print(f"{'='*70}")
        print(f"✓ DATOS CARGADOS EXITOSAMENTE")
        print(f"{'='*70}")
        print(f"  Total de registros: {record_count:,}")
        print(f"  Errores: {error_count:,}")
        print(f"  Tiempo total: {elapsed:.2f}s")
        print(f"  Velocidad promedio: {rate:.0f} msg/s")
        print()

    except Exception as e:
        print(f"✗ Error: {e}")


if __name__ == '__main__':
    # Argumentos opcionales
    bootstrap_servers = 'localhost:9092'
    topic = 'bets_stream'
    csv_file = None

    # Procesar argumentos si los hay
    if len(sys.argv) > 1:
        if '--bootstrap-servers' in sys.argv:
            idx = sys.argv.index('--bootstrap-servers')
            bootstrap_servers = sys.argv[idx + 1]

        if '--topic' in sys.argv:
            idx = sys.argv.index('--topic')
            topic = sys.argv[idx + 1]

        if '--csv-file' in sys.argv:
            idx = sys.argv.index('--csv-file')
            csv_file = sys.argv[idx + 1]

    load_and_produce(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        csv_file=csv_file
    )
