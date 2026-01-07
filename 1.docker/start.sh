#!/bin/bash

echo "================================"
echo "Casino Fraud Detection System"
echo "Starting Services"
echo "================================"
echo ""

# Limpiar volúmenes antiguos
echo "Cleaning old volumes..."
docker-compose down -v 2>/dev/null || true
echo "✓ Old volumes cleaned"
echo ""

# Iniciar servicios
echo "Starting Docker Compose services..."
docker-compose up -d

echo ""
echo "Waiting for services..."
sleep 15

echo ""
echo "✓ Services started!"
echo ""
echo "Web Interfaces:"
echo "  - Kafdrop (Kafka UI): http://localhost:9000"
echo "  - Flink: http://localhost:8081"
echo "  - Airflow: http://localhost:8080 (admin/admin)"
echo "  - MinIO: http://localhost:9002 (minioadmin/minioadmin)"
echo "  - Spark: http://localhost:8082"
echo ""
