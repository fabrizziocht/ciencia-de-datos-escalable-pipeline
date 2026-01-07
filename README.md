# Pipeline de detección de fraude

- Proyecto final: Ciencia de Datos escalable
- Integrantes:
  - Fabrizzio Chávez Tejada
  - Francis Javier Navío Vera
  - Christian Benjamin Flores Copa

## Introducción

El presente proyecto tiene como objetivo el consumo de eventos en tiempo real para generar un filtro de transacciones de casino marcadas como fraude, los cuales luego serán consumidos en batch por un proceso que generará un reporte de visualización para Tableau

## Servicios a utilizar

- **Kafka KRaft**: Versión de Kafka sin zookeeper
- **Apache Flink**: Procesamiento en tiempo real
- **Apache Spark**: Análisis batch
- **Apache Airflow**: Orquestación de pipelines
- **MinIO S3**: Almacenamiento de eventos usando protocolo S3

## Diagrama de Arquitectura

![alt text](arquitectura.png)

## Configuración de infraestructura

Lo servicios a utilizar en el pipelines están siendo orquestados a travé de un archivo docker compose, el cual cuenta con unos comandos en batch start.sh y stop.sh para facilitar su despliegue.

## Pasos para poner en marcha el pipeline

### 0. Prerequisitos

- Docker Desktop
- Java 11+
- Maven 3.8
- Python 3
- Tableau Desktop

### 1. Iniciar Servicios

Ejecute el siguiente comando

```bash
cd ./1.docker
chmod +x start.sh stop.sh
./start.sh
```

### 2. Generar dummy data

El presente script genera datos aleatorios de transacciones de casino, teniendo como salida un archivo csv.

```bash
cd ./2.data
python3 generate_casino_data.py
cd ..
```

### 3. Compilar Job de Flink (JAR)

Se implementó una aplicación de flink 1.20 usando java, para su uso debemos generar el archivo .jar el cual será cargado al cluster de flink

```bash
  cd ./3.flink-job
  mvn clean package -DskipTests
```

### 4. Publicar eventos de casino a kafka

A través del siguiente script utilizaremos el archivo csv generado para publicar en un topic de kafka las apuestas de casino:

```bash
cd ./4.kafka-producer
pip3 install confluent-kafka
python3 ./kafka_producer.py --csv-file ../2.data/casino_transactions.csv
```

### 5. Monitorear en Kafdrop

Kafdrop es una UI que permite ver el estado de un cluster de kafka, podemos revisar el tópico a través del link: <http://localhost:9000>

### 6. Inicializar job de flink

Para ejecutar el job de flink podemos cargar el jar desde la UI a través del link <http://localhost:8081>

## 7. Verificar que la data llega a Minio S3

Una vez inicializado el job se puede ver la creación de un archivo de texto plano en minio S3 en el siguiente enlace: <http://localhost:9002>

## 8. Inicializar DAG de Airflow

Airflow es un servicio de orquestación y scheduling basado en python.
Para eso lo podemos habilitar desde la UI: <http://localhost:8080>
Airflow tiene paquetes que extienden su funcionalidad, entre ellos está el paquete SparkSubmitOperator el cual permite la comunicación con clusters de Spark.

## 9. Verificar Resultado

Se puede verificar a través de este link la lista de jobs enviados a spark a través de airflow: <http://localhost:8082> , en este caso la aplicación de pyspark entregará el resultado del reporte en la carpeta ./6.report

## 10. Consumir reporte desde Tableau

para consumir el reporte se puede utilizar Tableau Desktop, y utilizar como source texto plano o archivos json.

## Accesos a UIs de servicios

| Servicio | URL | Credenciales |
|----------|-----|-------------|
| Kafdrop | <http://localhost:9000> | - |
| Flink | <http://localhost:8081> | - |
| Airflow | <http://localhost:8080> | admin/admin |
| MinIO | <http://localhost:9002> | minioadmin/minioadmin |
| Spark | <http://localhost:8082> | - |
