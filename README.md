# Pipeline de Telemetría Logística con Apache Spark SQL, HDFS y Kafka

Implementación de un entorno distribuido de Big Data para el procesamiento de telemetría logística en dos modalidades: procesamiento por lotes (*batch*) y procesamiento continuo (*streaming*). El proyecto integra Apache Hadoop HDFS para almacenamiento distribuido, Apache Kafka para la ingestión de eventos y Apache Spark SQL para la transformación y el análisis de datos.

El caso de uso se centra en la monitorización de envíos farmacéuticos a temperatura controlada, con el objetivo de generar métricas operativas históricas y detectar incidencias térmicas en tiempo real.

**Autor:** Zanoni Garcia  
**Módulo:** 5074 - Sistemas de Big Data  
**Entorno:** Docker Compose · Windows PowerShell

**Informe técnico:** [`docs/Informe Técnico - Pipeline Unificado Spark SQL (5075) V2.pdf`](docs/Informe%20T%C3%A9cnico%20-%20Pipeline%20Unificado%20Spark%20SQL%20(5075)%20V2.pdf)

---

## 1. Arquitectura del sistema

El proyecto despliega un entorno distribuido mediante Docker Compose, compuesto por cinco servicios:

| Componente | Tecnología | Función |
|---|---|---|
| NameNode | Hadoop 3.3.6 | Coordina el almacenamiento HDFS |
| DataNode | Hadoop 3.3.6 | Almacena los bloques de datos |
| Kafka | Apache Kafka 4.0.0 (KRaft) | Recibe eventos JSON de telemetría |
| Spark Master | Apache Spark 3.5.3 | Coordina la ejecución distribuida |
| Spark Worker | Apache Spark 3.5.3 | Ejecuta las tareas de procesamiento |

### Flujo de datos

**Batch:** CSV → HDFS Raw → Spark SQL → Limpieza y agregación → Parquet en HDFS Curated.

**Streaming:** Sensores IoT → Kafka (`telemetria-sensores`) → Spark Structured Streaming → Filtrado de alertas térmicas → Parquet en HDFS.

El umbral de detección de incidencias térmicas está establecido en temperaturas superiores a **8,0 °C**. El proceso de streaming utiliza checkpoints en HDFS para conservar el estado y permitir la recuperación tras una interrupción.

### Interfaces web

| Servicio | Dirección | Descripción |
|---|---|---|
| Spark Master | http://localhost:8080 | Estado del clúster y Workers |
| Spark Application UI | http://localhost:4040 | DAG, Stages, Jobs y métricas |
| HDFS NameNode | http://localhost:9870 | Estado y almacenamiento HDFS |

La interfaz de Spark Application UI está disponible mientras se ejecuta una aplicación. Si el puerto 4040 está ocupado, Spark puede utilizar el siguiente puerto disponible, por ejemplo, 4041.

---

## 2. Estructura del repositorio

```text
5075-lab-spark-sql-Garcia-Zanoni/
│
├── data/
│   └── telemetria_envios.csv
│       # Dataset CSV de origen con información de los envíos
│
├── docs/
│   └── Informe Técnico - Pipeline Unificado Spark SQL (5075) V2.pdf
│       # Memoria técnica del laboratorio y evidencias de ejecución
│
├── sql/
│   ├── etl_logistica.sql
│   │   # Pipeline batch: lectura, limpieza, agregación y
│   │   # almacenamiento de resultados en Parquet
│   │
│   └── explain_e2b.sql
│       # Consultas EXPLAIN EXTENDED para analizar los planes
│       # lógicos y físicos generados por Spark Catalyst
│
├── src/
│   └── streaming_alertas_sql.py
│       # Aplicación Structured Streaming integrada con Kafka
│       # y transformaciones declarativas mediante spark.sql()
│
├── .gitignore
│   # Exclusiones de archivos temporales y artefactos locales
│
├── docker-compose.yml
│   # Definición de servicios, redes, puertos y volúmenes
│
└── README.md
    # Documentación y guía de ejecución del proyecto
```

---

## 3. Tecnologías y versiones

- **Apache Hadoop 3.3.6:** almacenamiento distribuido mediante HDFS.
- **Apache Kafka 4.0.0:** mensajería de eventos en modo KRaft, sin ZooKeeper.
- **Apache Spark 3.5.3:** procesamiento distribuido con Spark SQL y Structured Streaming.
- **Docker Compose:** despliegue y coordinación de los contenedores.
- **Parquet:** formato columnar de almacenamiento analítico.

---

## 4. Requisitos previos

- Docker Desktop con Docker Compose.
- Git.
- Conexión a Internet durante la primera ejecución para descargar las imágenes y dependencias de Spark.
- Recursos suficientes para ejecutar los cinco contenedores.

No es necesario instalar Hadoop, Kafka, Spark ni PySpark directamente en el sistema anfitrión: se ejecutan dentro de los contenedores.

---

## 5. Guía de ejecución

Los siguientes comandos están preparados para ejecutarse desde **Windows PowerShell**, en el directorio raíz del repositorio.

### 5.1. Clonar el repositorio

```powershell
git clone https://github.com/MellamanZano/5075-lab-spark-sql-Garcia-Zanoni.git

cd 5075-lab-spark-sql-Garcia-Zanoni
```

### 5.2. Levantar la infraestructura

```powershell
docker compose up -d
```

Comprobar el estado de los contenedores:

```powershell
docker compose ps
```

Consultar los registros de los servicios:

```powershell
docker compose logs -f
```

### 5.3. Preparar HDFS e ingerir el dataset

Crear los directorios de almacenamiento:

```powershell
docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
```

Copiar el CSV desde el volumen compartido del contenedor:

```powershell
docker exec namenode hdfs dfs -put -f /opt/data/telemetria_envios.csv /datos/raw/
```

Comprobar la carga:

```powershell
docker exec namenode hdfs dfs -ls -R /datos/
```

### 5.4. Ejecutar el procesamiento Batch

Ejecutar el script ETL con Spark SQL:

```powershell
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /opt/spark/work-dir/sql/etl_logistica.sql
```

El proceso realiza la lectura del CSV desde HDFS, filtra los registros no válidos, agrupa los envíos por ruta y zona y genera resultados analíticos en formato Parquet.

Comprobar los resultados:

```powershell
docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

### 5.5. Analizar el plan de ejecución con EXPLAIN

Ejecutar el script de análisis de Catalyst:

```powershell
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /opt/spark/work-dir/sql/explain_e2b.sql
```

El objetivo es inspeccionar los planes lógicos y físicos de Spark, identificando operaciones como `Filter`, `HashAggregate`, `Exchange` y `FileScan`.

### 5.6. Preparar Kafka para el Streaming

Crear el topic de telemetría:

```powershell
docker exec kafka-kraft-5075 /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic telemetria-sensores --bootstrap-server localhost:9092
```

Comprobar su configuración:

```powershell
docker exec kafka-kraft-5075 /opt/kafka/bin/kafka-topics.sh --describe --topic telemetria-sensores --bootstrap-server localhost:9092
```

### 5.7. Ejecutar Structured Streaming

Iniciar la aplicación Spark:

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/spark/work-dir/src/streaming_alertas_sql.py
```

La aplicación consume continuamente los mensajes del topic `telemetria-sensores`, deserializa los eventos JSON y filtra las temperaturas superiores a 8,0 °C.

**Importante:** mantener esta terminal abierta mientras se ejecuta el streaming.

### 5.8. Enviar eventos de prueba a Kafka

Abrir una segunda terminal de PowerShell:

```powershell
docker exec -it kafka-kraft-5075 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores
```

Enviar eventos JSON, uno por línea:

```json
{"id_envio":"ENV001","id_ruta":"RUTA-C01","temperatura_c":5.2,"marca_tiempo":"2026-12-01T18:00:00"}
{"id_envio":"ENV002","id_ruta":"RUTA-C01","temperatura_c":9.4,"marca_tiempo":"2026-12-01T18:01:00"}
{"id_envio":"ENV003","id_ruta":"RUTA-N01","temperatura_c":7.8,"marca_tiempo":"2026-12-01T18:02:00"}
{"id_envio":"ENV004","id_ruta":"RUTA-S01","temperatura_c":10.5,"marca_tiempo":"2026-12-01T18:03:00"}
```

Los eventos con temperatura superior a 8,0 °C deben generar alertas.

### 5.9. Comprobar las alertas en HDFS

Listar los archivos generados:

```powershell
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas/
```

Comprobar los checkpoints:

```powershell
docker exec namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/
```

Consultar los datos Parquet con Spark SQL en modo local:

```powershell
docker exec -it spark-master /opt/spark/bin/spark-sql --master "local[2]" -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/`'
```

Se utiliza el modo local para esta consulta de validación, evitando depender de los recursos del Worker mientras la aplicación de streaming está activa.

---

## 6. Auditoría de ejecución con Spark Web UI

Durante la ejecución de las aplicaciones se puede consultar la interfaz web de Spark para analizar el comportamiento del motor.

Los elementos principales que se deben inspeccionar son:

- **DAG Visualization:** representación del flujo de operaciones y dependencias.
- **Stages:** división del trabajo en etapas de ejecución.
- **Event Timeline:** distribución temporal de las tareas.
- **Summary Metrics:** métricas de ejecución, tiempo de cómputo y operaciones de Shuffle.
- **Shuffle Read / Shuffle Write:** volumen de datos intercambiados entre etapas.

En el procesamiento Batch, la operación `Exchange` representa la redistribución de registros necesaria para realizar la agregación por `id_ruta` y `zona`.

---

## 7. Detener el entorno

Para detener los contenedores sin eliminar los volúmenes persistentes:

```powershell
docker compose down
```

Para volver a levantar el entorno:

```powershell
docker compose up -d
```

Para eliminar también los volúmenes y reiniciar completamente el almacenamiento:

```powershell
docker compose down -v
```

**Advertencia:** `docker compose down -v` elimina los volúmenes persistentes del laboratorio, incluidos los datos almacenados en HDFS y la caché de dependencias de Spark.

---

## 8. Objetivos técnicos del proyecto

El laboratorio permite demostrar la integración de almacenamiento distribuido, procesamiento batch y streaming en una infraestructura contenedorizada. Se trabajan conceptos como la optimización de consultas mediante Catalyst, el almacenamiento columnar en Parquet, la ingestión desacoplada con Kafka, la detección de anomalías térmicas y la recuperación del estado de procesamiento mediante checkpoints.

El proyecto tiene un propósito académico y experimental, y reproduce un pipeline de datos distribuido en un entorno local.
