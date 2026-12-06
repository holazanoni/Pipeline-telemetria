

from pyspark.sql import SparkSession


# ============================================================
# FASE 2: STREAMING DE ALERTAS TERMICAS
# Apache Kafka + Spark Structured Streaming + Spark SQL
# ============================================================


# 1. CREAR SESION SPARK

spark = (
    SparkSession.builder
    .appName("StreamingAlertasTermicas")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 2. CONFIGURAR LA CONEXION CON KAFKA

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "kafka:9092"
    )
    .option(
        "subscribe",
        "telemetria-sensores"
    )
    .option(
        "startingOffsets",
        "earliest"
    )
    .load()
)


# 3. REGISTRAR UNA VISTA TEMPORAL

kafka_df.createOrReplaceTempView("kafka_raw")


# 4. TRANSFORMAR LOS MENSAJES JSON MEDIANTE SQL

alertas_df = spark.sql("""
    SELECT
        evento.id_envio,
        evento.id_ruta,
        evento.temperatura_c,
        evento.marca_tiempo

    FROM (
        SELECT
            from_json(
                CAST(value AS STRING),
                'STRUCT<
                    id_envio: STRING,
                    id_ruta: STRING,
                    temperatura_c: DOUBLE,
                    marca_tiempo: TIMESTAMP
                >'
            ) AS evento

        FROM kafka_raw
    ) AS mensajes

    WHERE evento IS NOT NULL
      AND evento.temperatura_c > 8.0
""")


# 5. CONFIGURAR ESCRITURA EN HDFS

query = (
    alertas_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "hdfs://namenode:9000/datos/alertas_termicas/"
    )
    .option(
        "checkpointLocation",
        "hdfs://namenode:9000/checkpoints/alertas_termicas/"
    )
    .trigger(processingTime="10 seconds")
    .start()
)


# 6. MANTENER EL STREAMING ACTIVO

print("======================================")
print(" STREAMING DE ALERTAS INICIADO")
print(" Topic: telemetria-sensores")
print(" Umbral termico: > 8.0 grados")
print("======================================")

query.awaitTermination()
