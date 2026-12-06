

-- =========================================================
-- FASE 1: ETL BATCH - TELEMETRIA LOGISTICA
-- Motor: Apache Spark SQL
-- Entrada: HDFS /datos/raw/
-- Salida: HDFS /datos/curated/resumen_rutas/
-- =========================================================


-- 1. LECTURA DEL CSV Y CREACION DE VISTA TEMPORAL

CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
    header 'true',
    inferSchema 'true'
);


-- 2. INSPECCION DEL PLAN DE EJECUCION

EXPLAIN EXTENDED
SELECT
    id_ruta,
    zona,
    COUNT(*) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;


-- 3. ELIMINACION DE LA TABLA ANTERIOR SI EXISTE

DROP TABLE IF EXISTS resumen_rutas;


-- 4. CREACION DE LA TABLA CURADA EN PARQUET

CREATE TABLE resumen_rutas
USING PARQUET
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
    id_ruta,
    COUNT(*) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c,
    zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY
    id_ruta,
    zona;


-- 5. VERIFICACION DE LOS RESULTADOS

SELECT *
FROM resumen_rutas
ORDER BY zona, id_ruta;
