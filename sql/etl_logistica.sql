CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);

-- analizamos el plan de ejecución lógico y físico con catalyst 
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

DROP TABLE IF EXISTS resumen_rutas;

CREATE TABLE resumen_rutas
USING parquet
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
GROUP BY id_ruta, zona;

-- consulta para verificar la tabla materializada en parquet
SELECT * FROM resumen_rutas ORDER BY zona, id_ruta;