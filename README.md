# Pipeline Unificado de Datos con Spark SQL (Batch | Streaming)

**Alumno:** Carlos García 

Implementación de una arquitectura unificada sobre Apache Spark SQL para procesamiento Batch y un procesamiento en tiempo real (Structured Streaming desde Apache Kafka mediante patrón híbrido `createOrReplaceTempView` + `spark.sql()`).

## Estructura del Repositorio

* `sql/etl_logistica.sql`: definimos las vistas temporales sobre CSV en HDFS, inspección del plan físico con `EXPLAIN EXTENDED` y persistencia optimizada en Parquet particionado por `zona`
* `src/streaming_alertas_sql.py`: El consumidor Structured Streaming desde Kafka con deserialización JSON vía SQL, filtrado de anomalías térmicas (`temperatura_c > 8.0`) y tolerancia a fallos mediante el *checkpointing* en HDFS
* `docs/informe_evidencias.pdf`: Nuestra memoria técnica con las evidencias comentadas

## Requisitos y Despliegue

1. **Levantar el clúster Docker:**

       docker compose up -d

2. **Ingesta de datos Batch en HDFS (Fase 1):**

       docker exec -it namenode hdfs dfs -mkdir -p /datos/raw
       docker exec -it namenode hdfs dfs -put /lab-data/raw/telemetria_envios.csv /datos/raw/

3. **Ejecución del pipeline ETL Batch en Spark SQL:**

       docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.sql.warehouse.dir=/tmp/spark-warehouse -f /lab-data/sql/etl_logistica.sql

4. **Ejecución del pipeline de Streaming (Fase 2):**

       docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /lab-data/src/streaming_alertas_sql.py

5. **Apagado limpio del entorno:**

       docker compose down

## Conclusiones Técnicas

* **Optimización Catalyst y Parquet:** El motor Catalyst aplica *Column Pruning* (leyendo exclusivamente las 4 columnas requeridas del CSV) y *Filter Pushdown* antes de ejecutar un `HashAggregate` en dos fases. El particionado por `zona` en formato Parquet con compresión Snappy habilita *Partition Pruning* en las consultas analíticas posteriores
* **Unificación Batch-Streaming:** Usar vistas temporales (`createOrReplaceTempView`) permite reutilizar lógica declarativa SQL sobre micro-lotes de Kafka, garantizando semántica *Exactly-once* mediante la persistencia de offsets y estado en `hdfs://namenode:9000/checkpoints/alertas_termicas/`
* **Ejecución Adaptativa (AQE):** En la Spark Web UI se observa cómo Spark divide la agregación en dos etapas separadas por un intercambio de red (`Exchange`), ejecutando primero la pre-agregación parcial en memoria y reutilizando los bloques de *Shuffle* en la etapa final mediante `AQEShuffleRead`
