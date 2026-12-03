from pyspark.sql import SparkSession

def main():
    spark = (
        SparkSession.builder
        .appName("AlertasTermicasStreamingSQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # consumimos mensajes del topic de kafka desde el principio
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "earliest")
        .load()
    )

    #se expone el flujo continuo como vista temporal para usar SQL
    df_kafka.createOrReplaceTempView("kafka_raw")

    # deserializa el JSON binario y filtrado de temperaturas
    df_alertas = spark.sql("""
        WITH eventos_parseados AS (
            SELECT
                from_json(
                    CAST(value AS STRING),
                    'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
                ) AS datos,
                timestamp AS kafka_ingest_ts
            FROM kafka_raw
        )
        SELECT
            datos.id_envio AS id_envio,
            datos.id_ruta AS id_ruta,
            datos.temperatura_c AS temperatura_c,
            datos.marca_tiempo AS marca_tiempo,
            kafka_ingest_ts
        FROM eventos_parseados
        WHERE datos.temperatura_c > 8.0
    """)

    query = (
        df_alertas.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
        .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    main()