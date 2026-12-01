from pyspark.sql import SparkSession

def main():
    spark = (
        SparkSession.builder
        .appName("AlertasTermicasCadenaFrioSQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Lectura continua desde Apache Kafka
    # Ajusta 'kafka:9092' si tu servicio en docker-compose tiene otro nombre/puerto (ej. kafka:29092)
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "earliest")
        .load()
    )

    # 2. Registro de la vista temporal para delegar la lógica a Spark SQL
    kafka_df.createOrReplaceTempView("kafka_raw")

    # 3. Parseo JSON con esquema explícito y filtrado de alertas críticas (> 8.0 °C) 100% en SQL
    alertas_df = spark.sql("""
        WITH eventos_parseados AS (
            SELECT
                from_json(
                    CAST(value AS STRING),
                    'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
                ) AS evento
            FROM kafka_raw
        )
        SELECT
            evento.id_envio       AS id_envio,
            evento.id_ruta        AS id_ruta,
            evento.temperatura_c  AS temperatura_c,
            evento.marca_tiempo   AS marca_tiempo
        FROM eventos_parseados
        WHERE evento.temperatura_c > 8.0
    """)

    # 4. Persistencia en HDFS en modo append (Parquet) con checkpointing y trigger de 10 s
    query = (
        alertas_df.writeStream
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