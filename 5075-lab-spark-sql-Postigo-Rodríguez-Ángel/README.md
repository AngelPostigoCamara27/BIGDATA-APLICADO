# Pipeline Unificado de Datos con Spark SQL (HDFS + Kafka)

Solución de ingeniería de datos para la monitorización de cadena de frío farmacéutica mediante **Apache Spark**, unificando procesamiento **Batch (100 % Spark SQL)** y **Structured Streaming (patrón híbrido con `spark.sql()`)** sobre HDFS y Apache Kafka.

## Arquitectura del proyecto

- `sql/etl_logistica.sql`: Pipeline Batch que ingesta `telemetria_envios.csv`, limpia valores nulos y retrasos negativos, calcula métricas por ruta/zona y materializa la tabla `resumen_rutas` en formato Parquet particionado por `zona`.
- `src/streaming_alertas_sql.py`: Proceso de Structured Streaming que consume JSON desde el topic `telemetria-sensores`, parsea el payload con `from_json()` en `spark.sql()`, filtra temperaturas `> 8.0 °C` y persiste en Parquet con tolerancia a fallos mediante checkpointing en HDFS.
- `docs/informe_evidencias.pdf`: Informe técnico con análisis del optimizador Catalyst, pruebas de resiliencia y auditoría en la Spark Web UI.

## Fase 0: Preparación del entorno e ingesta en HDFS

1. Levantar la infraestructura:
```bash
docker compose up -d
docker compose ps
```
Verificar Spark Web UI en `http://localhost:8080`.

2. Crear la estructura de directorios en HDFS:
```bash
docker exec -it namenode hdfs dfs -mkdir -p /datos/raw
docker exec -it namenode hdfs dfs -mkdir -p /datos/curated
docker exec -it namenode hdfs dfs -mkdir -p /datos/alertas_termicas
docker exec -it namenode hdfs dfs -mkdir -p /checkpoints/alertas_termicas
```

3. Subir el dataset a la capa Bronce (`/datos/raw/`):
```bash
docker cp telemetria_envios.csv namenode:/tmp/telemetria_envios.csv
docker exec -it namenode hdfs dfs -put -f /tmp/telemetria_envios.csv /datos/raw/
docker exec -it namenode hdfs dfs -ls /datos/raw/
```

## Fase 1: Ejecución del Pipeline Batch (Spark SQL)

1. Copiar y ejecutar el script SQL en el contenedor de Spark:
```bash
docker cp sql/etl_logistica.sql spark-master:/tmp/etl_logistica.sql
docker exec -it spark-master spark-sql -f /tmp/etl_logistica.sql
```

2. Verificar particiones y ficheros Parquet generados en HDFS:
```bash
docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

## Fase 2: Streaming desde Kafka y prueba de resiliencia

1. Crear el topic `telemetria-sensores` en Kafka:
```bash
docker exec -it kafka kafka-topics.sh \
  --create --topic telemetria-sensores \
  --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1
```

2. Lanzar el proceso de Structured Streaming (ajusta la versión del paquete a tu versión de Spark, p. ej. `3.5.0` y Scala `2.12`):
```bash
docker cp src/streaming_alertas_sql.py spark-master:/tmp/streaming_alertas_sql.py
docker exec -it spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /tmp/streaming_alertas_sql.py
```

3. En otra terminal, abrir el productor de consola de Kafka:
```bash
docker exec -it kafka kafka-console-producer.sh \
  --topic telemetria-sensores \
  --bootstrap-server localhost:9092
```

4. Emitir los 6 mensajes JSON de prueba (3 normales y 3 alertas `> 8.0 °C`):
```json
{"id_envio": "ENV-9001", "id_ruta": "RUTA-N01", "temperatura_c": 4.5, "marca_tiempo": "2026-12-01T10:00:00"}
{"id_envio": "ENV-9002", "id_ruta": "RUTA-S02", "temperatura_c": 9.4, "marca_tiempo": "2026-12-01T10:00:05"}
{"id_envio": "ENV-9003", "id_ruta": "RUTA-E01", "temperatura_c": 6.2, "marca_tiempo": "2026-12-01T10:00:10"}
{"id_envio": "ENV-9004", "id_ruta": "RUTA-O01", "temperatura_c": 11.8, "marca_tiempo": "2026-12-01T10:00:15"}
{"id_envio": "ENV-9005", "id_ruta": "RUTA-C01", "temperatura_c": 7.9, "marca_tiempo": "2026-12-01T10:00:20"}
{"id_envio": "ENV-9006", "id_ruta": "RUTA-N02", "temperatura_c": 8.6, "marca_tiempo": "2026-12-01T10:00:25"}
```

5. **Prueba de resiliencia (checkpointing)**:
   - Detener el proceso `spark-submit` con `Ctrl + C`.
   - Enviar 2 nuevas alertas mientras Spark está detenido:
```json
{"id_envio": "ENV-9007", "id_ruta": "RUTA-S01", "temperatura_c": 10.2, "marca_tiempo": "2026-12-01T10:02:00"}
{"id_envio": "ENV-9008", "id_ruta": "RUTA-O02", "temperatura_c": 12.1, "marca_tiempo": "2026-12-01T10:02:10"}
```
   - Relanzar exactamente el mismo comando `spark-submit`.
   - Comprobar los ficheros generados y el checkpoint en HDFS:
```bash
docker exec -it namenode hdfs dfs -ls /datos/alertas_termicas/
docker exec -it namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/
```
   - Verificar que existen exactamente **5 alertas** (`ENV-9002`, `ENV-9004`, `ENV-9006`, `ENV-9007`, `ENV-9008`) sin duplicados:
```bash
docker exec -it spark-master spark-sql -e \
  "SELECT * FROM parquet.\`hdfs://namenode:9000/datos/alertas_termicas/\` ORDER BY id_envio;"
```

## Conclusiones técnicas

- Unificar el motor con Spark SQL permite expresar tanto la consolidación histórica como la detección de anomalías en tiempo real bajo un mismo lenguaje declarativo, evitando duplicar reglas de negocio.
- El almacenamiento en Parquet particionado por `zona` reduce drásticamente el volumen de lectura en consultas analíticas gracias a la poda de particiones (*Partition Pruning*) y columnas (*Column Pruning*).
- El `checkpointLocation` en HDFS garantiza procesamiento *fault-tolerant* persistiendo los *offsets* confirmados de Kafka (`offsets/` y `commits/`), evitando pérdida de eventos o duplicidades tras caídas.