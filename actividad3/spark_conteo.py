"""
Actividad 3 - Script A: spark_conteo.py
Spark Structured Streaming lee el topic 'alertas-criticas' y calcula en tiempo
real cuántas alertas ha generado cada sensor. Imprime la tabla cada 5 segundos.

Ejecutar:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder
         .appName("ConteoAlertasPorSensor")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
         .config("spark.sql.shuffle.partitions", "4")   # pocas particiones = más rápido en local
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Estructura del JSON que viene dentro de cada mensaje
esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# 1) Leer el topic como un stream
df_kafka = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("subscribe", "alertas-criticas")
            .option("startingOffsets", "earliest")
            .load())

# 2) Kafka entrega 'value' en bytes -> CAST a texto -> convertir JSON a columnas
df_alertas = (df_kafka
              .selectExpr("CAST(value AS STRING) AS json")
              .select(from_json(col("json"), esquema).alias("d"))
              .select("d.*"))

# 3) Conteo de alertas por sensor
conteo = df_alertas.groupBy("sensor_id").count().orderBy("sensor_id")

# 4) Mostrar la tabla COMPLETA en consola cada 5 segundos
query = (conteo.writeStream
         .outputMode("complete")
         .format("console")
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
