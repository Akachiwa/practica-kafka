"""
Actividad 3 - Script B: spark_ventana.py
Spark Structured Streaming lee 'alertas-criticas' y calcula la TEMPERATURA MEDIA
por sensor en una ventana deslizante de 30 s que avanza cada 10 s, usando el
timestamp del mensaje como tiempo del evento. Watermark de 30 s.

Ejecutar:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_ventana.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg
from pyspark.sql.functions import round as redondear
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder
         .appName("TemperaturaMediaPorVentana")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# 1) Leer el topic
df_kafka = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("subscribe", "alertas-criticas")
            .option("startingOffsets", "earliest")
            .load())

# 2) value (bytes) -> texto -> columnas; y el timestamp (texto) -> tipo timestamp
df_alertas = (df_kafka
              .selectExpr("CAST(value AS STRING) AS json")
              .select(from_json(col("json"), esquema).alias("d"))
              .select("d.*")
              .withColumn("evento_ts", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss")))

# 3) Watermark de 30 s + ventana deslizante (tamaño 30 s, slide 10 s) por sensor
ventanas = (df_alertas
            .withWatermark("evento_ts", "30 seconds")
            .groupBy(window(col("evento_ts"), "30 seconds", "10 seconds"), col("sensor_id"))
            .agg(redondear(avg("temperatura"), 2).alias("temp_media")))

# 4) Mostrar en consola solo las filas que cambiaron (modo update)
query = (ventanas.writeStream
         .outputMode("update")
         .format("console")
         .option("truncate", False)     # para ver la ventana completa {inicio, fin}
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()
