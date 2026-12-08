# Práctica Kafka – Manejo Masivo de Datos

Pipelines de datos en tiempo real con **Apache Kafka (modo KRaft, Docker)**, **MongoDB** y **Spark Structured Streaming**.

`Practica_Kafka.ipynb` contiene todo el desarrollo paso a paso (código, ejecución, verificación en MongoDB, Spark y capturas).

## Requisitos
- Docker (clúster Kafka con `docker-compose.yml` del laboratorio `modulo02kafka`)
- MongoDB en contenedor: `docker run -d --name mongo -p 27017:27017 mongo:7`
- Python 3 con: `kafka-python-ng`, `pymongo`, `pyspark==3.5.0` (y Java 17 para Spark)

## Actividad 1 – Enriquecimiento de datos en vuelo
| Script | Qué hace |
|---|---|
| `actividad1/productor_iot.py` | Cada 2 s envía al topic `telemetria-iot` solo `sensor_id` (S-01…S-04) y `temperatura` (15–38 ºC). |
| `actividad1/consumidor_iot.py` | Lee `telemetria-iot`, agrega `ubicacion`, `responsable` (tabla de metadatos) y `timestamp` de recepción, y guarda en MongoDB `kafka_practica.telemetria_enriquecida`. |

## Actividad 2 – Pipeline de dos topics
| Script | Qué hace |
|---|---|
| `actividad2/productor_sensor.py` | Cada segundo envía a `telemetria-bruta` un JSON con `sensor_id`, `temperatura` y `timestamp`. |
| `actividad2/filtro_alertas.py` | Consumidor + productor: lee `telemetria-bruta` y solo si `temperatura > 30` re-publica en `alertas-criticas`; el resto se descarta. |
| `actividad2/consumidor_mongodb.py` | Lee únicamente `alertas-criticas` y guarda cada alerta en MongoDB `kafka_practica.alertas_temperatura`. |

## Actividad 3 – Spark Structured Streaming
| Script | Qué hace |
|---|---|
| `actividad3/spark_conteo.py` | Lee `alertas-criticas` y muestra cada 5 s una tabla con el número de alertas por sensor (`outputMode("complete")`). |
| `actividad3/spark_ventana.py` | Lee `alertas-criticas` y calcula la temperatura media por sensor en ventanas deslizantes de 30 s cada 10 s, con watermark de 30 s (`outputMode("update")`). |

Ejecución de Spark:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_ventana.py
```
