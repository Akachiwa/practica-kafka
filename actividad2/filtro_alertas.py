"""
Actividad 2 - filtro_alertas.py
Es CONSUMIDOR y PRODUCTOR a la vez:
  - Lee los mensajes de 'telemetria-bruta'.
  - Si temperatura > 30 -> lo re-publica en 'alertas-criticas'.
  - Si no supera el umbral -> lo descarta (no se guarda en ningún lado).
"""
from kafka import KafkaConsumer, KafkaProducer
import json

UMBRAL = 30
TOPIC_ENTRADA = 'telemetria-bruta'
TOPIC_SALIDA = 'alertas-criticas'

# 1) Consumidor: lee la telemetría bruta
consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

# 2) Productor: publica solo las alertas
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8'))

print(f"Filtro iniciado: {TOPIC_ENTRADA} -> (temperatura > {UMBRAL}) -> {TOPIC_SALIDA}  (Ctrl+C para parar)")

try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, key=dato["sensor_id"], value=dato)
            print(f"ALERTA re-publicada: {dato}")
        else:
            print(f"   descartado ({dato['temperatura']} ºC): {dato['sensor_id']}")
except KeyboardInterrupt:
    print("\nFiltro detenido.")
finally:
    producer.flush()
    producer.close()
    consumer.close()
