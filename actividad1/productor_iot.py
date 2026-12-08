"""
Actividad 1 - productor_iot.py
Simula 4 sensores IoT (S-01 a S-04) de un invernadero.
Cada 2 segundos envía al topic 'telemetria-iot' un JSON MÍNIMO:
    {"sensor_id": "S-0X", "temperatura": 15.0-38.0}
(el resto de la información la agrega el consumidor: "enriquecimiento en vuelo").
"""
from kafka import KafkaProducer
import json
import time
import random

# Configuración: enviaremos JSONs (dict -> texto JSON -> bytes)
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

TOPIC = 'telemetria-iot'
sensores = ["S-01", "S-02", "S-03", "S-04"]

print(f"🌡️  Productor IoT iniciado. Enviando al topic '{TOPIC}' cada 2 segundos... (Ctrl+C para parar)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),                 # aleatorio entre S-01 y S-04
            "temperatura": round(random.uniform(15, 38), 1)       # float aleatorio entre 15 y 38 ºC
        }
        producer.send(TOPIC, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.flush()   # asegura que se envíe lo pendiente
    producer.close()
