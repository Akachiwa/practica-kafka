"""
Actividad 2 - productor_sensor.py
Red de sensores que envía telemetría CADA SEGUNDO al topic 'telemetria-bruta':
    {"sensor_id": "S-0X", "temperatura": 15.0-38.0, "timestamp": "YYYY-MM-DDTHH:MM:SS"}
"""
from kafka import KafkaProducer
from datetime import datetime
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8'))

TOPIC = 'telemetria-bruta'
sensores = ["S-01", "S-02", "S-03", "S-04"]

print(f"📡 Productor de sensores iniciado. Enviando a '{TOPIC}' cada segundo... (Ctrl+C para parar)")

try:
    while True:
        sensor = random.choice(sensores)
        mensaje = {
            "sensor_id": sensor,
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds")  # ej. 2026-03-09T13:00:00
        }
        # Usamos el sensor como Key: los datos de un mismo sensor van siempre a la misma partición (orden garantizado)
        producer.send(TOPIC, key=sensor, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.flush()
    producer.close()
