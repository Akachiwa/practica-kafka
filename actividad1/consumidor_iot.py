"""
Actividad 1 - consumidor_iot.py
Lee del topic 'telemetria-iot', ENRIQUECE cada mensaje con los metadatos
del sensor (ubicacion, responsable) y la hora de recepción (timestamp),
y lo guarda en MongoDB en la colección 'telemetria_enriquecida'.
"""
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

# Tabla de metadatos de los sensores (el "otro sistema")
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte",  "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur",    "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas",   "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

# Conexión a MongoDB (contenedor 'mongo' publicado en el puerto 27017)
cliente = MongoClient("mongodb://localhost:27017/")
db = cliente["kafka_practica"]
coleccion = db["telemetria_enriquecida"]

# Consumidor de Kafka
consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

print(" Consumidor IoT iniciado. Esperando mensajes de 'telemetria-iot'... (Ctrl+C para parar)")

try:
    for mensaje in consumer:
        dato = mensaje.value
        info = sensores_info.get(dato["sensor_id"],
                                 {"ubicacion": "Desconocida", "responsable": "Sin asignar"})

        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds")  # momento de recepción
        }

        coleccion.insert_one(documento.copy())  # copy(): Mongo le agrega _id a la copia, no al que imprimimos
        print(f"Guardado en MongoDB: {documento}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
    cliente.close()
