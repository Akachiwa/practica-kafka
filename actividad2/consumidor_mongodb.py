"""
Actividad 2 - consumidor_mongodb.py
Lee EXCLUSIVAMENTE del topic 'alertas-criticas' e inserta cada mensaje
en MongoDB, en la colección 'alertas_temperatura'.
"""
from kafka import KafkaConsumer
from pymongo import MongoClient
import json

cliente = MongoClient("mongodb://localhost:27017/")
coleccion = cliente["kafka_practica"]["alertas_temperatura"]

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongodb',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

print("Consumidor MongoDB iniciado. Esperando alertas de 'alertas-criticas'... (Ctrl+C para parar)")

try:
    for mensaje in consumer:
        alerta = mensaje.value
        coleccion.insert_one(alerta.copy())
        print(f"Guardada en MongoDB: {alerta}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
    cliente.close()
