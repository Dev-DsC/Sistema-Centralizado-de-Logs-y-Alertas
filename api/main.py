import pika
from typing import Literal
from fastapi import FastAPI
from pydantic import BaseModel

class LogSchema(BaseModel):
    timestamp: str  
    level: Literal["INFO", "WARN", "ERROR"]  
    service_name: str
    message: str

app = FastAPI(title="LogStream API", version="1.0.0")

@app.post("/logs")
def receive_log(log: LogSchema):
    # 1. Crear conexión con RabbitMQ (que corre en localhost en el puerto por defecto 5672)
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()

    # 2. Asegurarnos de que la cola exista antes de enviar el mensaje
    channel.queue_declare(queue='logs_queue')

    # 3. Convertir el log validado a JSON y publicarlo en la cola
    channel.basic_publish(
        exchange='',
        routing_key='logs_queue',
        body=log.model_dump_json() # Convierte el modelo Pydantic a string JSON
    )

    # 4. Cerrar la conexión para no dejar procesos colgados
    connection.close()

    return {"status": "queued", "message": "Log enviado a RabbitMQ exitosamente"}