from typing import Literal
from fastapi import FastAPI
from pydantic import BaseModel


class LogSchema(BaseModel):
    timestamp: str  # O puedes usar datetime
    level: Literal["INFO", "WARN", "ERROR"]  # Solo permite estos 3 valores [cite: 266]
    service_name: str
    message: str


app = FastAPI(title="LogStream API", version="1.0.0")


@app.post("/logs")
def receive_log(log: LogSchema):
    # Por ahora solo confirmamos que llegó correctamente.
    # Más adelante (Paso 4) aquí enviaremos el log a RabbitMQ.
    return {"status": "queued", "message": "Log recibido correctamente", "data": log}
