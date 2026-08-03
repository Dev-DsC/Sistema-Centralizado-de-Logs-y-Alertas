import json
import pika

def process_log(ch, method, properties, body):
    # 1. Decodificar el mensaje JSON recibido
    log_data = json.loads(body.decode('utf-8'))
    
    level = log_data.get("level")
    service = log_data.get("service_name")
    message = log_data.get("message")

    print(f"📥 [LOG RECIBIDO] Servicio: {service} | Nivel: {level}")

    # 2. Si el log es de tipo ERROR, disparar alerta
    if level == "ERROR":
        print("=" * 50)
        print(f"🚨 ¡ALERTA CRÍTICA DETECTADA EN {service.upper()}!")
        print(f"💥 Detalle del Error: {message}")
        print("=" * 50)
        # Próximamente: aquí dispararemos el Webhook a Slack/Discord/Telegram

    # 3. Confirmar a RabbitMQ que el mensaje fue procesado correctamente (ACK)
    ch.basic_ack(delivery_tag=method.delivery_tag)

def start_worker():
    # Conectarse a RabbitMQ
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()

    # Asegurarse de que la cola exista
    channel.queue_declare(queue='logs_queue')

    # Configurar para recibir solo 1 mensaje a la vez (evita sobrecarga)
    channel.basic_qos(prefetch_count=1)

    # Indicar qué función procesará los mensajes
    channel.basic_consume(queue='logs_queue', on_message_callback=process_log)

    print("👷 Worker iniciado y escuchando en 'logs_queue'. Para salir presiona CTRL+C\n")
    channel.start_consuming()

if __name__ == '__main__':
    start_worker()