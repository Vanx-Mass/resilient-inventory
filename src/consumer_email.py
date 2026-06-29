"""
Consumer de email -- consumer group independente, le o MESMO topic
'pedidos' que o consumer de estoque, mas reage de forma totalmente
desacoplada: nao sabe nem precisa saber se o estoque foi reservado.

Sem retry/DLQ proprios de proposito -- enviar um email de confirmacao
nao tem o mesmo risco de concorrencia que reservar um recurso finito,
entao o nivel de resiliencia aqui e intencionalmente mais simples.
"""

import json
import time
import random

from kafka import KafkaConsumer

from src.config import KAFKA_BROKER, TOPIC_PRINCIPAL


def enviar_email(pedido: dict):
    destinatario = pedido["usuario"]["email"]
    time.sleep(random.uniform(0.1, 0.4))  # simula latencia de envio
    print(f"  email enviado para {destinatario} | "
          f"{pedido['pedido_id']} | produto: {pedido['produto']}")


def rodar():
    consumer = KafkaConsumer(
        TOPIC_PRINCIPAL,
        bootstrap_servers=KAFKA_BROKER,
        group_id="email-service",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Consumer de email iniciado | topic: {TOPIC_PRINCIPAL}\n")

    for msg in consumer:
        pedido = msg.value
        print(f"recebido: {pedido.get('pedido_id')} | offset {msg.offset}")
        try:
            enviar_email(pedido)
            consumer.commit()
        except Exception as e:
            print(f"  erro ao enviar email: {e}")
            consumer.commit()  # nao trava o fluxo por um email que falhou


if __name__ == "__main__":
    rodar()