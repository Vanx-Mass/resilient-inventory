"""
Consumer principal -- processa reserva de estoque.

Nunca dorme esperando retry: se falhar, empacota a mensagem num
envelope e publica no primeiro topic de retry, seguindo direto
para a proxima mensagem.
"""

import json
import time

from kafka import KafkaConsumer, KafkaProducer
import redis

from src.config import (
    KAFKA_BROKER, TOPIC_PRINCIPAL, TOPIC_ESTOQUE_OK,
    REDIS_HOST, REDIS_PORT, DEDUP_TTL,
)
from src.database import criar_tabelas, reservar_item, registrar_reserva
from src.utils import proximo_retry, publicar_retry, publicar_dlq


r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def ja_processado(msg) -> bool:
    event_id = f"{msg.topic}-{msg.partition}-{msg.offset}"
    chave = f"dedup:estoque:{event_id}"
    novo = r.set(chave, 1, nx=True, ex=DEDUP_TTL)
    return not novo


def validar(pedido: dict):
    qtd = pedido.get("quantidade")
    if not isinstance(qtd, int):
        raise ValueError(f"Quantidade invalida: {qtd}")
    if qtd <= 0:
        raise ValueError(f"Quantidade deve ser positiva: {qtd}")


def processar_reserva(pedido: dict):
    validar(pedido)
    produto = pedido["produto"]
    qtd = pedido["quantidade"]

    sucesso = reservar_item(produto, qtd)
    if not sucesso:
        raise Exception(f"Sem estoque suficiente para '{produto}'")

    registrar_reserva(
        pedido_id=pedido["pedido_id"],
        produto=produto,
        usuario=pedido["usuario"]["id"],
        status="reservado",
        criado_em=pedido["timestamp"],
    )
    print(f"  reservado: {produto} | pedido {pedido['pedido_id']} | usuario {pedido['usuario']['id']}")


def rodar():
    criar_tabelas()

    consumer = KafkaConsumer(
        TOPIC_PRINCIPAL,
        bootstrap_servers=KAFKA_BROKER,
        group_id="estoque-service",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        acks="all",
        enable_idempotence=True,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Consumer principal iniciado | topic: {TOPIC_PRINCIPAL}\n")

    for msg in consumer:
        pedido = msg.value
        pid = pedido.get("pedido_id", "?")
        print(f"recebido: {pid} | offset {msg.offset}")

        if ja_processado(msg):
            print(f"  duplicata ignorada: {pid}\n")
            consumer.commit()
            continue

        try:
            processar_reserva(pedido)
            consumer.commit()
            print(f"  sucesso\n")

        except Exception as e:
            envelope = {
                "payload": pedido,
                "tentativa": 1,
                "origem": {
                    "topic": msg.topic,
                    "partition": msg.partition,
                    "offset": msg.offset,
                },
                "historico_erros": [{
                    "tentativa": 1,
                    "tipo": type(e).__name__,
                    "erro": str(e),
                    "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                }],
            }
            publicar_retry(producer, envelope, proximo_retry(1))
            consumer.commit()
            print(f"  falhou ({type(e).__name__}: {e}) -> retry.1\n")


if __name__ == "__main__":
    rodar()