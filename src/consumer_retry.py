"""
Consumer de retry -- generico, serve para os 3 niveis.

Uso:
    python -m src.consumer_retry 1
    python -m src.consumer_retry 2
    python -m src.consumer_retry 3

Esse consumer PODE dormir (time.sleep) porque seu unico trabalho e
esperar o backoff e tentar de novo -- ele nao bloqueia o consumer
principal, que continua processando outras mensagens normalmente.
"""

import sys
import json
import time

from kafka import KafkaConsumer, KafkaProducer

from src.config import KAFKA_BROKER, RETRY_TOPICS
from src.database import reservar_item, registrar_reserva
from src.utils import proximo_retry, publicar_retry, publicar_dlq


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
    print(f"  reservado: {produto} | pedido {pedido['pedido_id']}")


def rodar(nivel: int):
    config = RETRY_TOPICS[nivel - 1]
    meu_topic = config["topic"]
    espera = config["espera_segundos"]

    consumer = KafkaConsumer(
        meu_topic,
        bootstrap_servers=KAFKA_BROKER,
        group_id=f"estoque-retry-{nivel}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Retry nivel {nivel} iniciado | topic: {meu_topic} | espera: {espera}s\n")

    for msg in consumer:
        envelope = msg.value
        pedido = envelope["payload"]
        tentativa = envelope["tentativa"] + 1
        pid = pedido.get("pedido_id", "?")

        print(f"[{meu_topic}] {pid} | aguardando {espera}s...")
        time.sleep(espera)
        print(f"tentativa {tentativa} -> {pid}")

        try:
            processar_reserva(pedido)
            consumer.commit()
            print(f"  resolvido no retry-{nivel}\n")

        except Exception as e:
            envelope["historico_erros"].append({
                "tentativa": tentativa,
                "tipo": type(e).__name__,
                "erro": str(e),
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            })
            envelope["tentativa"] = tentativa

            proximo = proximo_retry(tentativa)

            if proximo:
                publicar_retry(producer, envelope, proximo)
                print(f"  falhou -> avanca para o proximo nivel\n")
            else:
                publicar_dlq(producer, envelope, e)
                print(f"  esgotou retries -> DLQ\n")

            consumer.commit()


if __name__ == "__main__":
    nivel_arg = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    rodar(nivel_arg)