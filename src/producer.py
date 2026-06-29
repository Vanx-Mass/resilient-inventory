"""
Producer de pedidos.

Gera pedidos normais e, de proposito, alguns pedidos concorrentes
disputando o mesmo item com estoque baixo (ex: Monitor, qtd=1) para
provar que o sistema resolve a race condition.
""" 

import json
import time
import random

from kafka import KafkaProducer

from src.config import KAFKA_BROKER, TOPIC_PRINCIPAL


def criar_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        acks="all",
        enable_idempotence=True,
        retries=3,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def _timestamp():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def gerar_pedido(pedido_id: int, usuario: str, produto: str, quebrado: bool = False) -> dict:
    pedido = {
        "tipo": "pedido_criado",
        "pedido_id": f"PED-{pedido_id:04d}",
        "usuario": {"id": usuario, "email": f"{usuario}@email.com"},
        "produto": produto,
        "quantidade": 1,
        "timestamp": _timestamp(),
    }
    if quebrado:
        pedido["quantidade"] = "muitas"  # poison pill de proposito
    return pedido


def publicar(producer, pedido: dict):
    producer.send(TOPIC_PRINCIPAL, key=pedido["usuario"]["id"], value=pedido) \
        .add_callback(lambda m: print(
            f"  enviado -> {pedido['pedido_id']} | partition {m.partition} offset {m.offset}"
        )) \
        .add_errback(lambda e: print(f"  erro ao enviar: {e}"))


if __name__ == "__main__":
    producer = criar_producer()

    print("Publicando pedidos normais...\n")
    for i in range(1, 6):
        usuario = random.choice(["alice", "bob", "carlos"])
        produto = random.choice(["Teclado", "Mouse", "Headset"])
        pedido = gerar_pedido(i, usuario, produto)
        publicar(producer, pedido)
        time.sleep(0.3)

    producer.flush()

    print("\nPublicando 1 pedido quebrado (poison pill)...\n")
    pedido_quebrado = gerar_pedido(6, "diana", "Teclado", quebrado=True)
    publicar(producer, pedido_quebrado)
    producer.flush()

    print("\nPublicando 3 pedidos concorrentes para o MESMO item (Monitor, estoque=1)...\n")
    for i in range(7, 10):
        pedido = gerar_pedido(i, f"user{i}", "Monitor")
        publicar(producer, pedido)
        # sem sleep aqui -- propositalmente quase simultaneo

PRECOS = {
    "Teclado": 150.00,
    "Mouse": 80.00,
    "Headset": 200.00,
    "Monitor": 900.00,
}

def gerar_pedido(pedido_id: int, usuario: str, produto: str, quebrado: bool = False) -> dict:
    pedido = {
        "tipo": "pedido_criado",
        "pedido_id": f"PED-{pedido_id:04d}",
        "usuario": {"id": usuario, "email": f"{usuario}@email.com"},
        "produto": produto,
        "quantidade": 1,
        "total": PRECOS.get(produto, 100.00),
        "timestamp": _timestamp(),
    }
    if quebrado:
        pedido["quantidade"] = "muitas"
    return pedido

    producer.flush()
    print("\nTodos os pedidos publicados.")