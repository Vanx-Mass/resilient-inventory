"""
Consumer de pagamento -- consumer group independente do estoque e
do email, protegido por um Circuit Breaker com estado compartilhado
no Redis.

O Circuit Breaker simula um processador de pagamento externo instavel.
Diferente do circuit breaker em memoria local (aula 2), aqui o estado
(CLOSED/OPEN) fica no Redis -- se voce subir multiplas instancias
desse consumer, todas compartilham o mesmo estado: se uma instancia
detectar que o processador externo esta fora, as outras sabem
imediatamente, sem precisar descobrir sozinhas.
"""

import json
import time
import random

from kafka import KafkaConsumer
import redis

from src.config import (
    KAFKA_BROKER, TOPIC_PRINCIPAL,
    REDIS_HOST, REDIS_PORT,
    CB_LIMITE_FALHAS, CB_TEMPO_ESPERA,
)
from src.database import registrar_pagamento


r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


class CircuitBreakerRedis:
    def __init__(self, nome: str, limite_falhas: int, tempo_espera: int):
        self.nome = nome
        self.limite_falhas = limite_falhas
        self.tempo_espera = tempo_espera
        self.chave_falhas = f"cb:{nome}:falhas"
        self.chave_estado = f"cb:{nome}:estado"

    def estado(self) -> str:
        return r.get(self.chave_estado) or "CLOSED"

    def pode_chamar(self) -> bool:
        return self.estado() != "OPEN"

    def registrar_sucesso(self):
        r.delete(self.chave_falhas)
        r.set(self.chave_estado, "CLOSED")

    def registrar_falha(self):
        falhas = r.incr(self.chave_falhas)
        if falhas >= self.limite_falhas:
            r.set(self.chave_estado, "OPEN", ex=self.tempo_espera)
            print(f"  circuit breaker '{self.nome}' ABERTO ({falhas} falhas)")


cb = CircuitBreakerRedis(
    "processador-pagamento-externo",
    limite_falhas=CB_LIMITE_FALHAS,
    tempo_espera=CB_TEMPO_ESPERA,
)


def chamar_processador_externo(pedido: dict) -> bool:
    """Simula um processador de pagamento externo instavel (ex: gateway)."""
    time.sleep(0.1)
    return random.random() > 0.4  # 60% de chance de aprovar


def processar_pagamento(pedido: dict):
    if not cb.pode_chamar():
        raise Exception(f"circuit aberto -- processador bloqueado temporariamente")

    aprovado = chamar_processador_externo(pedido)

    if not aprovado:
        cb.registrar_falha()
        raise ConnectionError("processador externo recusou ou falhou")

    cb.registrar_sucesso()

    registrar_pagamento(
        pedido_id=pedido["pedido_id"],
        usuario=pedido["usuario"]["id"],
        total=pedido.get("total", 0.0),
        status="aprovado",
        processado_em=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )
    print(f"  pagamento aprovado: {pedido['pedido_id']} | R${pedido.get('total', 0.0):.2f}")


def rodar():
    consumer = KafkaConsumer(
        TOPIC_PRINCIPAL,
        bootstrap_servers=KAFKA_BROKER,
        group_id="pagamento-service",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Consumer de pagamento iniciado | topic: {TOPIC_PRINCIPAL}\n")

    for msg in consumer:
        pedido = msg.value
        print(f"recebido: {pedido.get('pedido_id')} | offset {msg.offset} | "
              f"circuit: {cb.estado()}")
        try:
            processar_pagamento(pedido)
            consumer.commit()
        except Exception as e:
            print(f"  pagamento recusado: {e}")
            consumer.commit()  # nao reentra em loop -- decisao de negocio, nao falha de infra


if __name__ == "__main__":
    rodar()