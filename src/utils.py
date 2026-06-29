"""
Funcoes compartilhadas entre os consumers: roteamento de retry e DLQ.
"""

import time

from src.config import RETRY_TOPICS, TOPIC_DLQ


def proximo_retry(tentativa_atual: int) -> str | None:
    indice = tentativa_atual - 1
    if indice < len(RETRY_TOPICS):
        return RETRY_TOPICS[indice]["topic"]
    return None


def publicar_retry(producer, envelope: dict, proximo_topic: str):
    producer.send(proximo_topic, value=envelope)
    producer.flush()
    print(f"  -> {proximo_topic} | tentativa {envelope['tentativa']}")


def publicar_dlq(producer, envelope: dict, erro: Exception):
    envelope["erro_final"] = {
        "tipo": type(erro).__name__,
        "mensagem": str(erro),
        "timestamp_dlq": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    producer.send(TOPIC_DLQ, value=envelope)
    producer.flush()
    print(f"  -> DLQ | erro: {erro}")