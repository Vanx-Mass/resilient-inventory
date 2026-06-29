"""
Consumer de relatorio -- consumer group independente, agrega metricas
em tempo real usando um Sorted Set do Redis (aula 16): ranking de
quanto cada usuario gastou, atualizado incrementalmente a cada pedido
que chega, sem precisar reprocessar o historico inteiro.
"""

import json

from kafka import KafkaConsumer
import redis

from src.config import KAFKA_BROKER, TOPIC_PRINCIPAL, REDIS_HOST, REDIS_PORT


r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

CHAVE_RANKING = "relatorio:ranking_usuarios"
CHAVE_TOTAL_PEDIDOS = "relatorio:total_pedidos"


def atualizar_relatorio(pedido: dict):
    usuario = pedido["usuario"]["id"]
    total = pedido.get("total", 0.0)

    pipe = r.pipeline()
    pipe.zincrby(CHAVE_RANKING, total, usuario)   # soma ao total do usuario
    pipe.incr(CHAVE_TOTAL_PEDIDOS)                # contador geral de pedidos
    pipe.execute()

    novo_total = r.zscore(CHAVE_RANKING, usuario)
    print(f"  relatorio atualizado: {usuario} | "
          f"pedido {pedido['pedido_id']} | total acumulado: R${novo_total:.2f}")


def exibir_ranking(top_n: int = 5):
    ranking = r.zrevrange(CHAVE_RANKING, 0, top_n - 1, withscores=True)
    total_pedidos = r.get(CHAVE_TOTAL_PEDIDOS) or 0
    print(f"\nranking parcial | total de pedidos processados: {total_pedidos}")
    for i, (usuario, valor) in enumerate(ranking, start=1):
        print(f"  {i}o {usuario}: R${valor:.2f}")
    print()


def rodar():
    consumer = KafkaConsumer(
        TOPIC_PRINCIPAL,
        bootstrap_servers=KAFKA_BROKER,
        group_id="relatorio-service",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Consumer de relatorio iniciado | topic: {TOPIC_PRINCIPAL}\n")

    contador = 0
    for msg in consumer:
        pedido = msg.value
        print(f"recebido: {pedido.get('pedido_id')} | offset {msg.offset}")
        try:
            atualizar_relatorio(pedido)
            consumer.commit()
            contador += 1
            if contador % 5 == 0:
                exibir_ranking()
        except Exception as e:
            print(f"  erro ao atualizar relatorio: {e}")
            consumer.commit()


if __name__ == "__main__":
    rodar()