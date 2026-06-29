"""
Reinjector -- le mensagens da DLQ, pergunta se deve reprocessar
(dando a chance de corrigir o payload antes) e republica no topic
principal.
"""

import json

from kafka import KafkaConsumer, KafkaProducer

from src.config import KAFKA_BROKER, TOPIC_DLQ, TOPIC_PRINCIPAL


def rodar():
    dlq_consumer = KafkaConsumer(
        TOPIC_DLQ,
        bootstrap_servers=KAFKA_BROKER,
        group_id="dlq-reinjector",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print("Reinjector iniciado")
    print(f"Lendo DLQ e reinjetando em '{TOPIC_PRINCIPAL}'\n")

    reinjetados = 0

    for msg in dlq_consumer:
        env = msg.value
        pedido = env["payload"]
        pid = pedido.get("pedido_id", "?")

        # Ponto de correcao manual: ajuste o payload aqui se necessario
        # antes de reinjetar, ex:
        # if not isinstance(pedido.get("quantidade"), int):
        #     pedido["quantidade"] = 1

        confirm = input(f"reinjetar {pid} | produto: {pedido.get('produto')} "
                         f"| quantidade: {pedido.get('quantidade')}? [s/n] ")

        if confirm.lower() == "s":
            producer.send(TOPIC_PRINCIPAL, value=pedido)
            producer.flush()
            dlq_consumer.commit()
            reinjetados += 1
            print(f"  {pid} reinjetado\n")
        else:
            dlq_consumer.commit()
            print(f"  {pid} ignorado\n")

    print(f"\nreinjecao concluida | {reinjetados} pedidos reinjetados")


if __name__ == "__main__":
    rodar()