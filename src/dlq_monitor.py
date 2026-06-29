"""
Monitor da DLQ -- consumer dedicado so para observar e exibir
mensagens que esgotaram todos os retries, com o historico completo
de erros para facilitar o diagnostico.
"""

import json

from kafka import KafkaConsumer

from src.config import KAFKA_BROKER, TOPIC_DLQ


def rodar():
    consumer = KafkaConsumer(
        TOPIC_DLQ,
        bootstrap_servers=KAFKA_BROKER,
        group_id="dlq-monitor",
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print("DLQ monitor iniciado\n")
    print("=" * 60)

    for msg in consumer:
        env = msg.value
        pedido = env["payload"]
        historico = env.get("historico_erros", [])
        erro_final = env.get("erro_final", {})

        print(f"\nmensagem na DLQ")
        print(f"  pedido:     {pedido.get('pedido_id')}")
        print(f"  produto:    {pedido.get('produto')}")
        print(f"  usuario:    {pedido.get('usuario', {}).get('id')}")
        print(f"  tentativas: {len(historico)}")
        print(f"  historico de erros:")
        for h in historico:
            print(f"    [{h['tentativa']}] {h['tipo']}: {h['erro']} @ {h['timestamp']}")
        print(f"  erro final: {erro_final.get('mensagem')}")
        print(f"  payload:    {json.dumps(pedido, ensure_ascii=False)}")
        print("-" * 60)


if __name__ == "__main__":
    rodar()