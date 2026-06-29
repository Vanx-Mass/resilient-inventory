"""
Teste de concorrencia -- dispara N pedidos simultaneos para o MESMO
produto com estoque baixo, provando que reservar_item() nunca deixa
o estoque ir a negativo, mesmo sob threads concorrentes.

Roda direto, sem precisar do Kafka ou Redis ativos -- testa so a
funcao de banco isoladamente.
"""

import threading

from src.database import criar_tabelas, popular_estoque_inicial, reservar_item, consultar_estoque


def disparar_reservas_concorrentes(produto: str, n_tentativas: int):
    resultados = []
    lock = threading.Lock()

    def tentar(i):
        sucesso = reservar_item(produto, 1)
        with lock:
            resultados.append((i, sucesso))

    threads = [threading.Thread(target=tentar, args=(i,)) for i in range(n_tentativas)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    return resultados


if __name__ == "__main__":
    criar_tabelas()
    popular_estoque_inicial({"Monitor": 1})

    print("Estoque inicial de Monitor:", consultar_estoque("Monitor"))
    print("\nDisparando 5 reservas simultaneas para 1 unico Monitor...\n")

    resultados = disparar_reservas_concorrentes("Monitor", 5)

    sucessos = sum(1 for _, ok in resultados if ok)
    falhas = sum(1 for _, ok in resultados if not ok)

    for i, ok in sorted(resultados):
        status = "reservou" if ok else "sem estoque"
        print(f"  thread {i}: {status}")

    print(f"\nsucessos: {sucessos} | falhas: {falhas}")
    print("estoque final:", consultar_estoque("Monitor"))

    assert sucessos == 1, "ERRO: mais de uma thread conseguiu reservar o mesmo item!"
    assert consultar_estoque("Monitor") == 0, "ERRO: estoque final deveria ser 0!"
    print("\nteste passou: nenhuma race condition detectada.")