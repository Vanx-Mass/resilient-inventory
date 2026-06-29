"""
Setup do banco SQLite e funcoes de acesso ao estoque.

A funcao reservar_item() e o coracao da solucao de concorrencia:
usa UPDATE...WHERE atomico para nunca deixar o estoque ir a negativo,
mesmo com multiplos consumers tentando reservar o mesmo item ao mesmo
tempo.
"""

import sqlite3
from contextlib import contextmanager

from src.config import DATABASE_PATH


def get_connection():
    conn = sqlite3.connect(DATABASE_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


@contextmanager
def conexao():
    conn = get_connection()
    try:
        yield conn
    finally:
        conn.close()


def criar_tabelas():
    with conexao() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS estoque (
                produto TEXT PRIMARY KEY,
                quantidade INTEGER NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS reservas (
                pedido_id TEXT PRIMARY KEY,
                produto TEXT,
                usuario TEXT,
                status TEXT,
                criado_em TEXT
            )
        """)
        conn.commit()

                # dentro de criar_tabelas(), adicionar:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pagamentos (
                pedido_id TEXT PRIMARY KEY,
                usuario TEXT,
                total REAL,
                status TEXT,
                processado_em TEXT
            )
        """)

# nova função, junto de registrar_reserva():
def registrar_pagamento(pedido_id: str, usuario: str, total: float, status: str, processado_em: str):
    with conexao() as conn:
        conn.execute("""
            INSERT INTO pagamentos (pedido_id, usuario, total, status, processado_em)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(pedido_id) DO UPDATE SET status = excluded.status
        """, (pedido_id, usuario, total, status, processado_em))
        conn.commit()

def popular_estoque_inicial(itens: dict):
    """itens = {'Monitor': 1, 'Teclado': 50, ...}"""
    with conexao() as conn:
        for produto, qtd in itens.items():
            conn.execute("""
                INSERT INTO estoque (produto, quantidade)
                VALUES (?, ?)
                ON CONFLICT(produto) DO UPDATE SET quantidade = excluded.quantidade
            """, (produto, qtd))
        conn.commit()


def consultar_estoque(produto: str):
    with conexao() as conn:
        row = conn.execute(
            "SELECT quantidade FROM estoque WHERE produto = ?", (produto,)
        ).fetchone()
        return row["quantidade"] if row else None


def reservar_item(produto: str, quantidade: int = 1) -> bool:
    """
    Reserva atomicamente uma quantidade do produto.
    Retorna True se conseguiu reservar, False se nao havia estoque suficiente.

    O WHERE quantidade >= ? dentro do UPDATE e o que garante atomicidade:
    o banco so aplica a alteracao se a condicao ainda for verdadeira no
    momento exato da escrita, resolvendo a race condition entre consumers
    concorrentes.
    """
    with conexao() as conn:
        cursor = conn.execute("""
            UPDATE estoque
            SET quantidade = quantidade - ?
            WHERE produto = ? AND quantidade >= ?
        """, (quantidade, produto, quantidade))
        conn.commit()
        return cursor.rowcount > 0


def registrar_reserva(pedido_id: str, produto: str, usuario: str, status: str, criado_em: str):
    with conexao() as conn:
        conn.execute("""
            INSERT INTO reservas (pedido_id, produto, usuario, status, criado_em)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(pedido_id) DO UPDATE SET status = excluded.status
        """, (pedido_id, produto, usuario, status, criado_em))
        conn.commit()


if __name__ == "__main__":
    criar_tabelas()
    popular_estoque_inicial({
        "Monitor": 1,
        "Teclado": 50,
        "Mouse": 30,
        "Headset": 25,
    })
    print("Banco inicializado e estoque populado.")
    print("Monitor:", consultar_estoque("Monitor"))