"""
Configuracoes centralizadas do projeto.
Le variaveis do .env (ou usa valores padrao se nao existir).
"""

import os
from dotenv import load_dotenv

load_dotenv()

# --- Kafka ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

TOPIC_PRINCIPAL = "pedidos"

RETRY_TOPICS = [
    {"topic": "pedidos.retry.1", "espera_segundos": int(os.getenv("RETRY_1_ESPERA", 10))},
    {"topic": "pedidos.retry.2", "espera_segundos": int(os.getenv("RETRY_2_ESPERA", 30))},
    {"topic": "pedidos.retry.3", "espera_segundos": int(os.getenv("RETRY_3_ESPERA", 60))},
]

TOPIC_DLQ = "pedidos.dlq"
TOPIC_ESTOQUE_OK = "estoque.ok"

# --- Redis ---
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
DEDUP_TTL = int(os.getenv("DEDUP_TTL", 86400))

# --- Banco de dados ---
DATABASE_PATH = os.getenv("DATABASE_PATH", "estoque.db")

# --- Circuit Breaker (consumer de pagamento) ---
CB_LIMITE_FALHAS = int(os.getenv("CB_LIMITE_FALHAS", 3))
CB_TEMPO_ESPERA = int(os.getenv("CB_TEMPO_ESPERA", 15))