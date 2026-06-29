# 📦 Kafka Stock Reservation

> Microsserviço orientado a eventos com Kafka, Redis e SQLite que resolve o problema clássico de overselling em e-commerce sob concorrência real.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.4-black)
![Redis](https://img.shields.io/badge/Redis-7-red)
![SQLite](https://img.shields.io/badge/SQLite-3-lightgrey)
![Docker](https://img.shields.io/badge/Docker-ready-blue)
![Architecture](https://img.shields.io/badge/architecture-event--driven-orange)

---

## 📌 Sobre

Sistema de reserva de estoque construído com Apache Kafka. Quatro consumer groups independentes reagem ao mesmo evento de pedido — estoque, email, pagamento e relatório — sem nenhum saber que os outros existem (arquitetura *event-driven choreography*). O projeto aplica padrões usados em sistemas distribuídos de produção: reserva atômica para resolver race conditions, deduplicação via Redis, retry com backoff em três níveis, Dead Letter Queue com histórico completo de erros e circuit breaker distribuído.

---

## ✅ Funcionalidades

- [x] Reserva atômica de estoque (`UPDATE ... WHERE qtd >= ?`) — nunca permite estoque negativo sob concorrência
- [x] Quatro consumer groups independentes lendo o mesmo evento (estoque, email, pagamento, relatório)
- [x] Deduplicação de eventos via Redis (`SET NX` + TTL)
- [x] Retry automático em 3 níveis com backoff (10s / 30s / 60s) sem bloquear o consumer principal
- [x] Dead Letter Queue com histórico completo de erros por mensagem
- [x] Reinjeção de mensagens da DLQ após correção
- [x] Circuit Breaker distribuído via Redis no consumer de pagamento
- [x] Ranking de métricas em tempo real com Sorted Set do Redis
- [x] Teste automatizado de concorrência (múltiplas threads disputando o mesmo item)
- [x] Dockerizado com Docker Compose (Kafka + Zookeeper + Redis)

---

## 🛠️ Tecnologias

- **Python 3.11**
- **Apache Kafka** — barramento de eventos
- **Redis** — deduplicação, circuit breaker distribuído, ranking (Sorted Set)
- **SQLite** — persistência e reserva atômica de estoque
- **kafka-python** — cliente Kafka
- **Docker + Docker Compose** — Kafka, Zookeeper e Redis

---

## 🏗️ Decisões Técnicas

**SQLite com `UPDATE ... WHERE` atômico** — a condição `WHERE quantidade >= ?` dentro do próprio `UPDATE` é avaliada atomicamente pelo banco. De duas reservas concorrentes para o último item, só uma consegue — a outra recebe `rowcount = 0` e segue para o fluxo de retry, sem nunca corromper o estoque.

**Quatro consumer groups, um único evento** — o producer publica o pedido uma única vez no topic `pedidos`. Estoque, email, pagamento e relatório o consomem de forma totalmente desacoplada, cada um com seu próprio `group_id`. Isso é o que diferencia uma arquitetura orientada a eventos real de um worker processando uma fila.

**Retry com topics separados, não com `sleep` inline** — o consumer principal nunca dorme esperando backoff. Ao falhar, ele publica a mensagem num topic de retry e segue para a próxima. Só os consumers dedicados ao retry esperam (10s → 30s → 60s), sem impactar o fluxo principal.

**Circuit Breaker com estado no Redis, não em memória local** — o consumer de pagamento guarda o estado (`CLOSED`/`OPEN`) como chave Redis. Se você subir múltiplas instâncias do consumer, todas compartilham o mesmo estado: uma falha detectada por uma instância protege todas as outras imediatamente.

**Resiliência proporcional ao risco** — só o consumer de estoque tem retry e DLQ completos, porque é o único disputando um recurso finito. Email e relatório são intencionalmente mais simples: nem todo serviço precisa do mesmo nível de proteção.

---

## ▶️ Como Rodar Localmente

### Pré-requisitos
- Python 3.11+
- Docker e Docker Compose instalados

### Passo a passo

```bash
# 1. Clone o repositório
git clone https://github.com/seu-usuario/kafka-stock-reservation.git
cd kafka-stock-reservation

# 2. Instale as dependências
pip install -r requirements.txt

# 3. Crie o .env baseado no exemplo
cp .env.example .env

# 4. Suba Kafka, Zookeeper e Redis
docker-compose up -d

# 5. Crie os topics
docker exec -it kafka-stock-reservation-kafka-1 kafka-topics --create --topic pedidos --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
docker exec -it kafka-stock-reservation-kafka-1 kafka-topics --create --topic pedidos.retry.1 --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
docker exec -it kafka-stock-reservation-kafka-1 kafka-topics --create --topic pedidos.retry.2 --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
docker exec -it kafka-stock-reservation-kafka-1 kafka-topics --create --topic pedidos.retry.3 --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
docker exec -it kafka-stock-reservation-kafka-1 kafka-topics --create --topic pedidos.dlq --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists

# 6. Inicialize o banco e popule o estoque
python -m src.database
```

---

## 🔑 Variáveis de Ambiente

| Variável | Descrição |
|----------|-----------|
| `KAFKA_BROKER` | Endereço do broker Kafka |
| `REDIS_HOST` | Host do Redis |
| `REDIS_PORT` | Porta do Redis |
| `DATABASE_PATH` | Caminho do arquivo SQLite |
| `RETRY_1_ESPERA` | Espera em segundos no nível 1 de retry |
| `RETRY_2_ESPERA` | Espera em segundos no nível 2 de retry |
| `RETRY_3_ESPERA` | Espera em segundos no nível 3 de retry |
| `DEDUP_TTL` | TTL da chave de deduplicação no Redis |
| `CB_LIMITE_FALHAS` | Falhas até o circuit breaker abrir |
| `CB_TEMPO_ESPERA` | Tempo que o circuit breaker fica aberto |

---

## 📡 Arquitetura de Eventos

```
                       topic: pedidos
                             │
        ┌──────────┬─────────┼─────────┬──────────┐
        │          │         │         │          │
   [estoque]   [email]  [pagamento] [relatorio]
        │
   sucesso / falha
        │
   pedidos.retry.1 (10s) → pedidos.retry.2 (30s) → pedidos.retry.3 (60s) → pedidos.dlq
```

| Consumer | group_id | Resiliência |
|----------|----------|-------------|
| `consumer_principal.py` | `estoque-service` | Retry (3 níveis) + DLQ + deduplicação |
| `consumer_email.py` | `email-service` | Simples — falha não bloqueia o fluxo |
| `consumer_pagamento.py` | `pagamento-service` | Circuit Breaker distribuído via Redis |
| `consumer_relatorio.py` | `relatorio-service` | Sorted Set, atualização incremental |

---

## 🐳 Docker

```bash
# Subir Kafka + Zookeeper + Redis
docker-compose up -d

# Ver containers ativos
docker ps

# Parar tudo
docker-compose down
```

---

## ▶️ Rodando o Sistema Completo

Abra **9 terminais** na raiz do projeto:

```bash
# 1 — monitor da DLQ (sobe primeiro)
python -m src.dlq_monitor

# 2, 3, 4 — consumers de retry
python -m src.consumer_retry 1
python -m src.consumer_retry 2
python -m src.consumer_retry 3

# 5, 6, 7, 8 — os 4 consumer groups independentes
python -m src.consumer_principal
python -m src.consumer_email
python -m src.consumer_pagamento
python -m src.consumer_relatorio

# 9 — por último, publica os pedidos
python -m src.producer
```

O producer publica pedidos normais, um pedido com dado inválido (poison pill) e três pedidos concorrentes disputando o último item de estoque — prova em tempo real a resolução da race condition.

### Reprocessar mensagens da DLQ

```bash
python -m src.reinjector
```

---

## 🧪 Testes

```bash
python -m tests.teste_concorrencia
```

Dispara 5 threads simultâneas tentando reservar 1 único item de estoque e valida que exatamente uma consegue, sem que o estoque fique negativo. Roda isoladamente, sem precisar de Kafka ou Redis ativos.

---

## 📁 Estrutura do Projeto

```
kafka-stock-reservation/
├── src/
│   ├── config.py
│   ├── utils.py
│   ├── database.py
│   ├── producer.py
│   ├── consumer_principal.py
│   ├── consumer_email.py
│   ├── consumer_pagamento.py
│   ├── consumer_relatorio.py
│   ├── consumer_retry.py
│   ├── dlq_monitor.py
│   └── reinjector.py
├── tests/
│   └── teste_concorrencia.py
├── docker-compose.yml
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 🚧 O que ficaria diferente em produção real

- **SQLite** → **PostgreSQL**, para lidar bem com escritas concorrentes de múltiplos processos em alto volume
- Retry com tempos fixos → adicionar **jitter** (variação aleatória) para evitar retentativas simultâneas
- Processador de pagamento simulado → chamada real a um gateway (Stripe, Mercado Pago)
- `reinjector.py` interativo via terminal → endpoint ou painel administrativo