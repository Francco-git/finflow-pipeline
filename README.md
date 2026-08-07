# FinFlow Pipeline 📈

Pipeline de dados financeiros que coleta cotações de ações da B3 via Yahoo Finance, calcula indicadores técnicos (SMA, EMA, RSI, Bollinger Bands) e gera alertas automáticos — orquestrado pelo **Apache Airflow** e persistido no **PostgreSQL**.

---

## 🏗️ Arquitetura

```
[Yahoo Finance API]
        │
        ▼ (Fan-out por ticker)
┌──────────────────────────────────────────────────┐
│  iniciar_execucao                                │
│       │                                          │
│  ┌────┴────────────────────────────────┐         │
│  │  Por ticker (PETR4, VALE3, ITUB4,  │         │
│  │            BBDC4, ABEV3):           │         │
│  │                                     │         │
│  │  buscar_cotacoes                    │         │
│  │       │  (retry + exponential backoff)        │
│  │  salvar_cotacoes                    │         │
│  │       │  (idempotente: UPSERT)      │         │
│  │  calcular_indicadores               │         │
│  │       │  (SMA20, SMA50, EMA9,       │         │
│  │       │   RSI14, Bollinger Bands)   │         │
│  │  verificar_alertas                  │         │
│  └─────────────────────────────────────┘         │
│       │                                          │
│  consolidar_e_finalizar  (Fan-in)                │
└──────────────────────────────────────────────────┘
        │
        ▼
   [PostgreSQL]
   cotacoes_snapshot       (idempotente)
   indicadores_tecnicos    (idempotente)
   alertas                 (append)
   pipeline_execucoes      (histórico)
```

### Indicadores calculados

| Indicador | Período | Descrição |
|-----------|---------|-----------|
| **SMA 20** | 20 dias | Média Móvel Simples — tendência de curto prazo |
| **SMA 50** | 50 dias | Média Móvel Simples — tendência de médio prazo |
| **EMA 9** | 9 dias | Média Móvel Exponencial — mais reativa a variações recentes |
| **RSI 14** | 14 dias | Relative Strength Index — identifica sobrecompra/sobrevenda |
| **Bollinger Bands** | 20 dias, 2σ | Bandas de volatilidade — identifica rompimentos de preço |

### Alertas gerados automaticamente

| Alerta | Condição |
|--------|----------|
| RSI_SOBRECOMPRADO | RSI > 70 |
| RSI_SOBREVENDIDO | RSI < 30 |
| ACIMA_BB_SUPERIOR | Preço > Bollinger Band superior |
| ABAIXO_BB_INFERIOR | Preço < Bollinger Band inferior |

---

## 🚀 Como rodar

### Pré-requisitos
- Docker Desktop instalado e rodando
- Docker Compose v2+

### 1. Clone o repositório
```bash
git clone https://github.com/Francco-git/finflow-pipeline.git
cd finflow-pipeline
```

### 2. Crie a pasta de logs com permissão
```bash
mkdir -p logs && chmod 777 logs
```

### 3. Suba os serviços
```bash
docker compose up -d
```

O serviço `airflow-init` executa automaticamente:
- Migrate do banco de dados
- Criação do usuário `admin / admin`
- Criação da Connection `postgres_finflow`

### 4. Aguarde a inicialização (~2-3 minutos)
```bash
docker compose ps
```

### 5. Acesse o Airflow
```
URL:   http://localhost:8080
User:  admin
Pass:  admin
```

### 6. Execute o pipeline
No painel do Airflow, ative o DAG `finflow_pipeline` e clique em **Trigger DAG** para rodar manualmente, ou aguarde o agendamento automático (seg-sex às 18:00 BRT).

### 7. Verifique os dados no PostgreSQL
```bash
# Cotações
docker exec -it finflow_postgres psql -U airflow -d airflow \
  -c "SELECT ticker, data_pregao, fechamento FROM cotacoes_snapshot ORDER BY data_pregao DESC LIMIT 10;"

# Indicadores
docker exec -it finflow_postgres psql -U airflow -d airflow \
  -c "SELECT ticker, data_pregao, rsi_14, sma_20 FROM indicadores_tecnicos ORDER BY data_pregao DESC LIMIT 10;"

# Alertas
docker exec -it finflow_postgres psql -U airflow -d airflow \
  -c "SELECT * FROM alertas ORDER BY gerado_em DESC LIMIT 10;"
```

---

## 📋 Requisitos mínimos do pipeline

| Requisito | Implementação |
|-----------|--------------|
| **Agendamento** | Cron `0 18 * * 1-5` — seg-sex às 18:00 BRT |
| **Resiliência** | Retry com exponential backoff + `on_failure_callback`, `on_retry_callback`, `on_success_callback` |
| **Idempotência** | `INSERT ... ON CONFLICT DO UPDATE` em todas as tabelas |
| **Modularidade** | TaskFlow API (`@dag`, `@task`) — cada etapa é uma função independente |
| **Persistência** | PostgreSQL via `PostgresHook` — 4 tabelas analíticas |
| **Observabilidade** | UI do Airflow em `http://localhost:8080` |

---

## 🔧 Decisões técnicas

**Por que Airflow e não Prefect?**
O Airflow foi escolhido por sua maturidade no ecossistema de dados, suporte robusto ao agendamento via cron e pela TaskFlow API que permite definir pipelines como código Python puro com dependências implícitas via `return`.

**Por que Yahoo Finance?**
A API `yfinance` é gratuita, sem autenticação, e retorna dados históricos de qualidade suficiente para fins analíticos — ideal para um pipeline dockerizado sem dependência de chaves de API externas.

**Por que UPSERT (idempotência)?**
O uso de `INSERT ... ON CONFLICT DO UPDATE` garante que re-execuções do pipeline (por falha ou reprocessamento) não geram duplicatas, mantendo os dados consistentes.

**Por que Fan-out por ticker?**
Cada ticker é processado em uma chain de tasks independente, permitindo paralelismo e isolamento de falhas — se um ticker falhar, os demais continuam sendo processados.

---

## 📁 Estrutura do projeto

```
finflow-pipeline/
├── dags/
│   └── finflow_pipeline.py     # DAG principal
├── sql/
│   └── init.sql                # DDL das tabelas analíticas
├── logs/                       # Logs do Airflow (gerado em runtime)
├── plugins/                    # Plugins customizados
├── config/                     # Configurações extras
├── docker-compose.yml          # Orquestração dos serviços
└── README.md
```

---

## 🗂️ Tabelas analíticas

| Tabela | Tipo | Descrição |
|--------|------|-----------|
| `cotacoes_snapshot` | Idempotente | Cotações diárias (OHLCV) por ticker |
| `indicadores_tecnicos` | Idempotente | SMA, EMA, RSI, Bollinger Bands por ticker |
| `alertas` | Append | Alertas gerados por condições técnicas |
| `pipeline_execucoes` | Histórico | Registro de cada execução do pipeline |

---

## 🔧 Serviços Docker

| Serviço | Porta | Descrição |
|---------|-------|-----------|
| `airflow-webserver` | 8080 | Interface web do Airflow |
| `airflow-scheduler` | — | Agendador das DAGs |
| `postgres` | 5432 | Banco de dados (Airflow metadata + analítica) |
| `airflow-init` | — | Inicialização única (roda e encerra) |

---

## 🎬 Vídeo Pitch

https://drive.google.com/file/d/12fxzTJTYfsxKtAMH9WRkacTBtUyBRpSu/view?usp=drive_link

---

## 👤 Autor

**Francco La Femina**
GitHub: [@Francco-git](https://github.com/Francco-git)
