-- ============================================================
-- FinFlow Pipeline — Tabelas analíticas de cotações financeiras
-- ============================================================

-- Tabela principal: cotações diárias (snapshot idempotente)
CREATE TABLE IF NOT EXISTS cotacoes_snapshot (
    id              SERIAL PRIMARY KEY,
    ticker          VARCHAR(20)   NOT NULL,
    data_pregao     DATE          NOT NULL,
    abertura        NUMERIC(12,4),
    maxima          NUMERIC(12,4),
    minima          NUMERIC(12,4),
    fechamento      NUMERIC(12,4) NOT NULL,
    volume          BIGINT,
    updated_at      TIMESTAMP     DEFAULT NOW(),
    CONSTRAINT uq_ticker_data UNIQUE (ticker, data_pregao)
);

-- Tabela de indicadores técnicos (snapshot idempotente)
CREATE TABLE IF NOT EXISTS indicadores_tecnicos (
    id              SERIAL PRIMARY KEY,
    ticker          VARCHAR(20)   NOT NULL,
    data_pregao     DATE          NOT NULL,
    sma_20          NUMERIC(12,4),
    sma_50          NUMERIC(12,4),
    ema_9           NUMERIC(12,4),
    rsi_14          NUMERIC(8,4),
    bb_upper        NUMERIC(12,4),
    bb_middle       NUMERIC(12,4),
    bb_lower        NUMERIC(12,4),
    updated_at      TIMESTAMP     DEFAULT NOW(),
    CONSTRAINT uq_indicadores_ticker_data UNIQUE (ticker, data_pregao)
);

-- Tabela de alertas gerados
CREATE TABLE IF NOT EXISTS alertas (
    id              SERIAL PRIMARY KEY,
    ticker          VARCHAR(20)   NOT NULL,
    data_pregao     DATE          NOT NULL,
    tipo_alerta     VARCHAR(50)   NOT NULL,
    descricao       TEXT          NOT NULL,
    valor_atual     NUMERIC(12,4),
    gerado_em       TIMESTAMP     DEFAULT NOW()
);

-- Tabela de histórico de execuções do pipeline
CREATE TABLE IF NOT EXISTS pipeline_execucoes (
    id              SERIAL PRIMARY KEY,
    dag_run_id      VARCHAR(200)  NOT NULL,
    execution_date  DATE          NOT NULL,
    tickers         TEXT,
    status          VARCHAR(20)   NOT NULL,
    registros_processados INT     DEFAULT 0,
    alertas_gerados INT           DEFAULT 0,
    iniciado_em     TIMESTAMP     DEFAULT NOW(),
    finalizado_em   TIMESTAMP
);

-- Índices para performance
CREATE INDEX IF NOT EXISTS idx_cotacoes_ticker ON cotacoes_snapshot (ticker);
CREATE INDEX IF NOT EXISTS idx_cotacoes_data ON cotacoes_snapshot (data_pregao);
CREATE INDEX IF NOT EXISTS idx_indicadores_ticker ON indicadores_tecnicos (ticker);
CREATE INDEX IF NOT EXISTS idx_alertas_ticker ON alertas (ticker);
CREATE INDEX IF NOT EXISTS idx_alertas_data ON alertas (data_pregao);
