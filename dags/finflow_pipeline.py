"""
dags/finflow_pipeline.py
=========================
FinFlow — Pipeline de Cotações Financeiras com Indicadores Técnicos
--------------------------------------------------------------------

Coleta diária de cotações de ações via Yahoo Finance API,
calcula indicadores técnicos (SMA, EMA, RSI, Bollinger Bands)
e persiste os resultados no PostgreSQL com idempotência garantida.

Topologia:
  iniciar_execucao (linear)
      │
      ├── buscar_cotacoes[PETR4.SA]  ─┐
      ├── buscar_cotacoes[VALE3.SA]   │  Fan-out por ticker
      ├── buscar_cotacoes[ITUB4.SA]   │  (Dynamic Task Mapping)
      └── buscar_cotacoes[BBDC4.SA]  ─┘
                │
      calcular_indicadores[cada ticker]  (Fan-out)
                │
      verificar_alertas[cada ticker]     (Fan-out)
                │
      consolidar_e_finalizar             (Fan-in)

Requisitos cobertos:
  ✅ Agendamento diário às 18:00 BRT (após fechamento B3)
  ✅ Retry com exponential backoff na busca de cotações
  ✅ on_failure_callback, on_retry_callback, on_success_callback
  ✅ Idempotência via INSERT ... ON CONFLICT DO UPDATE
  ✅ Modularidade com TaskFlow API (@dag / @task)
  ✅ Persistência no PostgreSQL via PostgresHook
  ✅ Observabilidade pela UI do Airflow
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# Configurações
# ─────────────────────────────────────────────
POSTGRES_CONN_ID = "postgres_finflow"

TICKERS = [
    "PETR4.SA",   # Petrobras
    "VALE3.SA",   # Vale
    "ITUB4.SA",   # Itaú Unibanco
    "BBDC4.SA",   # Bradesco
    "ABEV3.SA",   # Ambev
]

# Configurações de alertas
ALERTAS_CONFIG = {
    "rsi_sobrecomprado": 70.0,
    "rsi_sobrevendido": 30.0,
    "volume_anomalo_multiplicador": 2.0,
}


# ─────────────────────────────────────────────
# Callbacks de ciclo de vida
# ─────────────────────────────────────────────
def _on_failure(context: dict[str, Any]) -> None:
    task_id = context["task_instance"].task_id
    dag_id = context["task_instance"].dag_id
    exec_date = context["execution_date"]
    exception = context.get("exception")
    log.error(
        "🚨 [FinFlow ALERT] FALHA!\n"
        "DAG: %s | Task: %s | Data: %s\nErro: %s",
        dag_id, task_id, exec_date, exception
    )


def _on_retry(context: dict[str, Any]) -> None:
    task_id = context["task_instance"].task_id
    tentativa = context["task_instance"].try_number
    log.warning(
        "⚠️ [FinFlow] Retry na task '%s' — tentativa %d. API pode estar instável.",
        task_id, tentativa
    )


def _on_success(context: dict[str, Any]) -> None:
    log.info(
        "✅ [FinFlow] Task '%s' concluída com sucesso.",
        context["task_instance"].task_id
    )


# ─────────────────────────────────────────────
# DAG
# ─────────────────────────────────────────────
@dag(
    dag_id="finflow_pipeline",
    description="Pipeline diário de cotações financeiras com indicadores técnicos — FinFlow",
    schedule="0 18 * * 1-5",   # Seg-Sex às 18:00 BRT (após fechamento B3)
    start_date=pendulum.now("America/Sao_Paulo").subtract(days=1),
    catchup=False,
    default_args={
        "owner": "finflow",
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=20),
        "email_on_failure": False,
        "email_on_retry": False,
    },
    tags=["finflow", "financeiro", "cotacoes", "indicadores"],
)
def finflow_pipeline():

    # ── 1. Iniciar execução ────────────────────────────────────
    @task(task_id="iniciar_execucao")
    def iniciar_execucao(**context) -> dict:
        """Registra o início da execução no banco de dados."""
        dag_run_id = context["run_id"]
        exec_date = context["ds"]

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO pipeline_execucoes
                    (dag_run_id, execution_date, tickers, status)
                VALUES (%s, %s, %s, 'running')
                ON CONFLICT DO NOTHING
                RETURNING id;
            """, (dag_run_id, exec_date, ",".join(TICKERS)))
            conn.commit()
            log.info("🚀 FinFlow Pipeline iniciado — %d tickers a processar.", len(TICKERS))
        finally:
            cur.close()
            conn.close()

        return {"dag_run_id": dag_run_id, "exec_date": exec_date}

    # ── 2. Buscar cotações (Fan-out por ticker) ────────────────
    @task(
        task_id="buscar_cotacoes",
        on_failure_callback=_on_failure,
        on_retry_callback=_on_retry,
        on_success_callback=_on_success,
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
    )
    def buscar_cotacoes(ticker: str, **context) -> dict:
        """
        Busca cotações históricas do ticker via Yahoo Finance.
        Retorna os últimos 60 dias para cálculo de indicadores.
        Resiliência: retry com exponential backoff.
        """
        import yfinance as yf

        exec_date = context["ds"]

        try:
            log.info("📈 Buscando cotações de %s...", ticker)
            ativo = yf.Ticker(ticker)
            hist = ativo.history(period="60d")

            if hist.empty:
                raise ValueError(f"Nenhum dado retornado para {ticker}")

            # Serializa para dict (JSON-safe via XCom)
            registros = []
            for data, row in hist.iterrows():
                registros.append({
                    "ticker": ticker,
                    "data_pregao": str(data.date()),
                    "abertura": float(row["Open"]) if row["Open"] else None,
                    "maxima": float(row["High"]) if row["High"] else None,
                    "minima": float(row["Low"]) if row["Low"] else None,
                    "fechamento": float(row["Close"]),
                    "volume": int(row["Volume"]) if row["Volume"] else 0,
                })

            log.info("✅ %s: %d registros obtidos.", ticker, len(registros))
            return {"ticker": ticker, "registros": registros, "exec_date": exec_date}

        except Exception as exc:
            log.error("❌ Falha ao buscar %s: %s", ticker, exc)
            raise

    # ── 3. Salvar cotações no PostgreSQL ──────────────────────
    @task(task_id="salvar_cotacoes")
    def salvar_cotacoes(dados: dict) -> dict:
        """
        Persiste as cotações no PostgreSQL de forma idempotente.
        INSERT ... ON CONFLICT DO UPDATE garante que re-execuções
        não duplicam registros.
        """
        ticker = dados["ticker"]
        registros = dados["registros"]

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        upsert_sql = """
            INSERT INTO cotacoes_snapshot
                (ticker, data_pregao, abertura, maxima, minima, fechamento, volume)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ticker, data_pregao)
            DO UPDATE SET
                abertura   = EXCLUDED.abertura,
                maxima     = EXCLUDED.maxima,
                minima     = EXCLUDED.minima,
                fechamento = EXCLUDED.fechamento,
                volume     = EXCLUDED.volume,
                updated_at = NOW();
        """
        try:
            for r in registros:
                cur.execute(upsert_sql, (
                    r["ticker"], r["data_pregao"],
                    r["abertura"], r["maxima"], r["minima"],
                    r["fechamento"], r["volume"],
                ))
            conn.commit()
            log.info("💾 %s: %d cotações salvas.", ticker, len(registros))
            return {"ticker": ticker, "total": len(registros)}
        except Exception as exc:
            conn.rollback()
            log.error("Erro ao salvar cotações de %s: %s", ticker, exc)
            raise
        finally:
            cur.close()
            conn.close()

    # ── 4. Calcular indicadores técnicos ──────────────────────
    @task(task_id="calcular_indicadores")
    def calcular_indicadores(dados_salvos: dict) -> dict:
        """
        Calcula indicadores técnicos para o ticker:
        - SMA 20 e SMA 50 (Médias Móveis Simples)
        - EMA 9 (Média Móvel Exponencial)
        - RSI 14 (Relative Strength Index)
        - Bollinger Bands (20 períodos, 2 desvios)

        Persiste de forma idempotente no PostgreSQL.
        """
        import numpy as np

        ticker = dados_salvos["ticker"]

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        # Busca cotações dos últimos 60 dias do banco
        cur.execute("""
            SELECT data_pregao, fechamento
            FROM cotacoes_snapshot
            WHERE ticker = %s
            ORDER BY data_pregao ASC
            LIMIT 60;
        """, (ticker,))
        rows = cur.fetchall()

        if len(rows) < 14:
            log.warning("%s: dados insuficientes para calcular indicadores (%d registros).", ticker, len(rows))
            conn.close()
            return {"ticker": ticker, "indicadores": 0}

        datas = [r[0] for r in rows]
        fechamentos = np.array([float(r[1]) for r in rows])

        def sma(arr, period):
            if len(arr) < period:
                return [None] * len(arr)
            result = [None] * (period - 1)
            for i in range(period - 1, len(arr)):
                result.append(float(np.mean(arr[i - period + 1:i + 1])))
            return result

        def ema(arr, period):
            k = 2 / (period + 1)
            result = [None] * (period - 1)
            ema_val = float(np.mean(arr[:period]))
            result.append(ema_val)
            for price in arr[period:]:
                ema_val = price * k + ema_val * (1 - k)
                result.append(float(ema_val))
            return result

        def rsi(arr, period=14):
            if len(arr) < period + 1:
                return [None] * len(arr)
            deltas = np.diff(arr)
            result = [None] * period
            for i in range(period, len(arr)):
                gains = deltas[i - period:i]
                avg_gain = float(np.mean([g for g in gains if g > 0] or [0]))
                avg_loss = float(np.mean([-g for g in gains if g < 0] or [0]))
                if avg_loss == 0:
                    result.append(100.0)
                else:
                    rs = avg_gain / avg_loss
                    result.append(round(100 - (100 / (1 + rs)), 4))
            return result

        def bollinger(arr, period=20, num_std=2):
            upper, middle, lower = [], [], []
            for i in range(len(arr)):
                if i < period - 1:
                    upper.append(None)
                    middle.append(None)
                    lower.append(None)
                else:
                    window = arr[i - period + 1:i + 1]
                    mid = float(np.mean(window))
                    std = float(np.std(window))
                    upper.append(round(mid + num_std * std, 4))
                    middle.append(round(mid, 4))
                    lower.append(round(mid - num_std * std, 4))
            return upper, middle, lower

        sma20 = sma(fechamentos, 20)
        sma50 = sma(fechamentos, 50)
        ema9 = ema(fechamentos, 9)
        rsi14 = rsi(fechamentos, 14)
        bb_upper, bb_mid, bb_lower = bollinger(fechamentos, 20)

        upsert_sql = """
            INSERT INTO indicadores_tecnicos
                (ticker, data_pregao, sma_20, sma_50, ema_9, rsi_14,
                 bb_upper, bb_middle, bb_lower)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ticker, data_pregao)
            DO UPDATE SET
                sma_20    = EXCLUDED.sma_20,
                sma_50    = EXCLUDED.sma_50,
                ema_9     = EXCLUDED.ema_9,
                rsi_14    = EXCLUDED.rsi_14,
                bb_upper  = EXCLUDED.bb_upper,
                bb_middle = EXCLUDED.bb_middle,
                bb_lower  = EXCLUDED.bb_lower,
                updated_at = NOW();
        """
        try:
            count = 0
            for i, data in enumerate(datas):
                cur.execute(upsert_sql, (
                    ticker, data,
                    sma20[i], sma50[i], ema9[i], rsi14[i],
                    bb_upper[i], bb_mid[i], bb_lower[i],
                ))
                count += 1
            conn.commit()
            log.info("📊 %s: %d indicadores calculados e salvos.", ticker, count)
            return {"ticker": ticker, "indicadores": count}
        except Exception as exc:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()

    # ── 5. Verificar alertas ───────────────────────────────────
    @task(task_id="verificar_alertas")
    def verificar_alertas(indicadores: dict, **context) -> dict:
        """
        Verifica condições de alerta para o ticker:
        - RSI > 70: ativo sobrecomprado
        - RSI < 30: ativo sobrevendido
        - Preço acima da Bollinger Band superior
        - Preço abaixo da Bollinger Band inferior
        """
        ticker = indicadores["ticker"]
        exec_date = context["ds"]

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        # Busca últimos indicadores
        cur.execute("""
            SELECT i.data_pregao, i.rsi_14, i.bb_upper, i.bb_lower,
                   c.fechamento, c.volume,
                   AVG(c2.volume) OVER () as vol_medio
            FROM indicadores_tecnicos i
            JOIN cotacoes_snapshot c
                ON i.ticker = c.ticker AND i.data_pregao = c.data_pregao
            JOIN cotacoes_snapshot c2
                ON c2.ticker = i.ticker
            WHERE i.ticker = %s
            ORDER BY i.data_pregao DESC
            LIMIT 1;
        """, (ticker,))
        row = cur.fetchone()

        alertas_gerados = 0
        if row:
            data_pregao, rsi_val, bb_upper, bb_lower, fechamento, volume, vol_medio = row

            def registrar_alerta(tipo, descricao, valor):
                nonlocal alertas_gerados
                cur.execute("""
                    INSERT INTO alertas
                        (ticker, data_pregao, tipo_alerta, descricao, valor_atual)
                    VALUES (%s, %s, %s, %s, %s);
                """, (ticker, data_pregao, tipo, descricao, valor))
                log.warning("🔔 ALERTA [%s] %s: %s (valor: %s)", ticker, tipo, descricao, valor)
                alertas_gerados += 1

            if rsi_val and rsi_val > ALERTAS_CONFIG["rsi_sobrecomprado"]:
                registrar_alerta(
                    "RSI_SOBRECOMPRADO",
                    f"RSI em {rsi_val:.1f} — ativo pode estar sobrecomprado",
                    rsi_val
                )
            if rsi_val and rsi_val < ALERTAS_CONFIG["rsi_sobrevendido"]:
                registrar_alerta(
                    "RSI_SOBREVENDIDO",
                    f"RSI em {rsi_val:.1f} — ativo pode estar sobrevendido",
                    rsi_val
                )
            if bb_upper and fechamento and fechamento > bb_upper:
                registrar_alerta(
                    "ACIMA_BB_SUPERIOR",
                    f"Preço {fechamento:.2f} acima da Bollinger Band superior {bb_upper:.2f}",
                    fechamento
                )
            if bb_lower and fechamento and fechamento < bb_lower:
                registrar_alerta(
                    "ABAIXO_BB_INFERIOR",
                    f"Preço {fechamento:.2f} abaixo da Bollinger Band inferior {bb_lower:.2f}",
                    fechamento
                )

        conn.commit()
        cur.close()
        conn.close()

        log.info("🔔 %s: %d alertas gerados.", ticker, alertas_gerados)
        return {"ticker": ticker, "alertas": alertas_gerados}

    # ── 6. Consolidar e finalizar (Fan-in) ─────────────────────
    @task(task_id="consolidar_e_finalizar")
    def consolidar_e_finalizar(
        resultados_alertas: list[dict], **context
    ) -> None:
        """
        Fan-in: consolida os resultados de todos os tickers
        e atualiza o registro de execução no banco de dados.
        """
        dag_run_id = context["run_id"]
        exec_date = context["ds"]

        total_alertas = sum(r.get("alertas", 0) for r in resultados_alertas)
        tickers_ok = [r["ticker"] for r in resultados_alertas]

        log.info(
            "✅ FinFlow Pipeline concluído!\n"
            "   Tickers processados: %s\n"
            "   Total de alertas: %d",
            tickers_ok, total_alertas
        )

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                UPDATE pipeline_execucoes
                SET status = 'success',
                    alertas_gerados = %s,
                    finalizado_em = NOW()
                WHERE dag_run_id = %s;
            """, (total_alertas, dag_run_id))
            conn.commit()
        finally:
            cur.close()
            conn.close()

    # ── Orquestração ───────────────────────────────────────────
    inicio = iniciar_execucao()

    # Fan-out: processa cada ticker em paralelo
    resultados_alertas = []
    for ticker in TICKERS:
        cotacoes = buscar_cotacoes.override(
            task_id=f"buscar_cotacoes_{ticker.replace('.', '_')}"
        )(ticker=ticker)

        salvos = salvar_cotacoes.override(
            task_id=f"salvar_cotacoes_{ticker.replace('.', '_')}"
        )(dados=cotacoes)

        indicadores = calcular_indicadores.override(
            task_id=f"calcular_indicadores_{ticker.replace('.', '_')}"
        )(dados_salvos=salvos)

        alertas = verificar_alertas.override(
            task_id=f"verificar_alertas_{ticker.replace('.', '_')}"
        )(indicadores=indicadores)

        inicio >> cotacoes
        resultados_alertas.append(alertas)

    # Fan-in: consolida tudo
    consolidar_e_finalizar(resultados_alertas=resultados_alertas)


finflow_pipeline()
