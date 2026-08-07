"""
dags/finflow_pipeline.py
=========================
FinFlow — Pipeline de Cotações Financeiras com Indicadores Técnicos
--------------------------------------------------------------------

Coleta diária de cotações de ações via Yahoo Finance API (requests),
calcula indicadores técnicos (SMA, EMA, RSI, Bollinger Bands)
e persiste os resultados no PostgreSQL com idempotência garantida.

Topologia:
  iniciar_execucao (linear)
      │
      ├── buscar_cotacoes_PETR4_SA  ─┐
      ├── buscar_cotacoes_VALE3_SA   │  Fan-out por ticker
      ├── buscar_cotacoes_ITUB4_SA   │
      ├── buscar_cotacoes_BBDC4_SA   │
      └── buscar_cotacoes_ABEV3_SA  ─┘
                │
      salvar_cotacoes → calcular_indicadores → verificar_alertas
                │
      consolidar_e_finalizar  (Fan-in)

Requisitos cobertos:
  ✅ Agendamento seg-sex às 18:00 BRT (após fechamento B3)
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

POSTGRES_CONN_ID = "postgres_finflow"

TICKERS = [
    "PETR4.SA",
    "VALE3.SA",
    "ITUB4.SA",
    "BBDC4.SA",
    "ABEV3.SA",
]

ALERTAS_CONFIG = {
    "rsi_sobrecomprado": 70.0,
    "rsi_sobrevendido": 30.0,
}


def _on_failure(context: dict[str, Any]) -> None:
    log.error(
        "🚨 [FinFlow ALERT] FALHA! DAG: %s | Task: %s | Data: %s | Erro: %s",
        context["task_instance"].dag_id,
        context["task_instance"].task_id,
        context["execution_date"],
        context.get("exception"),
    )


def _on_retry(context: dict[str, Any]) -> None:
    log.warning(
        "⚠️ [FinFlow] Retry na task '%s' — tentativa %d.",
        context["task_instance"].task_id,
        context["task_instance"].try_number,
    )


def _on_success(context: dict[str, Any]) -> None:
    log.info("✅ [FinFlow] Task '%s' concluída.", context["task_instance"].task_id)


@dag(
    dag_id="finflow_pipeline",
    description="Pipeline diário de cotações financeiras com indicadores técnicos — FinFlow",
    schedule="0 18 * * 1-5",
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

    @task(task_id="iniciar_execucao")
    def iniciar_execucao(**context) -> dict:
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
                ON CONFLICT DO NOTHING;
            """, (dag_run_id, exec_date, ",".join(TICKERS)))
            conn.commit()
        finally:
            cur.close()
            conn.close()
        log.info("🚀 FinFlow iniciado — %d tickers.", len(TICKERS))
        return {"dag_run_id": dag_run_id, "exec_date": exec_date}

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
        Busca cotações via Yahoo Finance API (requests).
        Compatível com Python 3.8+.
        """
        import requests
        import time

        exec_date = context["ds"]

        # Converte ticker para formato Yahoo Finance
        symbol = ticker

        # Yahoo Finance API v8
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
        params = {
            "period1": int(time.time()) - 60 * 24 * 3600,  # 60 dias atrás
            "period2": int(time.time()),
            "interval": "1d",
            "events": "history",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        }

        try:
            log.info("📈 Buscando cotações de %s...", ticker)
            resp = requests.get(url, params=params, headers=headers, timeout=30)
            resp.raise_for_status()
            data = resp.json()

            result = data.get("chart", {}).get("result", [])
            if not result:
                raise ValueError(f"Sem dados para {ticker}")

            chart = result[0]
            timestamps = chart.get("timestamp", [])
            ohlcv = chart.get("indicators", {}).get("quote", [{}])[0]
            adj_close = chart.get("indicators", {}).get("adjclose", [{}])
            closes = adj_close[0].get("adjclose", ohlcv.get("close", [])) if adj_close else ohlcv.get("close", [])

            import datetime
            registros = []
            for i, ts in enumerate(timestamps):
                dt = datetime.date.fromtimestamp(ts)
                fechamento = closes[i] if closes and i < len(closes) and closes[i] else None
                if fechamento is None:
                    continue
                registros.append({
                    "ticker": ticker,
                    "data_pregao": str(dt),
                    "abertura": float(ohlcv.get("open", [None])[i]) if ohlcv.get("open") and i < len(ohlcv.get("open", [])) and ohlcv["open"][i] else None,
                    "maxima": float(ohlcv.get("high", [None])[i]) if ohlcv.get("high") and i < len(ohlcv.get("high", [])) and ohlcv["high"][i] else None,
                    "minima": float(ohlcv.get("low", [None])[i]) if ohlcv.get("low") and i < len(ohlcv.get("low", [])) and ohlcv["low"][i] else None,
                    "fechamento": float(fechamento),
                    "volume": int(ohlcv.get("volume", [0])[i]) if ohlcv.get("volume") and i < len(ohlcv.get("volume", [])) and ohlcv["volume"][i] else 0,
                })

            log.info("✅ %s: %d registros obtidos.", ticker, len(registros))
            return {"ticker": ticker, "registros": registros, "exec_date": exec_date}

        except Exception as exc:
            log.error("❌ Falha ao buscar %s: %s", ticker, exc)
            raise

    @task(task_id="salvar_cotacoes")
    def salvar_cotacoes(dados: dict) -> dict:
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
            raise
        finally:
            cur.close()
            conn.close()

    @task(task_id="calcular_indicadores")
    def calcular_indicadores(dados_salvos: dict) -> dict:
        import numpy as np

        ticker = dados_salvos["ticker"]
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        cur.execute("""
            SELECT data_pregao, fechamento FROM cotacoes_snapshot
            WHERE ticker = %s ORDER BY data_pregao ASC LIMIT 60;
        """, (ticker,))
        rows = cur.fetchall()

        if len(rows) < 14:
            log.warning("%s: dados insuficientes (%d).", ticker, len(rows))
            conn.close()
            return {"ticker": ticker, "indicadores": 0}

        datas = [r[0] for r in rows]
        fechamentos = [float(r[1]) for r in rows]
        arr = fechamentos

        def sma(period):
            result = [None] * len(arr)
            for i in range(period - 1, len(arr)):
                result[i] = round(sum(arr[i - period + 1:i + 1]) / period, 4)
            return result

        def ema(period):
            k = 2 / (period + 1)
            result = [None] * (period - 1)
            val = sum(arr[:period]) / period
            result.append(round(val, 4))
            for price in arr[period:]:
                val = price * k + val * (1 - k)
                result.append(round(val, 4))
            return result

        def rsi(period=14):
            result = [None] * period
            for i in range(period, len(arr)):
                deltas = [arr[j] - arr[j-1] for j in range(i - period + 1, i + 1)]
                gains = [d for d in deltas if d > 0]
                losses = [-d for d in deltas if d < 0]
                avg_gain = sum(gains) / period if gains else 0
                avg_loss = sum(losses) / period if losses else 0
                if avg_loss == 0:
                    result.append(100.0)
                else:
                    rs = avg_gain / avg_loss
                    result.append(round(100 - (100 / (1 + rs)), 4))
            return result

        def bollinger(period=20, std_mult=2):
            upper, middle, lower = [], [], []
            for i in range(len(arr)):
                if i < period - 1:
                    upper.append(None); middle.append(None); lower.append(None)
                else:
                    window = arr[i - period + 1:i + 1]
                    mean = sum(window) / period
                    variance = sum((x - mean) ** 2 for x in window) / period
                    std = variance ** 0.5
                    upper.append(round(mean + std_mult * std, 4))
                    middle.append(round(mean, 4))
                    lower.append(round(mean - std_mult * std, 4))
            return upper, middle, lower

        sma20 = sma(20)
        sma50 = sma(50)
        ema9 = ema(9)
        rsi14 = rsi(14)
        bb_upper, bb_mid, bb_lower = bollinger(20)

        upsert_sql = """
            INSERT INTO indicadores_tecnicos
                (ticker, data_pregao, sma_20, sma_50, ema_9, rsi_14, bb_upper, bb_middle, bb_lower)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ticker, data_pregao)
            DO UPDATE SET
                sma_20=EXCLUDED.sma_20, sma_50=EXCLUDED.sma_50,
                ema_9=EXCLUDED.ema_9, rsi_14=EXCLUDED.rsi_14,
                bb_upper=EXCLUDED.bb_upper, bb_middle=EXCLUDED.bb_middle,
                bb_lower=EXCLUDED.bb_lower, updated_at=NOW();
        """
        try:
            for i, data in enumerate(datas):
                cur.execute(upsert_sql, (
                    ticker, data, sma20[i], sma50[i], ema9[i], rsi14[i],
                    bb_upper[i], bb_mid[i], bb_lower[i],
                ))
            conn.commit()
            log.info("📊 %s: %d indicadores calculados.", ticker, len(datas))
            return {"ticker": ticker, "indicadores": len(datas)}
        except Exception as exc:
            conn.rollback(); raise
        finally:
            cur.close(); conn.close()

    @task(task_id="verificar_alertas")
    def verificar_alertas(indicadores: dict, **context) -> dict:
        ticker = indicadores["ticker"]
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        cur.execute("""
            SELECT i.data_pregao, i.rsi_14, i.bb_upper, i.bb_lower, c.fechamento
            FROM indicadores_tecnicos i
            JOIN cotacoes_snapshot c ON i.ticker=c.ticker AND i.data_pregao=c.data_pregao
            WHERE i.ticker=%s ORDER BY i.data_pregao DESC LIMIT 1;
        """, (ticker,))
        row = cur.fetchone()

        alertas_gerados = 0
        if row:
            data_pregao, rsi_val, bb_upper, bb_lower, fechamento = row

            def alerta(tipo, desc, valor):
                nonlocal alertas_gerados
                cur.execute("""
                    INSERT INTO alertas (ticker, data_pregao, tipo_alerta, descricao, valor_atual)
                    VALUES (%s, %s, %s, %s, %s);
                """, (ticker, data_pregao, tipo, desc, valor))
                log.warning("🔔 ALERTA [%s] %s", ticker, desc)
                alertas_gerados += 1

            if rsi_val and rsi_val > ALERTAS_CONFIG["rsi_sobrecomprado"]:
                alerta("RSI_SOBRECOMPRADO", f"RSI={rsi_val:.1f} — sobrecomprado", rsi_val)
            if rsi_val and rsi_val < ALERTAS_CONFIG["rsi_sobrevendido"]:
                alerta("RSI_SOBREVENDIDO", f"RSI={rsi_val:.1f} — sobrevendido", rsi_val)
            if bb_upper and fechamento and fechamento > bb_upper:
                alerta("ACIMA_BB_SUPERIOR", f"Preço {fechamento:.2f} > BB superior {bb_upper:.2f}", fechamento)
            if bb_lower and fechamento and fechamento < bb_lower:
                alerta("ABAIXO_BB_INFERIOR", f"Preço {fechamento:.2f} < BB inferior {bb_lower:.2f}", fechamento)

        conn.commit()
        cur.close(); conn.close()
        log.info("🔔 %s: %d alertas.", ticker, alertas_gerados)
        return {"ticker": ticker, "alertas": alertas_gerados}

    @task(task_id="consolidar_e_finalizar")
    def consolidar_e_finalizar(resultados_alertas: list, **context) -> None:
        dag_run_id = context["run_id"]
        total_alertas = sum(r.get("alertas", 0) for r in resultados_alertas)
        tickers_ok = [r["ticker"] for r in resultados_alertas]
        log.info("✅ Pipeline concluído! Tickers: %s | Alertas: %d", tickers_ok, total_alertas)

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                UPDATE pipeline_execucoes SET status='success',
                alertas_gerados=%s, finalizado_em=NOW()
                WHERE dag_run_id=%s;
            """, (total_alertas, dag_run_id))
            conn.commit()
        finally:
            cur.close(); conn.close()

    # ── Orquestração ──────────────────────────────────────────
    inicio = iniciar_execucao()

    resultados_alertas = []
    for ticker in TICKERS:
        tid = ticker.replace(".", "_")
        cotacoes = buscar_cotacoes.override(task_id=f"buscar_cotacoes_{tid}")(ticker=ticker)
        salvos = salvar_cotacoes.override(task_id=f"salvar_cotacoes_{tid}")(dados=cotacoes)
        indicadores = calcular_indicadores.override(task_id=f"calcular_indicadores_{tid}")(dados_salvos=salvos)
        alertas = verificar_alertas.override(task_id=f"verificar_alertas_{tid}")(indicadores=indicadores)
        inicio >> cotacoes
        resultados_alertas.append(alertas)

    consolidar_e_finalizar(resultados_alertas=resultados_alertas)


finflow_pipeline()
