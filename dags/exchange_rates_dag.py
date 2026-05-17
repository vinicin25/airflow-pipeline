"""
DAG: Pipeline de Cotações de Moedas

Busca cotações de moedas (USD, EUR, BTC) da API pública AwesomeAPI,
processa os dados e salva em CSV.

Fluxo:
    fetch_exchange_rates → process_data → save_to_csv → log_summary
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import json
import csv
import os

DAG_ID = "exchange_rates_pipeline"
DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
OUTPUT_FILE = os.path.join(DATA_DIR, "cotacoes.csv")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def fetch_exchange_rates(**context):
    """Busca cotações da API AwesomeAPI (economia.awesomeapi.com.br)."""
    url = "https://economia.awesomeapi.com.br/last/USD-BRL,EUR-BRL,BTC-BRL"
    response = requests.get(url, timeout=30)
    response.raise_for_status()

    data = response.json()
    context["ti"].xcom_push(key="raw_data", value=data)

    return f"Fetched {len(data)} exchange rates"


def process_data(**context):
    """Processa e normaliza os dados brutos das cotações."""
    raw_data = context["ti"].xcom_pull(key="raw_data", task_ids="fetch_exchange_rates")

    if not raw_data:
        raise ValueError("Nenhum dado recebido da task anterior")

    processed = []
    for key, rate in raw_data.items():
        processed.append({
            "moeda": rate.get("code", ""),
            "nome": rate.get("name", ""),
            "compra": float(rate.get("bid", 0)),
            "venda": float(rate.get("ask", 0)),
            "variacao": float(rate.get("pctChange", 0)),
            "maximo": float(rate.get("high", 0)),
            "minimo": float(rate.get("low", 0)),
            "timestamp": rate.get("create_date", ""),
            "data_extracao": datetime.now().isoformat(),
        })

    context["ti"].xcom_push(key="processed_data", value=processed)

    return f"Processed {len(processed)} records"


def save_to_csv(**context):
    """Salva os dados processados em arquivo CSV (append)."""
    processed = context["ti"].xcom_pull(
        key="processed_data", task_ids="process_data"
    )

    if not processed:
        raise ValueError("Nenhum dado processado disponível")

    os.makedirs(DATA_DIR, exist_ok=True)

    file_exists = os.path.isfile(OUTPUT_FILE)
    fieldnames = [
        "moeda", "nome", "compra", "venda",
        "variacao", "maximo", "minimo", "timestamp", "data_extracao",
    ]

    with open(OUTPUT_FILE, mode="a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        for row in processed:
            writer.writerow(row)

    return f"Saved {len(processed)} records to {OUTPUT_FILE}"


def log_summary(**context):
    """Exibe um resumo da execução no log."""
    processed = context["ti"].xcom_pull(
        key="processed_data", task_ids="process_data"
    )

    if not processed:
        print("Nenhum dado para resumir.")
        return

    print("=" * 50)
    print("RESUMO DAS COTAÇÕES")
    print("=" * 50)
    for record in processed:
        print(
            f"  {record['moeda']}: "
            f"Compra R${record['compra']:.2f} | "
            f"Venda R${record['venda']:.2f} | "
            f"Variação {record['variacao']:+.2f}%"
        )
    print("=" * 50)


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Pipeline de cotações de moedas (USD, EUR, BTC)",
    schedule_interval="0 9,13,17 * * 1-5",  # 9h, 13h e 17h em dias úteis
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["pipeline", "cotações", "financeiro"],
) as dag:

    t_fetch = PythonOperator(
        task_id="fetch_exchange_rates",
        python_callable=fetch_exchange_rates,
    )

    t_process = PythonOperator(
        task_id="process_data",
        python_callable=process_data,
    )

    t_save = PythonOperator(
        task_id="save_to_csv",
        python_callable=save_to_csv,
    )

    t_log = PythonOperator(
        task_id="log_summary",
        python_callable=log_summary,
    )

    t_fetch >> t_process >> t_save >> t_log
