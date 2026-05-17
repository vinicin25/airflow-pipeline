"""Testes para o DAG de cotações de moedas."""

import pytest
from unittest.mock import patch, MagicMock
from dags.exchange_rates_dag import (
    fetch_exchange_rates,
    process_data,
    save_to_csv,
    log_summary,
)


MOCK_API_RESPONSE = {
    "USDBRL": {
        "code": "USD",
        "name": "Dólar Americano/Real Brasileiro",
        "bid": "5.25",
        "ask": "5.26",
        "pctChange": "-0.5",
        "high": "5.30",
        "low": "5.20",
        "create_date": "2024-01-15 10:00:00",
    },
    "EURBRL": {
        "code": "EUR",
        "name": "Euro/Real Brasileiro",
        "bid": "5.75",
        "ask": "5.76",
        "pctChange": "0.3",
        "high": "5.80",
        "low": "5.70",
        "create_date": "2024-01-15 10:00:00",
    },
}


@pytest.fixture
def mock_context():
    """Cria um contexto mock do Airflow com XCom."""
    ti = MagicMock()
    xcom_store = {}

    def xcom_push(key, value):
        xcom_store[key] = value

    def xcom_pull(key, task_ids=None):
        return xcom_store.get(key)

    ti.xcom_push = xcom_push
    ti.xcom_pull = xcom_pull

    return {"ti": ti}, xcom_store


class TestFetchExchangeRates:
    @patch("dags.exchange_rates_dag.requests.get")
    def test_fetch_success(self, mock_get, mock_context):
        ctx, store = mock_context
        mock_response = MagicMock()
        mock_response.json.return_value = MOCK_API_RESPONSE
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        result = fetch_exchange_rates(**ctx)

        assert "2" in result
        assert "raw_data" in store
        assert len(store["raw_data"]) == 2

    @patch("dags.exchange_rates_dag.requests.get")
    def test_fetch_api_error(self, mock_get, mock_context):
        ctx, _ = mock_context
        mock_get.side_effect = Exception("Connection error")

        with pytest.raises(Exception, match="Connection error"):
            fetch_exchange_rates(**ctx)


class TestProcessData:
    def test_process_success(self, mock_context):
        ctx, store = mock_context
        store["raw_data"] = MOCK_API_RESPONSE

        result = process_data(**ctx)

        assert "2" in result
        processed = store["processed_data"]
        assert len(processed) == 2
        assert processed[0]["moeda"] == "USD"
        assert processed[0]["compra"] == 5.25
        assert processed[0]["venda"] == 5.26

    def test_process_no_data(self, mock_context):
        ctx, _ = mock_context

        with pytest.raises(ValueError, match="Nenhum dado"):
            process_data(**ctx)


class TestSaveToCsv:
    def test_save_success(self, mock_context, tmp_path):
        ctx, store = mock_context
        store["processed_data"] = [
            {
                "moeda": "USD",
                "nome": "Dólar",
                "compra": 5.25,
                "venda": 5.26,
                "variacao": -0.5,
                "maximo": 5.30,
                "minimo": 5.20,
                "timestamp": "2024-01-15",
                "data_extracao": "2024-01-15T10:00:00",
            }
        ]

        output = tmp_path / "cotacoes.csv"
        with patch("dags.exchange_rates_dag.OUTPUT_FILE", str(output)):
            with patch("dags.exchange_rates_dag.DATA_DIR", str(tmp_path)):
                result = save_to_csv(**ctx)

        assert "1" in result
        assert output.exists()

        content = output.read_text()
        assert "USD" in content
        assert "5.25" in content


class TestLogSummary:
    def test_log_output(self, mock_context, capsys):
        ctx, store = mock_context
        store["processed_data"] = [
            {
                "moeda": "USD",
                "compra": 5.25,
                "venda": 5.26,
                "variacao": -0.5,
            }
        ]

        log_summary(**ctx)
        captured = capsys.readouterr()
        assert "USD" in captured.out
        assert "5.25" in captured.out
