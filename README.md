# Pipeline de Cotações com Apache Airflow

Pipeline de dados que busca cotações de moedas (USD, EUR, BTC) em tempo real, processa e armazena em CSV usando **Apache Airflow**.

## Sobre o Projeto

Este projeto demonstra o uso do Apache Airflow para orquestrar um pipeline ETL (Extract, Transform, Load) simples mas funcional.

### O que o Pipeline faz

1. **Extract**: Busca cotações atualizadas da API pública [AwesomeAPI](https://docs.awesomeapi.com.br/api-de-moedas)
2. **Transform**: Normaliza os dados (tipos, campos padronizados, timestamp de extração)
3. **Load**: Salva em arquivo CSV com histórico (modo append)
4. **Log**: Exibe resumo das cotações no log do Airflow

### Decisões Técnicas

- **AwesomeAPI**: API gratuita e sem autenticação, ideal para demonstração. Retorna cotações em tempo real do mercado brasileiro.
- **PythonOperator**: Mantém o código simples e legível, sem dependências extras de operadores customizados.
- **XCom**: Usado para passar dados entre tasks, mantendo cada etapa independente e testável.
- **CSV com append**: Permite acumular histórico de cotações ao longo do tempo sem necessidade de banco de dados.
- **Docker Compose**: Facilita rodar o Airflow localmente sem configuração complexa.

### Fluxo do DAG

```
fetch_exchange_rates → process_data → save_to_csv → log_summary
```

O DAG executa automaticamente às 9h, 13h e 17h em dias úteis (horários do mercado financeiro).

## Estrutura

```
├── dags/
│   └── exchange_rates_dag.py   # DAG principal
├── tests/
│   └── test_dag.py             # Testes unitários
├── data/                        # CSVs gerados (gitignored)
├── docker-compose.yml           # Airflow via Docker
└── requirements.txt
```

## Como Rodar

### Opção 1: Docker (recomendado)

```bash
# Subir o Airflow
docker-compose up -d

# Acessar o painel web
# http://localhost:8080
# Usuário: admin | Senha: admin
```

### Opção 2: Local

```bash
# Criar ambiente virtual
python -m venv venv
source venv/bin/activate

# Instalar dependências
pip install -r requirements.txt

# Configurar Airflow
export AIRFLOW_HOME=$(pwd)
airflow db init
airflow users create --username admin --password admin \
  --firstname Admin --lastname User --role Admin --email admin@example.com

# Copiar DAG
cp dags/* $AIRFLOW_HOME/dags/

# Iniciar
airflow webserver --port 8080 &
airflow scheduler
```

### Rodar Testes

```bash
pytest tests/ -v
```

## Exemplo de Saída (CSV)

| moeda | nome | compra | venda | variacao | maximo | minimo | timestamp | data_extracao |
|-------|------|--------|-------|----------|--------|--------|-----------|---------------|
| USD | Dólar/Real | 5.25 | 5.26 | -0.50 | 5.30 | 5.20 | 2024-01-15 10:00 | 2024-01-15T10:00:00 |
| EUR | Euro/Real | 5.75 | 5.76 | 0.30 | 5.80 | 5.70 | 2024-01-15 10:00 | 2024-01-15T10:00:00 |

## Tecnologias

- Python 3.10+
- Apache Airflow 2.10
- Requests
- Pytest
- Docker
