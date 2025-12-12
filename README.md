# Dockerized Stock Market Data Pipeline

![Airflow](https://img.shields.io/badge/Orchestrator-Apache%20Airflow-blue?style=for-the-badge&logo=apache-airflow)
![Docker](https://img.shields.io/badge/Container-Docker-2496ED?style=for-the-badge&logo=docker)
![PostgreSQL](https://img.shields.io/badge/Database-PostgreSQL-336791?style=for-the-badge&logo=postgresql)
![Python](https://img.shields.io/badge/Language-Python-3776AB?style=for-the-badge&logo=python)

A production-ready, automated ETL pipeline that fetches daily stock market data from the **Alpha Vantage API**, processes it for quality assurance, and stores it in a **PostgreSQL** database. The entire workflow is orchestrated by **Apache Airflow** and containerized with **Docker** for easy deployment.

---

## 🚀 Features

- **Automated Scheduling**: Runs daily at market close (4:00 PM EST) to fetch the latest data.
- **Robust Error Handling**: Implements exponential backoff retries for API failures and network issues.
- **Smart Rate Limiting**: Automatically respects Alpha Vantage's API limits (5 requests/minute).
- **Data Integrity**: Uses **Upsert** logic to prevent duplicate records and ensure data consistency.
- **Scalable Architecture**: Built on Docker Compose with a Celery executor, allowing for easy horizontal scaling.
- **Monitoring**: Full visibility into pipeline status via the Airflow Web UI.

---

## 🏗️ Architecture

The system is built on a microservices architecture using Docker containers:

```mermaid
graph TD
    A[Airflow Scheduler] -->|Triggers| B[Airflow Worker]
    B -->|Fetch Data| C[Alpha Vantage API]
    C -->|JSON Response| B
    B -->|Parse & Validate| B
    B -->|Store Data| D[(PostgreSQL)]
    E[Redis] -->|Message Broker| B
    F[Airflow Webserver] -->|Monitor| A
```

### Components
- **Airflow Webserver (8080)**: Interface to monitor DAGs and logs.
- **Airflow Scheduler**: Triggers tasks based on the defined schedule.
- **Airflow Worker**: Executes the Python scripts for fetching and processing data.
- **PostgreSQL**: Relational database storing the `stock_prices` table.
- **Redis**: Message broker handling communication between Scheduler and Worker.

---

## 🛠️ Technical Highlights

### 1. The DAG Workflow
The pipeline follows a strict dependency graph to ensure data quality:
1.  **Validate Config**: Checks API keys and DB connection before starting.
2.  **Fetch Data**: Retrieves raw JSON from the API with retry logic.
3.  **Parse & Validate**: Cleans data, checks for anomalies (e.g., High < Low), and filters invalid records.
4.  **Store Data**: Inserts data into Postgres.
5.  **Verify**: Queries the DB to confirm the data was actually saved.

### 2. Idempotency (Upsert Strategy)
To ensure the pipeline can be re-run without creating duplicates, we use an **ON CONFLICT** clause:
```sql
INSERT INTO stock_prices (symbol, date, ...)
VALUES (...)
ON CONFLICT (symbol, date) 
DO UPDATE SET ...
```
This ensures that if data for a specific date already exists, it is updated rather than duplicated.

---

## 📦 Prerequisites

- **Docker Desktop** (running)
- **Alpha Vantage API Key** (Free from [alphavantage.co](https://www.alphavantage.co/support/#api-key))

---

## 🏁 Quick Start

### Option 1: The Easy Way (Windows)
Simply run the automated launcher script:
```powershell
.\run.bat
```
This script will:
1.  Check for your `.env` file (and create it if missing).
2.  Build the Docker images.
3.  Start all services.

### Option 2: Manual Setup
1.  **Clone the repository**:
    ```bash
    git clone https://github.com/yourusername/stock-pipeline.git
    cd stock-pipeline
    ```

2.  **Configure Environment**:
    ```bash
    cp .env.example .env
    # Open .env and add your STOCK_API_KEY
    ```

3.  **Build and Run**:
    ```bash
    docker-compose up -d --build
    ```

4.  **Access Airflow**:
    -   URL: [http://localhost:8080](http://localhost:8080)
    -   User: `airflow`
    -   Pass: `airflow`

5.  **Trigger the Pipeline**:
    -   Enable the `stock_market_pipeline` DAG.
    -   Click the "Play" button to trigger a run.

---

## 📊 Data Schema

The data is stored in the `stock_prices` table:

| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | SERIAL | Primary Key |
| `symbol` | VARCHAR | Stock Ticker (e.g., AAPL) |
| `date` | DATE | Trading Date |
| `open_price` | DECIMAL | Opening Price |
| `high_price` | DECIMAL | Daily High |
| `low_price` | DECIMAL | Daily Low |
| `close_price` | DECIMAL | Closing Price |
| `volume` | BIGINT | Trading Volume |

---

## 📁 Project Structure

```
stock_pipeline/
├── airflow/
│   ├── dags/                  # Airflow DAG definitions
│   │   └── stock_pipeline_dag.py
│   ├── scripts/               # Core logic
│   │   ├── api_client.py      # API interaction & Rate limiting
│   │   ├── db_utils.py        # Database connection & Upserts
│   │   └── fetch_stock_data.py # Main processor
│   └── Dockerfile             # Custom Airflow image
├── init_db/
│   └── create_table.sql       # Database schema initialization
├── docker-compose.yml         # Container orchestration
├── run.bat                    # Automated deployment script
└── README.md                  # Documentation
```

---

## 🤝 Contributing

1.  Fork the repository.
2.  Create a feature branch (`git checkout -b feature/AmazingFeature`).
3.  Commit your changes (`git commit -m 'Add some AmazingFeature'`).
4.  Push to the branch (`git push origin feature/AmazingFeature`).
5.  Open a Pull Request.

---

**Built with ❤️ using Apache Airflow, PostgreSQL, and Docker.**
