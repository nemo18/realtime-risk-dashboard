# Real-Time Risk Dashboard

A production-grade streaming risk analytics system for multi-asset portfolios. Computes **Value-at-Risk (VaR)**, **Conditional VaR (CVaR/Expected Shortfall)**, and **Black-Scholes Greeks** in near real-time using live market data from Yahoo Finance, Apache Kafka on AWS MSK, and AWS Lambda.

---

## Architecture

```
Yahoo Finance
     │
     ▼
YFinance Ingester ──► Kafka (AWS MSK) ──► Lambda (risk-processor)
  (Python)             market-data                │
                         topic              ┌─────▼──────┐
                                            │  VaR Engine │
                                            │  B-S Greeks │
                                            └─────┬───────┘
                                                  │
                                    ┌─────────────┼─────────────┐
                                    ▼             ▼             ▼
                                DynamoDB        SNS           FastAPI
                              (risk-metrics)  (alerts)    + WebSocket
                                                              │
                                                         Dashboard UI
```

**Flow:**
1. `YFinanceIngester` polls Yahoo Finance every 15 seconds and produces price events to Kafka topic `market-data`
2. AWS Lambda is triggered via MSK event source mapping on each batch of events
3. Lambda fetches portfolio positions from DynamoDB, computes VaR and Greeks, and writes results back
4. SNS alert fires if VaR exceeds configured threshold
5. FastAPI serves REST endpoints and a WebSocket stream for the live dashboard frontend

---

## Features

- **VaR / CVaR** — Historical Simulation, Parametric (variance-covariance), and Monte Carlo methods at 95% and 99% confidence
- **Black-Scholes Greeks** — Delta, Gamma, Theta, Vega, Rho for options positions
- **Implied Volatility** solver via Brent's method
- **Real-time WebSocket stream** — push risk updates to connected clients every 15 seconds
- **SNS alerting** — fires when portfolio VaR breaches a configurable threshold
- **DynamoDB TTL** — risk snapshots auto-expire after 24 hours
- **AWS Lambda Powertools** — structured logging, X-Ray tracing, CloudWatch metrics

---

## Tech Stack

| Layer | Technology |
|---|---|
| Market Data | Yahoo Finance (`yfinance`) |
| Streaming | Apache Kafka (AWS MSK) |
| Compute | AWS Lambda (container image) |
| Storage | AWS DynamoDB |
| Alerting | AWS SNS |
| API | FastAPI + WebSockets |
| Risk Math | NumPy, SciPy, Pandas |
| Infra-as-Code | Terraform |
| Observability | AWS Lambda Powertools, X-Ray |
| Local Dev | Docker Compose |

---

## Getting Started

### Prerequisites

- Python 3.12+
- Docker & Docker Compose
- AWS CLI configured (`aws configure`)
- Terraform >= 1.6

### Local Development

```bash
git clone https://github.com/nemo18/realtime-risk-dashboard
cd realtime-risk-dashboard

# Start Kafka + API locally
docker-compose up -d

# API available at http://localhost:8000
# Kafka UI at http://localhost:8080
```

### Install Python deps

```bash
pip install -r requirements.txt
```

### Run tests

```bash
pytest tests/ -v
```

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Health check |
| `GET` | `/portfolio/{id}/risk?method=historical` | Compute VaR & CVaR |
| `GET` | `/portfolio/{id}/positions` | Live positions & P&L |
| `GET` | `/portfolio/{id}/greeks` | Option Greeks |
| `WS` | `/ws/{id}` | Live risk stream (15s updates) |

#### Example — Get risk metrics

```bash
curl http://localhost:8000/portfolio/default/risk
```

```json
{
  "portfolio_id": "default",
  "total_market_value": 142500.00,
  "var_95": 3241.18,
  "var_99": 4876.52,
  "cvar_95": 4102.33,
  "cvar_99": 5934.11,
  "method": "historical",
  "timestamp": "2026-04-27T10:00:00"
}
```

#### WebSocket stream

```javascript
const ws = new WebSocket("ws://localhost:8000/ws/default");
ws.onmessage = (e) => console.log(JSON.parse(e.data));
```

---

## AWS Deployment

```bash
cd infrastructure/terraform
terraform init
terraform plan
terraform apply
```

Build and push the Lambda container image:

```bash
aws ecr get-login-password | docker login --username AWS --password-stdin <ECR_URL>
docker build -t risk-processor .
docker tag risk-processor:latest <ECR_URL>/risk-processor:latest
docker push <ECR_URL>/risk-processor:latest
```

Update the Lambda to use the new image:

```bash
aws lambda update-function-code \
  --function-name risk-processor \
  --image-uri <ECR_URL>/risk-processor:latest
```

---

## Project Structure

```
realtime-risk-dashboard/
├── src/
│   ├── models/
│   │   └── risk_models.py       # Position, Greeks, VaRResult dataclasses
│   ├── ingestion/
│   │   └── yfinance_ingester.py # Yahoo Finance → Kafka producer
│   ├── processing/
│   │   ├── risk_engine.py       # VaR, CVaR, Black-Scholes, IV solver
│   │   └── kafka_consumer.py    # Kafka consumer
│   ├── api/
│   │   └── app.py               # FastAPI REST + WebSocket server
│   └── lambda_handler.py        # AWS Lambda entry point
├── infrastructure/
│   └── terraform/
│       └── main.tf              # MSK, Lambda, DynamoDB, SNS, ECR
├── tests/
│   └── test_risk_engine.py      # VaR and Greeks unit tests
├── Dockerfile                   # Lambda container image
├── docker-compose.yml           # Local dev with Kafka
└── requirements.txt
```

---

## License

MIT
