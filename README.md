# Distributed Dispute Management System

A simulation of a distributed return and dispute processing pipeline. The project includes a central API gateway, two specialized workers, sample data on Elasticsearch, a RabbitMQ message queue, and a Streamlit interface for users to submit dispute cases and track results.

For demo purposes, run everything on a single machine for stability: RabbitMQ and Elasticsearch run via Docker, while `master.py`, `worker_order.py`, `worker_policy.py`, and `app.py` run in separate terminals.

## Architecture

- `master.py`: FastAPI gateway that receives requests, publishes messages to RabbitMQ, aggregates responses from workers, then calls Gemini to deliver a final verdict.
- `worker_order.py`: Worker that looks up order metadata from Elasticsearch.
- `worker_policy.py`: Worker that looks up return policies directly from Elasticsearch, prioritizing category matching before falling back to full-text policy content search.
- `setup_db.py`: Creates indices and loads sample data into Elasticsearch.
- `app.py`: Streamlit interface for customers and admins.
- `config.py`: Shared RabbitMQ configuration including exchanges, queues, and dead-letter queues.

## Requirements

- Python 3.10+
- RabbitMQ running locally or accessible from your machine
- Elasticsearch running, default at `http://localhost:9200`
- An API key for Gemini via `GEMINI_API_KEY` or `GOOGLE_API_KEY`

## Installation

Create a virtual environment and install the required dependencies:

```bash
python -m venv .venv
.venv\Scripts\activate
pip install fastapi uvicorn streamlit requests pika elasticsearch google-genai llama-index llama-index-vector-stores-elasticsearch
```

If the project already has a requirements file, you can use `pip install -r requirements.txt` instead.

## Environment Variables

Set the following variables if you need to override the defaults:

- `GEMINI_API_KEY` or `GOOGLE_API_KEY`
- `RABBITMQ_HOST` — default: `localhost`
- `ELASTICSEARCH_HOST` — default: `http://localhost:9200`

Example on PowerShell:

```powershell
$env:GEMINI_API_KEY="your-api-key"
$env:RABBITMQ_HOST="localhost"
$env:ELASTICSEARCH_HOST="http://localhost:9200"
```

## Database Initialization

Run the setup script before starting any workers or the API:

```bash
python setup_db.py
```

This script deletes and recreates 2 indices:

- `orders_metadata`
- `return_policies`

## Running the System

Recommended for demo: run on a single machine using multiple separate terminals.

Prerequisites:
- Docker running RabbitMQ and Elasticsearch.
- 4 terminals open for `worker_order.py`, `worker_policy.py`, `master.py`, and `app.py`.

Start processes in the following order:

**1. Start the order worker:**

```bash
python worker_order.py
```

**2. Start the policy worker:**

```bash
python worker_policy.py
```

**3. Start the central API:**

```bash
uvicorn master:app --reload --host 127.0.0.1 --port 8000
```

**4. Start the Streamlit interface:**

```bash
streamlit run app.py
```

For a quick system check, also open:
- `http://127.0.0.1:8000/docs` — FastAPI Swagger UI
- `http://localhost:15672` — RabbitMQ Management Dashboard

## Processing Flow

1. User enters an order code and complaint reason in Streamlit.
2. `app.py` sends the request to `master.py`.
3. Master publishes a message to the RabbitMQ fanout exchange.
4. `worker_order.py` and `worker_policy.py` process the message in parallel.
5. Master aggregates responses, calls Gemini to produce a verdict, and returns the result to the frontend.
6. If a worker fails or times out, the message may be pushed to the dead-letter queue for later inspection.

## API Endpoints

- `POST /api/dispute` — Submit a dispute case and receive the processing result.
- `GET /api/dlq` — Inspect messages in the dead-letter queue (admin only).
- `GET /health` — Check the status of Elasticsearch, RabbitMQ, workers, and DLQ.

## Validation Rules

- `order_id` must be at least 5 characters long.
- `user_complaint` must be at least 5 characters long.
- Both fields are validated at the frontend (Streamlit) and enforced again at the backend (FastAPI, HTTP 422).

## Quick Reference URLs

- `http://127.0.0.1:8000/docs` — FastAPI Swagger UI
- `http://localhost:15672` — RabbitMQ Management (requires management plugin)
- `http://localhost:9200` — Elasticsearch

## Notes

- Sample data in `setup_db.py` contains order codes `ORD001` through `ORD006`.
- `worker_policy.py` uses direct Elasticsearch queries for demo stability, avoiding dependency on an embedding model.
- The shared simulated date is declared once in `config.py` to prevent time inconsistencies across modules.
- If you change any default host or port, update the corresponding environment variable before starting the processes.
