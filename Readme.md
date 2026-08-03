# LogStream Platform

LogStream Platform is an event-driven backend project designed to demonstrate a modern logging pipeline for distributed applications. The system receives structured logs through a REST API, publishes them to RabbitMQ for asynchronous processing, and delivers them to a worker service that can identify critical events and prepare the foundation for alerting workflows.

This project was developed as Sprint 1 and is intended to showcase practical backend engineering, messaging systems, API design, and DevOps-oriented thinking in a portfolio-ready format.

## Project Overview

The goal of this project is to build a reliable and scalable log ingestion pipeline that separates the responsibilities of:

- receiving logs from services,
- validating incoming data,
- queueing messages asynchronously,
- processing events in a worker consumer,
- and preparing the architecture for future alerting and observability integrations.

This approach reflects real-world software architecture patterns where services must remain decoupled, resilient, and easy to scale.

## What This Project Does

The application currently supports the following flow:

1. A client sends a log payload to the API.
2. The API validates the structure of the payload.
3. The log is published to a RabbitMQ queue.
4. A worker consumes the queued message.
5. Error-level logs are detected and flagged for alerting workflows.

This provides a solid foundation for future integrations such as Slack, Discord, Teams, monitoring dashboards, or centralized logging platforms.

## Technical Stack

- Python
- FastAPI
- Pydantic
- RabbitMQ
- pika
- Uvicorn
- Docker-ready architecture foundation

## Architecture

The current architecture follows an event-driven design:

Client -> FastAPI API -> RabbitMQ Queue -> Worker Consumer

This separation allows the API layer to focus on ingestion while the worker handles processing independently, which is a common pattern in production-grade systems.

## Repository Structure

- [api/main.py](api/main.py) — FastAPI application that receives and validates incoming logs.
- [worker/main.py](worker/main.py) — Consumer service that listens to the RabbitMQ queue and processes messages.
- [api/requirements.txt](api/requirements.txt) — Python dependencies for the API service.
- [infra](infra) — Folder intended for infrastructure and deployment configuration.

## Sprint 1 Achievements

During Sprint 1, the following core milestones were completed:

- Implemented a REST API endpoint for log ingestion.
- Defined a structured log schema using Pydantic.
- Integrated RabbitMQ as an asynchronous message broker.
- Built a worker process to consume queued messages.
- Added logic to detect error-level logs and prepare alerting scenarios.
- Established a modular foundation for future scaling and observability features.

## How It Works

### API Service

The API service exposes a POST endpoint that accepts log data and publishes it to the RabbitMQ queue. This layer is responsible for validation and fast ingestion.

### Worker Service

The worker subscribes to the queue and processes each incoming message. It decodes the payload, inspects the log level, and identifies error events that may require action.

## Local Setup

### Prerequisites

- Python 3.10+
- RabbitMQ running locally
- A virtual environment

### Installation

```bash
python -m venv venv
source venv/bin/activate
pip install -r api/requirements.txt
```

### Run the API

```bash
cd api
uvicorn main:app --reload
```

### Run the Worker

```bash
cd worker
python main.py
```

### Example Request

```bash
curl -X POST "http://127.0.0.1:8000/logs" \
  -H "Content-Type: application/json" \
  -d '{
    "timestamp": "2026-08-03T10:00:00",
    "level": "ERROR",
    "service_name": "auth-service",
    "message": "Authentication failed"
  }'
```

## Why This Project Matters

This project reflects a professional approach to building backend systems that are:

- asynchronous,
- scalable,
- modular,
- aligned with real-world distributed architectures,
- and suitable for modern DevOps and cloud-native environments.

It is also designed to demonstrate the kind of engineering mindset that companies look for in early-stage backend developers: clear architecture, practical implementation, and continuous improvement.

## Future Roadmap

The next steps for this project include:

- containerizing the services with Docker,
- adding Docker Compose for local orchestration,
- integrating real alert delivery via Slack or Discord,
- adding persistence for logs in a database,
- implementing monitoring and observability tools,
- and setting up CI/CD automation.

## About the Author

Developed by Dev-DsC.

This project is part of an ongoing journey to build strong backend, DevOps, and cloud engineering skills while creating portfolio-ready work that can be presented to companies and hiring teams.
