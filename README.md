# Enterprise Knowledge Intelligence Platform

**An event-driven, cloud-native, observable Retrieval-Augmented Generation (RAG) platform for enterprise document intelligence.**

Transform enterprise documents into searchable, context-grounded knowledge. Upload PDF, DOCX, and TXT files, process them asynchronously, and ask questions through an intelligent RAG pipeline that returns answers with source citations.

<p align="center">

![Python](https://img.shields.io/badge/Python-3.11%2B-blue?logo=python)
![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?logo=fastapi)
![LangChain](https://img.shields.io/badge/LangChain-RAG-1C3C3C)
![LangGraph](https://img.shields.io/badge/LangGraph-Workflows-1C3C3C)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?logo=docker)
![AWS](https://img.shields.io/badge/AWS-Cloud%20Infrastructure-FF9900?logo=amazonaws)
![Terraform](https://img.shields.io/badge/Terraform-IaC-844FBA?logo=terraform)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Orchestration-326CE5?logo=kubernetes)


</p>

---

## Table of Contents

- [Overview](#-overview)
- [Engineering Principles](#-engineering-principles)
- [Architecture](#-architecture)
- [RAG Query Workflow](#-rag-query-workflow)
- [Technology Stack](#-technology-stack)
- [Release Roadmap](#-release-roadmap)
- [API Reference](#-api-reference)
- [Repository Structure](#-repository-structure)
- [Getting Started](#-getting-started)
- [Configuration](#-environment-configuration)
- [Evaluation and Observability](#-evaluation-and-observability)
- [Reliability and Failure Testing](#-reliability-and-failure-testing)
- [Roadmap](#-future-improvements)
- [Contributing](#-contributing)
- [License](#-license)

---

## 🚀 Overview

Enterprise Knowledge Intelligence Platform is an end-to-end RAG application designed to demonstrate how modern AI systems can be engineered beyond a basic chatbot.

The platform provides two independent processing paths:

1. **Document ingestion:** Accepts documents, extracts text, generates chunks and embeddings, and stores searchable representations.
2. **Question answering:** Retrieves relevant document chunks, reranks and validates context, generates an answer using an LLM, and returns source citations.

The ingestion and query workloads are deliberately decoupled. Document uploads must not compete directly with question-answering requests for processing capacity. Asynchronous ingestion, introduced in `v2.0.0`, uses Kafka to establish this separation.

### Core capabilities

| Capability | Description |
|---|---|
| Document ingestion | Upload and process PDF, DOCX, and TXT files |
| Text processing | Extract, clean, and split documents into chunks |
| Embedding generation | Generate vector representations using Amazon Bedrock |
| Vector search | Retrieve relevant content using PostgreSQL and pgvector |
| Intelligent retrieval | Analyze queries, retrieve, rerank, and validate context |
| RAG orchestration | Manage stateful workflows using LangGraph |
| Grounded generation | Generate answers based on retrieved document context |
| Source citations | Return references to the documents used for answering |
| Event-driven ingestion | Process document jobs asynchronously using Kafka |
| Workflow automation | Automate alerts and operational workflows with n8n |
| Observability | Monitor traces, metrics, application health, and performance |
| Cloud deployment | Provision and deploy infrastructure on AWS |

---

## 🏗️ Engineering Principles

The platform follows a few important architectural principles.

### 1. Separate ingestion from query execution

Document ingestion is a background workload. Query execution is a latency-sensitive workload.

They must not be tightly coupled.

```text
                  DOCUMENT INGESTION
                          |
                    Upload Document
                          |
                    Ingestion API
                          |
                    Kafka Producer
                          |
                    Kafka Topic
                          |
                    Ingestion Worker
                          |
              Extract → Chunk → Embed
                          |
                 PostgreSQL + pgvector


                   QUESTION ANSWERING
                          |
                     User Query
                          |
                       Chat API
                          |
                   LangGraph Workflow
                          |
                Retrieve Relevant Chunks
                          |
                   Generate Answer
                          |
                 Return Citations
```

This architecture allows ingestion workers and query-serving components to scale independently.

### 2. Build locally before deploying to the cloud

Every major component should be developed and tested locally before introducing cloud infrastructure.

- Local Python development for application logic.
- Docker Compose for service integration.
- Kind or another local Kubernetes environment for deployment experiments.
- Terraform validation and planning before provisioning AWS resources.
- EKS, RDS, and S3 only when the corresponding cloud milestone is ready.

### 3. Make the system observable

The platform should provide visibility into:

- API request latency.
- Document processing duration.
- Retrieval and generation latency.
- Kafka consumer lag.
- LLM failures and token usage.
- Infrastructure and application health.

### 4. Evaluate retrieval and generation separately

A RAG application is not reliable simply because it produces fluent answers.

Retrieval quality, context relevance, grounding, and answer quality must be evaluated independently.

---

## 🧩 Architecture

The architecture evolves across three releases. The following diagram represents the intended end-state architecture in `v3.0.0`.

```mermaid
flowchart TB
    U[User / Client] --> API[FastAPI Application]

    subgraph Ingestion["Document Ingestion - Asynchronous"]
        D[PDF / DOCX / TXT] --> UP[Upload API]
        UP --> S3[Amazon S3]
        UP --> KP[Kafka Producer]
        KP --> KT[Kafka Ingestion Topic]
        KT --> KW[Kafka Consumer / Worker]
        KW --> EX[Text Extraction]
        EX --> CH[Chunking]
        CH --> EM[Amazon Bedrock Embeddings]
        EM --> VS[(PostgreSQL + pgvector)]
    end

    subgraph Query["Question Answering - Latency Sensitive"]
        U --> API
        API --> LG[LangGraph Orchestrator]
        LG --> QA[Query Analysis]
        QA --> RET[Vector Retrieval]
        RET --> VS
        RET --> RR[Reranking]
        RR --> CV[Context Validation]
        CV --> LLM[Amazon Bedrock LLM]
        LLM --> AV[Answer Validation]
        AV --> RESP[Answer + Citations]
        RESP --> U
    end

    subgraph Automation["Workflow Automation"]
        N8N[n8n] --> ALERT[Alerts / Notifications]
        KT --> N8N
    end

    subgraph Observability["Observability Platform"]
        OTEL[OpenTelemetry]
        PROM[Prometheus]
        GRAF[Grafana]
        CW[CloudWatch]
    end

    API -. traces and metrics .-> OTEL
    KW -. traces and metrics .-> OTEL
    LG -. traces and metrics .-> OTEL
    OTEL --> PROM
    PROM --> GRAF
    API -. cloud logs .-> CW
    KW -. cloud logs .-> CW
```

> **Implementation note:** This is the target architecture, not a claim that every component is already implemented. Kafka, n8n, observability infrastructure, and AWS services are introduced incrementally across the roadmap.

### Architecture boundaries

| Component | Responsibility |
|---|---|
| FastAPI | HTTP API and request validation |
| LangGraph | Stateful RAG workflow orchestration |
| LangChain | Document loaders, splitting, and model integrations |
| Kafka | Asynchronous ingestion event transport |
| Ingestion workers | Background document processing |
| PostgreSQL + pgvector | Document metadata, chunks, and vector search |
| Amazon S3 | Original document storage |
| Amazon Bedrock | LLM inference and embedding generation |
| n8n | Operational workflow automation |
| OpenTelemetry | Traces and telemetry instrumentation |
| Prometheus | Metrics collection |
| Grafana | Dashboards and visualization |
| Terraform | Infrastructure provisioning |
| Kubernetes | Container orchestration |
| ArgoCD | GitOps-based deployment management |

---

## 🧠 RAG Query Workflow

The question-answering pipeline is orchestrated using LangGraph.

### Workflow stages

```mermaid
flowchart TD
    A[User Question] --> B[Query Analysis]
    B --> C[Retrieval]
    C --> D[Reranking]
    D --> E[Context Validation]
    E --> F{Sufficient Context?}
    F -->|Yes| G[LLM Generation]
    F -->|No| H[Insufficient Context Response]
    G --> I[Answer Validation]
    I --> J{Valid Answer?}
    J -->|Yes| K[Response with Citations]
    J -->|No| L[Validation / Recovery]
    L --> K
```

| Stage | Responsibility |
|---|---|
| Query Analysis | Understand the question and prepare it for retrieval |
| Retrieval | Search for relevant document chunks |
| Reranking | Improve the ordering of retrieved chunks |
| Context Validation | Determine whether the retrieved evidence is sufficient |
| LLM Generation | Generate an answer using validated context |
| Answer Validation | Check grounding and response quality |
| Response | Return the answer with source citations |

### Grounded answer requirements

The system should:

- Use retrieved document context as the basis for its answers.
- Include source document references.
- Avoid presenting unsupported claims as established facts.
- Handle empty or insufficient retrieval gracefully.
- Make retrieval and generation failures observable.

---

## 🛠️ Technology Stack

| Layer | Technologies | Purpose |
|---|---|---|
| Language | Python | Backend development |
| API | FastAPI | REST API |
| AI framework | LangChain | Document processing and model integrations |
| Orchestration | LangGraph | Stateful RAG workflows |
| LLM | Amazon Bedrock | Language model inference |
| Embeddings | Amazon Bedrock | Vector embedding generation |
| Database | PostgreSQL + pgvector | Metadata and vector storage |
| Object storage | Amazon S3 | Original document storage |
| Event streaming | Apache Kafka | Asynchronous processing |
| Automation | n8n | Operational workflows |
| Containerization | Docker | Application packaging |
| CI/CD | GitHub Actions | Automated testing and image publishing |
| IaC | Terraform | Cloud infrastructure provisioning |
| Orchestration | Kubernetes / Amazon EKS | Container orchestration |
| GitOps | ArgoCD | Continuous deployment |
| Instrumentation | OpenTelemetry | Traces and telemetry |
| Metrics | Prometheus | Metrics collection |
| Dashboards | Grafana | Monitoring and visualization |
| Cloud monitoring | AWS CloudWatch | Logs and infrastructure monitoring |
| Secrets | AWS Secrets Manager | Secret management |

---

## 📦Release Roadmap

The project is developed in one monorepo across six two-week Scrum sprints.

Each release represents a working increment of the same platform.

### V1.0.0 — Working AI MVP


Goal: Build a functional document question-answering application.

Implementation:

- FastAPI backend and REST endpoints.
- LangChain document loaders for PDF, DOCX, and TXT.
- Text extraction, cleaning, and chunking.
- Embedding generation.
- PostgreSQL with pgvector.
- LangGraph-based stateful RAG workflow.
- Retrieval, reranking, context validation, and generation.
- Source citations.
- Docker and Docker Compose.
- Unit and integration tests.

**Expected outcome:** Users can upload documents and ask context-grounded questions through a working local application.

Git tag: `v1.0.0`

### V2.0.0 — Production Engineering


Goal: Introduce asynchronous processing, automation, CI/CD, and observability.

Implementation:

**Apache Kafka**

- Producer and consumer implementation.
- Asynchronous document ingestion.
- Retry and recovery mechanisms.
- Idempotent processing.
- Dead-Letter Queue (DLQ).
- Consumer monitoring.

**n8n**

- Document processing failure alerts.
- Processing completion notifications.
- Cleanup workflows.
- Usage summary automation.

**GitHub Actions**

- Ruff linting.
- Pytest execution.
- Docker image build.
- Container image publishing.

**Observability**

- OpenTelemetry tracing.
- Prometheus metrics.
- Grafana dashboards:
  - RAG Application Health.
  - AI/RAG Performance.
  - Kafka Monitoring.

**Expected outcome:** An event-driven application with automated testing, asynchronous document processing, and operational visibility.

Git tag: `v2.0.0`

### V3.0.0 — Cloud-Native Platform


Goal: Deploy the platform using production-oriented cloud infrastructure and GitOps.

Implementation:

**AWS and Boto3**

- AWS SDK integration.
- S3 document storage.
- Bedrock model integration.
- CloudWatch monitoring.
- Secrets Manager integration.

**Terraform**

Modular infrastructure:

- `networking`
- `s3`
- `iam`
- `database`
- `eks`

Environment separation:

- `dev`
- `prod`

**Kubernetes and GitOps**

- Kubernetes application workloads.
- Kubernetes configuration and secrets integration.
- ArgoCD application deployment.
- GitOps-based release management.
- Deployment rollback strategy.

**Reliability and cost**

- Load testing.
- Failure testing.
- Resource monitoring.
- Cost guardrails.
- Deployment validation.

**Expected outcome:** A cloud-native RAG platform with infrastructure managed through Terraform and application delivery managed through ArgoCD.

Git tag: `v3.0.0`

> **Cost guardrail:** Develop and validate locally using Docker Compose and Kind before provisioning EKS, RDS, or other paid AWS resources. Use explicit budgets, cleanup procedures, and environment-specific Terraform plans.

---

## 🔌 API Reference

The following endpoints define the planned core API surface. Request and response schemas may evolve during implementation.

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/documents/upload` | Upload a document for ingestion |
| `GET` | `/documents` | List uploaded documents |
| `GET` | `/documents/{id}` | Retrieve document metadata and processing status |
| `POST` | `/chat` | Ask a question using indexed documents |
| `GET` | `/health` | Check application health |

### Example: Upload a document

```bash
curl -X POST "http://localhost:8000/documents/upload" \
  -F "file=@sample.pdf"
```

### Example: List documents

```bash
curl "http://localhost:8000/documents"
```

### Example: Ask a question

```bash
curl -X POST "http://localhost:8000/chat" \
  -H "Content-Type: application/json" \
  -d '{
    "question": "What are the key points in the uploaded document?"
  }'
```

### Example: Health check

```bash
curl "http://localhost:8000/health"
```

Example response shapes, subject to implementation:

```json
{
  "answer": "The document describes the following key points...",
  "citations": [
    {
      "document_id": "doc-123",
      "filename": "sample.pdf",
      "page": 2
    }
  ]
}
```

---

## 📁 Repository Structure

The project uses a single monorepo. Directories are introduced incrementally as their corresponding release milestones are implemented.

```text
Enterprise_Knowledge_Intelligence_Platform/
│
├── backend/
│   ├── app/
│   │   ├── api/
│   │   ├── core/
│   │   ├── services/
│   │   ├── schemas/
│   │   ├── models/
│   │   │
│   │   ├── rag/
│   │   │   ├── ingestion/
│   │   │   ├── retrieval/
│   │   │   ├── generation/
│   │   │   └── evaluation/
│   │   │
│   │   ├── graph/
│   │   ├── kafka/
│   │   ├── aws/
│   │   └── observability/
│   │
│   └── requirements.txt
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── evaluation/
│
├── frontend/
│
├── automation/
│   └── n8n/
│
├── infrastructure/
│   ├── terraform/
│   │   ├── modules/
│   │   │   ├── networking/
│   │   │   ├── s3/
│   │   │   ├── iam/
│   │   │   ├── database/
│   │   │   └── eks/
│   │   └── environments/
│   │       ├── dev/
│   │       └── prod/
│   │
│   └── kubernetes/
│
├── monitoring/
│   ├── prometheus/
│   ├── grafana/
│   └── otel-collector/
│
├── docker/
│
├── .github/
│   └── workflows/
│
├── docs/
│   ├── architecture/
│   ├── api/
│   └── decisions/
│
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

---

## ⚙️ Getting Started

The initial development environment targets `v1.0.0`. Kafka, n8n, monitoring infrastructure, and AWS deployment components are added in subsequent releases.

### Prerequisites

Install the following tools:

- Python 3.11 or later.
- Git.
- Docker Desktop or Docker Engine.
- Docker Compose.
- AWS account and credentials for Amazon Bedrock access.

AWS credentials are only required when using Bedrock or other AWS integrations.

### 1. Clone the repository

```bash
git clone https://github.com/<GITHUB_USERNAME>/Enterprise_Knowledge_Intelligence_Platform.git

cd Enterprise_Knowledge_Intelligence_Platform
```

### 2. Create a Python virtual environment

Windows:

```bash
python -m venv .venv

.venv\Scripts\activate
```

Linux/macOS:

```bash
python3 -m venv .venv

source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r backend/requirements.txt
```

> Dependency manifests and installation commands will be finalized as the backend structure is implemented.

### 4. Configure environment variables

```bash
cp .env.example .env
```

On Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

Update the configuration with your local database and model settings.

### 5. Start the local infrastructure

```bash
docker compose up -d
```

### 6. Run the FastAPI application

The following command assumes the application entry point is `backend/app/main.py` and that the `app` package is importable from the backend directory.

```bash
cd backend

uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

### 7. Explore the API

Open:

- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`
- Health endpoint: `http://localhost:8000/health`

### 8. Run tests

```bash
pytest
```

Run linting:

```bash
ruff check .
```

> **Quickstart status:** Commands and paths are the intended local-development workflow. Adjust them to match the actual files and services available in the current release. Do not assume the complete `v3.0.0` infrastructure exists in `v1.0.0`.

---

## 🔐 Environment Configuration

Create a `.env.example` file and commit only placeholder values.

Never commit actual credentials, API keys, AWS access keys, database passwords, or production secrets.

Example configuration:

```dotenv
# Application
APP_NAME=enterprise-knowledge-intelligence-platform
APP_ENV=development
DEBUG=true
API_HOST=0.0.0.0
API_PORT=8000

# PostgreSQL
DATABASE_URL=postgresql+psycopg://user:password@localhost:5432/knowledge_db

# Amazon Bedrock
AWS_REGION=ap-south-1
BEDROCK_LLM_MODEL_ID=<BEDROCK_LLM_MODEL_ID>
BEDROCK_EMBEDDING_MODEL_ID=<BEDROCK_EMBEDDING_MODEL_ID>

# Amazon S3 - introduced in V3
S3_BUCKET_NAME=<S3_BUCKET_NAME>

# Kafka - introduced in V2
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_INGESTION_TOPIC=<INGESTION_TOPIC>
KAFKA_DLQ_TOPIC=<DLQ_TOPIC>

# Observability - introduced in V2
OTEL_SERVICE_NAME=knowledge-platform-api
OTEL_EXPORTER_OTLP_ENDPOINT=<OTEL_COLLECTOR_ENDPOINT>

# Logging
LOG_LEVEL=INFO
```

**Configuration notes**

- Replace every placeholder with an environment-specific value.
- The AWS region, Bedrock model IDs, bucket names, Kafka topics, and telemetry endpoint are deployment-dependent.
- Keep development and production configurations separate.
- Use IAM roles and AWS Secrets Manager for cloud credentials and secrets rather than embedding them in application code.
- Never commit `.env` files.

---

## 📊 Evaluation and Observability

A production-oriented RAG system must be evaluated at both retrieval and generation stages.

### RAG evaluation metrics

| Metric | What it measures |
|---|---|
| Context Precision | Whether retrieved chunks are relevant |
| Context Recall | Whether the retrieval process finds the required evidence |
| Faithfulness | Whether the generated answer is supported by the retrieved context |
| Answer Relevancy | Whether the answer addresses the user's question |
| Retrieval Latency | Time spent retrieving and ranking document chunks |
| Generation Latency | Time spent generating the answer |
| Estimated Cost per Query | Approximate model and processing cost per request |

A representative evaluation dataset should contain 50–100 question-answer examples with expected supporting document context.

### Monitoring dashboards

| Dashboard | Key signals |
|---|---|
| RAG Application Health | API availability, errors, request rate, latency |
| AI/RAG Performance | Retrieval latency, generation latency, token usage, evaluation metrics |
| Kafka Monitoring | Consumer lag, processing rate, retries, DLQ events |

### Observability pipeline

```text
FastAPI / LangGraph / Kafka Workers
                  |
             OpenTelemetry
                  |
           Metrics and Traces
                  |
              Prometheus
                  |
               Grafana
```

OpenTelemetry provides instrumentation and telemetry collection. Prometheus stores and exposes metrics, while Grafana provides dashboards and visualization.

CloudWatch is introduced in `v3.0.0` for AWS-side monitoring and logs.

---

## 🛡️ Reliability and Failure Testing

The system should be tested against failures rather than only successful request paths.

| Scenario | Expected behavior |
|---|---|
| Kafka unavailable | Ingestion requests should fail safely or follow a defined retry strategy |
| Duplicate Kafka event | Idempotency should prevent duplicate document processing |
| Database unavailable | Requests should return controlled errors; recovery should be observable |
| LLM unavailable | Generation should fail gracefully without fabricating an answer |
| Invalid PDF | Document should be rejected or marked as failed |
| Empty retrieval | Return an insufficient-context response |
| Kafka consumer crash | Unprocessed messages should remain recoverable |
| Container crash | Services should recover according to their restart and orchestration policies |
| Deployment failure | Rollback should restore the last known-good version |

### Reliability objectives

- No silent document-processing failures.
- No duplicate processing caused by repeated events.
- No unsupported answers when retrieval returns insufficient context.
- Observable failures across API, worker, model, and infrastructure layers.
- Reproducible deployments and controlled rollback procedures.

---

## 🗺️ Future Improvements

Potential improvements after the initial 90-day roadmap:

- Hybrid search combining vector and keyword retrieval.
- Advanced reranking strategies.
- Document-level access control.
- Multi-tenant knowledge bases.
- Query caching.
- Advanced ingestion deduplication.
- Automated RAG evaluation in CI/CD.
- More sophisticated feedback and quality-monitoring loops.
- Autoscaling and workload isolation.
- Advanced cost and token-usage optimization.

These are potential extensions, not commitments within the initial three release milestones.

---

## 🤝 Contributing

Contributions, improvements, and technical discussions are welcome.

1. Fork the repository.
2. Create a feature branch.
3. Implement and test your changes.
4. Run linting and automated tests.
5. Submit a pull request with a clear description.

Keep pull requests focused and document significant architectural changes.

---

## 📄 License

This project is currently under development.

A license will be added when the repository's distribution and reuse terms are finalized.

---

## 🎯 Project Objective

**Build a production-oriented AI platform, not just another RAG chatbot.**

This project is a practical engineering journey through:

- RAG application development.
- Stateful AI workflow orchestration.
- Event-driven system design.
- Distributed processing.
- API engineering.
- CI/CD automation.
- Observability and reliability.
- Infrastructure as Code.
- Kubernetes and GitOps.
- AWS cloud architecture.

**One repository. Three releases. Ninety days. From a working RAG application to an observable, event-driven, cloud-native knowledge platform.**

