# Adaptive Social Engineering Defense Framework (ASEDF)

This project implements an Adaptive Social Engineering Defense Framework, leveraging AI to detect and respond to sophisticated, AI-generated social engineering attempts (e.g., hyper-personalized phishing, deepfake voice/video calls).

---

## Project Structure and Technologies

The framework is modularized into several Python components, designed for high scalability and real-time processing. It primarily communicates via **Apache Kafka** as its high-throughput event bus and stores data in a **PostgreSQL** database. The core logic is orchestrated by a single **FastAPI** application that manages all processing modules and exposes APIs.

Here's a breakdown of the key technologies and architectural decisions:

* **Language**: Python 3.10+
* **Web Framework**: **FastAPI** for building high-performance APIs (dashboard, human review, orchestrator health).
* **Asynchronous Operations**: Fully leveraging **`asyncio`** for concurrent and non-blocking I/O operations, critical for real-time data streams.
* **Event Bus**: **Apache Kafka** for reliable, scalable, and fault-tolerant message queuing between different processing stages.
* **Database**: **PostgreSQL** for structured data storage, managed with **SQLModel** (a combination of SQLAlchemy and Pydantic) for elegant ORM interactions.
* **Containerization**: **Docker** and **Docker Compose** for consistent, reproducible, and isolated development and deployment environments.
* **Machine Learning/AI**:
    * **`transformers`**: For advanced NLP tasks (LLM analysis, sentiment, intent).
    * **`opencv-python`**, **`librosa`**: For deepfake detection and analysis of multimedia content (images, voice, video).
    * **`scikit-learn`**: For traditional ML tasks like baseline generation and anomaly detection.

---

## Core Modules

The framework is divided into several interconnected modules, each handling a specific aspect of the defense process:

1.  **Ingestion & Preprocessing**: Fetches raw communications (email, chat, voice, video) and transforms them into a standardized format for further analysis.
    * `src/module1_ingestion/email_ingestor.py`
    * `src/module1_ingestion/chat_ingestor.py`
    * `src/module1_ingestion/voice_video_ingestor.py`
    * `src/module1_ingestion/preprocessor.py` (consumes raw, produces preprocessed messages)

2.  **Contextual Anomaly Detection**: Establishes baselines of normal communication patterns and flags deviations that might indicate social engineering.
    * `src/module2_context_anomaly/baseline_generator.py` (runs periodically or on demand)
    * `src/module2_context_anomaly/anomaly_detector.py`
    * `src/module2_context_anomaly/topic_drift_detector.py`

3.  **Content Analysis**: Deeply analyzes the content of communications for malicious intent, sentiment, and other linguistic cues.
    * `src/module3_content_analysis/llm_analyzer.py`
    * `src/module3_content_analysis/sentiment_analyzer.py`
    * `src/module3_content_analysis/intent_recognizer.py`

4.  **Deepfake Authentication**: Employs advanced AI models to detect sophisticated deepfake elements in multimedia communications.
    * `src/module4_deepfake_auth/image_authenticator.py`
    * `src/module4_deepfake_auth/voice_authenticator.py`
    * `src/module4_deepfake_auth/video_authenticator.py`
    * `src/module4_deepfake_auth/multimodal_fusion.py`

5.  **Decision Engine**: Fuses results from all analysis modules, aggregates scores, classifies threats, and generates explainability for final decisions.
    * `src/module5_decision_engine/fusion_engine.py`
    * `src/module5_decision_engine/decision_maker.py`

6.  **Response & SOAR**: Automates defensive actions based on the decisions, integrating with Security Orchestration, Automation, and Response (SOAR) platforms.
    * `src/module6_response_soar/alert_manager.py`
    * `src/module6_response_soar/communication_blocker.py`
    * `src/module6_response_soar/user_notifier.py`
    * `src/module6_response_soar/soar_integrator.py`
    * `src/module6_response_soar/counter_engagement_agent.py`

7.  **Feedback & MLOps**: Facilitates human review, data annotation, model retraining, and performance monitoring for continuous improvement.
    * `src/module7_feedback_mlops/human_review_api.py` (FastAPI endpoint for human interaction)
    * `src/module7_feedback_mlops/data_annotator.py`
    * `src/module7_feedback_mlops/model_retrainer.py`
    * `src/module7_feedback_mlops/performance_monitor.py`

8.  **Dashboard Application**: A separate FastAPI application providing a real-time visualization of alerts, system status, and analytical insights.
    * `src/dashboard_app/api.py`

---

## Setup and Running the Project

This project uses Docker Compose for easy setup and management of all services.

### Prerequisites

* **Docker Desktop** (or Docker Engine and Docker Compose on Linux) installed on your system.

### 1. Clone the Repository

```bash
git clone [https://github.com/your-username/Adaptive-Social-Engineering-Defense-Framework.git](https://github.com/your-username/Adaptive-Social-Engineering-Defense-Framework.git)
cd Adaptive-Social-Engineering-Defense-Framework
```

### 2. Configure Environment Variables

Create a .env file in the root directory of the project based on the provided .env.example template. This file will contain critical configurations like database credentials, Kafka settings, and API keys.

```bash
cp .env.example .env
```

Edit the .env file and fill in your specific values. Pay close attention to:

* DATABASE_URL
* KAFKA_BOOTSTRAP_SERVERS (defaults to localhost:9092 if running locally via Docker Compose)
* Any external API keys (e.g., EMAIL_API_KEY, SLACK_WEBHOOK_URL)
* Feature toggles (ENABLE_COUNTER_ENGAGEMENT, etc.)

### 3. Build and Run with Docker Compose

From the project root directory, execute the following command:

```bash
docker compose up --build -d
```

* **`docker compose up`**: Starts all services defined in docker-compose.yml.
* **`--build`**: Forces Docker to re-build the ase_orchestrator image (and other service images if their context/Dockerfile changes). This is important for the first run or after code changes.
* **`-d`**: Runs the containers in detached mode (in the background).

This command will:

* Build the ase_orchestrator Docker image.
* Start zookeeper and kafka services.
* Start the db (PostgreSQL) service.
* Once db and kafka are healthy, it will start the ase_orchestrator service, which then initializes the database, connects to Kafka, and launches all internal processing modules and the FastAPI dashboard/human review APIs.

### 4. Accessing the Services

Once all services are up and running:

* **ASE Orchestrator Health API**: `http://localhost:8000/health`
* **Dashboard API**: `http://localhost:5000/docs` (Swagger UI for dashboard endpoints)
* **Human Review API**: `http://localhost:5001/docs` (Swagger UI for human review endpoints)
* **PostgreSQL Database**: Accessible on `localhost:5432`

---

## Development

For local development, the `volumes` section in `docker-compose.yml` mounts your local `src`, `models`, and `data` directories into the container, allowing for live code changes without rebuilding the Docker image (`--reload` flag in `src/main.py`'s uvicorn command).

### Running Tests

To run the unit and integration tests:

```bash
docker compose run --rm ase_orchestrator pytest
```

* **`docker compose run --rm ase_orchestrator`**: Creates a new container from the ase_orchestrator image, runs the specified command, and then removes the container.
* **`pytest`**: The command to execute the tests.

---

## Contributing

We welcome contributions! Please see our `CONTRIBUTING.md` (if you plan to create one) for guidelines.

---

