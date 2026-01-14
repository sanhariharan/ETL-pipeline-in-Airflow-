# 🚀 Production-Style ETL Pipeline using Apache Airflow, Astro, Docker & PostgreSQL

![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-316192?logo=postgresql&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonaws&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Astro](https://img.shields.io/badge/Astronomer-Astro-5A67D8)

---

## 📌 Overview

This project implements a **production-style ETL (Extract, Transform, Load) data pipeline** using **Apache Airflow** to orchestrate real-world data ingestion from NASA's public APIs into **PostgreSQL**.

The system is designed to mimic **real industry data engineering and MLOps pipelines**, including:

- Scheduling
- Observability
- Retry handling
- Idempotent loads
- Cloud deployment (Astro)
- Cost-aware data ingestion
- Containerized infrastructure using Docker

---

## 🏗️ Architecture

    NASA EONET / APOD API
    |
    v
    Apache Airflow (Astro Runtime)
    |
    +--------------+
    | Extract |
    +--------------+
    |
    +--------------+
    | Transform |
    +--------------+
    |
    +--------------+
    | Load |
    | PostgreSQL |
    +--------------+
    |
    PostgreSQL
    (Local / AWS RDS)
    


---

## 🔁 Pipeline Workflow (DAG)

The Airflow DAG orchestrates the following steps:

  ### 1️⃣ Create Table (If Not Exists)
  - Uses `PostgresHook`
  - Ensures idempotent runs
  - Automatically prepares schema
  
  ### 2️⃣ Extract
  - Uses `HttpOperator`
  - Fetches data from:
    - NASA APOD API **or**
    - NASA EONET Events API
  - Response is JSON
  
  ### 3️⃣ Transform
  - Uses Airflow **TaskFlow API**
  - Cleans, normalizes, and selects fields
  - Limits number of records (cost control)
  
  ### 4️⃣ Load
  - Inserts into PostgreSQL
  - Uses `ON CONFLICT DO NOTHING` to prevent duplicates

---

## 🧠 Why Apache Airflow?

In real companies:

- Data moves **every day / every hour**
- Pipelines must:
  - Retry on failure
  - Be observable
  - Be debuggable
  - Be schedulable
  - Handle dependencies

Airflow is the **industry standard orchestration engine** for:

- Data Engineering
- Analytics Engineering
- MLOps pipelines

---

## ☁️ Why Astro?

- Managed Apache Airflow
- Production-ready runtime
- No infra headaches
- Built-in logging, scaling, monitoring
- Easy cloud deployment

---

## 💸 Cost-Aware Design

- Limits number of records per run
- Uses:
  - Astro hibernation
  - AWS free-tier RDS
- Prevents accidental high API & DB usage

---

## 🧰 Tech Stack

- **Python 3.12**
- **Apache Airflow**
- **Astro Runtime**
- **Docker & Docker Compose**
- **PostgreSQL**
- **AWS RDS**
- **NASA Open APIs**
- **GitHub (CI via Astro)**

---

## 📂 Project Structure

.
├── dags/
│ └── etlpipeline.py
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── .gitignore
├── .dockerignore
├── tests/
└── README.md


---

## ⚙️ Local Setup

### 1️⃣ Install Astro CLI

    curl -sSL https://install.astronomer.io | sudo bash

## 2️⃣ Start Airflow

    astro dev start
    Airflow UI: http://localhost:8080
    Postgres: localhost:5433

## 🔐 Airflow Connections
    PostgreSQL Connection
    Conn ID: my_postgres_connection
    Type: Postgres
    Host: postgres (or RDS endpoint in cloud)
    Schema: postgres
    Login: postgres
    Password: postgres
    Port: 5432

## EONET API Connection
    Conn ID: eonet_api
    Type: HTTP
    Host: https://eonet.gsfc.nasa.gov

## ☁️ Cloud Deployment (Astro)

    astro login
    astro deploy
    
    DAGs are tested before deploy
    Image is built & pushed automatically
    Airflow runs in Astro Cloud
    Database connects to AWS RDS


##🛢️ Database Schema

    CREATE TABLE eonet_events (
        event_id TEXT PRIMARY KEY,
        title TEXT,
        category TEXT,
        status TEXT,
        event_date TIMESTAMP,
        source TEXT
);
## 🧪 Verification
    sql
    Copy code
    SELECT * FROM eonet_events;

##🔥 What This Project Demonstrates
       
        Real-world ETL orchestration
        
        Cloud + Docker + Airflow integration
        
        Production mindset
        
        Cost control strategies
        
        Infrastructure debugging
        
        Connection & secrets management
        
        Enterprise data engineering workflow

📹 Demo
🎥 A full working demo video is attached in the project post.

## 🧑‍💻 Author
## Built by San Hariharan
## Focused on Data Engineering, MLOps & Production AI Systems.

⭐ If you like this project
Give it a ⭐ on GitHub — it helps a lot!

📜 License
MIT License
