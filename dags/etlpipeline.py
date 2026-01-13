from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.decorators import task
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
import json

with DAG(
    dag_id='nasa_eonet_etl',
    start_date=datetime(2025, 1, 1),
    schedule='@daily',
    catchup=False,
) as dag:

    # ---------------------------
    # Step 1: Create Table
    # ---------------------------
    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id='my_postgres_connection')

        create_table_query = """
        CREATE TABLE IF NOT EXISTS eonet_events (
            event_id TEXT PRIMARY KEY,
            title TEXT,
            category TEXT,
            status TEXT,
            event_date TIMESTAMP,
            source TEXT
        );
        """
        postgres_hook.run(create_table_query)

    # ---------------------------
    # Step 2: Extract from EONET
    # ---------------------------
    extract_eonet = HttpOperator(
        task_id='extract_eonet',
        http_conn_id='eonet_api',
        endpoint='api/v3/events',
        method='GET',
        response_filter=lambda response: json.loads(response.text),
        log_response=True
    )

    # ---------------------------
    # Step 3: Transform
    # ---------------------------
    @task
    def transform_eonet_data(response):
        events = response.get("events", [])
        MAX_EVENTS = 2   # 👈 limit for free tier

        transformed = []

        for event in events[:MAX_EVENTS]:
            event_id = event.get("id")
            title = event.get("title")
            category = event.get("categories", [{}])[0].get("title", "Unknown")
            status = event.get("status", "unknown")

            geometry = event.get("geometry", [])
            event_date = geometry[0].get("date") if geometry else None

            sources = event.get("sources", [])
            source = sources[0].get("id") if sources else None

            transformed.append({
                "event_id": event_id,
                "title": title,
                "category": category,
                "status": status,
                "event_date": event_date,
                "source": source
            })

        return transformed

    # ---------------------------
    # Step 4: Load to Postgres
    # ---------------------------
    @task
    def load_eonet_to_postgres(events):
        postgres_hook = PostgresHook(postgres_conn_id='my_postgres_connection')

        insert_query = """
        INSERT INTO eonet_events (event_id, title, category, status, event_date, source)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING;
        """

        for e in events:
            postgres_hook.run(insert_query, parameters=(
                e["event_id"],
                e["title"],
                e["category"],
                e["status"],
                e["event_date"],
                e["source"]
            ))

    # ---------------------------
    # DAG FLOW (Dependencies)
    # ---------------------------
    create_table() >> extract_eonet

    api_response = extract_eonet.output

    transformed_data = transform_eonet_data(api_response)

    load_eonet_to_postgres(transformed_data)
