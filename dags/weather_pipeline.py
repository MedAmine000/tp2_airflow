"""TP 2 - Pipeline meteo avec PostgreSQL.

Collecte -> Validation -> Chargement en base reelle.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

REQUIRED_FIELDS = ["ville", "temperature", "humidite", "date"]
POSTGRES_CONN_ID = "postgres_meteo"


def fetch_weather_data(**kwargs):
    """Appelle l'API meteo et retourne la reponse brute."""
    data = {
        "ville": "Paris",
        "temperature": 18.5,
        "humidite": 62,
        "date": kwargs["ds"],
    }
    print(f"Reponse API : {data}")
    return data


def validate_weather_data(**kwargs):
    """Verifie champs obligatoires et coherence."""
    ti = kwargs["ti"]
    raw_data = ti.xcom_pull(task_ids="fetch_weather")

    if raw_data is None:
        raise ValueError("Aucune donnee recue de fetch_weather")

    missing = [f for f in REQUIRED_FIELDS if f not in raw_data or raw_data[f] is None]
    if missing:
        raise ValueError(f"Champs manquants : {missing}")

    temp = raw_data["temperature"]
    if not (-80 <= temp <= 60):
        raise ValueError(f"Temperature aberrante : {temp}")

    print(f"Validation OK : {raw_data['ville']}, {temp}C, {raw_data['humidite']}%")
    return raw_data


def load_weather_data(**kwargs):
    """Insere les donnees validees dans PostgreSQL."""
    ti = kwargs["ti"]
    data = ti.xcom_pull(task_ids="validate_weather")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(
        "INSERT INTO meteo (ville, temperature, humidite, date_mesure) VALUES (%s, %s, %s, %s)",
        parameters=(data["ville"], data["temperature"], data["humidite"], data["date"]),
    )
    print(f"Insere en base : {data['ville']}, {data['temperature']}C, {data['date']}")


default_args = {
    "owner": "korniti",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="weather_pipeline",
    description="Pipeline meteo : collecte, validation, chargement PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["tp2", "meteo"],
) as dag:

    fetch_weather = PythonOperator(
        task_id="fetch_weather",
        python_callable=fetch_weather_data,
    )

    validate_weather = PythonOperator(
        task_id="validate_weather",
        python_callable=validate_weather_data,
    )

    load_weather = PythonOperator(
        task_id="load_weather",
        python_callable=load_weather_data,
    )

    fetch_weather >> validate_weather >> load_weather
