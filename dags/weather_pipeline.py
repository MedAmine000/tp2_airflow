"""
TP 2 - Premier DAG Airflow
Pipeline meteo : collecte, validation, chargement

Le decoupage suit la logique du TP1 :
- separer la collecte de la validation
- ne pas charger de donnee invalide
- chaque tache a une seule responsabilite

Auteur : Korniti
Date   : 2026-06-08
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json


# -- Fonctions metier --

REQUIRED_FIELDS = ["ville", "temperature", "humidite", "date"]


def fetch_weather_data(**kwargs):
    """Recupere les donnees meteo depuis l'API."""
    print("Appel API meteo en cours...")

    # Simulation (en production : requests.get vers une vraie API)
    data = {
        "ville": "Paris",
        "temperature": 18.5,
        "humidite": 62,
        "date": kwargs["ds"],
    }

    print(f"Reponse API recue : {json.dumps(data, indent=2)}")
    return data


def validate_weather_data(**kwargs):
    """Valide la reponse API : champs obligatoires et coherence minimale."""
    ti = kwargs["ti"]
    raw_data = ti.xcom_pull(task_ids="fetch_weather")

    # Controle technique : donnee recue ?
    if raw_data is None:
        raise ValueError("Echec technique : aucune donnee recue de fetch_weather")

    # Controle des champs obligatoires
    missing = [f for f in REQUIRED_FIELDS if f not in raw_data or raw_data[f] is None]
    if missing:
        raise ValueError(f"Donnee incomplete : champs manquants = {missing}")

    # Controle de coherence metier (temperature plausible)
    temp = raw_data["temperature"]
    if not (-80 <= temp <= 60):
        raise ValueError(f"Donnee aberrante : temperature={temp}")

    print(f"Validation OK : tous les champs presents, valeurs coherentes")
    print(f"  ville={raw_data['ville']}, temperature={temp}, humidite={raw_data['humidite']}")
    return raw_data


def load_weather_data(**kwargs):
    """Charge les donnees validees en base."""
    ti = kwargs["ti"]
    valid_data = ti.xcom_pull(task_ids="validate_weather")

    if valid_data is None:
        raise ValueError("Aucune donnee validee a charger")

    # En production : insertion SQL via un hook PostgreSQL
    print("Chargement en base de donnees...")
    print(f"  INSERT INTO meteo (ville, temperature, humidite, date_mesure)")
    print(f"  VALUES ('{valid_data['ville']}', {valid_data['temperature']}, "
          f"{valid_data['humidite']}, '{valid_data['date']}')")
    print("Chargement termine.")


# -- Definition du DAG --

default_args = {
    "owner": "korniti",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="weather_pipeline",
    description="Pipeline meteo : collecte, validation, chargement",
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

    # Dependances :
    # - validate depend de fetch (besoin de la reponse API)
    # - load depend de validate (on ne charge jamais de donnee invalide)
    fetch_weather >> validate_weather >> load_weather
