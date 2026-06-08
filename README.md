# TP 2 - Premier DAG Airflow

Pipeline meteo avec 3 taches : collecte, validation, chargement.

---

## Lancer le projet

```bash
cd tp2_Airflow
docker compose up -d
```

http://localhost:8080 (login: admin / admin).

---

## Le DAG

```
fetch_weather  -->  validate_weather  -->  load_weather
```

| Tache            | Ce qu'elle fait                                                |
|------------------|----------------------------------------------------------------|
| fetch_weather    | Appelle l'API meteo et recupere la reponse brute               |
| validate_weather | Verifie que la reponse est exploitable (champs, coherence)     |
| load_weather     | Charge les donnees validees en base                            |

Chaque tache a un seul role. On ne melange pas collecte et validation.
On ne charge jamais une donnee qui n'a pas ete validee.

---

## Dependances

```python
fetch_weather >> validate_weather >> load_weather
```

- validate_weather depend de fetch_weather : elle a besoin de la reponse API.
- load_weather depend de validate_weather : on ne charge pas de donnee invalide.
- Pas de dependance artificielle.

---

## Gestion des erreurs

- Si l'API ne repond pas : fetch_weather echoue, les taches suivantes passent en upstream_failed.
- Si des champs obligatoires manquent : validate_weather leve une erreur, load_weather ne s'execute pas.
- Si la temperature est aberrante : validate_weather rejette la donnee.
- Airflow gere le retry (1 retry apres 2 minutes, configurable dans default_args).

---

## Utilisation

1. Activer le DAG "weather_pipeline" dans l'interface (toggle ON).
2. Cliquer sur "Trigger DAG" pour lancer manuellement.
3. Cliquer sur une tache puis onglet "Logs" pour voir ce qu'elle a fait.

---

## Arreter

```bash
docker compose down
```

---

## Structure du projet

```
tp2_Airflow/
  docker-compose.yml       # Lance Airflow en local
  dags/
    weather_pipeline.py    # Le DAG
  README.md                # Ce fichier
```
