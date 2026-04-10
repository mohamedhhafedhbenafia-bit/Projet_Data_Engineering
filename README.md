# Projet Data Engineering

Ce projet a pour but d'analyser les retards de vols au départ de l'aéroport international de Denver.
L'idée est de comprendre à quels moments les retards sont les plus fréquents et quelles causes reviennent le plus souvent.

## Structure du projet

```text
Projet_Data_Engineering/
|-- DEN.csv.zip
|-- PHX.csv.zip
|-- weather_data_den.csv
|-- weather_data_phx.csv
|-- config/
|   `-- project_config.yaml
|-- data_lake/
|   |-- raw/
|   `-- silver/
|-- datamart/
|-- docs/
|   `-- project_report.md
|-- logs/
|-- src/
|   |-- api/
|   |   `-- main.py
|   |-- dashboard/
|   |   `-- app.py
|   `-- jobs/
|       |-- common.py
|       |-- feeder.py
|       |-- processor.py
|       `-- datamart.py
`-- run_pipeline.ps1
```

## Sujet choisi

Le sujet retenu est le suivant :
pourquoi les vols au départ de Denver sont en retard, à quels moments cela arrive le plus et quelles causes expliquent le mieux ces retards.

## Architecture utilisée

Le projet suit une logique simple de type médaillon :

- `feeder.py` lit les fichiers sources et alimente la couche `raw`
- `processor.py` nettoie les données, applique des règles de validation et construit la couche `silver`
- `datamart.py` prépare les tables finales dans une base SQLite
- `FastAPI` permet d'exposer les datamarts via une API
- `Streamlit` permet d'afficher une visualisation des résultats

Les couches `raw` et `silver` sont partitionnées avec :
`ingestion_year`, `ingestion_month`, `ingestion_day`

## Lancer le pipeline

Depuis `C:\Users\msi\Desktop\Projet_Data_Engineering` :

```powershell
python -m src.jobs.feeder --config .\config\project_config.yaml
python -m src.jobs.processor --config .\config\project_config.yaml
python -m src.jobs.datamart --config .\config\project_config.yaml
```

Ou directement :

```powershell
.\run_pipeline.ps1
```

## Lancer l'API

```powershell
$env:DATAMART_DB="C:\Users\msi\Desktop\Projet_Data_Engineering\datamart\flight_delay_marts.sqlite"
python -m uvicorn src.api.main:app --reload
```

Identifiants de test :

- utilisateur : `admin`
- mot de passe : `admin123`

## Lancer le dashboard

```powershell
streamlit run .\src\dashboard\app.py
```

## Datamarts créés

- `mart_den_daily_overview`
- `mart_den_carrier_monthly`
- `mart_den_delay_causes`
- `mart_den_weather_impact`
- `mart_airport_monthly_comparison`
- `mart_validation_summary`

## Remarque

Le sujet demande une exécution avec Spark. La structure du projet a bien été pensée dans ce sens.
Sur cette machine, l'environnement Spark sous Windows reste limité à cause de la configuration locale Hadoop.
Pour éviter de bloquer le projet, un mode de secours permet quand même de produire les résultats localement.

