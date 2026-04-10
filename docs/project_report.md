# Projet Data Engineering

## Sujet choisi

Le projet porte sur l'analyse des retards de vols à l'aéroport international de Denver.

## Problématique

L'objectif est de comprendre :

- quand les retards sont les plus fréquents
- quelles causes expliquent le plus de minutes de retard
- si la météo joue un rôle important
- comment Denver se compare à Phoenix sur la même période

## Architecture retenue

Le projet suit une architecture simple en plusieurs étapes :

- `feeder.py` pour l'ingestion des données dans `raw`
- `processor.py` pour le nettoyage, la validation et la construction de `silver`
- `datamart.py` pour la création des tables finales
- `src/api/main.py` pour l'API REST
- `src/dashboard/app.py` pour la visualisation

## Jeux de données

- `DEN.csv.zip` : vols au départ de Denver entre `2021-01-01` et `2023-12-31`, environ `959 826` lignes
- `PHX.csv.zip` : vols au départ de Phoenix entre `2021-01-01` et `2023-12-31`, environ `511 745` lignes
- `weather_data_den.csv` : données météo horaires de Denver entre `2022-09-01` et `2023-03-16`
- `weather_data_phx.csv` : données météo horaires de Phoenix sur la même période

## Règles de validation

Les principales validations mises en place dans `processor.py` sont :

- date de vol valide
- origine présente
- destination présente
- origine différente de destination
- temps de retard non négatifs
- colonnes de causes non négatives
- raison d'annulation présente si le vol est annulé

## Transformations réalisées

Les traitements effectués sont les suivants :

- conversion des dates et enrichissement calendaire
- mise au bon type des colonnes utiles
- jointure entre vols et météo externe
- agrégations métier
- utilisation d'une window function pour classer les compagnies par mois
- mise en cache des jeux intermédiaires dans la version Spark

## Datamarts produits

- `mart_den_daily_overview`
- `mart_den_carrier_monthly`
- `mart_den_delay_causes`
- `mart_den_weather_impact`
- `mart_airport_monthly_comparison`
- `mart_validation_summary`

## Quelques résultats

Sur Denver, on observe notamment :

- un taux de retard global d'environ `51.54%`
- un taux d'annulation d'environ `2.57%`
- un retard moyen d'environ `37.85` minutes pour les vols retardés
- des causes principalement liées à `Carrier` et `LateAircraft`
- un taux de retard plus élevé quand il y a des précipitations sur la période météo disponible

## API

Les endpoints principaux sont :

- `POST /token`
- `GET /health`
- `GET /datamarts`
- `GET /datamarts/{table_name}?page=1&page_size=50`

## Visualisation

Le dashboard permet de voir :

- l'évolution quotidienne des retards
- les compagnies les plus touchées
- la répartition des causes
- la comparaison Denver / Phoenix
- un tableau de lecture de l'effet météo

