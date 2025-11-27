# Projet Pipeline de donnees ETL

![architecture etl](img/new_etl_diagram_screemshot.png)

## Contexte & Objectif

Ce projet a pour but de construire un pipeline de données automatisé pour :

- Collecter quotidiennement les données par Web scrapping.
- Les transformer 
- Charger les données transformées dans une base PostgreSQL.
- Automatiser ce pipeline avec Airflow

## Stack Technique
- Python
- Apache Airflow
- Docker
- Postgresql & pgadmin

## Pipeline de Traitement

### Extraction
Les données sont extraites à travers un site internet par web Scrapping.

### Transformation
La transformation concernne la colonne price que je converti en Euro

### Chargement
Enfin les données sont chargés dans ma base de données Postgresql

### Orchestration
Airflow automatise le pipeline avec un DAG : extraction → transformation → chargement.


























