# Monitoring intelligent des logs

Ce projet met en place une chaine de monitoring de logs en temps reel.

Flux principal:

`Generateur de logs -> Kafka -> Spark Structured Streaming -> Elasticsearch -> Kibana`

Le but est de simuler des logs applicatifs, calculer des metriques en continu, puis visualiser le resultat dans Kibana.

## Ce que fait le projet

- genere des logs pour plusieurs services
- envoie les logs dans Kafka
- traite le flux avec Spark Structured Streaming
- calcule des metriques comme le volume de logs et le taux d'erreur
- stocke les resultats dans Elasticsearch
- affiche les donnees dans Kibana

## Stack

- Kafka + Zookeeper
- Spark Structured Streaming
- Elasticsearch
- Kibana
- Docker Compose

## Prerequis

Pour utiliser le projet, il suffit principalement d'avoir:

- Docker Desktop
- Docker Compose v2

## Structure du projet

```text
monitoring-logs/
|-- docker-compose.yml
|-- .env.example
|-- Dockerfile.generator
|-- Dockerfile.spark
|-- generator/
|   |-- generator.py
|   `-- kafka_producer.py
|-- pipeline/
|   |-- spark_pipeline.py
|   |-- parser.py
|   |-- metrics.py
|   `-- alerts.py
|-- storage/
|   `-- elasticsearch_sink.py
`-- scripts/
    `-- create_kibana_dashboard.py
```

## Lancement rapide

1. Aller dans le dossier du projet:

```bash
cd monitoring-logs
```

2. Creer un fichier `.env` a partir de l'exemple:
```

3. Lancer toute la stack:

```bash 
docker compose up -d --build
```

4. Verifier les conteneurs:

```bash
docker compose ps
```

Le conteneur `kafka-init` peut etre en `exited`, c'est normal: il sert seulement a creer le topic Kafka au demarrage.

## Acces aux interfaces

Une fois la stack demarree:

- Kibana: `http://localhost:5601`
- Elasticsearch: `http://localhost:9200`
- AKHQ: `http://localhost:8080`

## Verification rapide

Pour voir si le pipeline tourne bien:

```bash
docker compose logs -f spark
```

Pour voir les logs generes:

```bash
docker compose logs -f generator
```

Pour verifier que des donnees arrivent dans Elasticsearch:

```text
http://localhost:9200/logs-metrics/_count?pretty
```

Si le compteur augmente, le pipeline fonctionne.

## Configuration utile

La configuration se fait via le fichier `.env`.

Les variables les plus utiles sont:

- `KAFKA_TOPIC`: topic Kafka des logs
- `GENERATOR_SERVICES`: liste des services simules
- `GENERATOR_ERROR_RATE`: taux d'erreurs generees
- `GENERATOR_INTERVAL_MS`: frequence d'envoi des logs
- `SPARK_WINDOW_DURATION`: taille de la fenetre d'analyse
- `SPARK_SLIDE_INTERVAL`: frequence de recalcul
- `ALERT_THRESHOLD`: seuil d'alerte
- `ES_INDEX`: index Elasticsearch cible
- `SLACK_WEBHOOK_URL`: optionnel pour les alertes Slack

Dans la plupart des cas, les valeurs de `.env.example` suffisent.

## Arret et reinitialisation

Arreter les conteneurs:

```bash
docker compose down
```

Repartir de zero en supprimant aussi les volumes:

```bash
docker compose down -v
```

## En resume

Ce projet permet de demontrer un pipeline complet de monitoring de logs avec Kafka, Spark, Elasticsearch et Kibana. Toute la stack se lance avec Docker Compose, ce qui facilite le partage et la reprise du projet par d'autres personnes.
