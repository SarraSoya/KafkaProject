# Monitoring intelligent des logs - Mini-Projet 6

Pipeline complet de monitoring temps reel:

Kafka -> Spark Structured Streaming -> Elasticsearch -> Kibana

## Prerequis

- Docker Desktop 24+
- Docker Compose v2
- Python 3.10+
- Java 11+

## Structure du projet

```text
monitoring-logs/
├── docker-compose.yml
├── .env
├── .env.example
├── generator/
│   ├── generator.py
│   ├── kafka_producer.py
│   └── requirements.txt
├── pipeline/
│   ├── spark_pipeline.py
│   ├── parser.py
│   ├── metrics.py
│   └── alerts.py
├── storage/
│   └── elasticsearch_sink.py
└── README.md
```

## Configuration

Le fichier `.env` centralise toute la configuration:

- `KAFKA_BROKER`: adresse du broker Kafka
- `KAFKA_TOPIC`: topic des logs applicatifs
- `GENERATOR_SERVICES`: liste des services simules
- `GENERATOR_ERROR_RATE`: taux moyen d'erreurs
- `GENERATOR_INTERVAL_MS`: frequence d'emission des logs
- `SPARK_WINDOW_DURATION`: taille de la fenetre d'analyse
- `SPARK_SLIDE_INTERVAL`: frequence de recalcul des metriques
- `ALERT_THRESHOLD`: seuil d'alerte
- `ALERT_MIN_TOTAL_LOGS`: minimum de logs avant de considerer une alerte exploitable
- `ALERT_MEDIUM_MIN_ERRORS`, `ALERT_HIGH_MIN_ERRORS`, `ALERT_CRITICAL_MIN_ERRORS`: garde-fous pour eviter les faux positifs sur petits volumes
- `ALERT_CONSECUTIVE_WINDOWS`: nombre de fenetres consecutives avant ouverture d'une alerte
- `ALERT_RECOVERY_WINDOWS`: nombre de fenetres saines avant notification de retablissement
- `ALERT_NOTIFICATION_COOLDOWN_SECONDS`: delai minimal entre deux notifications d'une meme alerte encore active
- `ALERT_STATE_FILE`: fichier local de suivi d'etat des alertes
- `SPARK_CHECKPOINT_DIR`: dossier de checkpoint Spark
- `SPARK_STARTING_OFFSETS`: `latest` ou `earliest`
- `SPARK_KAFKA_GROUP_ID`: groupe Kafka utilise par le consumer Spark
- `SPARK_KAFKA_PACKAGE`: connecteur Spark/Kafka
- `ES_HOST`, `ES_PORT`, `ES_INDEX`: configuration Elasticsearch
- `SLACK_WEBHOOK_URL`: webhook Slack optionnel

## Configuration des alertes Slack

Les alertes Slack sont envoyees par le service `spark` avec une logique plus proche de la production:

- pas d'alerte si le volume est trop faible
- ouverture seulement apres plusieurs fenetres consecutives
- re-notification apres cooldown si l'incident persiste
- message de `RECOVERY` quand le service revient a la normale
- memes niveaux d'alerte dans Slack et Elasticsearch

1. Creez un webhook entrant dans Slack:
   `Slack > Apps > Incoming Webhooks > Add New Webhook to Workspace`
2. Copiez l'URL du webhook.
3. Renseignez-la dans `monitoring-logs/.env`:

```env
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/XXX/YYY/ZZZ
```

4. Redemarrez le conteneur Spark pour recharger la configuration:

```bash
docker compose up -d --build spark
```

Exemple de message envoye dans Slack:

```text
[CRITICAL] service-payment error rate: 53.3%
```

## Initialisation avec Docker

Tout le pipeline peut etre lance avec Docker Compose. Le conteneur `kafka-init` cree automatiquement le topic Kafka `app-logs`, puis s'arrete. Cet arret est normal.

```bash
cd monitoring-logs
docker compose up -d --build
```

Verifier les conteneurs:

```bash
docker compose ps
```

Services qui doivent rester actifs:

- `monitoring-zookeeper`
- `monitoring-kafka`
- `monitoring-elasticsearch`
- `monitoring-kibana`
- `monitoring-spark`
- `monitoring-generator`

Service qui peut etre en `exited` normalement:

- `monitoring-kafka-init`

Arreter le projet:

```bash
docker compose down
```

## Volumes persistants

Le projet utilise des volumes Docker nommes pour conserver les donnees meme si les conteneurs sont recrees:

- `elasticsearch-data`: conserve les index et documents Elasticsearch
- `kafka-data`: conserve les messages Kafka
- `zookeeper-data`: conserve l'etat de Zookeeper
- `zookeeper-log`: conserve les journaux internes de Zookeeper

Pour lister les volumes du projet:

```bash
docker volume ls
```

Pour arreter le projet sans supprimer les donnees:

```bash
docker compose down
```

Pour supprimer aussi les volumes et repartir de zero:

```bash
docker compose down -v
```

## Consulter les logs des conteneurs

Voir les logs Spark:

```bash
docker compose logs -f spark
```

Voir les logs du generateur:

```bash
docker compose logs -f generator
```

Voir les logs Elasticsearch:

```bash
docker compose logs -f elasticsearch
```

Voir les logs Kibana:

```bash
docker compose logs -f kibana
```

Voir tous les logs du projet:

```bash
docker compose logs -f
```

## Acces aux interfaces

Apres le demarrage des conteneurs, ouvrir:

- Kibana: `http://localhost:5601`
- Elasticsearch: `http://localhost:9200`
- Spark UI: `http://localhost:4040`

## Consulter les donnees dans Elasticsearch

Verifier que le service Elasticsearch repond:

```text
http://localhost:9200
```

Lister les index:

```text
http://localhost:9200/_cat/indices?v
```

Compter les documents de l'index du projet:

```text
http://localhost:9200/logs-metrics/_count?pretty
```

Afficher quelques documents de l'index:

```text
http://localhost:9200/logs-metrics/_search?size=10&pretty
```

Elasticsearch stocke ici des documents JSON avec notamment:

- `service`
- `total_logs`
- `error_count`
- `warn_count`
- `error_rate`
- `window_start`
- `window_end`
- `alert_level`
- `indexed_at`

## Etape 9 - Tests de robustesse

Cette etape valide le comportement du pipeline dans des conditions degradees. Les commandes ci-dessous utilisent les noms de conteneurs definis dans `docker-compose.yml`.

### 9.1 Test de charge - volume eleve

Passez temporairement le generateur a 100 logs/seconde:

```bash
GENERATOR_INTERVAL_MS=10
```

Si vous modifiez `.env`, redemarrer le generateur pour prendre en compte la nouvelle valeur:

```bash
docker compose up -d generator
```

Observer ensuite le lag du groupe Spark:

```bash
docker exec -it monitoring-kafka kafka-consumer-groups \
  --describe --group spark-consumer \
  --bootstrap-server localhost:9092
```

La colonne `LAG` doit rester proche de `0`. Si elle augmente continuellement, Spark ne suit pas la cadence.

### 9.2 Test de resilience - logs malformes

Injecter volontairement des lignes invalides:

```bash
docker exec -it monitoring-kafka kafka-console-producer \
  --topic app-logs \
  --bootstrap-server localhost:9092
```

Puis saisir par exemple:

```text
ceci est un log sans format
2024-03-19 | incomplet

{"json": "inattendu"}
```

Comportement attendu:

- le pipeline Spark continue de tourner
- les lignes sans separateur complet sont ignorees
- les lignes avec timestamp invalide ou absent sont filtrees

### 9.3 Test de redemarrage

1. Arreter temporairement Spark:

```bash
docker compose stop spark
```

2. Attendre environ 30 secondes pour laisser Kafka accumuler des messages.
3. Relancer Spark:

```bash
docker compose up -d spark
```

Avec `SPARK_STARTING_OFFSETS=latest`, le replay normal se fait depuis les offsets du checkpoint. Pour rejouer tout l'historique d'un topic vide de checkpoint, utiliser `earliest`.

### 9.4 Test Elasticsearch indisponible

Arreter Elasticsearch pendant que Spark tourne:

```bash
docker compose stop elasticsearch
```

Verifier les logs Spark:

```bash
docker compose logs -f spark
```

Comportement attendu:

- des erreurs Elasticsearch sont loguees
- le job Spark ne s'arrete pas
- quand Elasticsearch revient, l'indexation reprend sur les batches suivants

Redemarrer ensuite Elasticsearch:

```bash
docker compose up -d elasticsearch
```

### 9.5 Taux d'erreur force a 50%

Regler temporairement:

```bash
GENERATOR_ERROR_RATE=0.5
```

Puis redemarrer le generateur:

```bash
docker compose up -d generator
```

Comportement attendu:

- des alertes `CRITICAL` apparaissent dans les logs Spark
- le champ `alert_level` passe a `CRITICAL` dans Elasticsearch

### Checklist

| Test | Comportement attendu | Resultat |
| --- | --- | --- |
| 100 logs/seconde pendant 5 min | Lag Kafka stable pres de 0 | ☐ |
| Logs sans separateur `|` | Ligne ignoree, pas de crash | ☐ |
| Champ timestamp absent | Ligne filtree (`event_time` null) | ☐ |
| Elasticsearch non disponible | Erreur loguee, pas de crash total | ☐ |
| Redemarrage Spark | Reprend depuis le dernier offset | ☐ |
| Taux erreur 50% force | Alerte `CRITICAL` declenchee | ☐ |

### Point de verification

L'etape 9 est validee si:

- tous les tests de la checklist sont coches
- aucune exception non geree n'apparait dans les logs Spark
- les metriques restent coherentes meme sous charge
