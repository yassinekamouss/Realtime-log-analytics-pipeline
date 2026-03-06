# Real-Time Log Analytics Pipeline

A distributed **Big Data pipeline** for collecting, processing, and visualizing application logs in real time.

This project demonstrates how modern data platforms process large volumes of streaming data using technologies commonly used in production environments.

The system collects logs from an application, streams them through Kafka, processes them with Spark, stores analytics in PostgreSQL, and visualizes metrics using Grafana.

**Points clés :**
- `Ingestion haute disponibilité :` Utilisation d'Apache Kafka pour le découplage des flux.

- `Traitement distribué :` Utilisation de Spark Structured Streaming pour l'agrégation.

- `Observabilité :` Dashboarding dynamique avec Grafana pour le monitoring de la latence.
---

# Architecture Overview

The platform follows an event-driven data pipeline architecture.

Application logs are streamed through Kafka, processed by Spark Streaming, stored in PostgreSQL, and visualized in Grafana dashboards.

![Architecture Diagram](./docs/streaming_data_pipeline.png)
```mermaid
graph LR
    A[Node.js API] -- "Produce JSON Logs" --> B(Apache Kafka)
    B -- "Stream Data" --> C[Spark Streaming]
    C -- "Micro-batch Insert" --> D[(PostgreSQL)]
    D -- "Query" --> E[Grafana Dashboard]
    
```
---

# Stack Technique

- **Producteur :** Node.js (Express + Kafka-node)

- **Message Broker :** Apache Kafka (Confluent Platform 7.5.0)

- **Stream Processing :** PySpark 3.5.0

- **Stockage :** PostgreSQL 14

- **Visualisation :** Grafana

- **Infrastructure :** Docker / Docker Compose

---

# Structure du Projet

```Plaintext
bigdata-logs-project/
├── api/
│   ├── server.js          # Producteur de logs (Node.js)
│   └── package.json
├── spark/
│   └── consumer.py        # Processeur de flux (PySpark)
├── scripts/
│   └── trafic.sh          # Simulateur de charge (Bash)
├── docker-compose.yml     # Orchestration de l'infrastructure
└── README.md
```

# Installation et Démarrage

**1. Déploiement de l'infrastructure**

Assurez-vous d'avoir Docker et Python 3.12+ installés.

```bash
# Lancement des conteneurs
docker compose up -d

```

**2. Initialisation de la base de données**

Connectez-vous à l'instance Postgres pour créer la table de destination :

```bash
docker exec -it bigdata-logs-project-postgres-1 psql -U admin -d analytics
```
```sql
-- Création De La Table
CREATE TABLE logs (
    id SERIAL PRIMARY KEY,
    endpoint TEXT,
    response_time INT,
    status INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

**3. Configuration de Kafka**

Créez le topic `logs` pour l'ingestion :

```bash
docker exec -it bigdata-logs-project-kafka-1 kafka-topics --create \
--topic logs \
--bootstrap-server localhost:9092 \
--partitions 1 \
--replication-factor 1

```
---


# Exécution du Pipeline

### Étape A : Lancer l'API (Producteur)
```bash

cd api
npm install
node server.js

```

### Étape B : Lancer Spark (Consommateur)

Il est recommandé d'utiliser un environnement virtuel :

```bash

cd spark
python3 -m venv .venv
source .venv/bin/activate
pip install pyspark==3.5.0 kafka-python psycopg2-binary
python consumer.py

```

### Étape C : Simulation de trafic

Dans un nouveau terminal, lancez le simulateur pour générer des données :

```bash

chmod +x scripts/trafic.sh
./scripts/trafic.sh

```

---

# Visualisation (Grafana)

1. Accédez à `http://localhost:3000` (admin/admin).

2. Ajoutez **PostgreSQL** comme Data Source :

    - Host: `postgres:5432`

    - User/Pass: `admin/admin`

3. Créez un panel avec la requête suivante :

```sql
SELECT
  date_trunc('minute', created_at) as time,
  avg(response_time) as "Latence Moyenne (ms)"
FROM logs
GROUP BY time
ORDER BY time

```
![Grafana Dashboard](./docs/grafana_dashboard.png)
---

# Concepts Appris & Best Practices

- **Backpressure :** Gestion du flux de données entre Kafka et Spark.

- **Micro-batching :** Optimisation des insertions dans PostgreSQL via `foreachBatch`.

- **Idempotence :** Réflexion sur la gestion des offsets Kafka pour garantir le "exactly-once" ou "at-least-once".

- **Version Pinning :** Utilisation stricte des versions (Spark 3.5.0) pour éviter les conflits de compatibilité Scala.

---

# Auteur
**Yassine Kamouss** - Software Engineer