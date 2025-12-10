# 🚀 TP Orchestration de Flux de Données IoT en Temps Réel
## Kafka + Flink + Mistral AI + Observabilité & FinOps

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Flink](https://img.shields.io/badge/Flink-1.18-blue)](https://flink.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-3.6-black)](https://kafka.apache.org/)
[![Mistral AI](https://img.shields.io/badge/Mistral-AI-orange)](https://mistral.ai/)

---

## 📋 Table des Matières

- [Présentation](#-présentation)
- [Architecture](#-architecture)
- [Prérequis](#-prérequis)
- [Installation](#-installation)
- [Utilisation](#-utilisation)
- [Ateliers](#-ateliers)
- [Tests](#-tests)
- [Troubleshooting](#-troubleshooting)
- [Documentation](#-documentation)
- [Auteurs](#-auteurs)

---

## 🎯 Présentation

### Contexte Métier

Ce projet implémente un pipeline de données temps réel pour **SmartCity Solutions**, une solution de monitoring intelligent des infrastructures urbaines pour la Ville de Montpellier.

**Cas d'usage:**
- 🌡️ **Qualité de l'air** : Détection des pics de pollution (PM2.5, PM10, NO2)
- 🚗 **Trafic** : Comptage de véhicules et prédiction de congestion
- ⚡ **Énergie** : Monitoring de la consommation en temps réel
- 🔊 **Nuisances sonores** : Détection des zones bruyantes

### Objectifs Pédagogiques

✅ Concevoir et implémenter un pipeline de données temps réel end-to-end  
✅ Intégrer un LLM (Mistral AI) dans une architecture streaming  
✅ Diagnostiquer et résoudre des incidents de production complexes  
✅ Auditer et optimiser une architecture data (FinOps & Green IT)  
✅ Documenter ses décisions techniques via des ADRs  

### Stack Technique

| Composant | Technologie | Version | Rôle |
|-----------|-------------|---------|------|
| **Message Broker** | Apache Kafka | 3.6 | Ingestion & buffering événements |
| **Stream Processing** | Apache Flink | 1.18 | Transformation & enrichissement temps réel |
| **LLM** | Mistral AI | API | Génération de recommandations contextuelles |
| **Storage** | TimescaleDB | 15 | Base de données time-series |
| **Cache** | Redis | 7 | Cache pour appels LLM |
| **Monitoring** | Prometheus + Grafana | Latest | Métriques & dashboards |
| **Logs** | Loki + Promtail | Latest | Logs structurés centralisés |
| **Orchestration** | Docker Compose | 2.20+ | Déploiement local |

---

## 🏗️ Architecture

### Vue d'Ensemble

```
┌─────────────────┐      ┌──────────────┐      ┌─────────────────┐      ┌──────────────┐
│  IoT Sensors    │─────▶│    Kafka     │─────▶│  Flink Stream   │─────▶│  TimescaleDB │
│  (Producer)     │      │  (3 topics)  │      │  Processing     │      │  (Sink)      │
└─────────────────┘      └──────────────┘      └─────────────────┘      └──────────────┘
                                                        │
                                                        ▼
                                                ┌─────────────────┐
                                                │  Mistral AI API │
                                                │  (Enrichment)   │
                                                └─────────────────┘
                                                        │
                         ┌──────────────────────────────┴──────────────────────────────┐
                         ▼                              ▼                              ▼
                 ┌───────────────┐            ┌─────────────────┐          ┌──────────────┐
                 │  Prometheus   │            │  Loki (Logs)    │          │   Grafana    │
                 │  (Metrics)    │            │  Structured     │          │  Dashboards  │
                 └───────────────┘            └─────────────────┘          └──────────────┘
```

### Flux de Données

1. **Ingestion** : Producer Python génère 500 events/sec depuis dataset Kaggle
2. **Buffering** : Kafka stocke les événements dans 3 topics (raw, enriched, alerts)
3. **Processing** : Flink consomme, détecte anomalies, enrichit via Mistral AI
4. **Storage** : TimescaleDB stocke les événements enrichis
5. **Monitoring** : Prometheus collecte métriques, Grafana visualise

### Topics Kafka

| Topic | Partitions | Retention | Schéma | Usage |
|-------|-----------|-----------|--------|-------|
| `iot-raw-events` | 6 | 7 jours | Avro | Événements bruts des capteurs |
| `iot-enriched-events` | 6 | 30 jours | Avro | Événements enrichis par Flink |
| `iot-alerts` | 3 | 90 jours | Avro | Alertes critiques uniquement |
| `iot-dlq` | 1 | 30 jours | JSON | Dead Letter Queue (erreurs) |

---

## 🔧 Prérequis

### Logiciels Requis

- **Docker** : 24.0+ ([Installation](https://docs.docker.com/get-docker/))
- **Docker Compose** : 2.20+ ([Installation](https://docs.docker.com/compose/install/))
- **Git** : 2.30+
- **Maven** : 3.9+ (optionnel, pour build local)
- **Java** : 11+ (optionnel, pour développement)

### Ressources Système

- **CPU** : 4 cores minimum (8 recommandé)
- **RAM** : 16 GB minimum (32 GB recommandé)
- **Disque** : 50 GB libres
- **Réseau** : Connexion internet stable (appels API Mistral)

### Compte Mistral AI

**⚠️ OBLIGATOIRE** : Vous devez créer un compte Mistral AI et obtenir une clé API.

**Procédure détaillée :**

1. **Créer un compte**
   - Accéder à [console.mistral.ai](https://console.mistral.ai)
   - S'inscrire avec email ou GitHub
   - Valider l'email de confirmation

2. **Ajouter un moyen de paiement**
   - Menu `Organization Settings` → `Billing`
   - Ajouter une carte bancaire
   - 💡 **Astuce** : 5€ de crédit gratuit offert à l'inscription

3. **Générer une clé API**
   - Menu `Workspace Settings` → `API Keys`
   - Cliquer sur `Create new key`
   - Nom : `TP_Orchestration_Flux_Donnees`
   - Permissions : `Full Access`
   - **⚠️ IMPORTANT** : Copier immédiatement la clé (affichée une seule fois)

4. **Définir un budget alert**
   - Menu `Organization Settings` → `Billing` → `Budget Alerts`
   - Définir une alerte à 50€ pour éviter les surprises
   - Le TP devrait coûter < 5€ si bien optimisé

5. **Tester la clé**
   ```bash
   curl https://api.mistral.ai/v1/models \
     -H "Authorization: Bearer VOTRE_CLE_API"
   ```

---

## 📦 Installation

### 1. Cloner le Repository

```bash
git clone https://github.com/votre-username/tp-orchestration-flux-iot.git
cd tp-orchestration-flux-iot
```

### 2. Configuration de l'Environnement

```bash
# Copier le fichier d'exemple
cp .env.example .env

# Éditer le fichier .env et ajouter votre clé API Mistral
nano .env  # ou vim, code, etc.
```

**Contenu minimal du `.env` :**

```bash
MISTRAL_API_KEY=votre_cle_api_ici
MISTRAL_MODEL=mistral-large-latest
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
PRODUCER_RATE=500
```

### 3. Setup Automatique

```bash
# Rendre le script exécutable
chmod +x scripts/*.sh

# Lancer le setup complet
./scripts/setup.sh
```

**Ce script va :**
- ✅ Vérifier les prérequis (Docker, Docker Compose)
- ✅ Valider la configuration (.env)
- ✅ Créer les répertoires nécessaires
- ✅ Builder les images Docker
- ✅ Démarrer les services (Kafka, Flink, etc.)
- ✅ Créer les topics Kafka

**Durée estimée :** 5-10 minutes

### 4. Vérification de l'Installation

```bash
# Vérifier que tous les services sont UP
docker-compose ps

# Devrait afficher:
# NAME                  STATUS
# kafka                 Up (healthy)
# zookeeper             Up (healthy)
# flink-jobmanager      Up (healthy)
# flink-taskmanager     Up
# timescaledb           Up (healthy)
# redis                 Up (healthy)
# prometheus            Up (healthy)
# grafana               Up (healthy)
# loki                  Up (healthy)
# promtail              Up
```

**Accès aux interfaces :**

| Service | URL | Credentials |
|---------|-----|-------------|
| **Kafka UI** | http://localhost:8080 | - |
| **Flink Dashboard** | http://localhost:8082 | - |
| **Grafana** | http://localhost:3000 | admin / admin |
| **Prometheus** | http://localhost:9090 | - |
| **Schema Registry** | http://localhost:8081 | - |

---

## 🎮 Utilisation

### Démarrage du Pipeline

#### 1. Démarrer le Producer

```bash
# Démarrer le producer (génère 500 events/sec)
docker-compose up -d iot-producer

# Voir les logs en temps réel
docker-compose logs -f iot-producer
```

**Logs attendus :**

```json
{"timestamp":"2024-12-10T14:23:45","level":"INFO","component":"producer","message":"Événements envoyés: 500 (débit: 502.3 events/sec)","correlation_id":"abc-123"}
```

#### 2. Soumettre le Job Flink

```bash
# Build du job Flink (si pas déjà fait)
cd src/flink-job
mvn clean package -DskipTests
cd ../..

# Soumettre le job au cluster Flink
docker exec flink-jobmanager flink run \
  -c com.smartcity.iot.IoTStreamJob \
  /opt/flink/usrlib/iot-stream-processor-1.0-SNAPSHOT.jar
```

**Vérification :**
- Accéder à http://localhost:8082
- Le job `IoT Stream Processing with Mistral AI` doit être en état `RUNNING`

#### 3. Accéder aux Dashboards Grafana

```bash
# Ouvrir Grafana
open http://localhost:3000  # macOS
# ou
xdg-open http://localhost:3000  # Linux
```

**Dashboards disponibles :**
1. **Pipeline Overview** : Métriques globales (throughput, latence, erreurs)
2. **Flink Metrics** : Backpressure, checkpoints, state size
3. **Business KPIs** : Alertes générées, capteurs actifs, qualité air

### Arrêt du Pipeline

```bash
# Arrêt graceful
docker-compose down

# Arrêt + suppression des volumes (⚠️ perte de données)
docker-compose down -v
```

---

## 🧪 Ateliers

### Atelier 1 : Intégration Kafka + Flink + Mistral AI

**Objectif :** Construire le pipeline de données complet avec enrichissement LLM.

**Tâches :**

1. ✅ **Producer Kafka** (Fourni)
   - Vérifier que le producer génère 500 events/sec
   - Inspecter les messages dans Kafka UI

2. 🔨 **Job Flink : Windowing** (À Compléter)
   - Implémenter l'agrégation par fenêtre de 1 minute
   - Calculer min/max/avg/stddev par capteur
   - **Fichier :** `src/flink-job/src/main/java/com/smartcity/iot/IoTStreamJob.java`
   - **Hint :** Utiliser `TumblingEventTimeWindows.of(Time.minutes(1))`

3. 🔨 **Job Flink : Z-Score** (À Compléter)
   - Implémenter la détection d'outliers par Z-score
   - **Fichier :** `src/flink-job/src/main/java/com/smartcity/iot/functions/AnomalyDetector.java`
   - **Hint :** Voir les TODO dans le code

4. ✅ **Enrichissement Mistral AI** (Fourni)
   - Vérifier que les événements anormaux sont enrichis
   - Inspecter les logs : `docker-compose logs flink-taskmanager | grep "Mistral"`

5. 🔨 **Tests Unitaires**
   - Écrire des tests pour `AnomalyDetector`
   - Coverage minimum : 80%
   - **Commande :** `mvn test`

**Livrables :**
- Code Flink complet et testé
- Schémas Avro pour tous les topics
- Dashboard Grafana "Pipeline Overview"

---

### Atelier 2 : Diagnostic & Incidents Production

**Objectif :** Maîtriser le troubleshooting avancé dans un environnement distribué.

**Scénarios d'Incidents :**

#### Incident 1 : Latence Dégradée (P1)

**Déclenchement :**

```bash
./scripts/simulate-incident.sh
# Choisir: 1) Incident 1: Latence Dégradée
```

**Symptômes :**
- Latence p99 passe de 800ms à 15 secondes
- Backlog Kafka augmente de 50k messages/min
- CPU Flink TaskManager à 95%

**Mission :**
1. Identifier la cause racine via les métriques Grafana
2. Analyser les logs Flink : `docker logs flink-taskmanager`
3. Proposer un fix immédiat (hot fix)
4. Proposer une solution pérenne
5. Documenter le post-mortem (template fourni)

**Outils :**
- Flink UI : http://localhost:8082
- Grafana : http://localhost:3000
- Prometheus : http://localhost:9090
- `docker stats flink-taskmanager`

**Livrables :**
- Runbook documenté (procédure de résolution)
- Post-mortem (template : `docs/POST_MORTEM_TEMPLATE.md`)
- Fix implémenté et testé

#### Incident 2 : Data Loss (P0)

**Déclenchement :**

```bash
./scripts/simulate-incident.sh
# Choisir: 2) Incident 2: Data Loss
```

**Symptômes :**
- 12% des événements n'arrivent pas dans TimescaleDB
- Pas d'erreur visible dans les logs
- Topic DLQ vide

**Mission :**
1. Activer le tracing distribué (OpenTelemetry)
2. Comparer count producer vs consumer
3. Identifier où les messages sont perdus
4. Corriger la configuration Kafka/Flink
5. Mettre en place des tests de non-régression

**Livrables :**
- Analyse de la cause racine
- Configuration corrigée
- Tests d'intégration end-to-end

#### Incident 3 : Coût API Mistral Explosif (P2)

**Déclenchement :**

```bash
./scripts/simulate-incident.sh
# Choisir: 3) Incident 3: Coût API Mistral Explosif
```

**Symptômes :**
- Facture Mistral AI : 450€ en 3 jours (budget : 150€/mois)
- 95% des appels sont des duplicatas
- Cache Redis non utilisé

**Mission :**
1. Analyser les logs d'appels API
2. Implémenter une stratégie de cache efficace (hit rate > 70%)
3. Ajouter un circuit breaker
4. Mettre en place des quotas par fenêtre de temps

**Livrables :**
- Stratégie de cache implémentée
- Circuit breaker configuré
- Dashboard FinOps (coût en temps réel)

---

### Atelier 3 : Audit d'Architecture & Optimisation FinOps

**Objectif :** Réduire les coûts de 40% tout en maintenant les SLOs.

**Tâches :**

1. **Collecte des Métriques**
   - Analyser les métriques Prometheus
   - Identifier les ressources sous-utilisées (< 20% CPU/RAM)
   - Identifier les ressources sur-utilisées (> 80% CPU/RAM)

2. **Analyse des Coûts**
   - Utiliser le template `docs/FINOPS_REPORT_TEMPLATE.md`
   - Calculer le coût par événement traité
   - Comparer avec les benchmarks industrie

3. **Identification des Gaspillages**
   - [ ] Kafka : Compression activée ? Retention adaptée ?
   - [ ] Flink : RocksDB State Backend ? Checkpointing optimisé ?
   - [ ] Mistral AI : Cache Redis utilisé ? Batching activé ?
   - [ ] TimescaleDB : Compression automatique ? Chunks optimisés ?

4. **Plan d'Action**
   - Lister les Quick Wins (ROI immédiat)
   - Lister les optimisations structurelles (long terme)
   - Prioriser par gain/effort/risque

5. **Implémentation**
   - Implémenter au moins 2 Quick Wins
   - Mesurer les gains réels
   - Documenter dans le rapport FinOps

**Livrables :**
- Rapport FinOps complet (template rempli)
- Au moins 2 optimisations implémentées
- Dashboard Grafana "FinOps & Green IT"

---

## 🧪 Tests

### Tests Unitaires

```bash
cd src/flink-job
mvn test

# Avec coverage
mvn test jacoco:report

# Voir le rapport
open target/site/jacoco/index.html
```

**Coverage minimum attendu :** 80%

### Tests d'Intégration

```bash
# Démarrer l'environnement de test
docker-compose -f docker-compose.test.yml up --abort-on-container-exit

# Vérifier les résultats
docker-compose -f docker-compose.test.yml logs test-runner
```

### Tests de Charge

```bash
# Installer k6 (si pas déjà fait)
brew install k6  # macOS
# ou
sudo apt install k6  # Linux

# Lancer le test de charge
k6 run tests/load/k6-load-test.js

# Avec 1000 VUs pendant 5 minutes
k6 run --vus 1000 --duration 5m tests/load/k6-load-test.js
```

**Métriques attendues :**
- Throughput : > 500 events/sec
- Latence p99 : < 2 secondes
- Error rate : < 1%

---

## 🔍 Troubleshooting

### Problèmes Courants

#### 1. Le Producer ne démarre pas

**Symptôme :** `docker-compose logs iot-producer` affiche des erreurs

**Solutions :**

```bash
# Vérifier que Kafka est accessible
docker exec iot-producer ping -c 3 kafka

# Vérifier que les topics existent
docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# Recréer les topics si nécessaire
./scripts/create-topics.sh
```

#### 2. Mistral AI retourne 429 (Too Many Requests)

**Symptôme :** Logs Flink : `API Mistral erreur 429`

**Solutions :**

```bash
# Vérifier le cache Redis
docker exec redis redis-cli INFO stats

# Augmenter le délai entre requêtes (rate limiting)
# Éditer: src/flink-job/.../MistralEnricher.java
# Ajouter un rate limiter (ex: resilience4j)

# Ou réduire le débit du producer temporairement
docker exec iot-producer sh -c 'export PRODUCER_RATE=100'
docker-compose restart iot-producer
```

#### 3. Les Dashboards Grafana sont vides

**Symptôme :** Grafana affiche "No data"

**Solutions :**

```bash
# Vérifier que Prometheus scrape bien les métriques
curl http://localhost:9090/api/v1/targets

# Vérifier que Flink expose les métriques
curl http://localhost:8082/metrics

# Redémarrer Prometheus
docker-compose restart prometheus

# Attendre 1-2 minutes pour la collecte des métriques
```

#### 4. Le Job Flink ne démarre pas

**Symptôme :** Flink UI affiche "FAILED"

**Solutions :**

```bash
# Voir les logs détaillés
docker-compose logs flink-jobmanager
docker-compose logs flink-taskmanager

# Vérifier que le JAR est présent
docker exec flink-jobmanager ls -lh /opt/flink/usrlib/

# Rebuild le JAR si nécessaire
cd src/flink-job
mvn clean package -DskipTests
cd ../..

# Redémarrer Flink
docker-compose restart flink-jobmanager flink-taskmanager
```

#### 5. Dataset Kaggle trop volumineux

**Symptôme :** Le producer met trop de temps à charger les données

**Solution :**

```bash
# Utiliser un échantillon de 10k lignes
head -n 10000 data/raw/iot_data.csv > data/raw/iot_data_sample.csv

# Modifier le producer pour utiliser le sample
# Éditer: src/producer/producer.py
# Ligne: DATA_PATH = '/data/raw/iot_data_sample.csv'
```

### Commandes de Diagnostic

```bash
# Voir l'état de tous les services
docker-compose ps

# Voir les logs d'un service
docker-compose logs -f [service]

# Voir les logs des 100 dernières lignes
docker-compose logs --tail 100 [service]

# Voir les logs avec un filtre
docker-compose logs flink-taskmanager | grep ERROR

# Voir les métriques système
docker stats

# Inspecter un container
docker inspect [container]

# Accéder au shell d'un container
docker exec -it [container] /bin/bash

# Vérifier la connectivité réseau
docker network inspect iot-network
```

---

## 📚 Documentation

### Architecture Decision Records (ADRs)

Les décisions architecturales importantes sont documentées dans `docs/ADR/` :

- [ADR-001 : Choix Kafka vs Pulsar](docs/ADR/001-choix-kafka-vs-pulsar.md)
- [ADR-002 : Stratégie de Windowing Flink](docs/ADR/002-strategie-windowing-flink.md)
- [ADR-003 : Intégration Mistral AI](docs/ADR/003-integration-mistral-ai.md)

**Template ADR :** `docs/ADR/TEMPLATE.md`

### Schémas Avro

Les schémas de sérialisation sont dans `data/schemas/` :

- `iot-raw-event.avsc` : Événements bruts des capteurs
- `iot-enriched-event.avsc` : Événements enrichis par Flink
- `iot-alert.avsc` : Alertes critiques

### Dashboards Grafana

Les dashboards sont exportés en JSON dans `monitoring/grafana/dashboards/` :

- `pipeline-overview.json` : Vue d'ensemble du pipeline
- `flink-metrics.json` : Métriques Flink détaillées
- `business-kpis.json` : KPIs métier

**Import dans Grafana :**
1. Accéder à http://localhost:3000
2. Menu `Dashboards` → `Import`
3. Uploader le fichier JSON

### Runbooks

Les procédures de résolution d'incidents sont dans `docs/runbooks/` :

- `incident-latence-degradee.md`
- `incident-data-loss.md`
- `incident-cout-api-explosif.md`

---

## 🎓 Critères d'Évaluation

### Barème (100 points)

| Critère | Points |
|---------|--------|
| **Architecture & Code** | 35 |
| - Pipeline fonctionnel end-to-end | 15 |
| - Qualité du code (clean code, tests) | 10 |
| - Schémas Avro & Data Contracts | 5 |
| - Gestion des erreurs (DLQ, retry) | 5 |
| **Observabilité** | 25 |
| - Dashboards Grafana (3 requis) | 10 |
| - Logs structurés (correlation ID) | 5 |
| - Alerting configuré | 5 |
| - Troubleshooting (runbooks) | 5 |
| **Documentation** | 20 |
| - README complet | 8 |
| - ADRs (min 3) | 7 |
| - Schémas d'architecture (C4) | 5 |
| **FinOps & Optimisation** | 15 |
| - Analyse des coûts | 5 |
| - Plan d'action chiffré | 5 |
| - Implémentation optimisations | 5 |
| **Bonus** | 5 |
| - Rapport FinOps complet | 3 |
| - Tests de charge (k6) | 2 |

### Definition of Done

Votre projet est considéré comme terminé si :

- [ ] `docker-compose up -d` démarre tous les services sans erreur
- [ ] Le producer génère 500 events/sec visibles dans Kafka
- [ ] Le job Flink traite les événements avec latence < 2s
- [ ] Mistral AI enrichit les événements anormaux
- [ ] Les 3 dashboards Grafana affichent des données réelles
- [ ] Au moins 1 alerte Grafana se déclenche sur un seuil
- [ ] Les tests unitaires passent (`mvn test`)
- [ ] Le README permet de reproduire le projet
- [ ] 3 ADRs minimum sont documentés
- [ ] Le code est poussé sur Git avec historique propre
- [ ] Aucun secret n'est présent dans le repository

---

## 👥 Auteurs

**Étudiants :**
- [Votre Nom] - [votre.email@ynov.com]
- [Nom Binôme] - [binome.email@ynov.com]

**Formateur :**
- [Nom Formateur] - [formateur.email@ynov.com]

---

## 📄 Licence

Ce projet est sous licence MIT - voir le fichier [LICENSE](LICENSE) pour plus de détails.

---

## 🙏 Remerciements

- [Apache Flink](https://flink.apache.org/) pour le framework de stream processing
- [Mistral AI](https://mistral.ai/) pour l'API LLM
- [Confluent](https://www.confluent.io/) pour Kafka et Schema Registry
- [Grafana Labs](https://grafana.com/) pour les outils d'observabilité
- [Kaggle](https://www.kaggle.com/) pour le dataset IoT

---

## 📞 Support

En cas de problème :

1. Consulter la section [Troubleshooting](#-troubleshooting)
2. Vérifier les [Issues GitHub](https://github.com/votre-username/tp-orchestration-flux-iot/issues)
3. Poser une question sur le forum du cours
4. Contacter le formateur en dernier recours

---

**Bon courage et excellente orchestration ! 🚀**

*Dernière mise à jour : Décembre 2024*

