#!/bin/bash
set -e

echo "======================================"
echo "  Setup TP Orchestration Flux IoT"
echo "======================================"

# Couleurs pour les messages
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Vérification des prérequis
echo -e "${YELLOW}[1/6] Vérification des prérequis...${NC}"

if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker n'est pas installé${NC}"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}❌ Docker Compose n'est pas installé${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Docker et Docker Compose sont installés${NC}"

# Vérification de la clé API Mistral
echo -e "${YELLOW}[2/6] Vérification de la configuration...${NC}"

if [ ! -f ".env" ]; then
    echo -e "${YELLOW}⚠ Fichier .env non trouvé, copie depuis .env.example${NC}"
    cp .env.example .env
    echo -e "${RED}❌ IMPORTANT: Éditer le fichier .env et ajouter votre clé API Mistral !${NC}"
    echo -e "${YELLOW}   Puis relancer ce script.${NC}"
    exit 1
fi

source .env

if [ "$MISTRAL_API_KEY" == "your_mistral_api_key_here" ] || [ -z "$MISTRAL_API_KEY" ]; then
    echo -e "${RED}❌ Clé API Mistral non configurée dans .env${NC}"
    echo -e "${YELLOW}   Obtenir une clé sur: https://console.mistral.ai${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Configuration validée${NC}"

# Création des répertoires nécessaires
echo -e "${YELLOW}[3/6] Création des répertoires...${NC}"

mkdir -p data/raw
mkdir -p data/processed
mkdir -p logs
mkdir -p monitoring/grafana/dashboards
mkdir -p monitoring/grafana/provisioning/datasources

touch data/raw/.gitkeep
touch data/processed/.gitkeep

echo -e "${GREEN}✓ Répertoires créés${NC}"

# Build des images Docker
echo -e "${YELLOW}[4/6] Build des images Docker...${NC}"

# Build du producer
echo "  - Build iot-producer..."
docker-compose build iot-producer

# Build du Flink job (Maven)
echo "  - Build flink-job (Maven)..."
cd src/flink-job
if command -v mvn &> /dev/null; then
    mvn clean package -DskipTests
else
    echo -e "${YELLOW}⚠ Maven non installé, utilisation de Docker pour build${NC}"
    docker run -it --rm \
        -v "$(pwd)":/app \
        -w /app \
        maven:3.9-eclipse-temurin-11 \
        mvn clean package -DskipTests
fi
cd ../..

echo -e "${GREEN}✓ Images Docker buildées${NC}"

# Démarrage des services
echo -e "${YELLOW}[5/6] Démarrage des services Docker Compose...${NC}"

docker-compose up -d zookeeper kafka schema-registry
echo "  - Attente du démarrage de Kafka (30s)..."
sleep 30

docker-compose up -d timescaledb redis prometheus grafana loki promtail
echo "  - Attente du démarrage des services (20s)..."
sleep 20

echo -e "${GREEN}✓ Services démarrés${NC}"

# Création des topics Kafka
echo -e "${YELLOW}[6/6] Création des topics Kafka...${NC}"

./scripts/create-topics.sh

echo -e "${GREEN}✓ Topics Kafka créés${NC}"

# Résumé
echo ""
echo "======================================"
echo -e "${GREEN}✓ Setup terminé avec succès !${NC}"
echo "======================================"
echo ""
echo "Services disponibles:"
echo "  - Kafka UI:        http://localhost:8080"
echo "  - Flink UI:        http://localhost:8082"
echo "  - Grafana:         http://localhost:3000 (admin/admin)"
echo "  - Prometheus:      http://localhost:9090"
echo "  - Schema Registry: http://localhost:8081"
echo ""
echo "Prochaines étapes:"
echo "  1. Démarrer le producer:  docker-compose up -d iot-producer"
echo "  2. Soumettre le job Flink: ./scripts/submit-flink-job.sh"
echo "  3. Accéder aux dashboards Grafana"
echo ""
echo "Pour voir les logs: docker-compose logs -f [service]"
echo "Pour arrêter:       docker-compose down"
echo ""

