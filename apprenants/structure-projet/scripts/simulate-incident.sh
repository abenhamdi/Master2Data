#!/bin/bash

# Script pour simuler différents types d'incidents pour le TP
# Utilisé dans l'Atelier 2: Diagnostic & Incidents Production

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

show_menu() {
    echo ""
    echo "======================================"
    echo "  Simulateur d'Incidents Production"
    echo "======================================"
    echo ""
    echo "Choisissez un scénario d'incident:"
    echo ""
    echo "  1) Incident 1: Latence Dégradée (P1)"
    echo "     Surcharge CPU Flink + Backlog Kafka"
    echo ""
    echo "  2) Incident 2: Data Loss (P0)"
    echo "     Perte de messages entre Kafka et Flink"
    echo ""
    echo "  3) Incident 3: Coût API Mistral Explosif (P2)"
    echo "     Cache Redis désactivé + appels redondants"
    echo ""
    echo "  4) Incident 4: Flink TaskManager Crash"
    echo "     Arrêt brutal d'un TaskManager"
    echo ""
    echo "  5) Incident 5: Kafka Broker Slow"
    echo "     Latence réseau simulée sur Kafka"
    echo ""
    echo "  6) Restaurer l'état normal"
    echo ""
    echo "  0) Quitter"
    echo ""
    read -p "Votre choix: " choice
    echo ""
}

incident_1_latence() {
    echo -e "${RED}[INCIDENT 1] Simulation: Latence Dégradée${NC}"
    echo ""
    echo "Actions:"
    echo "  1. Augmentation du débit du producer à 2000 events/sec"
    echo "  2. Réduction des ressources Flink TaskManager"
    echo ""
    
    read -p "Confirmer la simulation? (y/n) " confirm
    if [ "$confirm" != "y" ]; then
        echo "Annulé."
        return
    fi
    
    echo "Modification de la configuration..."
    
    # Augmenter le débit du producer
    docker exec iot-producer sh -c 'export PRODUCER_RATE=2000'
    docker-compose restart iot-producer
    
    # Limiter les ressources Flink
    docker update --cpus="0.5" flink-taskmanager
    
    echo -e "${YELLOW}⚠ Incident déclenché !${NC}"
    echo ""
    echo "Symptômes attendus:"
    echo "  - Latence p99 > 5 secondes"
    echo "  - Backlog Kafka en augmentation"
    echo "  - CPU TaskManager à 95%+"
    echo ""
    echo "Outils de diagnostic:"
    echo "  - Flink UI: http://localhost:8082"
    echo "  - Grafana: http://localhost:3000"
    echo "  - docker stats flink-taskmanager"
    echo ""
    echo "Pour résoudre: Identifier la cause racine et proposer un fix"
}

incident_2_data_loss() {
    echo -e "${RED}[INCIDENT 2] Simulation: Data Loss${NC}"
    echo ""
    echo "Actions:"
    echo "  1. Désactivation de l'exactly-once semantics"
    echo "  2. Introduction de pannes réseau intermittentes"
    echo ""
    
    read -p "Confirmer la simulation? (y/n) " confirm
    if [ "$confirm" != "y" ]; then
        echo "Annulé."
        return
    fi
    
    echo "Modification de la configuration Kafka..."
    
    # Modifier la config Kafka pour désactiver exactly-once
    docker exec kafka sh -c 'echo "transaction.state.log.replication.factor=0" >> /etc/kafka/server.properties'
    docker-compose restart kafka
    
    # Simuler des pannes réseau (nécessite tc - traffic control)
    echo "Simulation de latence réseau..."
    docker exec kafka tc qdisc add dev eth0 root netem loss 5% delay 100ms
    
    echo -e "${YELLOW}⚠ Incident déclenché !${NC}"
    echo ""
    echo "Symptômes attendus:"
    echo "  - 5-10% des messages perdus"
    echo "  - Pas d'erreur visible dans les logs"
    echo "  - Topic DLQ vide"
    echo ""
    echo "Outils de diagnostic:"
    echo "  - Comparer count producer vs consumer"
    echo "  - Activer le tracing distribué (OpenTelemetry)"
    echo "  - Vérifier les métriques Kafka"
}

incident_3_cout_api() {
    echo -e "${RED}[INCIDENT 3] Simulation: Coût API Mistral Explosif${NC}"
    echo ""
    echo "Actions:"
    echo "  1. Flush du cache Redis"
    echo "  2. Désactivation du cache dans le code"
    echo ""
    
    read -p "Confirmer la simulation? (y/n) " confirm
    if [ "$confirm" != "y" ]; then
        echo "Annulé."
        return
    fi
    
    echo "Flush du cache Redis..."
    docker exec redis redis-cli FLUSHALL
    
    # Redémarrer Flink pour forcer les appels API
    docker-compose restart flink-taskmanager
    
    echo -e "${YELLOW}⚠ Incident déclenché !${NC}"
    echo ""
    echo "Symptômes attendus:"
    echo "  - Facture Mistral AI en hausse rapide"
    echo "  - 95%+ des appels sont des duplicatas"
    echo "  - Cache hit rate = 0%"
    echo ""
    echo "Outils de diagnostic:"
    echo "  - Logs Flink: grep 'Cache HIT'"
    echo "  - Métriques Prometheus: mistral_api_calls_total"
    echo "  - Redis: docker exec redis redis-cli INFO stats"
    echo ""
    echo "Solution attendue:"
    echo "  - Implémenter une stratégie de cache efficace"
    echo "  - Ajouter un circuit breaker"
    echo "  - Mettre en place des quotas"
}

incident_4_taskmanager_crash() {
    echo -e "${RED}[INCIDENT 4] Simulation: Flink TaskManager Crash${NC}"
    echo ""
    
    read -p "Confirmer la simulation? (y/n) " confirm
    if [ "$confirm" != "y" ]; then
        echo "Annulé."
        return
    fi
    
    echo "Arrêt brutal du TaskManager..."
    docker kill flink-taskmanager
    
    echo -e "${YELLOW}⚠ Incident déclenché !${NC}"
    echo ""
    echo "Symptômes attendus:"
    echo "  - Job Flink en état FAILING"
    echo "  - Tentatives de restart automatique"
    echo "  - Perte d'état si checkpointing mal configuré"
    echo ""
    echo "Outils de diagnostic:"
    echo "  - Flink UI: http://localhost:8082"
    echo "  - docker-compose logs flink-taskmanager"
    echo ""
    echo "Pour restaurer:"
    echo "  docker-compose up -d flink-taskmanager"
}

incident_5_kafka_slow() {
    echo -e "${RED}[INCIDENT 5] Simulation: Kafka Broker Slow${NC}"
    echo ""
    
    read -p "Confirmer la simulation? (y/n) " confirm
    if [ "$confirm" != "y" ]; then
        echo "Annulé."
        return
    fi
    
    echo "Ajout de latence réseau sur Kafka..."
    docker exec kafka tc qdisc add dev eth0 root netem delay 500ms 100ms
    
    echo -e "${YELLOW}⚠ Incident déclenché !${NC}"
    echo ""
    echo "Symptômes attendus:"
    echo "  - Latence end-to-end élevée"
    echo "  - Timeouts intermittents"
    echo "  - Backpressure dans Flink"
    echo ""
    echo "Outils de diagnostic:"
    echo "  - Kafka JMX metrics"
    echo "  - Grafana dashboard"
}

restore_normal() {
    echo -e "${GREEN}[RESTAURATION] Retour à l'état normal${NC}"
    echo ""
    
    read -p "Confirmer la restauration? (y/n) " confirm
    if [ "$confirm" != "y" ]; then
        echo "Annulé."
        return
    fi
    
    echo "Restauration en cours..."
    
    # Restaurer les ressources Flink
    docker update --cpus="2" flink-taskmanager
    
    # Supprimer les règles tc (traffic control)
    docker exec kafka tc qdisc del dev eth0 root || true
    
    # Redémarrer tous les services
    docker-compose restart
    
    echo -e "${GREEN}✓ État normal restauré${NC}"
    echo ""
    echo "Vérifications:"
    echo "  - docker-compose ps"
    echo "  - Grafana dashboards"
}

# Menu principal
while true; do
    show_menu
    
    case $choice in
        1) incident_1_latence ;;
        2) incident_2_data_loss ;;
        3) incident_3_cout_api ;;
        4) incident_4_taskmanager_crash ;;
        5) incident_5_kafka_slow ;;
        6) restore_normal ;;
        0) echo "Au revoir !"; exit 0 ;;
        *) echo -e "${RED}Choix invalide${NC}" ;;
    esac
    
    read -p "Appuyer sur Entrée pour continuer..."
done

