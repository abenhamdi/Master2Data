#!/usr/bin/env python3
"""
Consumer Kafka pour événements IoT enrichis
Consomme depuis le topic iot-enriched-events et stocke dans TimescaleDB
"""

import os
import sys
import json
import logging
from datetime import datetime
from typing import Dict, Any

import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, KafkaError
from prometheus_client import Counter, Histogram, start_http_server
from dotenv import load_dotenv

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp":"%(asctime)s","level":"%(levelname)s","component":"consumer","message":"%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)
logger = logging.getLogger(__name__)

# Chargement des variables d'environnement
load_dotenv()

# ==================== MÉTRIQUES PROMETHEUS ====================
EVENTS_CONSUMED = Counter('iot_events_consumed_total', 'Nombre total d\'événements consommés')
EVENTS_INSERTED = Counter('iot_events_inserted_total', 'Nombre total d\'événements insérés en DB')
EVENTS_FAILED = Counter('iot_events_failed_total', 'Nombre total d\'événements échoués', ['error_type'])
INSERT_LATENCY = Histogram('iot_insert_latency_seconds', 'Latence d\'insertion en DB')

# ==================== CONFIGURATION ====================
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
TOPIC_ENRICHED_EVENTS = os.getenv('KAFKA_TOPIC_ENRICHED_EVENTS', 'iot-enriched-events')
CONSUMER_GROUP = 'timescaledb-consumer'

TIMESCALEDB_HOST = os.getenv('TIMESCALEDB_HOST', 'timescaledb')
TIMESCALEDB_PORT = int(os.getenv('TIMESCALEDB_PORT', '5432'))
TIMESCALEDB_USER = os.getenv('TIMESCALEDB_USER', 'iot_user')
TIMESCALEDB_PASSWORD = os.getenv('TIMESCALEDB_PASSWORD', 'iot_password')
TIMESCALEDB_DATABASE = os.getenv('TIMESCALEDB_DATABASE', 'iot_database')


class TimescaleDBConsumer:
    """Consumer Kafka qui stocke les événements dans TimescaleDB"""
    
    def __init__(self):
        # Configuration Kafka Consumer
        self.consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': CONSUMER_GROUP,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'max.poll.interval.ms': 300000,
        }
        
        self.consumer = Consumer(self.consumer_config)
        self.consumer.subscribe([TOPIC_ENRICHED_EVENTS])
        
        # Connexion à TimescaleDB
        self.db_conn = self._connect_db()
        
        logger.info(f'Consumer initialisé: topic={TOPIC_ENRICHED_EVENTS}, group={CONSUMER_GROUP}')
    
    def _connect_db(self):
        """Établit la connexion à TimescaleDB"""
        try:
            conn = psycopg2.connect(
                host=TIMESCALEDB_HOST,
                port=TIMESCALEDB_PORT,
                user=TIMESCALEDB_USER,
                password=TIMESCALEDB_PASSWORD,
                database=TIMESCALEDB_DATABASE
            )
            logger.info('Connexion à TimescaleDB établie')
            return conn
        except Exception as e:
            logger.error(f'Erreur connexion TimescaleDB: {e}')
            raise
    
    @INSERT_LATENCY.time()
    def insert_event(self, event: Dict[str, Any]):
        """Insère un événement enrichi dans TimescaleDB"""
        try:
            raw_event = event.get('rawEvent', {})
            location = raw_event.get('location', {})
            measurements = raw_event.get('measurements', {})
            anomaly = event.get('anomalyDetection', {})
            llm = event.get('llmEnrichment')
            metadata = event.get('processingMetadata', {})
            
            query = """
                INSERT INTO iot_enriched_events (
                    event_id, sensor_id, sensor_type, timestamp, processing_timestamp,
                    latitude, longitude, district,
                    pm25, pm10, no2, temperature, humidity, noise_level, vehicle_count, energy_consumption,
                    status, battery_level,
                    is_anomaly, anomaly_type, anomaly_score, confidence,
                    alert_level,
                    llm_recommendation, llm_model, llm_tokens_consumed, llm_latency_ms, llm_cache_hit,
                    correlation_id, flink_job_id, processing_time_ms
                ) VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s,
                    %s, %s, %s, %s,
                    %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s
                )
                ON CONFLICT (event_id) DO NOTHING
            """
            
            values = (
                event.get('eventId'),
                raw_event.get('sensorId'),
                raw_event.get('sensorType'),
                datetime.fromtimestamp(raw_event.get('timestamp', 0) / 1000),
                datetime.fromtimestamp(event.get('processingTimestamp', 0) / 1000),
                location.get('latitude'),
                location.get('longitude'),
                location.get('district'),
                measurements.get('pm25'),
                measurements.get('pm10'),
                measurements.get('no2'),
                measurements.get('temperature'),
                measurements.get('humidity'),
                measurements.get('noiseLevel'),
                measurements.get('vehicleCount'),
                measurements.get('energyConsumption'),
                raw_event.get('status'),
                raw_event.get('batteryLevel'),
                anomaly.get('isAnomaly', False),
                anomaly.get('anomalyType'),
                anomaly.get('anomalyScore'),
                anomaly.get('confidence'),
                event.get('alertLevel', 'none'),
                llm.get('recommendation') if llm else None,
                llm.get('modelUsed') if llm else None,
                llm.get('tokensConsumed') if llm else None,
                llm.get('latencyMs') if llm else None,
                llm.get('cacheHit') if llm else None,
                event.get('correlationId'),
                metadata.get('flinkJobId'),
                metadata.get('processingTimeMs')
            )
            
            with self.db_conn.cursor() as cursor:
                cursor.execute(query, values)
                self.db_conn.commit()
            
            EVENTS_INSERTED.inc()
            
        except Exception as e:
            logger.error(f'Erreur insertion événement: {e}')
            EVENTS_FAILED.labels(error_type='insert_error').inc()
            self.db_conn.rollback()
            raise
    
    def run(self):
        """Boucle principale du consumer"""
        logger.info('Démarrage du consumer...')
        
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f'Fin de partition: {msg.topic()}[{msg.partition()}]')
                    else:
                        logger.error(f'Erreur Kafka: {msg.error()}')
                        EVENTS_FAILED.labels(error_type='kafka_error').inc()
                    continue
                
                try:
                    # Désérialiser le message JSON
                    event = json.loads(msg.value().decode('utf-8'))
                    EVENTS_CONSUMED.inc()
                    
                    # Insérer dans TimescaleDB
                    self.insert_event(event)
                    
                    # Commit manuel après insertion réussie
                    self.consumer.commit(asynchronous=False)
                    
                    # Log toutes les 100 insertions
                    if EVENTS_INSERTED._value._value % 100 == 0:
                        logger.info(f'Événements insérés: {EVENTS_INSERTED._value._value}')
                    
                except json.JSONDecodeError as e:
                    logger.error(f'Erreur parsing JSON: {e}')
                    EVENTS_FAILED.labels(error_type='json_error').inc()
                except Exception as e:
                    logger.error(f'Erreur traitement message: {e}')
                    EVENTS_FAILED.labels(error_type='processing_error').inc()
                    
        except KeyboardInterrupt:
            logger.info('Interruption utilisateur')
        finally:
            self.consumer.close()
            self.db_conn.close()
            logger.info('Consumer arrêté')


if __name__ == '__main__':
    # Démarrage du serveur de métriques Prometheus
    start_http_server(8000)
    logger.info('Serveur de métriques Prometheus démarré sur :8000')
    
    # Démarrage du consumer
    consumer = TimescaleDBConsumer()
    consumer.run()

