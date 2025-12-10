#!/usr/bin/env python3
"""
Producer Kafka pour événements IoT
Génère des événements simulés à partir du dataset Kaggle et les envoie à Kafka
"""

import os
import sys
import time
import json
import logging
import uuid
from datetime import datetime
from typing import Dict, Any, Optional
import signal

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
from prometheus_client import Counter, Histogram, Gauge, start_http_server
from dotenv import load_dotenv

# Configuration du logging structuré
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp":"%(asctime)s","level":"%(levelname)s","component":"producer","message":"%(message)s","correlation_id":"%(correlation_id)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)

# Ajout d'un filtre pour correlation_id
class CorrelationIdFilter(logging.Filter):
    def filter(self, record):
        if not hasattr(record, 'correlation_id'):
            record.correlation_id = 'N/A'
        return True

logger = logging.getLogger(__name__)
logger.addFilter(CorrelationIdFilter())

# Chargement des variables d'environnement
load_dotenv()

# ==================== MÉTRIQUES PROMETHEUS ====================
EVENTS_SENT = Counter('iot_events_sent_total', 'Nombre total d\'événements envoyés', ['sensor_type'])
EVENTS_FAILED = Counter('iot_events_failed_total', 'Nombre total d\'événements échoués', ['error_type'])
SEND_LATENCY = Histogram('iot_send_latency_seconds', 'Latence d\'envoi des événements')
ACTIVE_SENSORS = Gauge('iot_active_sensors', 'Nombre de capteurs actifs')
PRODUCER_LAG = Gauge('iot_producer_lag_seconds', 'Délai entre génération et envoi')

# ==================== CONFIGURATION ====================
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
TOPIC_RAW_EVENTS = os.getenv('KAFKA_TOPIC_RAW_EVENTS', 'iot-raw-events')
PRODUCER_RATE = int(os.getenv('PRODUCER_RATE', '500'))  # events/sec
DATA_PATH = os.getenv('DATA_PATH', '/data/raw')
SCHEMA_PATH = '/data/schemas/iot-raw-event.avsc'

# Variable globale pour shutdown graceful
shutdown_flag = False


def signal_handler(signum, frame):
    """Handler pour shutdown graceful"""
    global shutdown_flag
    logger.info('Signal de shutdown reçu, arrêt en cours...', extra={'correlation_id': 'shutdown'})
    shutdown_flag = True


signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


class IoTEventProducer:
    """Producer Kafka pour événements IoT avec sérialisation Avro"""
    
    def __init__(self):
        self.correlation_id = str(uuid.uuid4())
        
        # Configuration Kafka Producer
        self.producer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': f'iot-producer-{uuid.uuid4()}',
            'compression.type': 'snappy',
            'linger.ms': 10,
            'batch.size': 100000,
            'acks': 'all',  # Exactly-once semantics
            'enable.idempotence': True,
            'max.in.flight.requests.per.connection': 5,
        }
        
        self.producer = Producer(self.producer_config)
        
        # Configuration Schema Registry
        schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
        self.schema_registry_client = SchemaRegistryClient(schema_registry_conf)
        
        # Chargement du schéma Avro
        with open(SCHEMA_PATH, 'r') as f:
            schema_str = f.read()
        
        self.avro_serializer = AvroSerializer(
            self.schema_registry_client,
            schema_str,
            self._event_to_dict
        )
        
        # Chargement des données
        self.data = self._load_data()
        self.current_index = 0
        
        logger.info(
            f'Producer initialisé: {len(self.data)} événements chargés',
            extra={'correlation_id': self.correlation_id}
        )
    
    def _load_data(self) -> pd.DataFrame:
        """Charge les données IoT depuis le dataset Kaggle"""
        try:
            # TODO: Adapter selon la structure réelle du dataset Kaggle
            # Pour le moment, génération de données synthétiques
            logger.warning(
                'Dataset Kaggle non trouvé, génération de données synthétiques',
                extra={'correlation_id': self.correlation_id}
            )
            return self._generate_synthetic_data(10000)
        except Exception as e:
            logger.error(
                f'Erreur chargement données: {e}',
                extra={'correlation_id': self.correlation_id}
            )
            raise
    
    def _generate_synthetic_data(self, num_records: int) -> pd.DataFrame:
        """Génère des données IoT synthétiques pour tests"""
        import numpy as np
        from faker import Faker
        fake = Faker('fr_FR')
        
        districts = ['Antigone', 'Port Marianne', 'Ecusson', 'Beaux-Arts', 'Près d\'Arènes']
        sensor_types = ['air_quality', 'traffic', 'energy', 'noise']
        
        data = []
        for i in range(num_records):
            sensor_type = np.random.choice(sensor_types)
            district = np.random.choice(districts)
            
            # Coordonnées GPS de Montpellier (avec variation)
            lat = 43.6108 + np.random.uniform(-0.05, 0.05)
            lon = 3.8767 + np.random.uniform(-0.05, 0.05)
            
            measurements = {}
            if sensor_type == 'air_quality':
                measurements = {
                    'pm25': np.random.normal(35, 15),
                    'pm10': np.random.normal(50, 20),
                    'no2': np.random.normal(40, 10),
                    'temperature': np.random.normal(18, 5),
                    'humidity': np.random.normal(65, 15)
                }
            elif sensor_type == 'traffic':
                measurements = {
                    'vehicle_count': int(np.random.poisson(50)),
                    'temperature': np.random.normal(18, 5)
                }
            elif sensor_type == 'noise':
                measurements = {
                    'noise_level': np.random.normal(60, 10),
                    'temperature': np.random.normal(18, 5)
                }
            elif sensor_type == 'energy':
                measurements = {
                    'energy_consumption': np.random.exponential(10),
                    'temperature': np.random.normal(18, 5)
                }
            
            # Introduire des anomalies (5% des cas)
            if np.random.random() < 0.05:
                if 'pm25' in measurements:
                    measurements['pm25'] = np.random.uniform(80, 150)  # Pollution élevée
                if 'battery_level' in measurements:
                    measurements['battery_level'] = np.random.randint(5, 15)  # Batterie faible
            
            data.append({
                'sensor_id': f'{sensor_type.upper()}_{district.replace(" ", "_")}_{i % 100:03d}',
                'sensor_type': sensor_type,
                'district': district,
                'latitude': lat,
                'longitude': lon,
                'measurements': measurements,
                'status': np.random.choice(['active', 'active', 'active', 'inactive'], p=[0.97, 0.01, 0.01, 0.01]),
                'battery_level': int(np.random.uniform(20, 100))
            })
        
        return pd.DataFrame(data)
    
    def _event_to_dict(self, event: Dict[str, Any], ctx: SerializationContext) -> Dict[str, Any]:
        """Convertit un événement Python en dict pour sérialisation Avro"""
        return event
    
    def _delivery_report(self, err, msg):
        """Callback appelé après chaque envoi (succès ou échec)"""
        if err is not None:
            logger.error(
                f'Échec envoi message: {err}',
                extra={'correlation_id': msg.key().decode('utf-8') if msg.key() else 'N/A'}
            )
            EVENTS_FAILED.labels(error_type=str(type(err).__name__)).inc()
        else:
            correlation_id = msg.key().decode('utf-8') if msg.key() else 'N/A'
            logger.debug(
                f'Message envoyé: topic={msg.topic()}, partition={msg.partition()}, offset={msg.offset()}',
                extra={'correlation_id': correlation_id}
            )
    
    def create_event(self, row: pd.Series) -> Dict[str, Any]:
        """Crée un événement IoT au format attendu par le schéma Avro"""
        correlation_id = str(uuid.uuid4())
        
        event = {
            'sensor_id': row['sensor_id'],
            'timestamp': int(datetime.now().timestamp() * 1000),  # millis depuis epoch
            'sensor_type': row['sensor_type'],
            'location': {
                'latitude': float(row['latitude']),
                'longitude': float(row['longitude']),
                'district': row['district']
            },
            'measurements': {
                'pm25': row['measurements'].get('pm25'),
                'pm10': row['measurements'].get('pm10'),
                'no2': row['measurements'].get('no2'),
                'temperature': row['measurements'].get('temperature'),
                'humidity': row['measurements'].get('humidity'),
                'noise_level': row['measurements'].get('noise_level'),
                'vehicle_count': row['measurements'].get('vehicle_count'),
                'energy_consumption': row['measurements'].get('energy_consumption')
            },
            'status': row['status'],
            'battery_level': int(row['battery_level']) if pd.notna(row['battery_level']) else None,
            'metadata': {
                'correlation_id': correlation_id,
                'producer_id': self.producer_config['client.id']
            }
        }
        
        return event, correlation_id
    
    @SEND_LATENCY.time()
    def send_event(self, event: Dict[str, Any], correlation_id: str):
        """Envoie un événement à Kafka"""
        try:
            # Sérialisation Avro
            serialized_value = self.avro_serializer(
                event,
                SerializationContext(TOPIC_RAW_EVENTS, MessageField.VALUE)
            )
            
            # Envoi à Kafka (key = sensor_id pour partitionnement)
            self.producer.produce(
                topic=TOPIC_RAW_EVENTS,
                key=correlation_id.encode('utf-8'),
                value=serialized_value,
                on_delivery=self._delivery_report
            )
            
            # Poll pour traiter les callbacks
            self.producer.poll(0)
            
            EVENTS_SENT.labels(sensor_type=event['sensor_type']).inc()
            
        except Exception as e:
            logger.error(
                f'Erreur envoi événement: {e}',
                extra={'correlation_id': correlation_id}
            )
            EVENTS_FAILED.labels(error_type='serialization_error').inc()
    
    def run(self):
        """Boucle principale du producer"""
        logger.info(
            f'Démarrage du producer: {PRODUCER_RATE} events/sec',
            extra={'correlation_id': self.correlation_id}
        )
        
        interval = 1.0 / PRODUCER_RATE  # Délai entre chaque événement
        events_sent = 0
        start_time = time.time()
        
        try:
            while not shutdown_flag:
                # Récupération de l'événement suivant (mode circulaire)
                row = self.data.iloc[self.current_index % len(self.data)]
                self.current_index += 1
                
                # Création et envoi de l'événement
                event, correlation_id = self.create_event(row)
                self.send_event(event, correlation_id)
                
                events_sent += 1
                
                # Logging toutes les 100 événements
                if events_sent % 100 == 0:
                    elapsed = time.time() - start_time
                    actual_rate = events_sent / elapsed
                    logger.info(
                        f'Événements envoyés: {events_sent} (débit: {actual_rate:.1f} events/sec)',
                        extra={'correlation_id': self.correlation_id}
                    )
                    ACTIVE_SENSORS.set(len(self.data['sensor_id'].unique()))
                
                # Rate limiting
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info('Interruption utilisateur', extra={'correlation_id': self.correlation_id})
        finally:
            # Flush des messages en attente
            logger.info('Flush des messages en attente...', extra={'correlation_id': self.correlation_id})
            self.producer.flush(timeout=30)
            logger.info(
                f'Producer arrêté. Total événements envoyés: {events_sent}',
                extra={'correlation_id': self.correlation_id}
            )


def health_check():
    """Endpoint de healthcheck simple"""
    from http.server import HTTPServer, BaseHTTPRequestHandler
    
    class HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == '/health':
                self.send_response(200)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'status': 'healthy'}).encode())
            else:
                self.send_response(404)
                self.end_headers()
        
        def log_message(self, format, *args):
            pass  # Désactiver les logs HTTP
    
    return HTTPServer(('0.0.0.0', 8000), HealthHandler)


if __name__ == '__main__':
    # Démarrage du serveur de métriques Prometheus
    start_http_server(8000)
    logger.info('Serveur de métriques Prometheus démarré sur :8000', extra={'correlation_id': 'main'})
    
    # Démarrage du producer
    producer = IoTEventProducer()
    producer.run()

