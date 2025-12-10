package com.smartcity.iot;

import com.smartcity.iot.functions.AnomalyDetector;
import com.smartcity.iot.functions.MistralEnricher;
import com.smartcity.iot.models.IoTEvent;
import com.smartcity.iot.models.EnrichedIoTEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Job Flink principal pour le traitement des événements IoT
 * 
 * Pipeline:
 * 1. Ingestion depuis Kafka (topic: iot-raw-events)
 * 2. Parsing et validation
 * 3. Windowing (1 minute tumbling)
 * 4. Détection d'anomalies (Z-score)
 * 5. Enrichissement LLM asynchrone (Mistral AI)
 * 6. Routing vers topics de sortie (enriched/alerts/dlq)
 * 
 * @author TP Orchestration Flux Données
 * @version 1.0
 */
public class IoTStreamJob {
    
    private static final Logger LOG = LoggerFactory.getLogger(IoTStreamJob.class);
    
    // Configuration Kafka
    private static final String KAFKA_BOOTSTRAP_SERVERS = getEnvOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092");
    private static final String TOPIC_RAW_EVENTS = getEnvOrDefault("KAFKA_TOPIC_RAW_EVENTS", "iot-raw-events");
    private static final String TOPIC_ENRICHED_EVENTS = getEnvOrDefault("KAFKA_TOPIC_ENRICHED_EVENTS", "iot-enriched-events");
    private static final String TOPIC_ALERTS = getEnvOrDefault("KAFKA_TOPIC_ALERTS", "iot-alerts");
    private static final String TOPIC_DLQ = getEnvOrDefault("KAFKA_TOPIC_DLQ", "iot-dlq");
    private static final String CONSUMER_GROUP = getEnvOrDefault("KAFKA_CONSUMER_GROUP", "flink-iot-consumer");
    
    // Configuration Mistral AI
    private static final String MISTRAL_API_KEY = getEnvOrDefault("MISTRAL_API_KEY", "");
    private static final String MISTRAL_MODEL = getEnvOrDefault("MISTRAL_MODEL", "mistral-large-latest");
    
    // Configuration Redis
    private static final String REDIS_HOST = getEnvOrDefault("REDIS_HOST", "redis");
    private static final int REDIS_PORT = Integer.parseInt(getEnvOrDefault("REDIS_PORT", "6379"));
    private static final int REDIS_CACHE_TTL = Integer.parseInt(getEnvOrDefault("REDIS_CACHE_TTL", "3600"));
    
    // Configuration Business
    private static final double ALERT_THRESHOLD_PM25 = Double.parseDouble(getEnvOrDefault("ALERT_THRESHOLD_PM25", "50.0"));
    private static final int ALERT_THRESHOLD_BATTERY = Integer.parseInt(getEnvOrDefault("ALERT_THRESHOLD_BATTERY", "20"));
    
    public static void main(String[] args) throws Exception {
        LOG.info("=== Démarrage du Job Flink IoT Stream Processor ===");
        LOG.info("Kafka Bootstrap Servers: {}", KAFKA_BOOTSTRAP_SERVERS);
        LOG.info("Topic Input: {}", TOPIC_RAW_EVENTS);
        LOG.info("Topic Output (Enriched): {}", TOPIC_ENRICHED_EVENTS);
        LOG.info("Topic Output (Alerts): {}", TOPIC_ALERTS);
        LOG.info("Mistral Model: {}", MISTRAL_MODEL);
        
        // Validation de la clé API
        if (MISTRAL_API_KEY.isEmpty() || MISTRAL_API_KEY.equals("your_mistral_api_key_here")) {
            LOG.error("ERREUR: MISTRAL_API_KEY non configurée !");
            LOG.error("Veuillez définir la variable d'environnement MISTRAL_API_KEY");
            System.exit(1);
        }
        
        // Configuration de l'environnement Flink
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Configuration du parallélisme
        env.setParallelism(2);
        
        // Configuration du checkpointing (Exactly-Once Semantics)
        env.enableCheckpointing(60000); // Checkpoint toutes les 60 secondes
        env.getCheckpointConfig().setCheckpointTimeout(600000); // Timeout 10 minutes
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000); // 30s entre checkpoints
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        
        // ==================== SOURCE: Kafka ====================
        LOG.info("Configuration de la source Kafka...");
        
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
            .setTopics(TOPIC_RAW_EVENTS)
            .setGroupId(CONSUMER_GROUP)
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .setProperty("isolation.level", "read_committed") // Exactly-once
            .setProperty("enable.auto.commit", "false")
            .build();
        
        DataStream<String> rawStream = env.fromSource(
            kafkaSource,
            WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, timestamp) -> System.currentTimeMillis()),
            "Kafka Source"
        );
        
        // ==================== TRANSFORMATION 1: Parsing ====================
        LOG.info("Configuration du parsing des événements...");
        
        DataStream<IoTEvent> parsedStream = rawStream
            .map(new IoTEvent.IoTEventParser())
            .name("Parse JSON to IoTEvent")
            .uid("parse-json");
        
        // ==================== TRANSFORMATION 2: Windowing & Aggregation ====================
        LOG.info("Configuration du windowing (1 minute tumbling)...");
        
        // TODO: Implémenter l'agrégation par fenêtre
        // Hint: Utiliser keyBy(event -> event.getSensorId())
        //       puis window(TumblingEventTimeWindows.of(Time.minutes(1)))
        //       puis aggregate() pour calculer min/max/avg/stddev
        
        // ==================== TRANSFORMATION 3: Détection d'Anomalies ====================
        LOG.info("Configuration de la détection d'anomalies...");
        
        DataStream<EnrichedIoTEvent> anomalyStream = parsedStream
            .keyBy(IoTEvent::getSensorId)
            .process(new AnomalyDetector(ALERT_THRESHOLD_PM25, ALERT_THRESHOLD_BATTERY))
            .name("Anomaly Detection")
            .uid("anomaly-detection");
        
        // ==================== TRANSFORMATION 4: Enrichissement LLM (Async I/O) ====================
        LOG.info("Configuration de l'enrichissement Mistral AI...");
        
        // Filtrer uniquement les événements anormaux pour l'enrichissement LLM
        DataStream<EnrichedIoTEvent> anomaliesOnly = anomalyStream
            .filter(event -> event.getAnomalyDetection().isAnomaly())
            .name("Filter Anomalies Only")
            .uid("filter-anomalies");
        
        // Enrichissement asynchrone via Mistral AI
        DataStream<EnrichedIoTEvent> enrichedStream = AsyncDataStream.unorderedWait(
            anomaliesOnly,
            new MistralEnricher(MISTRAL_API_KEY, MISTRAL_MODEL, REDIS_HOST, REDIS_PORT, REDIS_CACHE_TTL),
            5000, // Timeout 5 secondes
            TimeUnit.MILLISECONDS,
            100 // Capacité du buffer
        ).name("Mistral AI Enrichment")
         .uid("mistral-enrichment");
        
        // Merge des événements normaux (non enrichis) et anormaux (enrichis)
        DataStream<EnrichedIoTEvent> normalEvents = anomalyStream
            .filter(event -> !event.getAnomalyDetection().isAnomaly())
            .name("Filter Normal Events")
            .uid("filter-normal");
        
        DataStream<EnrichedIoTEvent> allEnrichedEvents = enrichedStream.union(normalEvents);
        
        // ==================== SINK 1: Événements Enrichis ====================
        LOG.info("Configuration du sink Kafka (enriched events)...");
        
        KafkaSink<String> enrichedSink = KafkaSink.<String>builder()
            .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
            .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic(TOPIC_ENRICHED_EVENTS)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
            .setProperty("transaction.timeout.ms", "900000") // 15 minutes
            .build();
        
        allEnrichedEvents
            .map(EnrichedIoTEvent::toJson)
            .sinkTo(enrichedSink)
            .name("Kafka Sink (Enriched)")
            .uid("sink-enriched");
        
        // ==================== SINK 2: Alertes Critiques ====================
        LOG.info("Configuration du sink Kafka (alerts)...");
        
        DataStream<EnrichedIoTEvent> criticalAlerts = allEnrichedEvents
            .filter(event -> event.getAlertLevel().equals("critical"))
            .name("Filter Critical Alerts")
            .uid("filter-critical-alerts");
        
        KafkaSink<String> alertsSink = KafkaSink.<String>builder()
            .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
            .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic(TOPIC_ALERTS)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
            .build();
        
        criticalAlerts
            .map(EnrichedIoTEvent::toAlertJson)
            .sinkTo(alertsSink)
            .name("Kafka Sink (Alerts)")
            .uid("sink-alerts");
        
        // ==================== EXÉCUTION ====================
        LOG.info("Soumission du job Flink...");
        env.execute("IoT Stream Processing with Mistral AI");
    }
    
    /**
     * Utilitaire pour récupérer une variable d'environnement avec valeur par défaut
     */
    private static String getEnvOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isEmpty()) ? value : defaultValue;
    }
}

