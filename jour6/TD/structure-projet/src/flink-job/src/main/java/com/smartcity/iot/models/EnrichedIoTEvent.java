package com.smartcity.iot.models;

import com.google.gson.Gson;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.UUID;

/**
 * Modèle représentant un événement IoT enrichi après traitement Flink
 * Correspond au schéma Avro iot-enriched-event.avsc
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EnrichedIoTEvent implements Serializable {
    
    private static final long serialVersionUID = 1L;
    private static final Gson GSON = new Gson();
    
    private String eventId;
    private IoTEvent rawEvent;
    private long processingTimestamp;
    private long windowStart;
    private long windowEnd;
    private AnomalyDetection anomalyDetection;
    private AggregatedMetrics aggregatedMetrics;
    private LLMEnrichment llmEnrichment;
    private String alertLevel; // "none", "info", "warning", "critical"
    private String correlationId;
    private ProcessingMetadata processingMetadata;
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AnomalyDetection implements Serializable {
        private boolean isAnomaly;
        private String anomalyType; // "value_out_of_range", "sensor_inactive", "battery_low", etc.
        private double anomalyScore; // Z-score ou autre métrique
        private double confidence; // 0-1
    }
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AggregatedMetrics implements Serializable {
        private long count;
        private Double minValue;
        private Double maxValue;
        private Double avgValue;
        private Double stddev;
    }
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class LLMEnrichment implements Serializable {
        private String recommendation;
        private String modelUsed;
        private int tokensConsumed;
        private long latencyMs;
        private boolean cacheHit;
    }
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ProcessingMetadata implements Serializable {
        private String flinkJobId;
        private int flinkSubtaskIndex;
        private long processingTimeMs;
        private int retryCount;
    }
    
    /**
     * Crée un événement enrichi à partir d'un événement brut
     */
    public static EnrichedIoTEvent fromRawEvent(IoTEvent rawEvent) {
        return EnrichedIoTEvent.builder()
            .eventId(UUID.randomUUID().toString())
            .rawEvent(rawEvent)
            .processingTimestamp(System.currentTimeMillis())
            .correlationId(rawEvent.getMetadata().getOrDefault("correlation_id", UUID.randomUUID().toString()))
            .alertLevel("none")
            .anomalyDetection(AnomalyDetection.builder()
                .isAnomaly(false)
                .anomalyScore(0.0)
                .confidence(1.0)
                .build())
            .aggregatedMetrics(AggregatedMetrics.builder()
                .count(1L)
                .build())
            .processingMetadata(ProcessingMetadata.builder()
                .retryCount(0)
                .build())
            .build();
    }
    
    /**
     * Convertit l'événement enrichi en JSON
     */
    public String toJson() {
        return GSON.toJson(this);
    }
    
    /**
     * Convertit l'événement en alerte JSON (format simplifié)
     */
    public String toAlertJson() {
        Alert alert = Alert.builder()
            .alertId(UUID.randomUUID().toString())
            .timestamp(System.currentTimeMillis())
            .sensorId(rawEvent.getSensorId())
            .sensorType(rawEvent.getSensorType())
            .location(rawEvent.getLocation())
            .alertLevel(alertLevel)
            .alertType(anomalyDetection.getAnomalyType())
            .description(generateAlertDescription())
            .recommendation(llmEnrichment != null ? llmEnrichment.getRecommendation() : null)
            .correlationId(correlationId)
            .acknowledged(false)
            .build();
        
        return GSON.toJson(alert);
    }
    
    private String generateAlertDescription() {
        if (anomalyDetection.getAnomalyType() == null) {
            return "Anomalie détectée";
        }
        
        switch (anomalyDetection.getAnomalyType()) {
            case "value_out_of_range":
                return String.format("Valeur hors limites détectée (score: %.2f)", anomalyDetection.getAnomalyScore());
            case "sensor_inactive":
                return "Capteur inactif depuis plus de 10 minutes";
            case "battery_low":
                return String.format("Batterie faible: %d%%", rawEvent.getBatteryLevel());
            case "statistical_outlier":
                return String.format("Outlier statistique détecté (Z-score: %.2f)", anomalyDetection.getAnomalyScore());
            default:
                return "Anomalie de type: " + anomalyDetection.getAnomalyType();
        }
    }
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    private static class Alert implements Serializable {
        private String alertId;
        private long timestamp;
        private String sensorId;
        private String sensorType;
        private IoTEvent.Location location;
        private String alertLevel;
        private String alertType;
        private String description;
        private String recommendation;
        private String correlationId;
        private boolean acknowledged;
    }
}

