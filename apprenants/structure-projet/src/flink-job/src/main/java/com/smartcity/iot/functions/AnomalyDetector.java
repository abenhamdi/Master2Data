package com.smartcity.iot.functions;

import com.smartcity.iot.models.EnrichedIoTEvent;
import com.smartcity.iot.models.IoTEvent;
import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedList;
import java.util.Queue;

/**
 * Fonction Flink pour la détection d'anomalies dans les événements IoT
 * 
 * Algorithmes implémentés:
 * - Z-Score pour détecter les outliers statistiques
 * - Règles métier (seuils PM2.5, batterie, inactivité)
 * 
 * État maintenu par capteur:
 * - Historique des 100 dernières valeurs (pour calcul Z-score)
 * - Timestamp de la dernière activité
 * 
 * @author TP Orchestration Flux Données
 */
public class AnomalyDetector extends KeyedProcessFunction<String, IoTEvent, EnrichedIoTEvent> {
    
    private static final Logger LOG = LoggerFactory.getLogger(AnomalyDetector.class);
    private static final int HISTORY_SIZE = 100; // Taille de l'historique pour Z-score
    private static final double Z_SCORE_THRESHOLD = 3.0; // Seuil pour outlier
    private static final long INACTIVITY_THRESHOLD_MS = 10 * 60 * 1000; // 10 minutes
    
    private final double alertThresholdPm25;
    private final int alertThresholdBattery;
    
    // État Flink (maintenu par capteur)
    private transient ValueState<Queue<Double>> pm25HistoryState;
    private transient ValueState<Long> lastSeenTimestampState;
    private transient ValueState<DescriptiveStatistics> statsState;
    
    public AnomalyDetector(double alertThresholdPm25, int alertThresholdBattery) {
        this.alertThresholdPm25 = alertThresholdPm25;
        this.alertThresholdBattery = alertThresholdBattery;
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // Initialisation des états
        pm25HistoryState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("pm25-history", (Class<Queue<Double>>) (Class<?>) LinkedList.class)
        );
        
        lastSeenTimestampState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("last-seen-timestamp", Long.class)
        );
        
        statsState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("stats", DescriptiveStatistics.class)
        );
        
        LOG.info("AnomalyDetector initialisé (PM2.5 threshold: {}, Battery threshold: {})",
            alertThresholdPm25, alertThresholdBattery);
    }
    
    @Override
    public void processElement(
            IoTEvent event,
            Context ctx,
            Collector<EnrichedIoTEvent> out) throws Exception {
        
        long processingStart = System.currentTimeMillis();
        
        // Créer l'événement enrichi de base
        EnrichedIoTEvent enrichedEvent = EnrichedIoTEvent.fromRawEvent(event);
        
        // ==================== DÉTECTION D'ANOMALIES ====================
        
        boolean isAnomaly = false;
        String anomalyType = null;
        double anomalyScore = 0.0;
        double confidence = 1.0;
        String alertLevel = "none";
        
        // 1. Vérifier l'inactivité du capteur
        Long lastSeen = lastSeenTimestampState.value();
        if (lastSeen != null && (event.getTimestamp() - lastSeen) > INACTIVITY_THRESHOLD_MS) {
            isAnomaly = true;
            anomalyType = "sensor_inactive";
            alertLevel = "warning";
            confidence = 1.0;
            LOG.warn("Capteur inactif détecté: {} (dernière activité: {} ms)",
                event.getSensorId(), event.getTimestamp() - lastSeen);
        }
        
        // 2. Vérifier le niveau de batterie
        if (event.getBatteryLevel() != null && event.getBatteryLevel() < alertThresholdBattery) {
            isAnomaly = true;
            anomalyType = "battery_low";
            alertLevel = "warning";
            confidence = 1.0;
            LOG.warn("Batterie faible détectée: {} (niveau: {}%)",
                event.getSensorId(), event.getBatteryLevel());
        }
        
        // 3. Vérifier les seuils métier (PM2.5)
        if (event.getMeasurements().getPm25() != null) {
            double pm25 = event.getMeasurements().getPm25();
            
            if (pm25 > alertThresholdPm25) {
                isAnomaly = true;
                anomalyType = "value_out_of_range";
                alertLevel = pm25 > (alertThresholdPm25 * 1.5) ? "critical" : "warning";
                confidence = 1.0;
                LOG.warn("PM2.5 au-dessus du seuil: {} (valeur: {}, seuil: {})",
                    event.getSensorId(), pm25, alertThresholdPm25);
            }
            
            // 4. Détection statistique (Z-Score)
            // TODO: À COMPLÉTER PAR LES ÉTUDIANTS
            // Hints:
            // - Récupérer l'historique: Queue<Double> history = pm25HistoryState.value();
            // - Si null, initialiser: history = new LinkedList<>();
            // - Ajouter la valeur actuelle à l'historique
            // - Si historique > HISTORY_SIZE, retirer la plus ancienne
            // - Calculer la moyenne et l'écart-type
            // - Calculer le Z-score: (valeur - moyenne) / écart-type
            // - Si |Z-score| > Z_SCORE_THRESHOLD, c'est un outlier
            // - Mettre à jour pm25HistoryState.update(history);
            
            DescriptiveStatistics stats = statsState.value();
            if (stats == null) {
                stats = new DescriptiveStatistics(HISTORY_SIZE);
            }
            
            stats.addValue(pm25);
            
            if (stats.getN() >= 30) { // Au moins 30 valeurs pour statistiques fiables
                double mean = stats.getMean();
                double stdDev = stats.getStandardDeviation();
                
                if (stdDev > 0) {
                    double zScore = Math.abs((pm25 - mean) / stdDev);
                    
                    if (zScore > Z_SCORE_THRESHOLD) {
                        isAnomaly = true;
                        anomalyType = "statistical_outlier";
                        anomalyScore = zScore;
                        alertLevel = zScore > 4.0 ? "critical" : "warning";
                        confidence = Math.min(1.0, zScore / 5.0);
                        
                        LOG.info("Outlier statistique détecté: {} (Z-score: {:.2f}, valeur: {}, mean: {:.2f}, stddev: {:.2f})",
                            event.getSensorId(), zScore, pm25, mean, stdDev);
                    }
                }
            }
            
            statsState.update(stats);
        }
        
        // 5. Vérifier la qualité des données
        if ("error".equals(event.getStatus())) {
            isAnomaly = true;
            anomalyType = "data_quality_issue";
            alertLevel = "warning";
            confidence = 1.0;
        }
        
        // Mettre à jour le timestamp de dernière activité
        lastSeenTimestampState.update(event.getTimestamp());
        
        // ==================== CONSTRUCTION DE L'ÉVÉNEMENT ENRICHI ====================
        
        enrichedEvent.setAnomalyDetection(
            EnrichedIoTEvent.AnomalyDetection.builder()
                .isAnomaly(isAnomaly)
                .anomalyType(anomalyType)
                .anomalyScore(anomalyScore)
                .confidence(confidence)
                .build()
        );
        
        enrichedEvent.setAlertLevel(alertLevel);
        
        // Métadonnées de traitement
        long processingTime = System.currentTimeMillis() - processingStart;
        enrichedEvent.setProcessingMetadata(
            EnrichedIoTEvent.ProcessingMetadata.builder()
                .flinkJobId(getRuntimeContext().getJobId().toString())
                .flinkSubtaskIndex(getRuntimeContext().getIndexOfThisSubtask())
                .processingTimeMs(processingTime)
                .retryCount(0)
                .build()
        );
        
        // Émettre l'événement enrichi
        out.collect(enrichedEvent);
        
        // Logging structuré
        if (isAnomaly) {
            LOG.info("Anomalie détectée: sensor={}, type={}, score={:.2f}, alert_level={}",
                event.getSensorId(), anomalyType, anomalyScore, alertLevel);
        }
    }
}

