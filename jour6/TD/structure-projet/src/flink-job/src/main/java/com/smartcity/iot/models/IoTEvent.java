package com.smartcity.iot.models;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.flink.api.common.functions.MapFunction;

import java.io.Serializable;
import java.util.Map;

/**
 * Modèle représentant un événement IoT brut
 * Correspond au schéma Avro iot-raw-event.avsc
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class IoTEvent implements Serializable {
    
    private static final long serialVersionUID = 1L;
    private static final Gson GSON = new Gson();
    
    private String sensorId;
    private long timestamp;
    private String sensorType;
    private Location location;
    private Measurements measurements;
    private String status;
    private Integer batteryLevel;
    private Map<String, String> metadata;
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Location implements Serializable {
        private double latitude;
        private double longitude;
        private String district;
    }
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Measurements implements Serializable {
        private Double pm25;
        private Double pm10;
        private Double no2;
        private Double temperature;
        private Double humidity;
        private Double noiseLevel;
        private Integer vehicleCount;
        private Double energyConsumption;
    }
    
    /**
     * Parser JSON vers IoTEvent
     * Utilisé comme MapFunction dans le pipeline Flink
     */
    public static class IoTEventParser implements MapFunction<String, IoTEvent> {
        
        @Override
        public IoTEvent map(String json) throws Exception {
            try {
                JsonObject jsonObject = GSON.fromJson(json, JsonObject.class);
                
                // Parse location
                JsonObject locationObj = jsonObject.getAsJsonObject("location");
                Location location = Location.builder()
                    .latitude(locationObj.get("latitude").getAsDouble())
                    .longitude(locationObj.get("longitude").getAsDouble())
                    .district(locationObj.get("district").getAsString())
                    .build();
                
                // Parse measurements
                JsonObject measurementsObj = jsonObject.getAsJsonObject("measurements");
                Measurements measurements = Measurements.builder()
                    .pm25(getDoubleOrNull(measurementsObj, "pm25"))
                    .pm10(getDoubleOrNull(measurementsObj, "pm10"))
                    .no2(getDoubleOrNull(measurementsObj, "no2"))
                    .temperature(getDoubleOrNull(measurementsObj, "temperature"))
                    .humidity(getDoubleOrNull(measurementsObj, "humidity"))
                    .noiseLevel(getDoubleOrNull(measurementsObj, "noise_level"))
                    .vehicleCount(getIntegerOrNull(measurementsObj, "vehicle_count"))
                    .energyConsumption(getDoubleOrNull(measurementsObj, "energy_consumption"))
                    .build();
                
                // Parse metadata
                Map<String, String> metadata = GSON.fromJson(
                    jsonObject.getAsJsonObject("metadata"),
                    Map.class
                );
                
                return IoTEvent.builder()
                    .sensorId(jsonObject.get("sensor_id").getAsString())
                    .timestamp(jsonObject.get("timestamp").getAsLong())
                    .sensorType(jsonObject.get("sensor_type").getAsString())
                    .location(location)
                    .measurements(measurements)
                    .status(jsonObject.get("status").getAsString())
                    .batteryLevel(getIntegerOrNull(jsonObject, "battery_level"))
                    .metadata(metadata)
                    .build();
                    
            } catch (Exception e) {
                throw new Exception("Erreur parsing JSON: " + e.getMessage(), e);
            }
        }
        
        private Double getDoubleOrNull(JsonObject obj, String key) {
            return obj.has(key) && !obj.get(key).isJsonNull() 
                ? obj.get(key).getAsDouble() 
                : null;
        }
        
        private Integer getIntegerOrNull(JsonObject obj, String key) {
            return obj.has(key) && !obj.get(key).isJsonNull() 
                ? obj.get(key).getAsInt() 
                : null;
        }
    }
    
    /**
     * Convertit l'événement en JSON
     */
    public String toJson() {
        return GSON.toJson(this);
    }
}

