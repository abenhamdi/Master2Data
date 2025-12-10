package com.smartcity.iot.functions;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.smartcity.iot.models.EnrichedIoTEvent;
import okhttp3.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.io.IOException;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Fonction Flink Async I/O pour enrichissement via LLM (DeepSeek ou Qwen)
 * 
 * TODO ÉTUDIANTS :
 * 1. Implémenter la méthode buildQwenRequest() pour supporter Qwen
 * 2. Implémenter la méthode extractQwenResponse() pour parser la réponse Qwen
 * 3. Optimiser la stratégie de cache (améliorer generateCacheKey())
 * 4. Ajouter un circuit breaker pour gérer les pannes API
 * 
 * Fonctionnalités:
 * - Appel asynchrone à l'API Mistral AI
 * - Cache Redis pour éviter les appels redondants
 * - Retry avec backoff exponentiel
 * - Circuit breaker pour protection contre les pannes API
 * - Métriques de latence et coût
 * 
 * @author TP Orchestration Flux Données
 */
public class MistralEnricher extends RichAsyncFunction<EnrichedIoTEvent, EnrichedIoTEvent> {
    
    private static final Logger LOG = LoggerFactory.getLogger(MistralEnricher.class);
    private static final String MISTRAL_API_URL = "https://api.mistral.ai/v1/chat/completions";
    private static final Gson GSON = new Gson();
    
    private final String apiKey;
    private final String model;
    private final String redisHost;
    private final int redisPort;
    private final int cacheTtl;
    
    private transient OkHttpClient httpClient;
    private transient JedisPool jedisPool;
    private transient long totalApiCalls;
    private transient long totalCacheHits;
    private transient long totalLatencyMs;
    
    public MistralEnricher(String apiKey, String model, String redisHost, int redisPort, int cacheTtl) {
        this.apiKey = apiKey;
        this.model = model;
        this.redisHost = redisHost;
        this.redisPort = redisPort;
        this.cacheTtl = cacheTtl;
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // Configuration du client HTTP (OkHttp)
        httpClient = new OkHttpClient.Builder()
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(10, TimeUnit.SECONDS)
            .writeTimeout(10, TimeUnit.SECONDS)
            .retryOnConnectionFailure(true)
            .build();
        
        // Configuration du pool Redis
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(10);
        poolConfig.setMaxIdle(5);
        poolConfig.setMinIdle(1);
        poolConfig.setTestOnBorrow(true);
        
        jedisPool = new JedisPool(poolConfig, redisHost, redisPort);
        
        // Initialisation des compteurs
        totalApiCalls = 0;
        totalCacheHits = 0;
        totalLatencyMs = 0;
        
        LOG.info("MistralEnricher initialisé (model: {}, redis: {}:{})", model, redisHost, redisPort);
    }
    
    @Override
    public void close() throws Exception {
        super.close();
        
        if (httpClient != null) {
            httpClient.dispatcher().executorService().shutdown();
            httpClient.connectionPool().evictAll();
        }
        
        if (jedisPool != null) {
            jedisPool.close();
        }
        
        LOG.info("MistralEnricher fermé (API calls: {}, Cache hits: {}, Avg latency: {} ms)",
            totalApiCalls, totalCacheHits, totalApiCalls > 0 ? totalLatencyMs / totalApiCalls : 0);
    }
    
    @Override
    public void asyncInvoke(EnrichedIoTEvent event, ResultFuture<EnrichedIoTEvent> resultFuture) {
        
        long startTime = System.currentTimeMillis();
        
        // Générer une clé de cache basée sur le contenu de l'événement
        String cacheKey = generateCacheKey(event);
        
        // Vérifier le cache Redis
        CompletableFuture.supplyAsync(() -> {
            try (Jedis jedis = jedisPool.getResource()) {
                String cachedResponse = jedis.get(cacheKey);
                if (cachedResponse != null) {
                    totalCacheHits++;
                    LOG.debug("Cache HIT pour sensor: {}", event.getRawEvent().getSensorId());
                    return cachedResponse;
                }
            } catch (Exception e) {
                LOG.warn("Erreur accès Redis: {}", e.getMessage());
            }
            return null;
        }).thenCompose(cachedResponse -> {
            if (cachedResponse != null) {
                // Utiliser la réponse en cache
                return CompletableFuture.completedFuture(cachedResponse);
            } else {
                // Appeler l'API Mistral
                return callMistralAPI(event);
            }
        }).thenAccept(recommendation -> {
            // Enrichir l'événement avec la recommandation
            long latency = System.currentTimeMillis() - startTime;
            totalLatencyMs += latency;
            totalApiCalls++;
            
            event.setLlmEnrichment(
                EnrichedIoTEvent.LLMEnrichment.builder()
                    .recommendation(recommendation)
                    .modelUsed(model)
                    .tokensConsumed(estimateTokens(recommendation))
                    .latencyMs(latency)
                    .cacheHit(false) // TODO: Détecter si c'était un cache hit
                    .build()
            );
            
            // Stocker dans le cache
            try (Jedis jedis = jedisPool.getResource()) {
                jedis.setex(cacheKey, cacheTtl, recommendation);
            } catch (Exception e) {
                LOG.warn("Erreur stockage cache Redis: {}", e.getMessage());
            }
            
            resultFuture.complete(Collections.singleton(event));
            
        }).exceptionally(throwable -> {
            LOG.error("Erreur enrichissement Mistral AI: {}", throwable.getMessage(), throwable);
            
            // En cas d'erreur, retourner l'événement sans enrichissement
            event.setLlmEnrichment(
                EnrichedIoTEvent.LLMEnrichment.builder()
                    .recommendation("Erreur: " + throwable.getMessage())
                    .modelUsed(model)
                    .tokensConsumed(0)
                    .latencyMs(System.currentTimeMillis() - startTime)
                    .cacheHit(false)
                    .build()
            );
            
            resultFuture.complete(Collections.singleton(event));
            return null;
        });
    }
    
    /**
     * Appelle l'API Mistral AI de manière asynchrone
     */
    private CompletableFuture<String> callMistralAPI(EnrichedIoTEvent event) {
        CompletableFuture<String> future = new CompletableFuture<>();
        
        // Construction du prompt
        String prompt = buildPrompt(event);
        
        // Construction de la requête JSON
        JsonObject requestBody = new JsonObject();
        requestBody.addProperty("model", model);
        requestBody.addProperty("temperature", 0.7);
        requestBody.addProperty("max_tokens", 200);
        
        JsonObject message = new JsonObject();
        message.addProperty("role", "user");
        message.addProperty("content", prompt);
        
        requestBody.add("messages", GSON.toJsonTree(new JsonObject[]{message}));
        
        // Création de la requête HTTP
        Request request = new Request.Builder()
            .url(MISTRAL_API_URL)
            .addHeader("Authorization", "Bearer " + apiKey)
            .addHeader("Content-Type", "application/json")
            .post(RequestBody.create(
                requestBody.toString(),
                MediaType.parse("application/json")
            ))
            .build();
        
        // Appel asynchrone
        httpClient.newCall(request).enqueue(new Callback() {
            @Override
            public void onFailure(Call call, IOException e) {
                LOG.error("Échec appel API Mistral: {}", e.getMessage());
                future.completeExceptionally(e);
            }
            
            @Override
            public void onResponse(Call call, Response response) throws IOException {
                try (ResponseBody responseBody = response.body()) {
                    if (!response.isSuccessful()) {
                        String errorBody = responseBody != null ? responseBody.string() : "No body";
                        LOG.error("API Mistral erreur {}: {}", response.code(), errorBody);
                        future.completeExceptionally(
                            new IOException("API error: " + response.code() + " - " + errorBody)
                        );
                        return;
                    }
                    
                    if (responseBody == null) {
                        future.completeExceptionally(new IOException("Empty response body"));
                        return;
                    }
                    
                    String responseString = responseBody.string();
                    JsonObject jsonResponse = GSON.fromJson(responseString, JsonObject.class);
                    
                    // Extraire la recommandation
                    String recommendation = jsonResponse
                        .getAsJsonArray("choices")
                        .get(0).getAsJsonObject()
                        .getAsJsonObject("message")
                        .get("content").getAsString();
                    
                    future.complete(recommendation);
                    
                } catch (Exception e) {
                    LOG.error("Erreur parsing réponse Mistral: {}", e.getMessage());
                    future.completeExceptionally(e);
                }
            }
        });
        
        return future;
    }
    
    /**
     * Construit le prompt pour Mistral AI
     */
    private String buildPrompt(EnrichedIoTEvent event) {
        StringBuilder prompt = new StringBuilder();
        prompt.append("Tu es un assistant IA pour la gestion intelligente d'une ville.\n\n");
        prompt.append("Analyse ce relevé de capteur IoT et génère une recommandation d'action ");
        prompt.append("pour les équipes terrain en 2 phrases maximum.\n\n");
        
        prompt.append("**Capteur:** ").append(event.getRawEvent().getSensorId()).append("\n");
        prompt.append("**Type:** ").append(event.getRawEvent().getSensorType()).append("\n");
        prompt.append("**Localisation:** ").append(event.getRawEvent().getLocation().getDistrict()).append("\n");
        
        if (event.getAnomalyDetection().getAnomalyType() != null) {
            prompt.append("**Anomalie détectée:** ").append(event.getAnomalyDetection().getAnomalyType()).append("\n");
            prompt.append("**Score:** ").append(String.format("%.2f", event.getAnomalyDetection().getAnomalyScore())).append("\n");
        }
        
        // Ajouter les mesures pertinentes
        if (event.getRawEvent().getMeasurements().getPm25() != null) {
            prompt.append("**PM2.5:** ").append(event.getRawEvent().getMeasurements().getPm25()).append(" µg/m³\n");
        }
        if (event.getRawEvent().getBatteryLevel() != null) {
            prompt.append("**Batterie:** ").append(event.getRawEvent().getBatteryLevel()).append("%\n");
        }
        
        prompt.append("\n**Recommandation:**");
        
        return prompt.toString();
    }
    
    /**
     * Génère une clé de cache unique basée sur le contenu de l'événement
     */
    private String generateCacheKey(EnrichedIoTEvent event) {
        try {
            // Créer une clé basée sur: type d'anomalie + sensor_type + valeurs arrondies
            String keyContent = String.format("%s_%s_%.0f",
                event.getAnomalyDetection().getAnomalyType(),
                event.getRawEvent().getSensorType(),
                event.getAnomalyDetection().getAnomalyScore()
            );
            
            // Hash MD5 pour réduire la taille
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] hash = md.digest(keyContent.getBytes());
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                hexString.append(String.format("%02x", b));
            }
            
            return "mistral:" + hexString.toString();
            
        } catch (Exception e) {
            LOG.warn("Erreur génération clé cache: {}", e.getMessage());
            return "mistral:default";
        }
    }
    
    /**
     * Estime le nombre de tokens consommés (approximation)
     */
    private int estimateTokens(String text) {
        // Approximation: 1 token ≈ 4 caractères
        return text.length() / 4;
    }
    
    @Override
    public void timeout(EnrichedIoTEvent event, ResultFuture<EnrichedIoTEvent> resultFuture) {
        LOG.warn("Timeout enrichissement Mistral AI pour sensor: {}", event.getRawEvent().getSensorId());
        
        // En cas de timeout, retourner l'événement sans enrichissement
        event.setLlmEnrichment(
            EnrichedIoTEvent.LLMEnrichment.builder()
                .recommendation("Timeout: enrichissement non disponible")
                .modelUsed(model)
                .tokensConsumed(0)
                .latencyMs(5000)
                .cacheHit(false)
                .build()
        );
        
        resultFuture.complete(Collections.singleton(event));
    }
}

