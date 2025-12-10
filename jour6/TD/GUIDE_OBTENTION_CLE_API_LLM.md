GUIDE D'OBTENTION DES CLÉS API LLM GRATUITES

Pour ce TP, vous avez le choix entre **deux providers LLM entièrement gratuits** (pas de carte bancaire requise) :



## OPTION 1 : DeepSeek (RECOMMANDÉ)

**Avantages :**
-  **100% gratuit** (pas de carte bancaire)
-  Performant (équivalent GPT-3.5)
-  Quota généreux : 10M tokens/mois gratuits
-  API compatible OpenAI
-  Inscription rapide (< 2 minutes)

### Procédure d'inscription

#### 1. Créer un compte DeepSeek

1. Accéder à [https://platform.deepseek.com](https://platform.deepseek.com)
2. Cliquer sur **"Sign Up"**
3. S'inscrire avec :
   - Email
   - Ou compte GitHub
   - Ou compte Google

4. Valider l'email de confirmation

#### 2. Obtenir la clé API

1. Une fois connecté, aller dans **"API Keys"** (menu de gauche)
2. Cliquer sur **"Create API Key"**
3. Donner un nom : `TP_Orchestration_Flux_IoT`
4. **IMPORTANT** : Copier immédiatement la clé (affichée une seule fois)

**Format de la clé :** `sk-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx`

#### 3. Tester la clé API

```bash
curl https://api.deepseek.com/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer VOTRE_CLE_API" \
  -d '{
    "model": "deepseek-chat",
    "messages": [{"role": "user", "content": "Hello!"}]
  }'
```

**Réponse attendue :**
```json
{
  "id": "chatcmpl-xxx",
  "object": "chat.completion",
  "created": 1234567890,
  "model": "deepseek-chat",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "Hello! How can I help you today?"
      },
      "finish_reason": "stop"
    }
  ]
}
```

#### 4. Configuration dans le projet

```bash
# Copier le fichier d'exemple
cp .env.example .env

# Éditer le fichier .env
nano .env  # ou vim, code, etc.
```

**Contenu du `.env` :**
```bash
LLM_PROVIDER=deepseek
DEEPSEEK_API_KEY=sk-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
DEEPSEEK_MODEL=deepseek-chat
DEEPSEEK_API_URL=https://api.deepseek.com/v1
```



## OPTION 2 : Qwen (Alibaba Cloud)

**Avantages :**
- **100% gratuit** (pas de carte bancaire)
- Très performant (modèles Qwen2)
- Quota : 1M tokens/mois gratuits
- Support multilingue excellent

### Procédure d'inscription

#### 1. Créer un compte Alibaba Cloud

1. Accéder à [https://dashscope.aliyun.com](https://dashscope.aliyun.com)
2. Cliquer sur **"免费开通"** (Activation gratuite)
3. S'inscrire avec :
   - Email
   - Ou compte Alibaba existant

4. Valider l'email de confirmation

#### 2. Obtenir la clé API

1. Une fois connecté, aller dans **"API-KEY管理"** (Gestion des clés API)
2. Cliquer sur **"创建新的API-KEY"** (Créer nouvelle clé)
3. Donner un nom : `TP_IoT`
4. **⚠️ IMPORTANT** : Copier immédiatement la clé

**Format de la clé :** `sk-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx`

#### 3. Tester la clé API

```bash
curl -X POST https://dashscope.aliyuncs.com/api/v1/services/aigc/text-generation/generation \
  -H "Authorization: Bearer VOTRE_CLE_API" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "qwen-turbo",
    "input": {
      "messages": [
        {"role": "user", "content": "Hello!"}
      ]
    }
  }'
```

#### 4. Configuration dans le projet

```bash
# Éditer le fichier .env
nano .env
```

**Contenu du `.env` :**
```bash
LLM_PROVIDER=qwen
QWEN_API_KEY=sk-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
QWEN_MODEL=qwen-turbo
QWEN_API_URL=https://dashscope.aliyuncs.com/api/v1
```


## COMPARAISON DES DEUX OPTIONS

| Critère | DeepSeek | Qwen |
|---------|----------|------|
| **Gratuit** | ✅ Oui | ✅ Oui |
| **Carte bancaire** | ❌ Non requise | ❌ Non requise |
| **Quota mensuel** | 10M tokens | 1M tokens |
| **Performance** | ⭐⭐⭐⭐ | ⭐⭐⭐⭐⭐ |
| **Latence** | ~500ms | ~800ms |
| **Support FR** | Bon | Excellent |
| **API compatible OpenAI** | ✅ Oui | ⚠️ Format différent |
| **Inscription** | Facile | Moyenne (interface CN) |

**Recommandation :** **DeepSeek** pour sa simplicité et son quota généreux.


## DÉPANNAGE

### Erreur 401 Unauthorized

**Symptôme :** `{"error": {"message": "Invalid API key"}}`

**Solutions :**
1. Vérifier que la clé API est correcte dans `.env`
2. Vérifier qu'il n'y a pas d'espace avant/après la clé
3. Régénérer une nouvelle clé API si nécessaire

### Erreur 429 Too Many Requests

**Symptôme :** `{"error": {"message": "Rate limit exceeded"}}`

**Solutions :**
1. Attendre quelques minutes
2. Réduire le débit du producer : `PRODUCER_RATE=100`
3. Augmenter le cache Redis (hit rate > 70%)

### Erreur 503 Service Unavailable

**Symptôme :** `{"error": {"message": "Service temporarily unavailable"}}`

**Solutions :**
1. Vérifier que le service est accessible : `curl https://api.deepseek.com/v1/models`
2. Essayer l'autre provider (DeepSeek ↔ Qwen)
3. Attendre quelques minutes et réessayer


## CONSEILS D'OPTIMISATION

### 1. Maximiser le Cache Redis

Pour éviter les appels API redondants :

```bash
# Vérifier le hit rate
docker exec redis redis-cli INFO stats | grep keyspace_hits

# Objectif : hit rate > 70%
```

### 2. Limiter les Appels API

Dans le code Flink, enrichir **uniquement les événements anormaux** :

```java
// Filtrer les événements normaux
DataStream<EnrichedIoTEvent> anomaliesOnly = anomalyStream
    .filter(event -> event.getAnomalyDetection().isAnomaly())
    .name("Filter Anomalies Only");
```

### 3. Batching (Optionnel)

Pour réduire le nombre d'appels, grouper plusieurs événements :

```java
// Grouper 10 événements par batch
anomaliesOnly
    .countWindow(10)
    .apply(new BatchEnricher());
```


## DOCUMENTATION OFFICIELLE

- **DeepSeek** : [https://platform.deepseek.com/docs](https://platform.deepseek.com/docs)
- **Qwen** : [https://help.aliyun.com/zh/dashscope/](https://help.aliyun.com/zh/dashscope/)


## CHECKLIST AVANT DE COMMENCER

- [ ] Compte créé (DeepSeek ou Qwen)
- [ ] Clé API obtenue
- [ ] Clé API testée avec `curl`
- [ ] Fichier `.env` configuré
- [ ] Pas d'erreur 401 lors du test


**Temps estimé :** 5-10 minutes  
**Coût :** 0€ (100% gratuit)

**Bon courage ! 🚀**

