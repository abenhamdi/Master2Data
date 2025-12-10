# ADR-XXX : [Titre de la Décision]

**Date:** [YYYY-MM-DD]  
**Statut:** [Proposé | Accepté | Déprécié | Remplacé]  
**Auteur(s):** [Noms]  
**Décideurs:** [Noms]

---

## Contexte

[Décrire le contexte et le problème à résoudre. Pourquoi cette décision est-elle nécessaire ?]

**Exemple:**
> Nous devons choisir un message broker pour notre pipeline de données IoT temps réel. Le système doit traiter 500 événements/seconde avec une latence < 2 secondes et garantir l'exactly-once semantics.

---

## Décision

[Décrire la décision prise de manière claire et concise]

**Exemple:**
> Nous avons décidé d'utiliser Apache Kafka comme message broker pour notre pipeline IoT.

---

## Options Considérées

### Option 1: [Nom de l'option]

**Description:**
[Description détaillée de l'option]

**Avantages:**
- ✅ [Avantage 1]
- ✅ [Avantage 2]
- ✅ [Avantage 3]

**Inconvénients:**
- ❌ [Inconvénient 1]
- ❌ [Inconvénient 2]
- ❌ [Inconvénient 3]

**Coût:**
- [Estimation du coût mensuel ou effort de mise en œuvre]

**Risques:**
- [Risque 1]
- [Risque 2]

---

### Option 2: [Nom de l'option]

[Même structure que Option 1]

---

### Option 3: [Nom de l'option]

[Même structure que Option 1]

---

## Matrice de Décision

| Critère | Poids | Option 1 | Option 2 | Option 3 |
|---------|-------|----------|----------|----------|
| **Performance (throughput)** | 30% | 9/10 | 7/10 | 8/10 |
| **Latence** | 25% | 8/10 | 9/10 | 7/10 |
| **Fiabilité (exactly-once)** | 20% | 10/10 | 8/10 | 9/10 |
| **Coût** | 15% | 6/10 | 8/10 | 7/10 |
| **Maturité de l'écosystème** | 10% | 10/10 | 6/10 | 7/10 |
| **TOTAL** | 100% | **8.4/10** | **7.7/10** | **7.8/10** |

---

## Justification

[Expliquer pourquoi cette option a été choisie par rapport aux autres]

**Exemple:**
> Kafka a été choisi car il offre le meilleur compromis entre performance (throughput élevé), fiabilité (exactly-once semantics natif) et maturité de l'écosystème. Bien que Pulsar offre une latence légèrement meilleure, Kafka est plus mature et dispose d'une meilleure intégration avec Flink. Le coût est légèrement plus élevé mais justifié par les garanties de fiabilité.

---

## Conséquences

### Positives

- ✅ [Conséquence positive 1]
- ✅ [Conséquence positive 2]
- ✅ [Conséquence positive 3]

### Négatives

- ⚠️ [Conséquence négative 1 et comment la mitiger]
- ⚠️ [Conséquence négative 2 et comment la mitiger]

### Neutres

- ℹ️ [Conséquence neutre 1]
- ℹ️ [Conséquence neutre 2]

---

## Implémentation

### Étapes

1. [Étape 1]
2. [Étape 2]
3. [Étape 3]

### Effort Estimé

- **Développement:** [X] jours-homme
- **Tests:** [Y] jours-homme
- **Déploiement:** [Z] jours-homme
- **TOTAL:** [W] jours-homme

### Dépendances

- [Dépendance 1]
- [Dépendance 2]

---

## Validation

### Critères de Succès

- [ ] [Critère 1]
- [ ] [Critère 2]
- [ ] [Critère 3]

### Métriques à Suivre

| Métrique | Valeur Cible | Fréquence de Mesure |
|----------|--------------|---------------------|
| [Métrique 1] | [Valeur] | [Fréquence] |
| [Métrique 2] | [Valeur] | [Fréquence] |

---

## Références

- [Lien vers documentation 1]
- [Lien vers benchmark 2]
- [Lien vers article technique 3]

---

## Historique

| Date | Auteur | Changement |
|------|--------|------------|
| [YYYY-MM-DD] | [Nom] | Création initiale |
| [YYYY-MM-DD] | [Nom] | Mise à jour suite à [raison] |

---

## Notes

[Toute information additionnelle pertinente]

