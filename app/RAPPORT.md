# Rapport : LogWatch, supervision des logs d'un site web en temps réel

*TP 15 – Mini-projet Big Data intégré · Scénario C*

---

## 1. Contexte et objectif

Un site de commerce en ligne reçoit en continu des requêtes HTTP. L'équipe d'exploitation doit
savoir **en temps réel** si le site fonctionne bien : quelles pages sont lentes, si des erreurs
serveur apparaissent, et si une partie du site est en panne.

L'objectif est de construire une chaîne Big Data complète qui :
- ingère les logs de requêtes en continu ;
- écarte les logs incorrects sans bloquer le traitement ;
- détecte les erreurs et les lenteurs, requête par requête et sur des fenêtres de temps ;
- conserve les résultats et les affiche dans un tableau de bord.

## 2. Architecture proposée

```
producer_logs.py ──JSON──► Kafka logs-web ──► Spark ──► validation ─┬─ valides ──► alertes + fenêtres 30 s ──► MongoDB ──► Streamlit
  (simulation)              (3 partitions)                          └─ invalides ──► Kafka logs-web-erreurs (DLQ) + MongoDB rejets
```

| Couche | Technologie | Rôle |
|---|---|---|
| Source | Python (`producer_logs.py`) | simule le trafic du site |
| Ingestion | Kafka (`logs-web`) | transporte et conserve les logs (journal d'événements) |
| Traitement | Spark Structured Streaming | validation, alertes, agrégations sur fenêtres |
| Erreurs | Kafka (`logs-web-erreurs`) | Dead Letter Queue |
| Serving | MongoDB (`logsweb`) | stocke les résultats et répond aux requêtes du dashboard |
| Visualisation | Streamlit | tableau de bord rafraîchi toutes les 2 s |

C'est une architecture **Kappa** : il n'y a qu'une seule chaîne de traitement (streaming). Un
recalcul consiste à relire le topic Kafka avec le même code ; l'écriture idempotente (section 8)
rend ce rejeu sans risque de doublons.

## 3. Structure des messages

Chaque requête HTTP donne un message JSON :

```json
{
  "url": "/paiement",
  "methode": "POST",
  "utilisateur": "user_017",
  "code_http": 503,
  "duree_ms": 4210,
  "timestamp": "2026-11-30T12:05:41.183021+00:00"
}
```

| Champ | Type | Valeurs simulées |
|---|---|---|
| `url` | texte | `/`, `/produits`, `/panier`, `/paiement`, `/connexion`, `/api/recherche` |
| `methode` | texte | `GET`, `POST` |
| `utilisateur` | texte | `user_001` à `user_050` |
| `code_http` | entier | 200, 201, 301, 304, 400, 401, 404, 500, 503 |
| `duree_ms` | entier | autour du temps habituel de la page, avec 2 % de requêtes très lentes |
| `timestamp` | texte ISO 8601 (UTC) | heure de la requête |

Le simulateur ajoute deux comportements réalistes :
- **un incident périodique** : toutes les 90 s, `/paiement` est en panne pendant 20 s
  (60 % de 503, 15 % de 500, réponses de 1,5 à 6 s) ;
- **environ 4 % de messages incorrects** : URL absente, utilisateur absent, code HTTP 999,
  durée négative, date illisible ou ligne qui n'est pas du JSON.

## 4. Organisation des topics

| Topic | Partitions | Clé | Contenu |
|---|---|---|---|
| `logs-web` | 3 | `utilisateur` | tous les logs bruts |
| `logs-web-erreurs` | 1 | – | messages rejetés + motif |

- **3 partitions** : le trafic est réparti, et jusqu'à 3 consommateurs d'un même groupe peuvent
  lire en parallèle (TP 9).
- **Clé = utilisateur** : toutes les requêtes d'un utilisateur arrivent dans la même partition,
  donc **dans l'ordre**. On pourrait ainsi reconstituer le parcours de chaque visiteur (session).
- **DLQ à 1 partition** : les volumes sont faibles et l'ordre de rejet est conservé.
- **Rétention de 7 jours** (valeur par défaut) : c'est la durée pendant laquelle on peut
  rejouer les logs.

## 5. Traitement Spark

`spark_logs.py` lit `logs-web` et lance **trois requêtes streaming** dans la même application,
chacune avec son propre checkpoint :

| Requête | Entrée | Sortie | Mode | Checkpoint |
|---|---|---|---|---|
| valides | logs valides | MongoDB `logs` + `alertes` | append (foreachBatch) | `checkpoint/app/valides` |
| fenêtres | agrégation 30 s | MongoDB `stats_fenetres` | update (foreachBatch) | `checkpoint/app/fenetres` |
| invalides | logs rejetés | Kafka `logs-web-erreurs` + MongoDB `rejets` | append (foreachBatch) | `checkpoint/app/invalides` |

Étapes :
1. **Parsing** : `from_json` avec un schéma explicite. On garde aussi la partition et l'offset
   Kafka de chaque message.
2. **Heure de l'événement** : `try_to_timestamp(timestamp)`. On utilise `try_to_timestamp`
   plutôt que `to_timestamp`, parce que Spark 4 active le mode ANSI par défaut : une seule date
   illisible ferait alors planter tout le stream.
3. **Validation** : une colonne `motif` (section 6).
4. **Enrichissement** des logs valides : classe HTTP (`2xx`, `4xx`, `5xx`) et type d'alerte.
5. **Fenêtres** : `withWatermark("event_time", "1 minute")`, puis
   `groupBy(window(event_time, "30 seconds"), url)`.
6. **Écriture** dans MongoDB et dans la DLQ.

## 6. Règles de qualité

Chaque message reçoit **une seule** colonne `motif`. Elle est calculée par une chaîne de
`when` et vaut `null` quand le message est valide :

| Ordre | Motif | Condition |
|---|---|---|
| 1 | `JSON_INVALIDE` | tous les champs sont nuls : le message n'est pas un objet JSON lisible |
| 2 | `URL_MANQUANTE` | `url` nulle |
| 3 | `UTILISATEUR_MANQUANT` | `utilisateur` nul |
| 4 | `CODE_HTTP_INVALIDE` | code nul ou hors de 100–599 |
| 5 | `DUREE_INVALIDE` | durée nulle ou hors de 0–60 000 ms |
| 6 | `TIMESTAMP_INVALIDE` | date illisible |

On répartit ensuite les messages avec `motif IS NULL` (valides) et `motif IS NOT NULL`
(invalides). Comme les deux filtres portent sur la **même colonne**, chaque message va
dans exactement un des deux flux. Au TP 11, les deux filtres étaient écrits séparément : une
valeur `null` pouvait alors faire échouer les deux conditions, et le message disparaissait.

Le message rejeté est publié dans la DLQ **avec son motif et sa position Kafka d'origine** :

```json
{"motif":"TIMESTAMP_INVALIDE",
 "message_original":"{\"url\": \"/produits\", ..., \"timestamp\": \"hier vers midi\"}",
 "partition":2,"offset":21}
```

## 7. Indicateurs calculés

**Par requête (alertes)**

| Alerte | Règle |
|---|---|
| `ERREUR_SERVEUR` | `code_http >= 500` |
| `REPONSE_LENTE` | `duree_ms > 2000` |

Une requête peut porter les deux alertes à la fois (`ERREUR_SERVEUR,REPONSE_LENTE`).

**Par fenêtre de 30 s et par URL (agrégation Spark)**

| Indicateur | Calcul |
|---|---|
| `requetes` | `count(*)` |
| `erreurs_5xx`, `erreurs_4xx` | somme conditionnelle |
| `duree_moyenne_ms`, `duree_max_ms` | `avg`, `max` |
| `taux_erreur` | `erreurs_5xx / requetes × 100` |
| `alerte` | `taux_erreur >= 20 %` : détection d'un **incident** |

**Dans le dashboard (agrégations MongoDB sur l'historique)** : temps de réponse moyen par page,
répartition des codes HTTP, synthèse par page.

## 8. Mécanisme de persistance

Base MongoDB `logsweb` :

| Collection | Contenu | Clé (`_id`) |
|---|---|---|
| `logs` | historique de tous les logs valides | `logs-web-<partition>-<offset>` |
| `alertes` | logs en alerte | `logs-web-<partition>-<offset>` |
| `stats_fenetres` | une ligne par fenêtre et par URL | `<début de fenêtre>\|<url>` |
| `rejets` | messages de la DLQ, avec leur motif | `logs-web-<partition>-<offset>` |

**Écriture idempotente.** L'`_id` est construit à partir de la position Kafka du message
(partition et offset), qui est unique et ne change jamais. Les écritures sont des `upsert`
(`ReplaceOne`, `UpdateOne`) groupés dans un `bulk_write`. Si un batch est retraité après une
panne, ou si on rejoue le topic, les mêmes documents sont réécrits **sans créer de doublon**.
Le code du TP 12 (`insert_many`) n'avait pas cette garantie.

Pour les fenêtres, on utilise le mode `update` : une même fenêtre peut être émise plusieurs fois
avec des valeurs de plus en plus complètes. L'upsert sur (début de fenêtre, URL) garde toujours
la dernière version.

## 9. Visualisation

`dashboard_logs.py` (Streamlit, `@st.fragment(run_every="2s")`) lit **uniquement MongoDB** :

- **indicateurs** : requêtes traitées, requêtes, taux d'erreur 5xx et temps de réponse moyen
  sur les 5 dernières minutes, nombre d'alertes et de rejets ;
- **bandeau rouge** quand une fenêtre récente dépasse 20 % d'erreurs (incident en cours),
  bandeau vert sinon ;
- **graphiques** : requêtes par fenêtre de 30 s et par URL, taux d'erreur 5xx par URL,
  temps de réponse moyen par page, répartition des codes HTTP ;
- **tableaux** : dernières alertes, derniers messages rejetés avec leur motif, synthèse par page.

## 10. Résultats

### Test réalisé

Test de bout en bout lancé sur topics, base et checkpoints vides, environ 10 minutes
(11:52 à 12:03 UTC) :

1. **Fonctionnement normal** : producteur à ~5 requêtes/s, Spark et dashboard actifs.
2. **Panne du traitement** : Spark est arrêté pendant 30 s alors que le producteur continue
   d'envoyer, puis relancé avec le même checkpoint. Un second redémarrage a eu lieu ensuite.
3. **Vérification indépendante** : un script Python relit **tous les messages bruts** du topic
   `logs-web`, les reclasse avec les mêmes règles, et compare le résultat avec ce que Spark a
   écrit dans MongoDB, jusqu'aux mêmes offsets Kafka.

### Qualité des données : tous les messages ont été classés correctement

| Statut | Attendu (relecture Kafka) | Écrit par Spark | |
|---|---|---|---|
| Valides | 3 675 | 3 675 | ✅ |
| `CODE_HTTP_INVALIDE` | 25 | 25 | ✅ |
| `DUREE_INVALIDE` | 23 | 23 | ✅ |
| `JSON_INVALIDE` | 25 | 25 | ✅ |
| `TIMESTAMP_INVALIDE` | 25 | 25 | ✅ |
| `URL_MANQUANTE` | 25 | 25 | ✅ |
| `UTILISATEUR_MANQUANT` | 28 | 28 | ✅ |
| **Total** | **3 826** | **3 826** | ✅ |

- 3 826 messages dans Kafka = 3 675 logs + 151 rejets : **aucun message perdu**.
- La DLQ `logs-web-erreurs` contient exactement **151** messages.
- **0 doublon** dans `logs`, malgré les deux redémarrages de Spark.

### Alertes par requête

| Alerte | Attendu | MongoDB | |
|---|---|---|---|
| `ERREUR_SERVEUR` | 114 | 114 | ✅ |
| `REPONSE_LENTE` | 87 | 87 | ✅ |
| `ERREUR_SERVEUR,REPONSE_LENTE` | 48 | 48 | ✅ |

### Détection des incidents (fenêtres de 30 s)

132 fenêtres (page × 30 s) ont été calculées. **7 sont en incident, toutes sur `/paiement`** :
une par panne simulée (une toutes les 90 s). Aucune fausse alerte sur les autres pages.

| Fenêtre (UTC) | Requêtes | Erreurs 5xx | Temps moyen |
|---|---|---|---|
| 11:54:00 | 10 | 50,0 % | 2 674 ms |
| 11:55:30 | 9 | 66,7 % | 3 224 ms |
| 11:57:00 | 13 | 30,8 % | 2 454 ms |
| 11:58:30 | 9 | 55,6 % | 2 678 ms |
| 12:00:00 | 14 | 57,1 % | 2 171 ms |
| 12:01:30 | 22 | 68,2 % | 2 872 ms |
| 12:03:00 | 14 | 57,1 % | 3 270 ms |

En temps normal, `/paiement` répond en ~300 ms avec moins de 5 % d'erreurs.

### Captures

| | |
|---|---|
| ![Dashboard pendant le premier incident](captures/dashboard_1.png) | ![Dashboard après le deuxième incident](captures/dashboard_2.png) |
| Premier incident `/paiement` détecté (bandeau rouge) | Deux incidents successifs ; le pic du graphique « Taux d'erreur 5xx » correspond à `/paiement` |

## 11. Difficultés rencontrées

| Difficulté | Solution |
|---|---|
| `to_timestamp("hier vers midi")` lève une erreur en Spark 4 (mode ANSI) et arrête tout le stream | `try_to_timestamp`, qui renvoie `null` ; le message part alors dans la DLQ |
| `kafka-python` appelle le `key_serializer` même quand la clé vaut `None` (`str(None)` donnerait la clé `"None"`) | sérialiseur qui renvoie `None` dans ce cas |
| Envoyer une ligne qui n'est pas du JSON avec un `value_serializer` JSON | le sérialiseur laisse passer les messages déjà en octets |
| Deux filtres séparés (valides / invalides) peuvent perdre les messages contenant `null` (TP 11) | une seule colonne `motif`, puis `isNull` / `isNotNull` |
| Doublons possibles dans MongoDB en cas de rejeu (TP 12) | `_id` dérivé de la partition et de l'offset Kafka, et upsert |
| Une fenêtre en mode `update` est émise plusieurs fois | upsert sur (début de fenêtre, URL) |
| Heures des fenêtres décalées selon le fuseau de la machine | `spark.sql.session.timeZone=UTC` et dates écrites en texte ISO (`...Z`) |
| 200 partitions de shuffle par défaut : micro-batches lents en local | `spark.sql.shuffle.partitions=4` |

## 12. Limites

- **`collect()` dans `foreachBatch`** : tout le micro-batch remonte sur le driver. C'est
  acceptable pour quelques requêtes par seconde, pas pour des millions.
- **La DLQ Kafka n'est pas idempotente** : si le batch des invalides est retraité, les messages
  sont republiés dans `logs-web-erreurs`. La collection `rejets` de MongoDB, elle, ne contient
  pas de doublon.
- **Les alertes sont seulement affichées** : personne n'est prévenu (pas d'e-mail, de Slack
  ni de SMS).
- **Infrastructure à un seul nœud** : un broker Kafka (réplication 1), un MongoDB sans réplica,
  Spark en `local[*]`. Aucune tolérance aux pannes matérielles.
- **Données simulées** : la distribution des codes et des temps de réponse est arbitraire.
- **Seuils fixes** (2 s, 20 %) : ils ne s'adaptent pas au trafic normal de chaque page.
- **Les fenêtres très en retard** (plus d'1 min, au-delà du watermark) sont ignorées.

## 13. Améliorations possibles

- Écrire dans MongoDB avec le **connecteur MongoDB pour Spark** (écriture distribuée, sans
  `collect()`).
- Envoyer les alertes vers un topic Kafka `alertes` consommé par un service de notification.
- Ajouter des **sessions utilisateur** (fenêtres de session, `session_window`) pour mesurer le
  parcours et l'abandon de panier.
- Calculer des **percentiles** de temps de réponse (p95, p99), plus parlants qu'une moyenne.
- Seuils **dynamiques** : alerter quand une page devient nettement plus lente que sa propre
  moyenne habituelle.
- Mettre tout le système dans un `docker-compose.yml` (Kafka, MongoDB, Spark, Streamlit).
- Un **index TTL** MongoDB pour supprimer automatiquement les logs anciens.
- Haute disponibilité : 3 brokers Kafka (réplication 3) et MongoDB en replica set.

---

## Réponses aux questions de la présentation

**1. Quelle donnée entre dans le système ?**
Des logs de requêtes HTTP au format JSON (URL, méthode, utilisateur, code HTTP, temps de
réponse, horodatage), environ 5 par seconde, dont environ 4 % sont volontairement incorrects.

**2. Comment Kafka organise-t-il le flux ?**
Les logs sont publiés dans le topic `logs-web`, réparti en 3 partitions. La clé est
l'utilisateur, donc les requêtes d'un même visiteur restent dans la même partition et dans
l'ordre. Kafka conserve les messages 7 jours, ce qui permet de les rejouer. Les messages rejetés
vont dans un second topic, `logs-web-erreurs` (Dead Letter Queue).

**3. Quel traitement Spark est réalisé ?**
Spark Structured Streaming lit le JSON, donne à chaque message un motif de rejet éventuel,
envoie les invalides dans la DLQ, marque les requêtes en erreur (5xx) ou lentes (> 2 s),
et calcule toutes les 30 s, pour chaque page, le nombre de requêtes, le taux d'erreur et
les temps de réponse moyen et maximum. Il signale un incident au-delà de 20 % d'erreurs.
Trois requêtes streaming tournent en parallèle, chacune avec son checkpoint.

**4. Comment le résultat est-il utilisé ?**
Les résultats sont stockés dans MongoDB de façon idempotente, puis affichés par un tableau de
bord Streamlit rafraîchi toutes les 2 secondes. L'équipe d'exploitation y voit l'état du site,
les incidents en cours (bandeau rouge), les dernières alertes et les messages rejetés.
