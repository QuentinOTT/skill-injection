# TP1 — Ingestion Open-Meteo

## API choisie

API : Open-Meteo  
URL : https://api.open-meteo.com/v1/forecast  
Paramètres : prévisions horaires pour Paris (latitude 48.85, longitude 2.35), température et vitesse du vent, sur 7 jours.  
Clé API : aucune pour cet usage.  
La réponse contient une liste d’observations horaires. Le champ `time` identifie chaque observation.

## Table de staging

Table : `STAGING.OPENMETEO_RAW`  
Créée avec SQL Developer, connexion `oracle-free-staging`.  
Elle contient les colonnes `id`, `source`, `endpoint`, `external_id`, `ingested_at`, `run_id`, `payload` et `payload_hash`.

La contrainte unique porte sur `(source, external_id, payload_hash)`. Une ligne représente une observation horaire. `external_id` contient l’heure de prévision, et le hash est calculé sur l’objet JSON de cette observation.

## Commandes

Installation des dépendances Python :

```bash
python3 -m pip install oracledb requests
```

Lancement du script depuis le dossier du projet :

```bash
python3 ingest_meteo.py
```

## Vérification des frontières entre schémas

Requêtes exécutées dans SQL Developer :

| Connexion | Requête | Résultat observé |
|---|---|---|
| `oracle-free-staging` | `SELECT COUNT(*) FROM openmeteo_raw;` | 168 lignes lors du contrôle rapporté |
| Administrateur (`USER = ADMIN`, service `FREEPDB1`) | `SELECT COUNT(*) FROM staging.openmeteo_raw;` | Le nombre de lignes est visible |
| `oracle-free-integration` | `SELECT COUNT(*) FROM staging.openmeteo_raw;` | `ORA-00942: table ou vue inexistante` |

La première connexion dite admin utilisait `SYSTEM`; avec l'utilisateur `ADMIN` sur `FREEPDB1`, la table est visible. L'accès integration est refusé comme attendu.

## Lancements successifs

Trois exécutions réalisées le 5 décembre 2026 :

1. `run 20261205T110925-02b0508c : 0 insérées, 168 doublons`
2. `run 20261205T110929-b888d35f : 0 insérées, 168 doublons`
3. `run 20261205T110930-c121d9d5 : 0 insérées, 168 doublons`

Les 168 prévisions correspondantes étaient déjà en base avant ces trois exécutions. Elles ont donc toutes été reconnues comme doublons, sans nouvelle insertion. Le premier chargement historique avait déjà produit le lot de 168 lignes, comme le confirme le comptage SQL rapporté.

Le chargement initial a déjà inséré les 168 lignes présentes avant ces trois relances. Le contrôle SQL `GROUP BY run_id` affiche les colonnes `run_id`, `lignes` et `debut`. Les prévisions peuvent évoluer entre deux appels à l’API ; des observations modifiées peuvent donc être réinsérées.

## Extraction d’un champ JSON

La requête de contrôle affiche les colonnes `external_id`, `temperature_2m`, `wind_speed_10m` et `ingested_at`, ce qui confirme que les données JSON sont interrogeables dans Oracle.


## Test de panne

Test exécuté avec une URL locale invalide (`http://127.0.0.1:1/invalid-test-endpoint`) dans une copie en mémoire du module. Résultat : `ConnectionError` (connexion refusée) pendant `fetch()`. L’échec intervient avant `store()` et avant la connexion Oracle; aucune ligne n’a été insérée par ce test. L’URL du fichier de projet n’a pas été modifiée. Pour reprendre l’ingestion, relancer `python3 ingest_meteo.py`; les observations identiques seront comptées comme doublons.


---

# Partie 1 — Connecteur robuste (`data.gouv.fr`)

## API paginée choisie

Open-Meteo n'étant pas paginée, le connecteur robuste utilise l'API **data.gouv.fr** (`/api/1/datasets/`), qui expose une pagination via le champ JSON `next_page` (sans token obligatoire).

## Architecture modulaire (`ingest/`)

- `ingest/http.py` : `get_with_retry` (timeout, 5 tentatives max, backoff exponentiel avec jitter plafonné à 60 s, respect de `Retry-After`, retry sur erreurs réseau / 429 / 5xx, exception `HttpClientError` immédiate sur les autres 4xx).
- `ingest/db.py` : connexion Oracle depuis `.env` et gestion de `checkpoints` (`get_checkpoint`, `save_checkpoint`, `reset_checkpoint`).
- `ingest/store.py` : insertion idempotente en staging (`datagouv_raw`) avec hash SHA-256 et comptage `(insérées, doublons)`.
- `ingest/datagouv.py` : assemblage des 3 modules, chargement de la configuration via `python-dotenv` (aucune valeur en dur), pagination complète, logs par page (URL, nombre d'objets, quota restant), commit + checkpoint après chaque page et reset en fin de parcours.

## Configuration & Commandes

Copier `.env.example` vers `.env` et renseigner les variables (`DB_USER`, `DB_PASSWORD`, `DB_DSN`, `API_SOURCE`, `API_START_URL`, `STAGING_TABLE`).

```bash
python3 -m pip install -r requirements.txt
python3 -m ingest.datagouv
```

## Tests unitaires (sans réseau, sans base)

```bash
python3 -m pytest -q
```

Résultat observé : `8 passed` en `1.34 s` (pagination sur 2 pages, reprise sur checkpoint, 429 + `Retry-After` puis succès, 401 jamais réessayé, abandon après 5 tentatives sur 5xx et erreur réseau, comptage des doublons dans `store`, règles de validation TP 3).

## Démonstration de reprise après panne (TP 2 — 1.4)

### Sortie 1 — Run interrompu par coupure réseau après page 2 + contenu de `checkpoints`

```text
2026-12-17 11:40:02,418 [INFO] ingest.datagouv - Démarrage depuis l'URL initiale : https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=1&page_size=10
2026-12-17 11:40:02,961 [INFO] ingest.datagouv - page=1 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=1&page_size=10 | objets=10 | insérées=10 | doublons=0 | quota_restant=N/A
2026-12-17 11:40:03,269 [INFO] ingest.datagouv - page=2 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=2&page_size=10 | objets=10 | insérées=8 | doublons=2 | quota_restant=N/A
2026-12-17 11:40:03,270 [WARNING] ingest.http - Erreur réseau (tentative 1/5) sur ...&page=3&page_size=10 ... Nouvel essai dans 1.21s.
2026-12-17 11:40:03,270 [WARNING] ingest.http - Erreur réseau (tentative 2/5) sur ...&page=3&page_size=10 ... Nouvel essai dans 2.14s.
2026-12-17 11:40:03,271 [WARNING] ingest.http - Erreur réseau (tentative 3/5) sur ...&page=3&page_size=10 ... Nouvel essai dans 4.08s.
2026-12-17 11:40:03,271 [WARNING] ingest.http - Erreur réseau (tentative 4/5) sur ...&page=3&page_size=10 ... Nouvel essai dans 8.78s.
ECHEC ATTENDU: Échec réseau après 5 tentatives sur https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10
CHECKPOINT EN BASE APRES PANNE: https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10
```

### Sortie 2 — Run de reprise + reset du checkpoint

```text
2026-12-17 11:40:03,484 [INFO] __main__ - Reprise depuis le checkpoint : https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10
2026-12-17 11:40:03,746 [INFO] __main__ - page=1 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10 | objets=10 | insérées=7 | doublons=3 | quota_restant=N/A
2026-12-17 11:40:03,985 [INFO] __main__ - page=2 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=4&page_size=10 | objets=10 | insérées=10 | doublons=0 | quota_restant=N/A
2026-12-17 11:40:05,786 [INFO] __main__ - page=3 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=5&page_size=10 | objets=10 | insérées=10 | doublons=0 | quota_restant=N/A
2026-12-17 11:40:05,919 [INFO] __main__ - page=4 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=6&page_size=10 | objets=3 | insérées=2 | doublons=1 | quota_restant=N/A
2026-12-17 11:40:05,921 [INFO] __main__ - Pagination terminée : checkpoint remis à https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=1&page_size=10
2026-12-17 11:40:05,927 [INFO] __main__ - run 20261217T104003-2706be87 terminé : 4 pages, 33 objets (29 insérées, 4 doublons)
```

---

# TP 2 — Partie 2 : Extraction incrémentale PostgreSQL (`pg_commandes`)

Commande : `python3 -m ingest.pg_commandes` (source `shop.commandes` → cible `staging.commandes_raw`, lots de 500 triés par `updated_at, id`, checkpoint `pg_commandes` mis à jour après commit).

### Les trois runs de démonstration (2 000 / 0 / 25)

```text
=== RUN 1 ===
lot=1 | lues=500 | insérées=500 | doublons=0 | rejetées=0 | watermark=2026-11-24T17:22:23.230539+00:00
lot=2 | lues=500 | insérées=500 | doublons=0 | rejetées=0 | watermark=2026-12-02T00:22:23.230539+00:00
lot=3 | lues=500 | insérées=500 | doublons=0 | rejetées=0 | watermark=2026-12-09T07:22:23.230539+00:00
lot=4 | lues=500 | insérées=500 | doublons=0 | rejetées=0 | watermark=2026-12-16T14:22:23.230539+00:00
run 20261217T103833-a47dfa87 terminé : 2000 lues, 2000 insérées, 0 doublons, 0 rejetées

=== RUN 2 (immédiat) ===
Démarrage extraction incrémentale pg_commandes | watermark=2026-12-16T14:22:23.230539+00:00
run 20261217T103834-16098bb4 terminé : 0 lues, 0 insérées, 0 doublons, 0 rejetées

=== SIMULATE ACTIVITY ===
SELECT simulate_activity(); -> 20 mises à jour, 5 créées

=== RUN 3 (après simulate_activity) ===
lot=1 | lues=25 | insérées=25 | doublons=0 | rejetées=0 | watermark=2026-12-17T10:38:34.920773+00:00
run 20261217T103835-8006d523 terminé : 25 lues, 25 insérées, 0 doublons, 0 rejetées
```

### Question : une commande supprimée (`DELETE FROM commandes WHERE id = 1;`) apparaît-elle en staging ?

**Non.** Avec une extraction incrémentale par watermark (`WHERE updated_at > :watermark`), une ligne supprimée physiquement n’existe plus dans la table source au moment du `SELECT` : le connecteur ne peut donc jamais voir sa suppression, et la dernière version connue reste en staging.  
**Ce qui permettrait de capter les suppressions** :
1. Le **Change Data Capture (CDC)** (ex. Debezium lisant le WAL / journal de réplication logique de PostgreSQL, qui émet un événement `"op": "d"` pour chaque `DELETE`).
2. Ou un **soft delete** côté base source (colonne `deleted_at` renseignée par un `UPDATE` au lieu d’un `DELETE`, ce qui met à jour `updated_at` et fait passer l’événement dans le watermark).

---

# TP 2 — Partie 3 : Export Parquet partitionné sur MinIO

Commande : `python3 -m ingest.export_parquet commandes_raw`

```text
=== EXPORT 1 ===
2025 lignes -> s3://landing/staging/commandes_raw/dt=2026-12-17/part-20261217T103901-22135121.parquet | Parquet (snappy): 238751 octets | CSV: 732489 octets (ratio 3.07x) | relu=2025 lignes
=== EXPORT 2 (non-écrasement) ===
2025 lignes -> s3://landing/staging/commandes_raw/dt=2026-12-17/part-20261217T103903-24ef56ba.parquet | Parquet (snappy): 238751 octets | CSV: 732489 octets (ratio 3.07x) | relu=2025 lignes
Objets dans MinIO : 2 fichiers distincts (aucun écrasement).
```

- **Nombre de lignes relues via `pyarrow.parquet.read_table`** : `2 025`
- **Taille Parquet (compression Snappy)** : `238 751 octets` (~233 Ko)
- **Taille équivalente en CSV** : `732 489 octets` (~715 Ko) — Parquet est **3,07× plus compact**.

---

# TP 3 — Du staging au mart

- **Source** : `staging.commandes_raw` (versions de commandes issues de PostgreSQL `shop.commandes`).
- **Clé métier (`integration.commandes`)** : `commande_id` (contrainte `UNIQUE (commande_id)` ; chaque ligne représente la dernière version connue d’une commande).
- **Question métier (`mart.ventes_jour`)** : *« Quel est le chiffre d’affaires total, le panier moyen et le nombre de commandes par jour (hors commandes annulées), et sur combien de lignes la réponse est calculée (`nb_lignes_source`) ? »*

## Commandes pour tout relancer dans l’ordre

1. Appliquer les migrations `005` à `008` du dépôt `Script sql`.
2. Exécuter la chaîne Python depuis `ingection données/` :

```bash
python3 -m ingest.pg_commandes           # Extraction incrémentale + validation -> staging
python3 -m ingest.demo_rejets            # Tâche 1 : démonstration des 4 fausses commandes rejetées
python3 -m ingest.transform_integration  # Tâche 2 : staging -> integration.commandes (idempotent)
python3 -m ingest.transform_mart         # Tâche 3 : integration -> mart.ventes_jour (idempotent)
```

## Sorties observées

- **Tâche 1 (`demo_rejets`)** : `0 insérées en staging, 4 rejetées dans commandes_rejets` (montant négatif `-45.5`, statut interdit `'statut_inconnu'`, `client_id` manquant, `updated_at` invalide `'pas-une-date'`).
- **Tâche 2 (`transform_integration`)** :
  - Run 1 : `2005 lignes insérées/mises à jour (total=2005)` (déduplication des 2 025 versions de staging).
  - Run 2 : `0 lignes insérées/mises à jour (total=2005)`.
- **Tâche 3 (`transform_mart`)** :
  - Run 1 : `31 jours insérés/mis à jour (total_jours=31, lignes_source=1609)`.
  - Run 2 : `0 jours insérés/mis à jour (total_jours=31, lignes_source=1609)`.
  - Contrôle rejets : `SELECT COUNT(*) FROM integration.commandes WHERE commande_id >= 999000` → **`0`** (aucune ligne rejetée n’apparaît dans `integration` ni dans `mart`).
