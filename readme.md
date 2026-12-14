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

Résultat observé : `7 passed` en ~0.16 s (pagination sur 2 pages, reprise sur checkpoint, 429 + `Retry-After` puis succès, 401 jamais réessayé, abandon après 5 tentatives sur 5xx et erreur réseau, comptage des doublons dans `store`).

## Démonstration de reprise après panne (1.4)

1. Exécuter `sql/003_init_datagouv_and_checkpoints.sql` dans SQL Developer (`oracle-free-staging`).
2. Lancer `python3 -m ingest.datagouv` et couper le réseau au milieu de la pagination jusqu'à l'échec après les 5 tentatives.
3. Relever le checkpoint dans Oracle :
   ```sql
   SELECT source, cursor_value, updated_at FROM checkpoints;
   ```
4. Reconnecter le réseau et relancer `python3 -m ingest.datagouv` : le connecteur repart exactement de la page enregistrée, termine la pagination et remet `checkpoints.cursor_value` à l'URL de départ.

### Sortie 1 — Run interrompu par coupure réseau + contenu de `checkpoints`
_(À coller après exécution avec votre base Oracle locale)_

### Sortie 2 — Run de reprise + vérification du total de lignes
_(À coller après exécution avec votre base Oracle locale)_
