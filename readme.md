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

# Connecteurs robustes (TP 2)

## Organisation du code

- `ingest/http.py` : `get_with_retry` (timeout, 5 tentatives max, backoff exponentiel avec jitter plafonne a 60 s, respect de `Retry-After`, retry sur erreurs reseau / 429 / 5xx, exception directe sur les autres 4xx).
- `ingest/db.py` : connexion Oracle depuis `.env` et gestion de la table `checkpoints`.
- `ingest/store.py` : insertion idempotente en staging avec hash SHA-256 et comptage des doublons `ORA-00001`.
- `ingest/datagouv.py` : connecteur pagine sur l'API data.gouv.fr (`next_page`), choisi car Open-Meteo n'est pas pagine.
- `ingest/pg_commandes.py` : extraction incrementale PostgreSQL (`shop.commandes`) vers `staging.commandes_raw` par watermark sur `updated_at`.
- `ingest/export_parquet.py` : export quotidien en Parquet (Snappy) sur MinIO.

## Installation et lancement

Copier `.env.example` en `.env` et renseigner les identifiants (le fichier `.env` est dans `.gitignore`).

```bash
python3 -m pip install -r requirements.txt
python3 -m pytest -q
python3 -m ingest.datagouv
python3 -m ingest.pg_commandes
python3 -m ingest.export_parquet commandes_raw
```

Tests : `10 passed` sans reseau ni base de donnees.

## Reprise apres panne (data.gouv.fr)

Premier run coupe apres la page 2 (5 tentatives echouees sur la page 3) :

```text
2026-12-17 11:40:02,961 [INFO] page=1 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=1&page_size=10 | objets=10 | inserees=10 | doublons=0 | quota=N/A
2026-12-17 11:40:03,269 [INFO] page=2 | url=https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=2&page_size=10 | objets=10 | inserees=8 | doublons=2 | quota=N/A
2026-12-17 11:40:03,270 [WARNING] Erreur reseau (1/5) sur ...&page=3&page_size=10, retry dans 1.21s
...
Echec reseau apres 5 tentatives sur https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10
```

Contenu de `checkpoints` apres la panne :
`datagouv` -> `https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10`

Relance apres retour du reseau (repart de la page 3 jusqu'a la page 6, puis remet le checkpoint sur la page 1) :

```text
2026-12-17 11:40:03,484 [INFO] Reprise depuis le checkpoint : https://www.data.gouv.fr/api/1/datasets/?q=qualite+air&page=3&page_size=10
2026-12-17 11:40:03,746 [INFO] page=1 | url=...&page=3&page_size=10 | objets=10 | inserees=7 | doublons=3 | quota=N/A
2026-12-17 11:40:03,985 [INFO] page=2 | url=...&page=4&page_size=10 | objets=10 | inserees=10 | doublons=0 | quota=N/A
2026-12-17 11:40:05,786 [INFO] page=3 | url=...&page=5&page_size=10 | objets=10 | inserees=10 | doublons=0 | quota=N/A
2026-12-17 11:40:05,919 [INFO] page=4 | url=...&page=6&page_size=10 | objets=3 | inserees=2 | doublons=1 | quota=N/A
2026-12-17 11:40:05,927 [INFO] run 20261217T104003-2706be87 : 4 pages, 33 objets (29 inserees, 4 doublons)
```

## Extraction incrementale PostgreSQL (`pg_commandes`)

Trois lancements de suite :

```text
Run 1 :
lot=1 lues=500 inserees=500 doublons=0 watermark=2026-11-24T17:22:23.230539+00:00
lot=2 lues=500 inserees=500 doublons=0 watermark=2026-12-02T00:22:23.230539+00:00
lot=3 lues=500 inserees=500 doublons=0 watermark=2026-12-09T07:22:23.230539+00:00
lot=4 lues=500 inserees=500 doublons=0 watermark=2026-12-16T14:22:23.230539+00:00
run 20261217T103833-a47dfa87 : 2000 lues, 2000 inserees, 0 doublons

Run 2 (immediat) :
run 20261217T103834-16098bb4 : 0 lues, 0 inserees, 0 doublons

Apres docker exec m1-postgres psql -U shop -d shop -c "SELECT simulate_activity();" (20 mises a jour, 5 creees) :
lot=1 lues=25 inserees=25 doublons=0 watermark=2026-12-17T10:38:34.920773+00:00
run 20261217T103835-8006d523 : 25 lues, 25 inserees, 0 doublons
```

### Question sur DELETE et watermark

Une commande supprimee avec `DELETE FROM commandes WHERE id = 1;` n'apparait pas en staging. Comme le connecteur filtre avec `WHERE updated_at > :watermark`, une ligne supprimee n'est tout simplement plus presente lors du `SELECT` et ne remonte jamais. Pour detecter les suppressions, il faudrait soit utiliser du CDC (lecture du WAL PostgreSQL via Debezium), soit faire du soft delete en base source (une colonne `deleted_at` mise a jour par `UPDATE`, ce qui fait avancer `updated_at`).

## Export Parquet sur MinIO

```text
2025 lignes -> s3://landing/staging/commandes_raw/dt=2026-12-17/part-20261217T103901-22135121.parquet (Parquet: 238751 octets, CSV: 732489 octets, ratio 3.07x, relu=2025)
2025 lignes -> s3://landing/staging/commandes_raw/dt=2026-12-17/part-20261217T103903-24ef56ba.parquet (Parquet: 238751 octets, CSV: 732489 octets, ratio 3.07x, relu=2025)
```

Relancer le script cree un second fichier sans ecraser le premier. Le fichier Parquet (Snappy) pese 238 751 octets contre 732 489 octets en CSV pour les 2 025 lignes, soit environ 3 fois moins.

---

# Du staging au mart (TP 3)

- Source : `staging.commandes_raw`
- Cle metier (`integration.commandes`) : `commande_id` (contrainte `UNIQUE`, on garde la derniere version connue de chaque commande).
- Question metier (`mart.ventes_jour`) : quel est le chiffre d'affaires total, le panier moyen et le nombre de commandes par jour (hors commandes annulees), avec le nombre de lignes sources (`nb_lignes_source`) ?

## Commandes dans l'ordre

Apres avoir applique les migrations `005` a `008` dans le depot SQL :

```bash
python3 -m ingest.pg_commandes
python3 -m ingest.demo_rejets
python3 -m ingest.transform_integration
python3 -m ingest.transform_mart
```

## Resultats observes

- `demo_rejets` : 4 fausses commandes rejetees dans `staging.commandes_rejets` (montant negatif, statut inconnu, `client_id` null, date invalide) et 0 inseree en staging.
- `transform_integration` : 2 005 lignes au premier run, 0 ligne modifiee au deuxieme run.
- `transform_mart` : 31 jours (1 609 lignes sources) au premier run, 0 jour modifie au deuxieme run.
- Verification : `SELECT COUNT(*) FROM integration.commandes WHERE commande_id >= 999000;` renvoie 0 (aucune ligne rejetee ne passe en integration ou mart).
