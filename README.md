# Projet Data Lakehouse : offres d'emploi Data/IT

Projet · I3 Data Engineering ·  

## 1. Problématique

> Comment un observatoire du marché Data/IT peut-il suivre les métiers, les compétences et les salaires demandés à partir d'offres d'emploi, de façon fiable, historisée et auditable ?

Questions métier traitées :

1. Quelles compétences sont les plus demandées ?
2. Quels pays publient le plus d'offres ?
3. Quel est le salaire annuel moyen par métier ?
4. Comment le nombre d'offres évolue-t-il chaque mois ?
5. Quelle part des offres est en télétravail, par métier ?
6. Quelles entreprises recrutent le plus ?
7. (Scénario lakehouse) Quel est l'effet de la correction de 200 salaires de janvier ? Réponse par voyage dans le temps.

## 2. Données

| Élément | Valeur |
|---|---|
| Éditeur | Luke Barousse |
| URL | https://huggingface.co/datasets/lukebarousse/data_jobs |
| Licence | Apache-2.0 |
| Période | Année 2023 |
| Volume | 785 741 offres, 17 colonnes |
| Lots chargés | Janvier : 91 822 lignes · Février : 64 578 · Mars : 64 084 · Corrections : 300 |


### Ce qui est simulé 

Le dataset ne contient ni identifiant d'offre, ni donnée personnelle, ni correction, ni changement de schéma. Nous avons simulé :

- `job_id` : numéro de ligne du fichier source (identifiant technique) ;
- `recruteur_id` : identifiant de recruteur fictif, calculé à partir du nom de l'entreprise (utilisé pour le droit à l'effacement) ;
- `salaire_mensuel_estime` : colonne qui apparaît seulement dans le lot de mars (évolution de schéma) ;
- le lot de corrections : 200 salaires de janvier corrigés (+10 %) et 100 nouvelles offres d'avril.

## 3. Architecture

```
CSV source -> 3 lots + corrections -> landing/ -> BRONZE -> SILVER (+ quarantaine) -> GOLD -> DuckDB (SQL) -> CSV / graphiques
                                                 \_______ tables Delta dans SeaweedFS (bucket "lakehouse") _______/
                                                 Tables de métadonnées : qualité, lignage, effacements, catalogue
```

- **Bronze** : données brutes, partitionnées par lot, avec `_source_file`, `_ingested_at`, `_batch_id`. Les nouvelles colonnes sont acceptées (`schema_mode="merge"`).
- **Silver** : identifiant technique, dédoublonnage, 5 règles de qualité (quarantaine pour les lignes invalides), colonnes dérivées, dimension de référence `dim_titres`. Traitement incrémental par APPEND (lots) et MERGE (corrections).
- **Gold** : 4 tables d'agrégats (`gold_offres_mois`, `gold_pays_mois`, `gold_competences_mois`, `gold_entreprises_mois`), recalculées partition par partition (écriture « overwrite » avec prédicat).

### Règles de qualité (silver)

| Règle | Contrôle |
|---|---|
| R1 | `job_id` non nul et unique |
| R2 | salaire annuel ≥ 0 (NULL accepté) |
| R3 | salaire annuel ≤ 1 000 000 |
| R4 | titre du poste présent dans `dim_titres` (10 métiers) |
| R5 | date valide et pas dans le futur |

## 4. Technologies 

| Brique | Outil |
|---|---|
| Stockage objet local, compatible S3 | SeaweedFS 4.48 (image Docker `chrislusf/seaweedfs:4.48`) |
| Format de table | Delta Lake via `deltalake` 1.6.6 (delta-rs) |
| Moteur SQL | DuckDB 2.0.0 |
| Format colonne en mémoire | PyArrow 26.0.1 |
| Langage | Python 3.11 à 3.13 (testé avec 3.12) |
| Outils | Docker, Git |

## 5. Structure du dépôt

```
lakehouse-emploi/
├── scripts/          Code Python de chaque étape
├── exports/          Résultats des scénarios (CSV) et catalogue
├── requirements.txt  Versions exactes des bibliothèques
├── .env.example      Modèle du fichier de connexion (copier en .env)
├── .gitignore        Exclut .env, l'environnement Python et les données
└── README.md
```

Les dossiers `data/`, `source/`, `lots/` et `landing/` ne sont pas versionnés : ils sont trop volumineux et se régénèrent avec les scripts.

## 6. Installation rapide

**Windows (PowerShell)**

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env
docker run -d --name seaweedfs -p 8333:8333 -v "${PWD}/data:/data" -e AWS_ACCESS_KEY_ID=lakehouse -e AWS_SECRET_ACCESS_KEY=lakehouse123 chrislusf/seaweedfs:4.48 mini -dir=/data -bucket=lakehouse
python scripts/00_test_connexion.py
```

**Linux / macOS**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
docker run -d --name seaweedfs -p 8333:8333 -v "$(pwd)/data:/data" -e AWS_ACCESS_KEY_ID=lakehouse -e AWS_SECRET_ACCESS_KEY=lakehouse123 chrislusf/seaweedfs:4.48 mini -dir=/data -bucket=lakehouse
python scripts/00_test_connexion.py
```

Résultat attendu du test : « TEST RÉUSSI : Python, deltalake, DuckDB et SeaweedFS fonctionnent ensemble. »

## 7. Ordre d'exécution

| Étape | Commande |
|---|---|
| Données | `python scripts/telecharger.py` puis `python scripts/01_preparer_lots.py` |
| Bronze | copier `lots/lot_2023-01.csv` et `lots/lot_2023-02.csv` dans `landing/`, puis `python scripts/02_bronze.py` |
| Silver | `python scripts/03_silver.py` |
| Gold | `python scripts/04_gold.py` |
| Nouveau lot (mars, évolution de schéma) | copier `lots/lot_2023-03.csv` dans `landing/`, puis `python scripts/run_pipeline.py` |
| Corrections (MERGE) | copier `lots/lot_corrections.csv` dans `landing/`, puis `python scripts/run_pipeline.py` |
| Scénarios d'analyse | `python scripts/05_scenarios.py` (résultats dans `exports/`) |
| Démonstrations | `python scripts/06_demos.py 1` à `6`, dans l'ordre |
| Gouvernance | `python scripts/07_gouvernance.py` |

`run_pipeline.py` enchaîne bronze, silver et gold ; relancé sans nouveau lot, il ne traite rien (pipeline rejouable sans doublons).

**Attention :** la démo 3 (effacement RGPD) est irréversible sur la machine (VACUUM). Lancez la démo 2 avant la démo 3, puis `python scripts/04_gold.py` après la démo 3. Pour tout refaire, il faut repartir d'un stockage vide.

## 8. Les six démonstrations lakehouse

| Démo | Ce qu'elle prouve | Résultat constaté |
|---|---|---|
| 1. Évolution de schéma | Une nouvelle colonne est refusée sans autorisation, acceptée avec `schema_mode="merge"` ; NULL plutôt que 0 pour les anciens lots | 22 colonnes puis 23 ; erreur « 23 vs 22 » ; moyenne 10 245 avec NULL contre 102 avec 0 |
| 2. Correction par MERGE et audit | Mise à jour si la clé existe, insertion sinon ; comparaison avant et après par voyage dans le temps | 200 mises à jour, 100 insertions ; 220 484 puis 220 584 lignes ; salaire moyen 122 958 puis 123 383 |
| 3. Droit à l'effacement (RGPD) | DELETE logique, lignes encore lisibles dans l'ancienne version, puis VACUUM physique et registre | 1 627 lignes supprimées ; `FileNotFoundError` après VACUUM ; registre EFF-20261113-001 |
| 4. Contrainte CHECK et atomicité | Une écriture qui viole la contrainte n'écrit aucune ligne | 218 957 lignes, version 7, avant et après |
| 5. Historique | Le journal de transactions raconte la vie de la table | v0 à v2 : WRITE ; v3 : MERGE ; v4 : DELETE ; v5 et v6 : VACUUM ; v7 : ADD CONSTRAINT |
| 6. Optimisation | Compactage des petits fichiers et Z-order | 20 fichiers puis 1 ; requête France et Data Analyst : 20 puis 11 fichiers lus sur 20 |

## 9. Gouvernance

`python scripts/07_gouvernance.py` produit :

- le **journal de qualité** : une ligne par règle et par lot, avec le nombre et le taux de rejet ;
- le **journal de lignage** : quelle version de quelle table a produit quelle version ;
- le **catalogue des tables** (`exports/catalogue.csv`), généré automatiquement depuis les tables Delta ;
- le **registre des effacements** : référence, date, tables et versions touchées, empreinte de l'identifiant (jamais l'identifiant lui-même).



