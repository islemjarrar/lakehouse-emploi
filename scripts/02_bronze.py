"""Étape 2 : BRONZE - ingérer les lots du dossier landing/ dans une table Delta, tels quels mais tracés."""
import shutil
from common import *

LANDING = RACINE / "landing"
BRONZE = uri("bronze/data_jobs")
ENTIER, DECIMAL = ["job_id"], ["salary_year_avg", "salary_hour_avg", "salaire_mensuel_estime"]


def lire_lot(fichier, batch_id):
    con = duckdb.connect()
    # all_varchar : on lit tout en texte, puis on type nous-mêmes (types homogènes d'un lot à l'autre)
    brut = con.sql(f"SELECT * FROM read_csv('{fichier.as_posix()}', all_varchar=true)")
    colonnes = []
    for c in brut.columns:
        nom = c.strip().lower().replace(" ", "_")          # normalisation des noms
        if nom in ENTIER:
            colonnes.append(f'TRY_CAST("{c}" AS BIGINT) AS {nom}')
        elif nom in DECIMAL:
            colonnes.append(f'TRY_CAST("{c}" AS DOUBLE) AS {nom}')
        else:
            colonnes.append(f'"{c}" AS {nom}')
    horodatage = maintenant()
    sql = (f"SELECT {', '.join(colonnes)}, '{fichier.name}' AS _source_file, "
           f"TIMESTAMP '{horodatage}' AS _ingested_at, '{batch_id}' AS _batch_id "
           f"FROM read_csv('{fichier.as_posix()}', all_varchar=true)")
    return con.sql(sql).to_arrow_table()


def main():
    deja = lots_traites("bronze")
    fichiers = sorted(LANDING.glob("lot_*.csv"))
    nouveaux = [f for f in fichiers if f.stem.replace("lot_", "") not in deja]
    if not nouveaux:
        print("BRONZE : aucun nouveau lot à traiter.")
        return
    for f in nouveaux:
        batch_id = f.stem.replace("lot_", "")
        table = lire_lot(f, batch_id)
        # schema_mode="merge" : une nouvelle colonne est acceptée et ajoutée à la table
        write_deltalake(BRONZE, table, mode="append", partition_by=["_batch_id"],
                        schema_mode="merge", storage_options=S3)
        version = ouvrir(BRONZE).version()
        marquer_lot(batch_id, "bronze")
        log_lignage(f"landing/{f.name}", None, "bronze/data_jobs", version, batch_id)
        print(f"BRONZE : lot {batch_id} chargé ({table.num_rows} lignes) -> version {version}")


if __name__ == "__main__":
    main()
