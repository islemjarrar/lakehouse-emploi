"""Étape 3 : SILVER - nettoyer, contrôler (5 règles), quarantaine, APPEND ou MERGE."""
import pyarrow as pa
from common import *

BRONZE, SILVER = uri("bronze/data_jobs"), uri("silver/data_jobs")
QUARANTAINE, DIM = uri("silver/data_jobs_quarantaine"), uri("silver/dim_titres")
TITRES = ["Data Analyst", "Data Scientist", "Data Engineer", "Business Analyst",
          "Senior Data Analyst", "Senior Data Engineer", "Senior Data Scientist",
          "Software Engineer", "Machine Learning Engineer", "Cloud Engineer"]
REGLES = {"R1": "job_id non nul et unique", "R2": "salaire >= 0", "R3": "salaire <= 1 000 000",
          "R4": "titre présent dans la dimension", "R5": "date valide et pas dans le futur"}


def creer_dimension():
    if not existe(DIM):
        write_deltalake(DIM, pa.table({"titre": TITRES}), mode="overwrite", storage_options=S3)


def traiter_lot(batch_id):
    est_correction = batch_id.startswith("corrections")
    bronze = ouvrir(BRONZE)
    colonnes_bronze = bronze.schema().to_arrow().names
    mensuel = "salaire_mensuel_estime" if "salaire_mensuel_estime" in colonnes_bronze \
        else "CAST(NULL AS DOUBLE)"
    # ids déjà présents dans silver (pour détecter les doublons d'un nouveau lot)
    if existe(SILVER) and not est_correction:
        ids = ouvrir(SILVER).to_pyarrow_table(columns=["job_id"])
    else:
        ids = pa.table({"job_id": pa.array([], pa.int64())})
    # on ne lit que la partition du lot (partitions=...) : lecture partielle de la table bronze
    lot = bronze.to_pyarrow_table(filters=[("_batch_id", "=", batch_id)])
    con = con_duckdb(bronze=lot, ids=ids,
                     dim=ouvrir(DIM).to_pyarrow_table())
    con.execute(f"""
        CREATE TABLE controle AS
        WITH s AS (
            SELECT job_id, job_title_short, job_title, job_location, job_via, job_schedule_type,
                   job_work_from_home, search_location, job_posted_date AS date_txt, job_country,
                   salary_rate, salary_year_avg, salary_hour_avg, {mensuel} AS salaire_mensuel_estime,
                   company_name, job_skills, recruteur_id, _batch_id, _ingested_at
            FROM bronze WHERE _batch_id = '{batch_id}'
        ), t AS (
            SELECT *, TRY_CAST(date_txt AS TIMESTAMP) AS job_posted_date,
                   row_number() OVER (PARTITION BY job_id ORDER BY _ingested_at) AS rn
            FROM s
        )
        SELECT *,
            (job_id IS NULL OR rn > 1 OR job_id IN (SELECT job_id FROM ids)) AS r1,
            COALESCE(salary_year_avg < 0, false) AS r2,
            COALESCE(salary_year_avg > 1000000, false) AS r3,
            (job_title_short IS NULL OR job_title_short NOT IN (SELECT titre FROM dim)) AS r4,
            (job_posted_date IS NULL OR job_posted_date > CAST(now() AS TIMESTAMP)) AS r5
        FROM t
    """)
    total = valeur(con, "SELECT count(*) FROM controle")
    # --- journal de qualité : une ligne par règle et par lot ---
    lignes = []
    for r, libelle in REGLES.items():
        rejets = valeur(con, f"SELECT count(*) FROM controle WHERE {r.lower()}")
        lignes.append({"batch_id": batch_id, "regle": f"{r} {libelle}", "nb_lignes": total,
                       "nb_rejets": rejets, "taux_rejet": rejets / total if total else 0.0,
                       "date": maintenant()})
    ajouter_meta("qualite", lignes, SCHEMA_QUALITE)
    # --- quarantaine : lignes rejetées + règle(s) violée(s) ---
    quarantaine = con.sql("""
        SELECT job_id, job_title_short, job_title, job_location, job_via, job_schedule_type,
               job_work_from_home, search_location, date_txt, job_country, salary_rate,
               salary_year_avg, salary_hour_avg, salaire_mensuel_estime, company_name, job_skills,
               recruteur_id, _batch_id, _ingested_at,
               concat_ws(',', CASE WHEN r1 THEN 'R1' END, CASE WHEN r2 THEN 'R2' END,
                   CASE WHEN r3 THEN 'R3' END, CASE WHEN r4 THEN 'R4' END,
                   CASE WHEN r5 THEN 'R5' END) AS regles_violees
        FROM controle WHERE r1 OR r2 OR r3 OR r4 OR r5""").to_arrow_table()
    if quarantaine.num_rows:
        write_deltalake(QUARANTAINE, quarantaine, mode="append", schema_mode="merge",
                        storage_options=S3)
    # --- lignes valides + colonnes dérivées ---
    valides = con.sql("""
        SELECT job_id, job_title_short, job_title, job_location, job_via, job_schedule_type,
               TRY_CAST(job_work_from_home AS BOOLEAN) AS job_work_from_home, search_location,
               job_posted_date, strftime(job_posted_date, '%Y-%m') AS mois, job_country,
               salary_rate, salary_year_avg, salary_hour_avg, salaire_mensuel_estime, company_name,
               job_skills,
               CASE WHEN job_skills IS NULL OR job_skills = '[]' THEN 0
                    ELSE len(string_split(job_skills, ',')) END AS nb_competences,
               recruteur_id, _batch_id, _ingested_at
        FROM controle WHERE NOT (r1 OR r2 OR r3 OR r4 OR r5)""").to_arrow_table()
    rejets_total = total - valides.num_rows
    # --- écriture : MERGE pour les corrections, APPEND sinon ---
    if est_correction and existe(SILVER):
        res = (ouvrir(SILVER).merge(source=valides, predicate="t.job_id = s.job_id",
                                    source_alias="s", target_alias="t")
               .when_matched_update_all().when_not_matched_insert_all().execute())
        print(f"SILVER : MERGE du lot {batch_id} -> {res}")
    else:
        write_deltalake(SILVER, valides, mode="append", schema_mode="merge", storage_options=S3)
        print(f"SILVER : APPEND du lot {batch_id} ({valides.num_rows} lignes valides, "
              f"{rejets_total} en quarantaine)")
    version_silver = ouvrir(SILVER).version()
    marquer_lot(batch_id, "silver")
    log_lignage("bronze/data_jobs", bronze.version(), "silver/data_jobs", version_silver, batch_id)


def main():
    creer_dimension()
    a_faire = sorted(lots_traites("bronze") - lots_traites("silver"))
    # les lots mensuels d'abord, les corrections en dernier
    a_faire.sort(key=lambda b: (b.startswith("corrections"), b))
    if not a_faire:
        print("SILVER : aucun nouveau lot à traiter.")
    for batch_id in a_faire:
        traiter_lot(batch_id)


if __name__ == "__main__":
    main()
