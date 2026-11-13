"""Étape 1 : découper le gros fichier source en lots mensuels (+ un lot de corrections)."""
import duckdb
from common import RACINE, valeur

SOURCE = RACINE / "source" / "data_jobs.csv"
SORTIE = RACINE / "lots"
SORTIE.mkdir(exist_ok=True)

con = duckdb.connect()
# job_id = numéro de ligne dans le fichier source (le dataset n'a pas d'identifiant)
# recruteur_id = identifiant SIMULÉ de recruteur (sert à la démo RGPD)
con.sql(f"""
    CREATE TABLE brut AS
    SELECT row_number() OVER () AS job_id, * ,
           'R' || lpad(CAST(hash(COALESCE(company_name, 'inconnu')) % 300 AS VARCHAR), 4, '0')
               AS recruteur_id
    FROM read_csv('{SOURCE.as_posix()}', all_varchar=true)
""")
print("Lignes dans le fichier source :", valeur(con, "SELECT count(*) FROM brut"))
print("Colonnes :", con.sql("SELECT * FROM brut LIMIT 0").columns)

# Les 3 lots mensuels. Le lot 3 reçoit une NOUVELLE colonne (changement de schéma simulé).
LOTS = ["2023-01", "2023-02", "2023-03"]
for mois in LOTS:
    if mois == LOTS[2]:
        extra = ", TRY_CAST(salary_year_avg AS DOUBLE) / 12 AS salaire_mensuel_estime"
    else:
        extra = ""
    fichier = SORTIE / f"lot_{mois}.csv"
    con.sql(f"""
        COPY (SELECT * {extra} FROM brut
              WHERE strftime(TRY_CAST(job_posted_date AS TIMESTAMP), '%Y-%m') = '{mois}')
        TO '{fichier.as_posix()}' (HEADER, DELIMITER ',')
    """)
    n = valeur(con, f"SELECT count(*) FROM read_csv('{fichier.as_posix()}')")
    print(f"{fichier.name} : {n} lignes")

# Lot de corrections (simulé et annoncé) :
#  - 200 offres de janvier dont le salaire est corrigé (+10 %)
#  - 100 nouvelles offres d'avril jamais chargées
fichier = SORTIE / "lot_corrections.csv"
con.sql(f"""
    COPY (
      SELECT * REPLACE (CAST(ROUND(TRY_CAST(salary_year_avg AS DOUBLE) * 1.10, 1) AS VARCHAR)
                        AS salary_year_avg)
      FROM (SELECT * FROM brut
            WHERE strftime(TRY_CAST(job_posted_date AS TIMESTAMP), '%Y-%m') = '2023-01'
              AND TRY_CAST(salary_year_avg AS DOUBLE) > 0
            ORDER BY job_id LIMIT 200)
      UNION ALL
      SELECT * FROM (SELECT * FROM brut
            WHERE strftime(TRY_CAST(job_posted_date AS TIMESTAMP), '%Y-%m') = '2023-04'
            ORDER BY job_id LIMIT 100)
    ) TO '{fichier.as_posix()}' (HEADER, DELIMITER ',')
""")
print("lot_corrections.csv créé (200 corrections + 100 nouvelles offres)")
