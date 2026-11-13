"""Étape 4 : GOLD - 4 tables d'agrégats, recalculées uniquement pour les mois qui ont changé."""
import pyarrow as pa
from common import *

SILVER = uri("silver/data_jobs")
EMPREINTES = uri("meta/gold_empreintes")


def requetes(mois):
    """Une requête SQL par table gold, pour un mois donné."""
    return {
        "gold_offres_mois": f"""
            SELECT mois, job_title_short, count(*) AS nb_offres,
                   count(*) FILTER (WHERE job_work_from_home) AS nb_teletravail,
                   count(salary_year_avg) AS nb_salaires, sum(salary_year_avg) AS somme_salaires
            FROM silver WHERE mois = '{mois}' GROUP BY mois, job_title_short""",
        "gold_pays_mois": f"""
            SELECT mois, job_country, count(*) AS nb_offres,
                   count(salary_year_avg) AS nb_salaires, sum(salary_year_avg) AS somme_salaires
            FROM silver WHERE mois = '{mois}' GROUP BY mois, job_country""",
        "gold_competences_mois": rf"""
            SELECT mois, trim(c) AS competence, count(*) AS nb_offres FROM (
                SELECT mois, unnest(string_split(regexp_replace(job_skills, '[\[\]'']', '', 'g'), ',')) AS c
                FROM silver WHERE mois = '{mois}' AND job_skills IS NOT NULL AND job_skills <> '[]')
            WHERE trim(c) <> '' GROUP BY mois, trim(c)""",
        "gold_entreprises_mois": f"""
            SELECT mois, company_name, count(*) AS nb_offres
            FROM silver WHERE mois = '{mois}' AND company_name IS NOT NULL
            GROUP BY mois, company_name""",
    }


def ecrire_partition(nom, table, mois):
    chemin = uri(f"gold/{nom}")
    if existe(chemin):
        # on ne remplace QUE la partition du mois recalculé
        write_deltalake(chemin, table, mode="overwrite", predicate=f"mois = '{mois}'",
                        storage_options=S3)
    else:
        write_deltalake(chemin, table, mode="overwrite", partition_by=["mois"],
                        storage_options=S3)


def main():
    silver = ouvrir(SILVER)
    con = con_duckdb(silver=silver.to_pyarrow_table())
    # empreinte de chaque mois dans silver : si elle change, le mois doit être recalculé
    actuelles = {m: f"{n}|{s}" for m, n, s in con.execute(
        "SELECT mois, count(*), coalesce(sum(salary_year_avg), 0) FROM silver GROUP BY mois").fetchall()}
    anciennes = {}
    t = lire_meta("gold_empreintes")
    if t is not None:
        anciennes = {r["mois"]: r["empreinte"] for r in t.to_pylist()}
    a_recalculer = sorted(m for m, e in actuelles.items() if anciennes.get(m) != e)
    if not a_recalculer:
        print("GOLD : rien à recalculer.")
        return
    for mois in a_recalculer:
        for nom, sql in requetes(mois).items():
            ecrire_partition(nom, con.sql(sql).to_arrow_table(), mois)
            log_lignage("silver/data_jobs", silver.version(), f"gold/{nom}",
                        ouvrir(uri(f"gold/{nom}")).version(), mois)
        print(f"GOLD : mois {mois} recalculé (partition remplacée)")
    # mise à jour des empreintes (petite table : on la réécrit entièrement)
    table = pa.table({"mois": list(actuelles), "empreinte": list(actuelles.values())})
    write_deltalake(EMPREINTES, table, mode="overwrite", storage_options=S3)


if __name__ == "__main__":
    main()
