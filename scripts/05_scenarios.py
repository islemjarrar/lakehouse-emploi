"""Étape 5 : scénarios d'analyse - requêtes SQL DuckDB sur la couche GOLD, résultats en CSV."""
from common import *

EXPORTS = RACINE / "exports"
EXPORTS.mkdir(exist_ok=True)


def gold(nom, version=None):
    return ouvrir(uri(f"gold/{nom}"), version).to_pyarrow_table()


SCENARIOS = {
    "s1_top_competences": ("Quelles compétences sont les plus demandées ?",
        "SELECT competence, sum(nb_offres) AS nb_offres FROM comp GROUP BY 1 ORDER BY 2 DESC LIMIT 15"),
    "s2_top_pays": ("Quels pays publient le plus d'offres ?",
        "SELECT job_country AS pays, sum(nb_offres) AS nb_offres FROM pays GROUP BY 1 ORDER BY 2 DESC LIMIT 15"),
    "s3_salaire_par_metier": ("Quel est le salaire annuel moyen par métier ?",
        """SELECT job_title_short AS metier, round(sum(somme_salaires) / sum(nb_salaires), 0) AS salaire_moyen,
                  sum(nb_salaires) AS nb_offres_avec_salaire
           FROM offres GROUP BY 1 HAVING sum(nb_salaires) > 0 ORDER BY 2 DESC"""),
    "s4_evolution_mensuelle": ("Comment le nombre d'offres évolue-t-il chaque mois ?",
        "SELECT mois, sum(nb_offres) AS nb_offres FROM offres GROUP BY 1 ORDER BY 1"),
    "s5_part_teletravail": ("Quelle part des offres est en télétravail, par métier ?",
        """SELECT job_title_short AS metier, round(100.0 * sum(nb_teletravail) / sum(nb_offres), 1) AS pct_teletravail
           FROM offres GROUP BY 1 ORDER BY 2 DESC"""),
    "s6_top_entreprises": ("Quelles entreprises recrutent le plus ?",
        "SELECT company_name AS entreprise, sum(nb_offres) AS nb_offres FROM ent GROUP BY 1 ORDER BY 2 DESC LIMIT 15"),
}


def main():
    con = con_duckdb(comp=gold("gold_competences_mois"), pays=gold("gold_pays_mois"),
                     offres=gold("gold_offres_mois"), ent=gold("gold_entreprises_mois"))
    for nom, (question, sql) in SCENARIOS.items():
        resultat = con.sql(sql).to_df()
        resultat.to_csv(EXPORTS / f"{nom}.csv", index=False)
        print(f"\n=== {nom} : {question}\n{resultat.to_string(index=False)}")

    # Scénario lakehouse : le salaire moyen de janvier avant / après correction (voyage dans le temps)
    chemin = uri("gold/gold_offres_mois")
    lignes = []
    for h in ouvrir(chemin).history():
        v = h["version"]
        t = ouvrir(chemin, v).to_pyarrow_table(filters=[("mois", "=", "2023-01")])
        if t.num_rows:
            c = con_duckdb(t=t)
            lignes.append({"version_gold": v,
                           "salaire_moyen_janvier": valeur(c, "SELECT round(sum(somme_salaires)/sum(nb_salaires), 2) FROM t")})
    import pandas as pd
    res = pd.DataFrame(lignes).sort_values("version_gold")
    res.to_csv(EXPORTS / "s7_audit_salaire_janvier.csv", index=False)
    print("\n=== s7_audit_salaire_janvier : le même indicateur à chaque version de la table gold\n", res.to_string(index=False))


if __name__ == "__main__":
    main()
