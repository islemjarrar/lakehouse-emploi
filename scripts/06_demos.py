"""Étape 6 : les six démonstrations lakehouse.   Usage : python scripts/06_demos.py 1   (puis 2, 3, 4, 5, 6)
IMPORTANT : lancez la démo 2 AVANT la démo 3 (le VACUUM de la démo 3 supprime les anciennes versions)."""
import hashlib
import sys
import time
import pyarrow as pa
from common import *

BRONZE, SILVER, QUAR = uri("bronze/data_jobs"), uri("silver/data_jobs"), uri("silver/data_jobs_quarantaine")


def titre(texte):
    print("\n" + "=" * 70 + f"\n{texte}\n" + "=" * 70)


def demo1():
    titre("DÉMO 1 - Évolution de schéma")
    print("A. Colonnes de la table bronze à chaque version :")
    for v in range(ouvrir(BRONZE).version() + 1):
        cols = ouvrir(BRONZE, v).schema().to_arrow().names
        print(f"   version {v} : {len(cols)} colonnes ; salaire_mensuel_estime présente : {'salaire_mensuel_estime' in cols}")
    # B. mini-table de démonstration, pour montrer le refus puis l'acceptation
    demo = uri("demo/schema")
    b = ouvrir(BRONZE)
    lot_fev = b.to_pyarrow_table(filters=[("_batch_id", "=", "2023-02")]).slice(0, 5)
    lot_mars = b.to_pyarrow_table(filters=[("_batch_id", "=", "2023-03")]).slice(0, 5)
    lot_fev = lot_fev.drop_columns(["salaire_mensuel_estime"])      # comme avant le changement
    write_deltalake(demo, lot_fev, mode="overwrite", schema_mode="overwrite", storage_options=S3)
    print("\nB. Ajout du lot de mars (avec la nouvelle colonne) SANS autorisation :")
    try:
        write_deltalake(demo, lot_mars, mode="append", storage_options=S3)
        print("   (pas d'erreur ?)")
    except Exception as e:
        print("   REFUS ->", type(e).__name__, ":", str(e)[:150])
    print("\nC. Même ajout AVEC schema_mode='merge' :")
    write_deltalake(demo, lot_mars, mode="append", schema_mode="merge", storage_options=S3)
    con = con_duckdb(t=ouvrir(demo).to_pyarrow_table())
    print(con.sql("SELECT job_id, _batch_id, salaire_mensuel_estime FROM t ORDER BY _batch_id").to_df().to_string(index=False))
    print("\nD. NULL ou 0 pour les lots antérieurs ? Effet sur une moyenne (table bronze) :")
    con = con_duckdb(b=b.to_pyarrow_table(columns=["salaire_mensuel_estime"]))
    print("   avg avec NULL :", valeur(con, "SELECT round(avg(salaire_mensuel_estime), 2) FROM b"))
    print("   avg si on mettait 0 :", valeur(con, "SELECT round(avg(coalesce(salaire_mensuel_estime, 0)), 2) FROM b"))


def indicateur(version):
    t = ouvrir(SILVER, version).to_pyarrow_table(columns=["job_id", "salary_year_avg"])
    con = con_duckdb(t=t)
    return con.execute("SELECT count(*), round(avg(salary_year_avg), 2), round(sum(salary_year_avg), 0) FROM t").fetchall()[0]


def demo2():
    titre("DÉMO 2 - Correction par MERGE et audit par voyage dans le temps")
    h = ouvrir(SILVER).history()
    merge = next(x for x in h if x["operation"] == "MERGE")
    v = merge["version"]
    print("Métriques du MERGE :", merge["operationMetrics"])
    avant, apres = indicateur(v - 1), indicateur(v)
    print(f"\nAVANT (version {v - 1}) : {avant[0]} lignes, salaire moyen {avant[1]}, somme {avant[2]}")
    print(f"APRÈS (version {v})     : {apres[0]} lignes, salaire moyen {apres[1]}, somme {apres[2]}")
    print(f"Écart : {apres[0] - avant[0]:+d} lignes, somme {apres[2] - avant[2]:+,.0f}")


def demo3():
    titre("DÉMO 3 - Droit à l'effacement (RGPD) d'un recruteur")
    silver = ouvrir(SILVER)
    con = con_duckdb(s=silver.to_pyarrow_table(columns=["recruteur_id"]))
    recruteur = con.execute("SELECT recruteur_id FROM s GROUP BY 1 ORDER BY count(*) DESC LIMIT 1").fetchall()[0][0]
    print("Recruteur dont l'effacement est demandé :", recruteur)
    tables = [n for n, u in [("bronze", BRONZE), ("silver", SILVER), ("quarantaine", QUAR)] if existe(u)]
    uris = {"bronze": BRONZE, "silver": SILVER, "quarantaine": QUAR}
    versions_avant, supprimees = {}, 0
    for n in tables:                                  # 1. DELETE logique dans toutes les couches
        dt = ouvrir(uris[n])
        versions_avant[n] = dt.version()
        res = dt.delete(f"recruteur_id = '{recruteur}'")
        supprimees += res.get("num_deleted_rows", 0)
        print(f"1. DELETE sur {n} : {res.get('num_deleted_rows')} lignes (version {versions_avant[n]} -> {ouvrir(uris[n]).version()})")
    c_now = valeur(con_duckdb(t=ouvrir(SILVER).to_pyarrow_table(columns=["recruteur_id"])), f"SELECT count(*) FROM t WHERE recruteur_id = '{recruteur}'")
    c_old = valeur(con_duckdb(t=ouvrir(SILVER, versions_avant["silver"]).to_pyarrow_table(columns=["recruteur_id"])), f"SELECT count(*) FROM t WHERE recruteur_id = '{recruteur}'")
    print(f"   Version courante : {c_now} ligne(s) du recruteur ; version {versions_avant['silver']} (voyage dans le temps) : {c_old} !")
    for n in tables:                                  # 2. VACUUM physique
        fichiers = ouvrir(uris[n]).vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
        print(f"2. VACUUM sur {n} : {len(fichiers)} fichier(s) effacé(s) du stockage")
    try:
        ouvrir(SILVER, versions_avant["silver"]).to_pyarrow_table()
        print("   L'ancienne version est encore lisible (inattendu)")
    except Exception as e:
        print(f"   Relecture de l'ancienne version -> ÉCHEC attendu : {type(e).__name__}")
    ref = f"EFF-{maintenant():%Y%m%d}-001"            # 3. registre (sans recopier la donnée effacée)
    ligne = {"reference": ref, "date_execution": maintenant(), "tables": ",".join(tables),
             "versions_avant_suppression": ",".join(f"{n}:{v}" for n, v in versions_avant.items()),
             "lignes_supprimees": int(supprimees), "vacuum_execute": True,
             "empreinte_identifiant": hashlib.sha256(recruteur.encode()).hexdigest()}
    write_deltalake(uri("meta/registre_effacements"), pa.Table.from_pylist([ligne]), mode="append",
                    schema_mode="merge", storage_options=S3)
    print("3. Registre mis à jour :", ref)
    print("\nÀ FAIRE ENSUITE : python scripts/04_gold.py  (les agrégats gold sont recalculés pour les mois touchés)")


def demo4():
    titre("DÉMO 4 - Contrainte CHECK et atomicité")
    dt = ouvrir(SILVER)
    try:
        dt.alter.add_constraint({"salaire_positif": "salary_year_avg IS NULL OR salary_year_avg >= 0"})
        print("Contrainte ajoutée.")
    except Exception as e:
        print("Contrainte déjà présente ou erreur :", str(e)[:120])
    dt = ouvrir(SILVER)
    avant = (dt.to_pyarrow_table(columns=["job_id"]).num_rows, dt.version())
    base = dt.to_pyarrow_table().slice(0, 2)
    i = base.schema.get_field_index("salary_year_avg")
    lot = base.set_column(i, "salary_year_avg", pa.array([5000.0, -3.0]))
    j = base.schema.get_field_index("job_id")
    lot = lot.set_column(j, "job_id", pa.array([9000001, 9000002], pa.int64()))
    print(f"Avant la tentative : {avant[0]} lignes, version {avant[1]}")
    try:
        write_deltalake(SILVER, lot, mode="append", storage_options=S3)
        print("PAS D'ERREUR (inattendu)")
    except Exception as e:
        print("ERREUR attendue :", str(e)[:200])
    dt = ouvrir(SILVER)
    print(f"Après la tentative : {dt.to_pyarrow_table(columns=['job_id']).num_rows} lignes, version {dt.version()}  -> rien n'a été écrit, pas même la ligne valide.")


def demo5():
    titre("DÉMO 5 - Historique (journal de transactions)")
    for nom, chemin in [("SILVER", SILVER), ("BRONZE", BRONZE)]:
        print(f"\n--- {nom} ---")
        for h in sorted(ouvrir(chemin).history(), key=lambda x: x["version"]):
            params = {k: str(v)[:60] for k, v in (h.get("operationParameters") or {}).items()}
            metr = {k: v for k, v in (h.get("operationMetrics") or {}).items() if "rows" in k or "files" in k}
            print(f"v{h['version']:<2} {h['operation']:<15} {params}  {metr}")


def mesurer_lecture(chemin, n=3):
    t0 = time.perf_counter()
    for _ in range(n):
        ouvrir(chemin).to_pyarrow_table()
    return (time.perf_counter() - t0) / n


PAYS, METIER = "France", "Data Analyst"      # <- à adapter à vos données (un pays PEU fréquent montre mieux l'effet)


def fichiers_lus(chemin, pays, metier):
    """Data skipping : on lit les bornes min/max de chaque fichier dans le journal Delta."""
    a = pa.table(ouvrir(chemin).get_add_actions(flatten=True)).to_pandas()
    lus = a[(a["min.job_country"] <= pays) & (a["max.job_country"] >= pays) &
            (a["min.job_title_short"] <= metier) & (a["max.job_title_short"] >= metier)]
    return len(lus), len(a)


def demo6():
    titre("DÉMO 6 - Optimisation : compactage et Z-order")
    demo = uri("demo/silver_petits_fichiers")
    source = ouvrir(SILVER).to_pyarrow_table().slice(0, 40000)
    pas = 2000                                       # 20 micro-écritures = 20 petits fichiers
    for k in range(0, source.num_rows, pas):
        write_deltalake(demo, source.slice(k, pas), mode="overwrite" if k == 0 else "append",
                        schema_mode="overwrite" if k == 0 else None, storage_options=S3)
    n_avant = len(ouvrir(demo).file_uris())
    t_avant = mesurer_lecture(demo)
    print(f"AVANT compactage : {n_avant} fichiers, lecture complète en {t_avant:.3f} s")
    print(f"   fichiers à lire pour job_country = '{PAYS}' ET job_title_short = '{METIER}' : "
          "{} sur {}".format(*fichiers_lus(demo, PAYS, METIER)))
    ouvrir(demo).optimize.compact()
    n_apres = len(ouvrir(demo).file_uris())
    t_apres = mesurer_lecture(demo)
    print(f"\nAPRÈS compactage : {n_apres} fichier(s), lecture complète en {t_apres:.3f} s")
    # Z-order : on range les lignes par (pays, métier) et on découpe en ~10 fichiers
    taille = int(pa.table(ouvrir(demo).get_add_actions(flatten=True)).to_pandas()["size_bytes"].sum())
    ouvrir(demo).optimize.z_order(["job_country", "job_title_short"], target_size=max(50_000, taille // 10))
    print("\nAPRÈS Z-order : fichiers à lire pour la même requête : "
          "{} sur {}".format(*fichiers_lus(demo, PAYS, METIER)))


if __name__ == "__main__":
    choix = sys.argv[1] if len(sys.argv) > 1 else ""
    demos = {"1": demo1, "2": demo2, "3": demo3, "4": demo4, "5": demo5, "6": demo6}
    if choix in demos:
        demos[choix]()
    else:
        print("Usage : python scripts/06_demos.py <1 à 6>")
