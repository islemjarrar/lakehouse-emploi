"""Exporte les tables gold en CSV pour Power BI (dossier exports/powerbi/)."""
from common import *

SORTIE = RACINE / "exports" / "powerbi"
SORTIE.mkdir(parents=True, exist_ok=True)

TABLES = ["gold_offres_mois", "gold_pays_mois", "gold_competences_mois", "gold_entreprises_mois"]
for nom in TABLES:
    df = ouvrir(uri(f"gold/{nom}")).to_pyarrow_table().to_pandas()
    if "somme_salaires" in df.columns:          # entiers : pas de virgule décimale, donc pas de souci de langue
        df["somme_salaires"] = df["somme_salaires"].fillna(0).round(0).astype("int64")
    df.to_csv(SORTIE / f"{nom}.csv", index=False, encoding="utf-8-sig")
    print(f"{nom}.csv : {len(df)} lignes")

# Table de dimension : un enregistrement par mois (sert de lien entre les 4 tables dans Power BI)
mois = ouvrir(uri("gold/gold_offres_mois")).to_pyarrow_table().to_pandas()[["mois"]].drop_duplicates().sort_values("mois")
mois.to_csv(SORTIE / "dim_mois.csv", index=False, encoding="utf-8-sig")
print(f"dim_mois.csv : {len(mois)} lignes")