"""Étape 7 : gouvernance - catalogue des tables généré automatiquement + résumé qualité et lignage."""
from datetime import datetime
import pyarrow as pa
from common import *

TABLES = {
    "bronze/data_jobs": ("bronze", "Offres brutes, une partition par lot, colonnes de traçabilité"),
    "silver/data_jobs": ("silver", "Offres nettoyées et contrôlées (5 règles), colonnes dérivées"),
    "silver/data_jobs_quarantaine": ("silver", "Lignes rejetées avec la règle violée"),
    "silver/dim_titres": ("silver", "Dimension de référence : titres de poste valides"),
    "gold/gold_offres_mois": ("gold", "Offres, télétravail et salaires par mois et par métier"),
    "gold/gold_pays_mois": ("gold", "Offres et salaires par mois et par pays"),
    "gold/gold_competences_mois": ("gold", "Nombre d'offres par compétence et par mois"),
    "gold/gold_entreprises_mois": ("gold", "Nombre d'offres par entreprise et par mois"),
    "meta/qualite": ("meta", "Journal de qualité : une ligne par règle et par lot"),
    "meta/lignage": ("meta", "Journal de lignage : quelle version produit quelle version"),
    "meta/lots_traites": ("meta", "Suivi des lots déjà traités (pipeline rejouable)"),
    "meta/registre_effacements": ("meta", "Registre des effacements RGPD"),
}


def main():
    lignes = []
    for nom, (couche, description) in TABLES.items():
        chemin = uri(nom)
        if not existe(chemin):
            continue
        dt = ouvrir(chemin)
        champs = dt.schema().to_arrow().names
        lignes.append({
            "table": nom, "couche": couche, "version": dt.version(),
            "nb_colonnes": len(champs), "colonnes": ", ".join(champs),
            "nb_lignes": dt.to_pyarrow_table(columns=[champs[0]]).num_rows,
            "nb_fichiers": len(dt.file_uris()), "description": description,
            "maj": datetime.fromtimestamp(dt.history(1)[0]["timestamp"] / 1000).strftime("%Y-%m-%d %H:%M"),
        })
    catalogue = pa.Table.from_pylist(lignes)
    write_deltalake(uri("meta/catalogue"), catalogue, mode="overwrite", schema_mode="overwrite",
                    storage_options=S3)
    exports = RACINE / "exports"
    exports.mkdir(exist_ok=True)
    catalogue.to_pandas().to_csv(exports / "catalogue.csv", index=False)
    print("=== CATALOGUE ===")
    print(catalogue.select(["table", "couche", "version", "nb_lignes", "nb_fichiers"]).to_pandas().to_string(index=False))

    q = lire_meta("qualite")
    if q is not None:
        con = con_duckdb(q=q)
        print("\n=== TAUX DE REJET PAR LOT ET PAR RÈGLE ===")
        print(con.sql("SELECT batch_id AS lot, regle, nb_lignes, nb_rejets, round(100*taux_rejet, 3) AS taux_pct "
                      "FROM q ORDER BY batch_id, regle").to_df().to_string(index=False))
    l = lire_meta("lignage")
    if l is not None:
        con = con_duckdb(l=l)
        print("\n=== LIGNAGE (dernières lignes) ===")
        print(con.sql("SELECT source_table, source_version, cible_table, cible_version, batch_id "
                      "FROM l ORDER BY date DESC LIMIT 12").to_df().to_string(index=False))


if __name__ == "__main__":
    main()
