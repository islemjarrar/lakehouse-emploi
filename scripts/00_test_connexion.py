"""Test de l'étape 0 : écrire puis relire une petite table Delta dans SeaweedFS."""
import pyarrow as pa
from common import *

chemin = uri("test/offres")
write_deltalake(chemin, pa.table({"offre_id": [1, 2], "titre": ["Data Engineer", "Data Analyst"]}),
                mode="overwrite", storage_options=S3)
dt = ouvrir(chemin)
print("Version de la table :", dt.version())
con = con_duckdb(offres=dt.to_pyarrow_table())
print(con.sql("SELECT * FROM offres").fetchall())
print("TEST RÉUSSI : Python, deltalake, DuckDB et SeaweedFS fonctionnent ensemble.")
