"""Fonctions communes à tous les scripts du projet."""
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent.parent
load_dotenv(RACINE / ".env")

# Racine du lac : le bucket S3 de SeaweedFS (on peut la changer pour tester en local)
LAKE_ROOT = os.getenv("LAKE_ROOT", "s3://lakehouse")

if LAKE_ROOT.startswith("s3://"):
    S3 = {
        "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "lakehouse"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "lakehouse123"),
        "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }
else:
    S3 = None


def uri(chemin):
    """uri('bronze/data_jobs') -> s3://lakehouse/bronze/data_jobs"""
    return f"{LAKE_ROOT}/{chemin}"


def existe(chemin_uri):
    return DeltaTable.is_deltatable(chemin_uri, storage_options=S3)


def ouvrir(chemin_uri, version=None):
    return DeltaTable(chemin_uri, version=version, storage_options=S3)


def maintenant():
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def con_duckdb(**tables):
    """Ouvre DuckDB et y enregistre des tables Arrow / datasets sous un nom."""
    con = duckdb.connect()
    for nom, objet in tables.items():
        con.register(nom, objet)
    return con


# ---------- Métadonnées : lots traités, qualité, lignage ----------
SCHEMA_LOTS = pa.schema([("batch_id", pa.string()), ("couche", pa.string()),
                         ("traite_le", pa.timestamp("us"))])
SCHEMA_QUALITE = pa.schema([("batch_id", pa.string()), ("regle", pa.string()),
                            ("nb_lignes", pa.int64()), ("nb_rejets", pa.int64()),
                            ("taux_rejet", pa.float64()), ("date", pa.timestamp("us"))])
SCHEMA_LIGNAGE = pa.schema([("date", pa.timestamp("us")), ("source_table", pa.string()),
                            ("source_version", pa.int64()), ("cible_table", pa.string()),
                            ("cible_version", pa.int64()), ("batch_id", pa.string())])


def ajouter_meta(nom, lignes, schema):
    """Ajoute des lignes (liste de dictionnaires) à une table de métadonnées."""
    if not lignes:
        return
    table = pa.Table.from_pylist(lignes, schema=schema)
    write_deltalake(uri(f"meta/{nom}"), table, mode="append", storage_options=S3)


def lire_meta(nom):
    chemin = uri(f"meta/{nom}")
    if not existe(chemin):
        return None
    return ouvrir(chemin).to_pyarrow_table()


def lots_traites(couche):
    t = lire_meta("lots_traites")
    if t is None:
        return set()
    return {r["batch_id"] for r in t.to_pylist() if r["couche"] == couche}


def marquer_lot(batch_id, couche):
    ajouter_meta("lots_traites", [{"batch_id": batch_id, "couche": couche,
                                   "traite_le": maintenant()}], SCHEMA_LOTS)


def log_lignage(source_table, source_version, cible_table, cible_version, batch_id):
    ajouter_meta("lignage", [{"date": maintenant(), "source_table": source_table,
                              "source_version": source_version, "cible_table": cible_table,
                              "cible_version": cible_version, "batch_id": batch_id}],
                 SCHEMA_LIGNAGE)


def valeur(con, requete):
    """Exécute une requête SQL et renvoie la première valeur (DuckDB 2.0 : pas de fetchone sur une relation)."""
    return con.execute(requete).fetchall()[0][0]
