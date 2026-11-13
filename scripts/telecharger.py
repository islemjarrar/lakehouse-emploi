"""Télécharge le dataset lukebarousse/data_jobs (Hugging Face) et l'enregistre en CSV dans source/."""
from datasets import load_dataset
from common import RACINE

(RACINE / "source").mkdir(exist_ok=True)
df = load_dataset("lukebarousse/data_jobs")["train"].to_pandas()
print("Lignes :", len(df))
print("Colonnes :", df.columns.tolist())
print(df.head(3).T)
df.to_csv(RACINE / "source" / "data_jobs.csv", index=False)
print("Fichier créé : source/data_jobs.csv")
