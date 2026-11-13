"""Lance bronze -> silver -> gold pour tous les NOUVEAUX lots présents dans le dossier landing/."""
import subprocess
import sys
from pathlib import Path

dossier = Path(__file__).resolve().parent
for script in ["02_bronze.py", "03_silver.py", "04_gold.py"]:
    print(f"\n>>> {script}")
    code = subprocess.run([sys.executable, str(dossier / script)]).returncode
    if code != 0:
        sys.exit(f"Erreur dans {script} : le pipeline s'arrête ici.")
print("\nPipeline terminé.")
