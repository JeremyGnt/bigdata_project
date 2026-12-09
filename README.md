# Feux piétons sonores

**Auteurs** — Noms et prénoms du binôme à renseigner.

**Prérequis** — Service Onyxia `vscode-pyspark` du cours, accès S3 activé et bucket personnel ou d’équipe déjà créé, Git, Python 3.11–3.13 et `uv`. Le service doit fournir ses identifiants S3 via l’environnement et son endpoint dans `AWS_S3_ENDPOINT` ou `AWS_ENDPOINT_URL_S3`.

**Données** — *Audible Crossings Telemetry v1*, synthétique, [générateur](https://github.com/JeremyGnt/bigdata_project/blob/main/src/generate.py), [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/). Généré le 9 décembre 2026, sans téléchargement. Les deux CSV bruts totalisent **1 356 526 octets (1,36 Mo)**.

**Problème** — Quels carrefours fictifs faut-il inspecter aux heures de pointe, et où faut-il d’abord rétablir la télémétrie ? Un test reçu indiquant une balise muette et un créneau sans remontée déclenchent des actions différentes.

**S3** — Bucket `$BUCKET`, par défaut `$KUBERNETES_NAMESPACE`. Brut sous `s3://$BUCKET/audible-crossings/bronze/v1/`. Sorties Silver, Gold et qualité sous `s3://$BUCKET/audible-crossings/processed/$RUN/`.

**Reproduction sur Onyxia**

```bash
git clone https://github.com/JeremyGnt/bigdata_project.git
cd bigdata_project
uv venv --python 3.12
source .venv/bin/activate
uv pip install -r src/requirements.txt
export BUCKET="${KUBERNETES_NAMESPACE:-$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)}"
export RUN="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p local
set -o pipefail
python src/generate.py local/raw
python src/pipeline.py upload local/raw --bucket "$BUCKET"
python src/pipeline.py run --bucket "$BUCKET" --run "$RUN" | tee local/run.log
python src/pipeline.py list --bucket "$BUCKET" --run "$RUN"
python src/benchmark.py --bucket "$BUCKET" --run "$RUN" --out local/benchmark.json
```

**Reprise** — Relancer `upload` avec les mêmes CSV est sans effet sur les objets existants. Après un échec, générer un nouveau `RUN` et relancer `run`. Le marqueur `_SUCCESS.json` identifie une sortie complète et vérifiée. Le dataset final est `gold/peak-priority.parquet`, également disponible en CSV.

