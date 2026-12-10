# Feux piétons sonores

**Auteurs** — GONNET Jérémy et JOURDAN Corentin · Groupe 10.

**Prérequis** — Service Onyxia `vscode-pyspark` du cours, bucket S3 personnel ou d’équipe, Git, Python 3.11–3.13, `uv` et AWS CLI. Initialiser le profil AWS `default` avec le script « S3 Profile Details » du portail, comme dans le [TP S3](https://github.com/adaltas/ece-bigdata-2026-fall/blob/main/03.object-storage/lab-2-s3.md).

**Données** — *Audible Crossings Telemetry v1*, synthétique, [générateur](https://github.com/JeremyGnt/bigdata_project/blob/main/src/generate.py), [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/). Généré le 9 décembre 2026, sans téléchargement. Les deux CSV bruts totalisent **1 356 526 octets (1,36 Mo)**.

**Problème** — Quels carrefours fictifs faut-il inspecter aux heures de pointe, et où faut-il d’abord rétablir la télémétrie ? Un test reçu indiquant une balise muette et un créneau sans remontée déclenchent des actions différentes.

**S3** — Bucket `user-j-gonnet-ece`. Bruts sous `audible-crossings/bronze/v1/`. Exécution du groupe sous `audible-crossings/processed/20261210T094410Z/`, avec `peak-priority.parquet` et sa version CSV à la racine du préfixe.

**Reproduction sur Onyxia**

```bash
git clone https://github.com/JeremyGnt/bigdata_project.git
cd bigdata_project
uv venv --python 3.12
source .venv/bin/activate
uv pip install -r src/requirements.txt
export S3_PROFILE=default
export AWS_ENDPOINT_URL_S3="$(aws configure get endpoint_url --profile default || true)"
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

**Reprise** — Relancer `upload` avec les mêmes CSV est sans effet sur les objets existants. En cas d’`ExpiredToken`, renouveler le profil S3 depuis Onyxia. Après un échec, générer un nouveau `RUN` et relancer `run`. Le marqueur `_SUCCESS.json` identifie une sortie complète et vérifiée. Le dataset final est `gold/peak-priority.parquet`, également disponible en CSV.

**Exécution vérifiée** — Si le SDK refuse les identifiants, suivre le [parcours Onyxia par le portail](evidence/README.md#reproduction-via-le-portail-onyxia) utilisé par le groupe. [Rapport PDF](Rapport-Big-Data-Gr10.pdf).
