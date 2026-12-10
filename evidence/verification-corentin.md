# Vérification Onyxia de Corentin Jourdan

Projet « Feux piétons sonores », groupe 10 avec Jérémy Gonnet.

| Paramètre | Valeur |
| --- | --- |
| Commit testé | `0652cdcc6b410292a5a5cabc44669739fa77893c` |
| Namespace et bucket Onyxia | `user-c-jourdan-ece` |
| Service | `vscode-pyspark-76793` |
| Run S3 vérifié | `20261210T121459Z` |
| Heure de la vérification | `2026-12-10T13:20:19+01:00` (Europe/Paris) |

## Commandes exécutées

```bash
git clone https://github.com/JeremyGnt/bigdata_project.git
cd bigdata_project
git switch --detach 0652cdcc6b410292a5a5cabc44669739fa77893c
git rev-parse HEAD
cat /var/run/secrets/kubernetes.io/serviceaccount/namespace
uv venv --python 3.12
source .venv/bin/activate
uv pip install -r src/requirements.txt
python src/generate.py local/raw
```

Le premier envoi S3 a échoué avec `ProfileNotFound` parce que le profil AWS `default` manquait dans le service. Un test de lecture avec les variables injectées par le service a ensuite renvoyé `InvalidAccessKeyId`. L’exécution a repris après l’initialisation du profil `default` depuis **Data Storage → Profile settings → S3 Profile Detail** dans le portail Onyxia. Le profil du portail utilisait l’endpoint SeaweedFS indiqué ci-dessous.

```bash
export S3_PROFILE=default AWS_ENDPOINT_URL_S3=https://s3.seaweedfs.adm.adaltas.cloud
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export BUCKET="$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)"
timeout 30s .venv/bin/python src/pipeline.py upload local/raw --bucket "$BUCKET"
export RUN="$(date -u +%Y%m%dT%H%M%SZ)"
set -o pipefail
python src/pipeline.py run --bucket "$BUCKET" --run "$RUN" | tee local/run.log
```

L’export vérifié a été téléchargé depuis le run `20261210T121459Z`, avec son manifeste.

```bash
export RUN=20261210T121459Z
S3_RUN="s3://$BUCKET/audible-crossings/processed/$RUN"
aws s3 cp "$S3_RUN/gold/peak-priority.csv" local/peak-priority.csv \
  --profile default --endpoint-url "$AWS_ENDPOINT_URL_S3" --only-show-errors
aws s3 cp "$S3_RUN/_SUCCESS.json" local/_SUCCESS.json \
  --profile default --endpoint-url "$AWS_ENDPOINT_URL_S3" --only-show-errors
python src/verify.py local/raw local/peak-priority.csv
sha256sum local/peak-priority.csv
python -c '
from pathlib import Path
import hashlib
import json

manifest = json.loads(Path("local/_SUCCESS.json").read_text())
digest = hashlib.sha256(Path("local/peak-priority.csv").read_bytes()).hexdigest()
assert manifest["verified"] and manifest["objects"]["gold/peak-priority.csv"] == digest
print("SHA-256 conforme au manifeste S3 _SUCCESS.json")
'
```

## Résultats

- Bronze a publié `events.csv` (1 356 053 octets, 24 204 événements) et `sites.csv` (473 octets, 36 sites) sous `s3://user-c-jourdan-ece/audible-crossings/bronze/v1/`. Le pipeline a relu les deux objets avec les mêmes empreintes SHA-256 que les fichiers générés.
- Silver a rapporté 24 192 créneaux planifiés, dont 23 738 observés et 454 manquants. Il a retiré 106 retransmissions et mis 360 lignes en quarantaine.
- Gold contient **72 lignes**, dont 68 `routine`, 3 `inspect_beacon` et 1 `telemetry_gap`. Le marqueur `_SUCCESS.json` a été publié dans le préfixe du run.
- La commande autonome `src/verify.py` a validé **les 72 lignes attendues** à partir de `local/raw/events.csv`, `local/raw/sites.csv` et de l’export Gold téléchargé.

L’export `peak-priority.csv` fait 3 818 octets. Son SHA-256 `3445725afeb686338bad76cf2ccbaee496a483bb8b10c0d4400aaeac45748b12` correspond à celui du manifeste S3 `_SUCCESS.json`. Le fichier `evidence/gold-relecture.txt` est absent du commit testé, ce qui empêche la comparaison avec cette référence.

## Capture du terminal Onyxia

![Commande de vérification, résultat de 72 lignes, namespace Onyxia, date et heure](verification-corentin.png)
