# Preuves d’exécution

L’exécution `20261210T094410Z` a utilisé le pod `vscode-pyspark-899562-0` dans le namespace `user-j-gonnet-ece` le 10 décembre 2026.

| Fichier | Preuve |
| --- | --- |
| [`01a_s3_bronze.png`](01a_s3_bronze.png) | Deux CSV bruts téléversés dans S3 à 10 h 39. |
| [`01b_s3_processed.png`](01b_s3_processed.png) | Cinq fichiers Silver, Gold et qualité téléversés dans S3 à 10 h 49. |
| [`02_silver.png`](02_silver.png) | Relecture S3 à 10 h 44, empreintes SHA-256 et résultats des contrôles Silver. |
| [`03_gold_verification.png`](03_gold_verification.png) | Priorités Gold et validation indépendante des 72 lignes. |
| [`04_benchmark.png`](04_benchmark.png) | Benchmark CSV/Parquet à 1× et 100×, dans le même pod. |

[Trace du pod](onyxia-run.txt) · [Contrôle du CSV Gold relu depuis S3](gold-relecture.txt) · [Mesures brutes](benchmark-onyxia.json). Les heures des captures sont en heure de Paris.

## Reproduction via le portail Onyxia

Ce parcours a été exécuté après le refus `InvalidAccessKeyId` de l’accès direct par SDK. Utiliser le même service, dépôt et environnement Python que dans le [README](../README.md).

1. Exécuter `python src/generate.py local/raw`, puis téléverser `events.csv` et `sites.csv` sous `audible-crossings/bronze/v1/` dans le bucket du namespace.
2. Pour chacun des deux objets, choisir **Partager** pour obtenir une URL signée temporaire. Dans le terminal Linux du pod, télécharger les objets et vérifier qu’ils correspondent aux CSV générés.

   ```bash
   (
   set -e
   mkdir -p local/from-s3
   for file in events.csv sites.csv; do
     read -rs -p "Lien signé pour $file : " url; echo
     curl --fail --silent --show-error --max-time 45 "$url" -o "local/from-s3/$file"
     cmp "local/raw/$file" "local/from-s3/$file"
   done
   unset url
   sha256sum local/from-s3/{events,sites}.csv
   )
   ```

3. Exécuter `python src/pipeline.py local local/from-s3 local/on-s3`. Le pipeline vérifie chaque ligne Gold. Pour reproduire le benchmark, lancer `python src/benchmark.py --silver local/on-s3/silver/observations.parquet --out local/benchmark.json`.
4. Télécharger les sorties du pod. Dans le portail, téléverser les cinq fichiers de `local/on-s3/` (y compris les fichiers des sous-dossiers Silver et Gold) directement sous `audible-crossings/processed/$RUN/` avec un nouvel identifiant `RUN`.
5. Retélécharger `peak-priority.csv` depuis S3, comparer son SHA-256 à l’export du pod et lancer `python src/verify.py local/from-s3 CHEMIN_DU_CSV_GOLD`.

Si un lien a expiré, en générer un nouveau dans le portail. Les liens signés restent privés et temporaires.
