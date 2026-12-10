# Lot C — Exécution sur Amazon EMR (partie D du sujet)

Chaîne : Parquet du streaming (`data/raw/`) + datasets du Lot B (`data/processed/`) → **S3** → **EMR (spark-submit)** →
modèle, métriques et prédictions dans S3.

## Ce que fait l'application (`emr_app.py`)
Application PySpark autonome (aucun notebook). Elle réutilise le code du Lot B (`ml/preprocessing.py`, `ml/evaluation.py`,
`ml/train_eval.make_estimator`, fournis par `--py-files ml.zip`) pour garantir la **même préparation** qu'en expérimentation :
1. lit `processed/{train,validation,test,scoring}` dans S3 et contrôle effectifs, chronologie, absence d'`order_id` commun, scoring sans label ;
2. apprend écrêtage / imputation / one-hot / standardisation **sur le train seul** ;
3. **réentraîne** le modèle retenu (régression logistique, `regParam=0.01`, `elasticNetParam=0.5`, poids de classe) ;
4. fixe le seuil sur la **validation** (max F1), évalue le **test une seule fois** ;
5. prédit les commandes à scorer ; sauvegarde modèle, métriques, prédictions ; recharge le modèle depuis S3 pour le vérifier ;
6. compare ses résultats à ceux du Lot B (`reproducibility_vs_lotB` dans `metrics.json`).

XGBoost n'est **pas** installé sur le cluster : le modèle retenu est une régression logistique (pyspark.ml), qui n'en a pas besoin.
`check_nodes.py` prouve les dépendances réellement présentes sur les nœuds (Python, numpy, pyspark, xgboost absent).
Si un autre modèle était retenu : `MODEL_FAMILY=xgb` + installer `xgboost==2.1.4` sur tous les nœuds (action d'amorçage) avant de soumettre.

## Organisation S3 (bucket `tp-emr-adam01-2026`, région `eu-north-1`)
| Préfixe | Contenu |
|---|---|
| `raw/` | Parquet issu de Kafka → Structured Streaming (Lot A) |
| `processed/train`, `validation`, `test` | données historiques labellisées (apprentissage / sélection / évaluation) |
| `processed/scoring/` | commandes en cours, **sans label**, jamais mélangées au test |
| `application/` | `ml.zip`, `emr_app.py`, `check_nodes.py` |
| `results/model/run_id=<id>/{model,feature_model}` | modèle et pipeline de variables |
| `results/metrics/run_id=<id>/` | `metrics.json`, `config_retained.json`, `run_manifest.json`, `nodes_check.json` |
| `results/predictions/run_id=<id>/{scoring,scoring_csv,test}` | `order_id, prediction, probability_delay, run_id, model, threshold` |
| `logs/` | journaux EMR |

Les dossiers `Input/`, `Output/`, `Application/` du TP précédent ne sont pas touchés.

## Procédure

### 1. Essai à blanc gratuit (machine locale, ~2 min)
```bash
bash emr/local_dry_run.sh          # même script, cluster Docker, mêmes données
```
Doit afficher `[LOTC] TERMINÉ OK` et `reproductibilité vs Lot B : True`. Si ce n'est pas le cas, ne pas lancer EMR.

### 2. Construire l'archive (machine locale)
```bash
bash emr/00_make_bundle.sh         # -> dist/lotC_bundle.zip (~45 Mo ; --no-raw pour ne pas inclure data/raw)
```

### 3. CloudShell (console AWS, région Stockholm)
*Actions → Upload file* : `lotC_bundle.zip`, puis :
```bash
unzip -q lotC_bundle.zip && cd lotC_bundle
cp emr/config.env.example emr/config.env      # vérifier BUCKET, SUBNET_ID, ... (aucun secret)
bash emr/01_upload_s3.sh                      # application/, processed/, raw/ -> S3
bash emr/02_create_cluster.sh                 # 1 master + 2 core m5.xlarge, ~8 min
bash emr/03_submit_steps.sh                   # check-nodes puis train-score (spark-submit, cluster mode)
bash emr/04_collect_proofs.sh                 # preuves dans proofs/<run_id>/
bash emr/05_terminate.sh                      # NE PAS OUBLIER : termine le cluster
```
La machine locale n'a pas d'identifiants AWS (`NoCredentials`) : tout ce qui touche AWS passe par CloudShell, qui utilise
votre session (aucune clé dans le dépôt).

### 4. Preuves à capturer
1. Console EMR : cluster `Waiting`, version `emr-7.14.0`, 3 instances.
2. Console EMR → *Steps* : `check-nodes-<id>` et `train-score-<id>` **Completed**.
3. Sortie de `03_submit_steps.sh` et de `04_collect_proofs.sh` (étapes, objets S3, résumé des métriques, journal `[LOTC]`).
4. Console S3 : `results/{model,metrics,predictions}/run_id=<id>/`.
5. `proofs/<id>/metrics/nodes_check.json` (dépendances sur les nœuds) et `run_manifest.json` (exécuteurs, hôtes, durées).
6. Sortie de `05_terminate.sh` : `TERMINATED` et liste des clusters actifs vide.

## Configuration et coût
- 1 primary + 2 core `m5.xlarge` (4 vCPU, 16 Go) = 12 vCPU, sous le quota de 16 vCPU ; 2 exécuteurs × 2 cœurs × 4 Go.
  Les données (≈ 8 Mo) tiennent largement ; la taille du cluster sert à démontrer l'exécution répartie, pas à la performance.
- Coût : quelques dizaines de centimes à ~1 USD pour moins d'une heure (3 nœuds à la demande, tarif à vérifier sur la page
  de prix EMR de la région). Garde-fous : arrêt automatique après 1 h d'inactivité + `05_terminate.sh`.
- Résultats S3 : quelques Mo (stockage négligeable).

## Dépannage
| Symptôme | Cause probable | Action |
|---|---|---|
| `AccessDenied` à l'écriture sur `results/` ou `logs/` | la politique `TP-EMR-S3-Access` ne couvre pas ces préfixes | l'élargir à `arn:aws:s3:::tp-emr-adam01-2026` et `.../*` |
| `create-cluster` : service role non autorisé sur le sous-réseau | politique EMR v2 : ressources non étiquetées | `aws ec2 create-tags --resources <subnet-id> --tags Key=for-use-with-amazon-emr-managed-policies,Value=true` |
| `InsufficientInstanceCapacity` | pas de capacité dans la zone | changer `SUBNET_ID` (autre zone) dans `config.env` |
| Étape `FAILED` | voir `04_collect_proofs.sh` (journaux, livrés avec quelques minutes de retard) | corriger, relancer `03_submit_steps.sh` (nouveau run_id) |
| `No module named ml` | `ml.zip` absent de `--py-files` | refaire le bundle et `01_upload_s3.sh` |
| `reproduced: false` | écarts > 0,005 de PR-AUC/ROC-AUC avec le Lot B | normal si les données diffèrent ; sinon comparer `deltas_emr_minus_lotB` |

## Versions
EMR `emr-7.14.0` : Spark 3.5.8 (identique au cluster Docker), Python du cluster EMR (3.9) contre 3.11 en local — le code est
compatible 3.9/3.11 et les modèles Spark ML sont indépendants de la version de Python.
