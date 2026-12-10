# Plateforme Big Data E-Commerce : streaming et prédiction des retards de livraison

![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.0-231F20?logo=apachekafka)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.8-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-EMR%207.14.0-FF9900)

Chaîne Big Data de bout en bout sur le jeu de données **Olist** : ingestion d’événements de commandes avec Kafka, traitement avec Spark Structured Streaming, Machine Learning distribué, puis exécution sur Amazon EMR avec sauvegarde dans Amazon S3.

> Projet de fin de module Big Data & NoSQL, Master Systèmes d’Information, Université Alioune Diop de Bambey.
> Auteur : **Adama SECK**. Enseignant : **Dr Diadié SOW**.

## Sommaire

- [Objectif](#objectif)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Structure du dépôt](#structure-du-dépôt)
- [Prérequis et installation](#prérequis-et-installation)
- [Lot A : infrastructure et streaming](#lot-a--infrastructure-et-streaming)
- [Lot B : Machine Learning](#lot-b--machine-learning)
- [Lot C : Amazon EMR et S3](#lot-c--amazon-emr-et-s3)
- [Dépannage](#dépannage)
- [Limites et perspectives](#limites-et-perspectives)

## Objectif

Estimer, **au moment de la validation d’une commande**, le risque qu’elle soit livrée en retard.

| Lot | Contenu | Résultat |
|---|---|---|
| A | Cluster Docker, Kafka, Structured Streaming, Parquet | Reprise sur checkpoint validée, 0 doublon dans les sorties |
| B | Préparation, 26 variables, comparaison de 3 modèles | Régression logistique retenue |
| C | Application PySpark autonome sur EMR | Métriques identiques à celles du Lot B |

## Architecture

```mermaid
flowchart LR
    CSV[(CSV Olist)] --> P[Producteur Python]
    P -->|clé = order_id| K[[Kafka : orders.events<br/>6 partitions]]
    K --> S[Spark Structured Streaming]
    S -->|valides| V[(Parquet orders_valid)]
    S -->|rejetés| R[(Parquet orders_rejected)]
    S -.-> C[(Checkpoints)]
    V --> PR[Préparation des datasets]
    CSV -->|label et géolocalisation| PR
    PR --> ML[Entraînement LR / RF / XGBoost]
    PR --> S3[(Amazon S3)]
    S3 --> EMR[Amazon EMR : spark-submit]
    EMR -->|modèle, métriques, prédictions| S3
```

## Technologies

| Composant | Version |
|---|---|
| Apache Kafka (KRaft, 1 broker) | 3.9.0 |
| Apache Spark (standalone et EMR) | 3.5.8 |
| Amazon EMR | 7.14.0 |
| Java (conteneurs) | OpenJDK 17 |
| Python | 3.11 |
| XGBoost (`xgboost.spark`) | 2.1.4 |
| pandas / numpy / pyarrow (Docker) | 2.1.4 / 1.26.4 / 15.0.2 |
| scikit-learn / confluent-kafka | 1.4.2 / 2.6.1 |
| JupyterLab | 4.2.5 |

## Structure du dépôt

```text
.
├── docker/                  # docker-compose.yml, Dockerfile (cibles spark et jupyter), configuration
├── producer/
│   └── kafka_producer.py    # Producteur paramétrable
├── streaming/
│   ├── spark_streaming.py   # Job Structured Streaming
│   └── check_output.py      # Contrôle des sorties Parquet
├── ml/
│   ├── common.py            # Session Spark, run_id, écriture JSON
│   ├── spark_session.py     # Session connectée au cluster
│   ├── preprocessing.py     # Label, distance, découpage, pipeline de variables
│   ├── evaluation.py        # Métriques et choix du seuil
│   ├── smoke_test_xgb.py    # Test de XGBoost distribué
│   ├── prepare_datasets.py  # Datasets train / validation / test / scoring
│   └── train_eval.py        # Entraînement, sélection, test, scoring
├── notebooks/               # 00_cluster_check, 01_exploration_preparation, 02_modeles_evaluation
├── emr/                     # Application autonome et scripts de déploiement AWS
├── data/                    # Non versionné : olist/, raw/, processed/
├── checkpoints/             # Non versionné
└── results/                 # Non versionné
```

## Prérequis et installation

- Docker et Docker Compose (testé avec Docker 29.9.2 et Compose 5.7.0).
- Environ 11 Go de RAM sur la machine de test (4 cœurs), et plusieurs Go de disque pour les images.
- Le jeu **Brazilian E-Commerce Public Dataset by Olist**, à télécharger depuis Kaggle (consultez sa licence).
- Pour le Lot C : un compte AWS et AWS CLI v2.

```bash
git clone https://github.com/Adam01-i/Big_Data_Kafka_Spark_Docker_EMR.git
cd Big_Data_Kafka_Spark_Docker_EMR

mkdir -p data/olist          # y copier les 9 fichiers CSV Olist

cd docker
docker compose up -d --build
docker compose ps -a
```

`kafka-init` doit afficher `Exited (0)` : il sert uniquement à créer le topic.

> Toutes les commandes `docker compose` se lancent depuis le dossier `docker/`.

| Interface | Adresse |
|---|---|
| Spark Master | http://localhost:18080 |
| Spark Workers | http://localhost:18081 et http://localhost:18082 |
| JupyterLab | http://localhost:18888 |
| UI du driver Jupyter | http://localhost:14040 |
| UI du job de streaming | http://localhost:14041 |
| Kafka depuis l’hôte | `localhost:29092` |

Chaque Worker dispose de 2 cœurs et 2 Go (réglables dans `docker/.env`).

## Lot A : infrastructure et streaming

### Topic Kafka

`orders.events` : 6 partitions, réplication 1, rétention de 7 jours. La clé `order_id` garde les événements d’une commande dans la même partition.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic orders.events
```

### Producteur

```bash
# Aperçu sans envoi
docker compose run --rm producer --dry-run --count 3 --print 1

# 2 000 événements historiques à 500 événements/s
docker compose run --rm producer --source historical --count 2000 --rate 500

# Test qualité : données mixtes, invalides et doublons
docker compose run --rm producer --source mixed --count 300 --rate 300 \
  --inject-invalid 10 --inject-duplicates 15
```

| Option | Rôle |
|---|---|
| `--source historical\|synthetic\|mixed` | Origine des événements |
| `--synthetic-ratio` | Part de synthétique en mode `mixed` |
| `--count`, `--skip` | Nombre d’événements, commandes à ignorer |
| `--rate` | Événements par seconde (`0` = maximum) |
| `--mode chronological\|random` | Ordre de rejeu |
| `--population all\|labelled\|in_flight` | Commandes concernées |
| `--inject-invalid`, `--inject-duplicates` | Injection de cas de test |
| `--dry-run` | Affichage sans envoi |

L’événement `order_validated` ne contient que des informations connues à la validation. Il ne porte **jamais** la cible `is_delayed`.

### Streaming

```bash
docker compose up -d streaming
docker compose logs -f streaming

# Contrôle des fichiers produits
docker compose run --rm --entrypoint spark-submit producer \
  --master local[2] /app/streaming/check_output.py
```

- **Qualité :** les messages invalides (JSON illisible, identifiant manquant, montant négatif, dates incohérentes, etc.) sont écrits avec leur motif dans `data/raw/orders_rejected`.
- **Déduplication :** `order_id`, avec un watermark d’une heure sur l’horodatage Kafka.
- **Sorties :** Parquet dans `data/raw/orders_valid`, partitionné par `source`.
- **Checkpoints :** un par requête, dans `checkpoints/`.

### Test de reprise

```bash
docker compose stop streaming
docker compose run --rm producer --source historical --count 2000 --skip 2000 --rate 1000
docker compose up -d streaming
```

Laissez le job tourner au moins 2 minutes avant de contrôler. Résultat observé : 4 090 lignes uniques après interruption et reprise. L’effet *exactly-once* est constaté sur les fichiers de sortie, tant que le topic et le checkpoint sont conservés.

## Lot B : Machine Learning

### Exécution

```bash
# 1. Vérifier XGBoost sur les executors
docker compose exec jupyter python /app/ml/smoke_test_xgb.py

# 2. Rejouer les commandes labellisées puis les commandes en cours
docker compose up -d streaming
P="docker compose run --rm producer --source historical --population labelled --mode chronological --rate 3000"
$P --count 25000 --skip 0
$P --count 25000 --skip 25000
$P --count 25000 --skip 50000
$P --count 0 --skip 75000
docker compose run --rm producer --source historical --population in_flight \
  --mode chronological --count 0 --rate 3000

# 3. Attendre la fin du traitement, puis arrêter le streaming
docker compose stop streaming

# 4. Préparer les datasets et entraîner
docker compose exec jupyter python /app/ml/prepare_datasets.py
docker compose exec jupyter python /app/ml/train_eval.py --quick   # essai rapide
docker compose exec jupyter python /app/ml/train_eval.py           # run complet
```

### Données et méthode

**Cible :** `is_delayed = 1` si la date de livraison est postérieure à la date estimée (comparaison par jour).

| Jeu | Commandes | Retards | Taux |
|---|---:|---:|---:|
| Train | 67 529 | 5 290 | 7,83 % |
| Validation | 14 470 | 624 | 4,31 % |
| Test | 14 471 | 620 | 4,28 % |
| À scorer | 1 721 | inconnu | inconnu |

- **Découpage chronologique** 70 / 15 / 15, sans tirage aléatoire.
- **26 variables** en liste blanche : calendrier, délais, panier, produit, paiement, géographie et indicateurs.
- **Distance client–vendeur** par la formule de Haversine, avec repli géographique si le code postal est inconnu.
- **Anti-fuite :** transformations apprises sur le train seul ; dates réelles de livraison, avis et colonnes techniques Kafka exclus.
- **Déséquilibre :** pondération de la classe « retard » (11,7654).
- **Événements synthétiques** exclus de l’apprentissage et de l’évaluation.

### Résultats sur la validation

| Modèle | Seuil | Précision | Rappel | F1 | ROC-AUC | PR-AUC | Entraînement |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Régression logistique** | 0,64 | 0,1505 | 0,4151 | 0,2209 | **0,7689** | **0,1300** | 3,6 s |
| XGBoost | 0,44 | 0,1354 | 0,3830 | 0,2001 | 0,7469 | 0,1261 | 14,3 s |
| Random Forest | 0,50 | 0,1283 | 0,3045 | 0,1805 | 0,7060 | 0,1051 | 64,7 s |

Modèle retenu : `regParam=0.01`, `elasticNetParam=0.5`.

### Résultats sur le test

| PR-AUC | ROC-AUC | Précision | Rappel | F1 |
|---:|---:|---:|---:|---:|
| 0,0631 | 0,5606 | 0,0556 | 0,2774 | 0,0926 |

> ⚠️ **Lecture honnête :** les performances chutent fortement sur le test. La prévalence des retards dérive dans le temps, sans que les données permettent d’isoler la cause. La chaîne est reproductible, mais le modèle n’est **pas un outil d’alerte fiable** en l’état.

## Lot C : Amazon EMR et S3

`emr/emr_app.py` est une application PySpark autonome. Elle réutilise le code du Lot B, réentraîne le modèle retenu, vérifie la reproductibilité, score les commandes en cours et écrit les résultats dans S3.

| Script | Rôle |
|---|---|
| `local_dry_run.sh` | Essai à blanc sur le cluster Docker |
| `00_make_bundle.sh` | Archive de déploiement (option `--no-raw`) |
| `01_upload_s3.sh` | Envoi des données et de l’application vers S3 |
| `02_create_cluster.sh` | Contrôles préalables et création du cluster |
| `03_submit_steps.sh` | Étapes `check-nodes` et `train-score` |
| `04_collect_proofs.sh` | Collecte des preuves et métriques |
| `05_terminate.sh` | Arrêt du cluster |

### Déploiement

Prérequis : un bucket S3, un rôle de service EMR, un profil d’instance EC2, un sous-réseau, des groupes de sécurité et une paire de clés.

```bash
aws login
aws sts get-caller-identity

# Depuis la racine du projet, cluster Docker démarré
bash emr/local_dry_run.sh
bash emr/00_make_bundle.sh

cd dist/lotC_bundle
cp emr/config.env.example emr/config.env   # renseigner vos ressources
bash emr/01_upload_s3.sh
bash emr/02_create_cluster.sh
bash emr/03_submit_steps.sh
bash emr/04_collect_proofs.sh
bash emr/05_terminate.sh                   # ne jamais oublier
```

> 💰 EMR est **payant**. Vérifiez qu’aucun cluster ne reste actif :
> `aws emr list-clusters --active --region <region>`
>
> 🔒 Ne versionnez jamais `emr/config.env`, ni clés d’accès, ni fichiers `.pem`.

### Configuration utilisée

3 nœuds `m5.xlarge` (1 primaire, 2 core), région `eu-north-1`, Spark seul, arrêt automatique après 1 heure d’inactivité.

### Organisation S3

```text
s3://<bucket>/
├── application/        # ml.zip, emr_app.py, check_nodes.py
├── raw/                # Parquet du streaming
├── processed/          # train, validation, test, scoring
├── results/
│   ├── model/run_id=<id>/
│   ├── metrics/run_id=<id>/
│   └── predictions/run_id=<id>/
└── logs/
```

### Exécution du 7 décembre 2026

| Élément | Valeur |
|---|---|
| Étapes | `check-nodes` (58 s) et `train-score` (1 min 34 s), `COMPLETED` |
| Reproductibilité | Écarts nuls avec le Lot B (validation et test) |
| Scoring | 1 721 commandes, dont 353 prédites en retard (20,5 %) |
| Durée de vie du cluster | 23 min 40 s, puis `TERMINATED` |

Les prédictions contiennent `order_id`, `prediction`, `probability_delay`, `run_id`, `model` et `threshold`.

## Dépannage

| Problème | Solution |
|---|---|
| `pip` : `ReadTimeoutError` pendant le build | Options `--timeout 300 --retries 10` dans le Dockerfile |
| `failed to connect to the docker API` | `sudo systemctl start docker` |
| `no configuration file provided` | Se placer dans `docker/` |
| Ports déjà utilisés | Modifier les ports publiés dans la configuration Docker |
| `Failed to acquire idempotence PID` | Transitoire : le producteur réessaie |
| Micro-lots « falling behind » | Attendre, augmenter les ressources ou l’intervalle |
| AWS : `NoCredentials` | `aws login` |
| `path ./application does not exist` | Lancer l’envoi depuis `dist/lotC_bundle` |

Arrêt sans perte : `docker compose stop`. Remise à zéro complète : `docker compose down -v`, puis suppression de `checkpoints/` et `data/raw/`.

## Limites et perspectives

**Limites**

- Un seul broker Kafka, sans réplication, authentification ni chiffrement.
- Déduplication streaming limitée à 1 heure (complétée à la préparation des données).
- Nombreux petits fichiers Parquet.
- Dégradation temporelle du modèle et probabilités non calibrées.
- Données trop petites pour juger du passage à l’échelle sur EMR.
- Rôle AWS à droits étendus utilisé : appliquer le moindre privilège hors contexte pédagogique.

**Perspectives**

- Réentraînement sur fenêtre glissante.
- Calibration des probabilités et seuil fondé sur les coûts métier.
- Historique vendeur et transporteur calculé sans fuite.
- Compaction des fichiers Parquet.
