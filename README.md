# Plateforme Big Data E-Commerce — prédiction des retards de livraison (Olist)

> **État : Lot A (infrastructure + Kafka + Structured Streaming).** Les Lots B (ML) et C (application EMR, rapport)
> complètent ce dépôt. Rien dans ce dépôt ne crée de ressource AWS.

Chaîne : Olist / simulateur Python → topic Kafka (6 partitions, clé `order_id`) → Spark Structured Streaming
(cluster Docker) → Parquet persistant (`data/raw/`) → *(Lot C)* S3 → EMR → modèle, métriques, prédictions.

## 1. Prérequis et versions

| Composant | Version | Où |
|---|---|---|
| Docker / Compose | 29.x / v5.x | hôte (déjà installés) |
| Kafka (mode KRaft, 1 broker) | 3.9.0 (`apache/kafka`) | conteneur |
| Spark standalone | 3.5.8 (aligné sur EMR 7.14.0) | conteneurs |
| Java | 17 (OpenJDK) | conteneurs |
| Python | 3.11 | conteneurs |
| Connecteur Kafka–Spark | `spark-sql-kafka-0-10_2.12:3.5.8` + `kafka-clients 3.4.1` + `commons-pool2 2.11.1` | JARs intégrés à l'image |
| XGBoost | 2.1.4 (`xgboost.spark`) | image Spark (master, workers, Jupyter) |

Aucun Python ni Spark à installer sur l'hôte. Les images sont construites une fois ; elles pèsent plusieurs Go :
**vérifiez `df -h /` (≥ 8 Go libres conseillés).**

## 2. Arborescence (Lot A)

```
docker/docker-compose.yml     services : kafka, kafka-init, spark-master, spark-worker-1/2, jupyter, streaming, producer
docker/.env                   ports et ressources (copie de .env.example)
docker/spark/                 Dockerfile (cibles spark + jupyter), spark-defaults.conf, requirements
producer/kafka_producer.py    producteur paramétrable
streaming/spark_streaming.py  job Kafka -> Parquet ;  streaming/check_output.py : vérification
ml/spark_session.py           SparkSession connectée au cluster (utilisée par les notebooks)
notebooks/00_cluster_check.ipynb
data/olist/   CSV Olist (entrée)   |  data/raw/  événements issus de Kafka (Parquet, sortie du streaming)
checkpoints/  checkpoints Spark    |  results/    (Lots B/C)
```

## 3. Préparer les données

À la racine du projet (là où se trouve `data.zip`) :

```bash
mkdir -p data/olist
unzip -j data.zip 'data/*.csv' -d data/olist
ls data/olist        # 9 fichiers .csv attendus
```

## 4. Démarrer

```bash
cd docker
docker compose up -d --build         # 1ère fois : plusieurs minutes (téléchargement des images)
docker compose ps
docker compose logs kafka-init       # doit afficher la description du topic (PartitionCount: 6)
```

`kafka-init` se termine tout seul (statut `Exited (0)` normal). Le service `streaming` n'est **pas** lancé par `up -d`
(il réserve 2 cœurs) ; voir §7.

Interfaces (ports choisis pour éviter vos autres projets) :

| Service | URL |
|---|---|
| Spark Master UI | http://localhost:18080 |
| Worker 1 / Worker 2 | http://localhost:18081 / http://localhost:18082 |
| Jupyter | http://localhost:18888/?token=bigdata |
| UI du driver Jupyter / du job streaming | http://localhost:14040 / http://localhost:14041 |
| Kafka depuis l'hôte | `localhost:29092` |

## 5. Vérifications de l'infrastructure

```bash
# a) Master + 2 workers ALIVE (voir capture UI :18080)
curl -s http://localhost:18080/json/ | python3 -c "import sys,json;d=json.load(sys.stdin);print('workers:',[(w['id'][-5:],w['state'],w['cores'],w['memory']) for w in d['workers']])"
# b) Logs des workers : enregistrement auprès du master
docker compose logs spark-worker-1 | grep -i "registered with master\|Successfully registered"
# c) Versions réelles dans les conteneurs
docker compose exec spark-master spark-submit --version 2>&1 | grep -E "version|Java|Scala"
docker compose exec spark-worker-1 python -c "import xgboost, sys; print('xgboost', xgboost.__version__, '| python', sys.version.split()[0])"
docker compose exec spark-worker-2 python -c "import xgboost; print('xgboost', xgboost.__version__)"
docker compose exec spark-master bash -c 'ls $SPARK_HOME/jars | grep -E "kafka|commons-pool2"'
```

## 6. Kafka : topic, producteur, contrôles

Clé = `order_id` : une commande va toujours dans la même partition (ordre par commande préservé, déduplication
cohérente), la distribution est uniforme (identifiants hachés). 6 partitions = 2 workers × 3 : marge de parallélisme
de lecture pour Spark, avec un seul broker (réplication 1 : limite assumée, voir §12).

```bash
# Topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders.events

# Producteur : aperçu sans rien envoyer (dry-run), puis envois réels
docker compose run --rm producer --dry-run --count 3 --print 1
docker compose run --rm producer --source historical --count 2000 --rate 500
docker compose run --rm producer --source mixed --count 500 --synthetic-ratio 0.3 --rate 200

# Un événement est-il bien dans Kafka ?
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic orders.events --from-beginning --max-messages 2 --property print.key=true --property print.partition=true
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders.events
```

Options du producteur : `--source historical|synthetic|mixed`, `--population all|labelled|in_flight`,
`--mode chronological|random`, `--count`, `--skip`, `--rate` (0 = max), `--synthetic-ratio`, `--inject-invalid N`,
`--inject-duplicates N`, `--seed`, `--dry-run`. Les événements ne contiennent **aucune** date de livraison réelle,
aucun statut ultérieur, aucun avis, et jamais le label. Les événements synthétiques portent `source="synthetic"`,
un `order_id` préfixé `SYN-`, et ne servent jamais à l'évaluation.

## 7. Streaming Kafka → Spark → Parquet

```bash
docker compose up -d streaming
docker compose logs -f streaming          # [PROGRESS] orders_valid: batch=.. rows=..   (Ctrl+C quitte les logs, pas le job)
```

Sorties : `data/raw/orders_valid/source=historical|synthetic/*.parquet` (événements valides, dédoublonnés,
enrichis au niveau commande) et `data/raw/orders_rejected/` (payload brut + motif).
Checkpoints : `checkpoints/orders_valid/`, `checkpoints/orders_rejected/` (distincts des sorties).

```bash
# Contrôle des volumes, doublons, rejets
docker compose run --rm --entrypoint spark-submit producer --master local[2] /app/streaming/check_output.py
```

Pendant que le job tourne : l'application `orders-streaming` apparaît dans *Running Applications* sur :18080
(2 coeurs, 2 executors), et l'onglet *Structured Streaming* de :14041 montre les micro-lots.

### Test des contrôles qualité (invalides + doublons)

```bash
docker compose run --rm producer --source mixed --count 300 --rate 300 --inject-invalid 10 --inject-duplicates 15
# attendu (après ~20 s) : orders_rejected +10 ; 0 doublon d'order_id dans orders_valid (15 doublons absorbés)
```

### Test de reprise après arrêt / redémarrage

```bash
docker compose run --rm producer --source historical --count 2000 --skip 0 --rate 1000   # lot 1
# attendre que le job ait traité (check_output : lignes=2000)
ls checkpoints/orders_valid/offsets | tail -3                # offsets enregistrés
docker compose stop streaming                                  # arrêt (ou : docker compose kill streaming)
docker compose run --rm producer --source historical --count 2000 --skip 2000 --rate 1000 # lot 2 pendant l'arrêt
docker compose up -d streaming                                 # redémarrage
docker compose logs streaming | grep -i "resuming\|offsets" | head    # reprise depuis le checkpoint
# après ~30 s, check_output doit afficher : lignes=4000, doublons=0
```

### Garanties de traitement (ce qui est — et n'est pas — garanti)

- **Source Kafka + checkpoint** : les offsets lus sont journalisés avant traitement ; après un arrêt (même brutal),
  le job reprend au dernier lot validé. Un lot interrompu est rejoué : lecture **at-least-once**.
- **Sink Parquet de Spark** : fichiers écrits via un journal de commit (`_spark_metadata`) ; un lot rejoué ne
  duplique pas les fichiers déjà validés. Combiné à la source rejouable, on obtient un effet **exactly-once sur les
  fichiers de sortie**, *sous conditions* : topic non purgé, checkpoint conservé, requête et logique inchangées.
- **Producteur** : `enable.idempotence=true`, `acks=all` (pas de doublon dû aux retries), mais un rejeu volontaire du
  producteur crée de vrais doublons métier.
- **Déduplication** : `dropDuplicatesWithinWatermark(order_id)`, fenêtre de 1 h de temps Kafka. Un doublon arrivant
  plus de 1 h après le premier n'est **pas** détecté en streaming : une déduplication finale sur `order_id` est faite
  à la préparation des données (Lot B).
- **Hors garantie** : pas de garantie exactly-once de bout en bout vers un système externe non transactionnel ;
  un seul broker sans réplication.

## 8. Jupyter connecté au cluster

Ouvrir http://localhost:18888/?token=bigdata → `00_cluster_check.ipynb` → *Run All*. Le notebook affiche
`Master : spark://spark-master:7077`, les executors, les hôtes des tâches (les deux workers), la présence de XGBoost
sur les executors et un calcul réparti. Vérifier ensuite l'application *00_cluster_check* sur :18080 et les logs :

```bash
docker compose logs spark-worker-1 | grep -i "launching executor" | tail -2
docker compose logs spark-worker-2 | grep -i "launching executor" | tail -2
```

Avant d'entraîner (Lot B), arrêter le streaming si inutile : `docker compose stop streaming` (libère 2 coeurs).

## 9. Ressources, réseau, volumes

- Réseau Docker `bigdata-net` (bridge) ; résolution par nom de service.
- Workers : 2 × (2 coeurs, 2 Go) par défaut (`docker/.env` : `WORKER_CORES`, `WORKER_MEMORY`). Machine de 11 Go : si la
  mémoire manque, passer `WORKER_MEMORY=1536m` et arrêter vos autres conteneurs.
- Volumes : `kafka-data` (volume nommé, données Kafka) ; dossiers liés `data/`, `checkpoints/`, `results/`,
  `notebooks/`, `ml/`, `streaming/`, `producer/` (visibles par tous les conteneurs : indispensable car les executors
  lisent `/data` en local).
- Les conteneurs écrivent en root : si besoin `sudo chown -R "$USER:$USER" data checkpoints results`.

## 10. Arrêt, redémarrage, remise à zéro

```bash
docker compose stop                 # arrêt sans rien perdre (Kafka, checkpoints, Parquet conservés)
docker compose start                # redémarrage ; puis : docker compose up -d streaming
docker compose down                 # supprime conteneurs + réseau, GARDE les volumes (topic conservé)
# Remise à zéro COMPLÈTE (topic + sorties + checkpoints : à faire ensemble, sinon incohérence offsets/topic)
docker compose down -v && sudo rm -rf ../checkpoints/* ../data/raw/*
```

## 11. Difficultés probables et solutions

| Symptôme | Cause | Action |
|---|---|---|
| `port is already allocated` | un autre projet utilise le port | changer le port dans `docker/.env` |
| Worker absent de l'UI | master non prêt / mémoire insuffisante | `docker compose logs spark-worker-1` ; baisser `WORKER_MEMORY` |
| Notebook : `Initial job has not accepted any resources` | coeurs pris par le streaming | `docker compose stop streaming` |
| Build : `curl: (22) ... 404` sur un JAR | version absente de Maven Central | ajuster `SPARK_VERSION` (ARG du Dockerfile) |
| `PYTHON_VERSION_MISMATCH` | driver et executors différents | non attendu : une seule image pour tous |
| Streaming n'écrit rien | topic vide / mauvais `--topic` | `kafka-get-offsets.sh` ; `docker compose logs streaming` |
| Après `down -v` le streaming rejoue/échoue | checkpoints ≠ nouveau topic | supprimer `checkpoints/*` et `data/raw/*` |
| Disque plein | images + Parquet | `docker image prune` (vérifier avant), libérer de l'espace |

## 12. Limites (Lot A)

Un seul broker Kafka (pas de tolérance aux pannes), pas d'authentification/TLS (réseau Docker local),
déduplication limitée à une fenêtre de 1 h, 2 workers de petite taille. Aucun résultat de performance n'est annoncé
avant exécution réelle sur votre machine.

## 13. Captures d'écran à produire (preuves Lot A)

1. `docker compose ps` (tous les services, `kafka` healthy).
2. Sortie de `kafka-topics.sh --describe` (6 partitions).
3. `kafka-console-consumer` montrant un message avec sa clé et sa partition.
4. UI Spark Master (:18080) : 2 workers ALIVE + application `orders-streaming` + application Jupyter.
5. Logs du job streaming (`[PROGRESS] ... rows=...`) et onglet *Structured Streaming* (:14041).
6. Arborescence `data/raw/orders_valid/source=*/` et `checkpoints/`.
7. Sortie de `check_output.py` (volumes, 0 doublon, rejets par motif).
8. Test de reprise : lots 1/2 et comptage final (4000, 0 doublon).
9. Notebook `00_cluster_check` exécuté (master `spark://`, tâches sur les deux workers, XGBoost sur les executors).
