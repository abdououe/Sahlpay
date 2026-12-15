# SahlPay — jalon 1 (parties 1 à 3)

PoC de traitement batch pour le projet « Plateforme Big Data pour un portefeuille
mobile : suivi des paiements en temps réel et détection de fraude ».

## Architecture

Docker Compose démarre Kafka en mode KRaft, Spark 3.5.7 (un Master et deux
Workers de deux cœurs chacun) et JupyterLab avec PySpark. MinIO reste installé
et démarré directement sur Windows. Le service d'initialisation Docker s'y
connecte via `host.docker.internal:9000`, crée le bucket `lake` s'il manque, et
crée aussi le topic Kafka `transactions` avec trois partitions. Le dossier
`data/` est partagé avec Jupyter; les traitements lisent et écrivent dans MinIO
avec S3A.

Les services utilisent le réseau Docker pour communiquer. Jupyter et les
interfaces sont publiés uniquement sur l'ordinateur local. Les identifiants
MinIO par défaut (`minioadmin` / `minioadmin`) ne conviennent qu'à une
installation locale de développement. Si MinIO utilise d'autres identifiants,
copier `.env.example` vers `.env` et modifier `MINIO_ACCESS_KEY` et
`MINIO_SECRET_KEY`. Le fichier `.env` est ignoré par Git.

## Démarrage

Depuis ce dossier, avec Docker Desktop démarré :

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d --build
docker compose ps
```

MinIO doit déjà fonctionner sur Windows avec son API S3 au port `9000` et sa
console au port `9001`. L'initialisation crée le bucket `lake` s'il n'existe
pas et conserve les autres buckets.

Interfaces :

- JupyterLab : <http://localhost:8888> (le token figure dans `docker compose logs jupyter`)
- Spark Master : <http://localhost:8080>
- Spark UI de l'application : <http://localhost:4040>
- MinIO (déjà lancé sur Windows) : <http://localhost:9001>
- Spark Worker UIs : <http://localhost:8083> et <http://localhost:8084>

Le Master Spark doit afficher deux Workers actifs. Dans MinIO, le bucket `lake`
est créé automatiquement s'il n'existe pas.

## Partie 1 — cluster et positionnement

Dans JupyterLab, ouvrir un terminal et lancer :

```bash
python3 /workspace/partie1_cluster.py
```

Pour lancer la démonstration depuis PowerShell et garder chaque Spark UI ouverte
jusqu'à ce que vous appuyiez sur Entrée (afin de prendre les captures), utiliser
le script fourni à la racine du projet :

```powershell
.\scripts\demo_jalon1.ps1
```

Le script accepte `-Partie 1`, `-Partie 2` ou `-Partie 3` pour relancer une
seule partie. Il vérifie d'abord que MinIO fonctionne sur Windows, démarre les
services, et régénère l'historique déterministe de 50 000 événements avant les
parties 2 et 3. La génération remplace le fichier local correspondant et les
traitements réécrivent leurs objets d'exercice dans le bucket `lake`.

Le script affiche la version Spark, le Master, le nom de l'application et
`sc.defaultParallelism` (quatre cœurs lorsque les deux Workers sont inscrits).
Les ports fixes du driver permettent aux Workers de se connecter à l'application
PySpark lancée dans le conteneur Jupyter.

Éléments pour le rapport :

- **Driver** : exécute le programme PySpark, construit le plan et orchestre les
  tâches. Ici, il tourne dans Jupyter.
- **Executors** : processus des Workers qui exécutent les tâches et conservent
  les données en cache.
- **Cluster Manager** : le Master Spark attribue les ressources des deux
  Workers à l'application.
- **SparkContext** : point d'entrée de Spark Core; il se connecte au Master et
  coordonne les RDD et les tâches depuis le Driver.
- **Limites de MapReduce illustrées ici** : les étapes intermédiaires sont
  souvent écrites et relues sur disque, ce qui pénalise les agrégations
  répétées; Spark peut garder les données en mémoire. Le modèle MapReduce est
  aussi moins adapté aux chaînes interactives et aux traitements itératifs,
  alors que ce projet doit comparer rapidement plusieurs analyses et préparer
  le passage au streaming.

## Partie 2 — Spark Core / RDD

Générer les 50 000 événements d'historique :

```bash
docker compose exec jupyter python3 /producer/producer.py \
  --mode file --n 50000 \
  --merchants /data/history/merchants.json \
  --output /data/history/transactions_history.jsonl
```

Depuis le terminal Jupyter :

```bash
python3 /workspace/partie2_rdd.py
```

Le script publie le JSONL dans `lake/bronze/history/`, puis utilise
`sc.textFile`, `json.loads`, `filter`, `map` et `reduceByKey` pour calculer les
totaux et moyennes par ville de tous les événements `COMPLETED`, ainsi que les
cinq commerçants ayant le plus de paiements `COMPLETED` de type P2M. Il affiche
aussi le lineage et les temps mesurés. `reduceByKey` échange les clés entre
partitions (shuffle); le lineage
permet à Spark de recalculer une partition perdue à partir de ses transformations.

Pour le rapport, capturer le DAG dans l'interface Spark UI pendant l'exécution;
les actions `collect` et `takeOrdered` déclenchent les jobs/stages.

## Partie 3 — Spark SQL / DataFrames

Depuis le terminal Jupyter :

```bash
python3 /workspace/partie3_dataframes.py
```

Le script lit l'historique et `merchants.json` avec des `StructType` explicites,
copie le référentiel dans `lake/bronze/reference/` pour le rendre accessible
aux Executors, reproduit l'agrégation par ville en DataFrame et en SQL, enrichit
les événements par une jointure broadcast, compare l'UDF Python `amount_band` à
`when/otherwise`, puis écrit les événements enrichis en Parquet partitionné par
ville dans `lake/silver/transactions_history/`. Il valide l'égalité des deux
agrégations et des deux versions de `amount_band`, mesure leurs durées et affiche
`explain(True)` pour le plan de jointure.

Le plan contient normalement un `BroadcastHashJoin` pour le petit référentiel
des commerçants; confirmer le plan réellement affiché dans l'environnement.
Dans le rapport, comparer RDD et DataFrame à partir des durées observées. En
Scala, un DataFrame correspond à `Dataset[Row]`; PySpark expose principalement
les DataFrames non typés. Catalyst optimise le plan structuré et les formats
internes de Spark réduisent le coût des traitements par rapport aux objets Python
et aux transformations RDD.

Les scripts réchauffent les données en cache avant les mesures des agrégations.
Les durées restent indicatives et varient selon la machine et la charge.

## Partie 4 — Structured Streaming depuis Kafka

Le connecteur Spark-Kafka est téléchargé par Spark au démarrage du Driver.
Recréer uniquement Jupyter après la modification de la configuration Compose :

```powershell
docker compose up -d --force-recreate jupyter
```

Dans une première fenêtre PowerShell, démarrer Structured Streaming :

```powershell
docker compose exec jupyter python3 /workspace/partie4_streaming.py
```

Dans une deuxième fenêtre PowerShell, depuis la racine du projet, démarrer le
producteur synthétique dans le conteneur Jupyter. Cela utilise le réseau Docker
interne (`kafka:29092`) et évite les problèmes de connexion entre le client
Windows et le port publié. Le temps simulé est accéléré pour voir évoluer les
fenêtres de dix minutes en une durée raisonnable :

```powershell
docker compose exec jupyter python3 /producer/producer.py --mode kafka --bootstrap kafka:29092 --topic transactions --rate 20 --speed 60 --duration 120
```

Lancer d'abord le consommateur évite de manquer les événements puisque la source
Kafka démarre sur `latest`. Le script de streaming affiche les événements bruts,
les compteurs par ville et statut (`complete`), les fenêtres événementielles
avec watermark, et écrit les JSON bruts dans
`s3a://lake/bronze/transactions_raw`. Les checkpoints des requêtes sont stockés
séparément dans `s3a://lake/checkpoints/partie4/`. Arrêter le script de streaming
avec `Ctrl+C` une fois les captures prises.

Le watermark est calculé à partir du plus grand `event_time` observé moins dix
minutes. Une transaction dont l'heure événementielle est déjà dépassée par ce
watermark peut être ignorée dans l'agrégation par fenêtre; la copie brute Bronze
reste indépendante de ce calcul et conserve le message Kafka.

## Partie 5 — pipeline Silver et Gold

Delta Lake et Structured Streaming Kafka sont chargés comme packages Spark au
démarrage. Arrêter d'abord le script de la partie 4 avec `Ctrl+C`, puis
reconstruire uniquement Jupyter :

```powershell
docker compose up -d --build --force-recreate jupyter
```

Lancer le pipeline dans une fenêtre PowerShell :

```powershell
docker compose exec jupyter python3 /workspace/partie5_pipeline.py
```

Dans une deuxième fenêtre, envoyer des événements au topic (garder le consommateur
actif pendant toute la démonstration) :

```powershell
docker compose exec jupyter python3 /producer/producer.py --mode kafka --bootstrap kafka:29092 --topic transactions --rate 20 --speed 60 --duration 120
```

Le pipeline déduplique avec `tx_id` et `status`, enrichit les paiements P2M par
le référentiel statique et écrit Silver en Parquet partitionné par ville et date.
Des lectures de cette couche calculent les fenêtres tumbling, sliding et session;
le KPI tumbling est écrit en Delta dans
`lake/gold/kpi_city_10min_v3/`; les autres indicateurs sont dans des dossiers
Gold suffixés `_v3`. Les checkpoints Gold correspondants sont isolés dans
`lake/checkpoints/partie5/gold-v3/` pour repartir proprement sans effacer les
résultats partiels précédents. Arrêter le pipeline avec `Ctrl+C` après la
démonstration pour afficher le contenu Delta et `DESCRIBE HISTORY`.
Pour laisser des ressources à Kafka, le pipeline limite Spark à deux cœurs et
lit au plus deux cents fichiers Silver par micro-lot. Les agrégations Gold
utilisent une session SQL séparée avec quatre partitions shuffle; la requête
Silver conserve la configuration enregistrée dans son checkpoint. Ne lancer
qu'une seule instance du pipeline à la fois : ses requêtes partagent les mêmes
checkpoints.

## Partie 6 — GraphFrames et GraphX

Spark 3.5.7 utilise Scala 2.12.18. GraphFrames 0.9.3
(`io.graphframes:graphframes-spark3_2.12:0.9.3`) est compatible avec Spark
3.5.x / Scala 2.12. L'image Spark fournit Python 3.8, alors que le client
Python officiel GraphFrames exige Python 3.10 ou plus; le script utilise donc
le pont Py4J de GraphFrames vers son API JVM. GraphX est inclus dans Spark.

Recréer Jupyter pour charger le package JVM :

```powershell
docker compose up -d --build --force-recreate jupyter
```

Le script GraphFrames lit les paiements `COMPLETED` non reversés de Silver,
construit des sommets `W:` (wallet), `D:` (device) et `M:` (merchant), puis
agrège les relations `USES_DEVICE`, `PAYS` et `TRANSFERS_TO`. Il contrôle les
arêtes orphelines, cherche les appareils partagés, les cycles coûteux et les
chaînes compte-compte-commerçant, puis écrit les tables Graph en Parquet sous
`lake/silver/graph/` et les degrés, motifs et cas à vérifier sous
`lake/gold/graph_analysis/`.

```powershell
docker compose exec jupyter python3 /workspace/partie6_graphframes.py
```

Si l'analyse échoue après l'écriture des sommets et arêtes, reprendre les
calculs depuis ces Parquet sans reconstruire le graphe depuis Silver :

```powershell
docker compose exec jupyter python3 /workspace/partie6_graphframes.py --resume-graph
```

Cette reprise recalcule les degrés et motifs; seules les tables de sommets et
d'arêtes sont réutilisées. Elle ne reprend pas un stage Spark interrompu.
Avant de l'utiliser, vérifier que les deux répertoires Parquet contiennent un
marqueur `_SUCCESS`. Pour reprendre aussi la validation d'une seed donnée :

```powershell
docker compose exec jupyter python3 /workspace/partie6_graphframes.py --resume-graph --scenario-seed 44
```

Les recherches de motifs limitent les arêtes avant les jointures : les paires
d'appareils utilisent `USES_DEVICE`, et les chaînes utilisent
`TRANSFERS_TO`/`PAYS`. Cela réduit les combinaisons examinées sans changer les
types de motifs recherchés.

Si MinIO répond `507 XMinioStorageFull`, l'écriture des résultats a échoué
parce que le stockage hôte a atteint son seuil minimal d'espace libre. Vérifier
l'espace du disque qui contient le répertoire de données MinIO et le libérer
avant de relancer. Ne pas supprimer le bucket `lake` ni les checkpoints pour
contourner cette erreur.

La validation utilise les groupes déterministes du producteur, par défaut
avec la seed 42; `--scenario-seed` permet de choisir une autre seed. Elle
distingue le motif d'une paire partageant un appareil du seuil strict de
signalement (au moins quatre wallets), afin de ne pas confondre une couverture
Silver trop faible avec un échec du motif. Les cas hors scénarios connus sont
des faux positifs potentiels, pas des faux positifs confirmés : Silver ne
contient pas de label de fraude. Une visualisation SVG d'un sous-graphe est
écrite dans `notebooks/partie6_sous_graphe_suspect.svg`.

La démonstration Kafka de 120 secondes peut ne pas contenir assez d'occurrences
des scénarios rares. Pour une validation plus complète, laisser le pipeline P5
actif et envoyer un nouvel échantillon de 300 secondes avec la seed 44 dans une
deuxième fenêtre :

```powershell
docker compose exec jupyter python3 /producer/producer.py --mode kafka --bootstrap kafka:29092 --topic transactions --seed 44 --rate 20 --speed 60 --duration 300
```

Après que P5 a traité les événements et que son exécution a été arrêtée,
reconstruire le graphe depuis Silver (ne pas utiliser `--resume-graph`) et
valider la seed ajoutée :

```powershell
docker compose exec jupyter python3 /workspace/partie6_graphframes.py --scenario-seed 44
```

Relancer ensuite GraphX pour mettre à jour ses résultats avec le graphe
complet. Ces nouvelles transactions sont ajoutées à Silver; elles ne
remplacent pas les données existantes.

GraphX Scala réutilise exactement les mêmes sommets et arêtes. Les `VertexId`
sont des `Long` déterministes, attribués après tri des identifiants. Pour
monter le script Scala dans le conteneur Jupyter :

```powershell
docker compose up -d --force-recreate jupyter
```

Puis lancer le shell Scala avec accès à MinIO :

```powershell
docker compose exec jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4 --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 --conf spark.cores.max=2
```

Dans le shell `scala>` :

```scala
:load /spark/partie6_graphx.scala
```

Le script calcule les degrés, les composantes connexes et PageRank, puis
compare les degrés GraphX et GraphFrames et écrit les résultats en Parquet
sous `lake/gold/graph_analysis/`. Le checkpoint des composantes connexes est
stocké dans `lake/checkpoints/partie6/graphx`, accessible aux workers. Quitter
ensuite le shell avec `:quit`.

## Arrêt

```powershell
docker compose down
```

Les données MinIO restent dans le stockage de l'installation Windows existante;
`docker compose down` ne les supprime pas. Le fichier d'historique généré
localement est ignoré par Git.
