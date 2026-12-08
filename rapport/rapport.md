# SahlPay - Plateforme analytique Big Data

Établissement : École Marocaine des Sciences de l'Ingénieur (EMSI)
Module : Écosystème Big Data 2
Filière : Ingénierie Data et Intelligence Artificielle
Groupe : 5IASD-1
Réalisé par : KELLAM Safeyeddine ; TOURAS Adam
Encadré par : M. Emmanuel Nzobantou
Année universitaire : 2026-2027

<!-- pagebreak -->

# Introduction générale

Le portefeuille mobile fictif SahlPay.ma constitue le cadre de notre projet. Nous avons construit une chaîne analytique capable de conserver les événements de paiement, de les traiter en batch et en flux, puis d'explorer les relations entre comptes, appareils et commerçants. L'objectif est de produire des indicateurs vérifiables et de faciliter la revue de situations inhabituelles par un analyste conformité.

Nous simulons les événements de l'API Spring Boot/PostgreSQL avec un producteur Python. Kafka assure leur transport ; Spark distribue les traitements ; MinIO conserve les couches Bronze, Silver et Gold. Les analyses de graphes complètent les agrégations temporelles. La détection repose sur des règles explicites et des algorithmes de graphes.

## Table des matières

{{toc}}

## Démarche et traçabilité

Nous avons organisé l'expérimentation en six parties, depuis le déploiement du cluster jusqu'à la restitution des anomalies. Les mesures de référence proviennent des deux jalons exécutés le **19 novembre 2026**. Le dépôt complet a également été exécuté de manière autonome. Les captures d'interface ont été prises le **7 décembre 2026** : le Master montre le cluster alors actif ; le History Server restitue les applications batch archivées du 19 novembre.

Les temps affichés dans ces captures peuvent donc différer des chronométrages de référence. Nous conservons les résultats numériques de ces derniers et leur contexte dans les fichiers de preuves. Le redéploiement complet a notamment produit **49 008 lignes Silver streaming et 36 fenêtres Gold**, après le rejeu de 50 000 événements, avec rattrapage des trois partitions et sans doublon de clé. Cet essai est distinct de l'expérience de reprise à 47 lignes Gold analysée en Partie 5.

Les données synthétiques et leur vérité terrain sont reproductibles à partir de la graine du producteur ; les volumes, checkpoints et données générées restent hors Git. Les **22 preuves de référence** sont conservées sans modification, auxquelles s'ajoutent les trois captures Spark intégrées au rapport.

**Dépôt complet :** [github.com/KELLAM-Safeyeddine/SahlPay](https://github.com/KELLAM-Safeyeddine/SahlPay). Les sources, dépendances, commandes et preuves y permettent de reproduire les traitements. Les jalons sont disponibles dans SahlPAY_Jalon1 et SahlPAY_Jalon2, sous le même compte GitHub.

<!-- pagebreak -->

# Partie 1 - Architecture et cluster

Spark réunit calcul distribué batch, SQL, streaming et graphes dans le même environnement. La chaîne analytique complète le système transactionnel simulé ; elle conserve les données brutes et construit progressivement des représentations adaptées à l'analyse.

{{diagram:architecture}}

Figure 1 - Architecture analytique SahlPay. Les trois couches résident dans le bucket lake ; les checkpoints sont propres à chaque requête.

## Organisation Master/Worker

Le **Driver**, exécuté dans Jupyter, construit les plans et ordonnance les jobs. Le **SparkContext** relie l'application au cluster et expose les opérations RDD. Le **Cluster Manager**, ici le Master standalone, attribue les ressources des Workers. Les **Executors** exécutent les tâches, échangent les partitions du shuffle et conservent données ou état. Un Worker gère des ressources ; il est distinct de l'Executor d'une application [1].

Nous avons alloué un cœur et **1 536 Mio par Worker**, deux Executors de **768 Mio** et un Driver de **1 Gio**. Docker Compose démarre Kafka en KRaft, le Master, deux Workers, MinIO, Jupyter et le History Server. L'initialisation crée le bucket lake et le topic transactions à **trois partitions**.

{{figure:master}}

Figure 2 - Spark Master, capture du 7 décembre 2026, extraits agrandis. Les deux Workers sont ALIVE ; chacun offre un cœur et 1 536 Mio.

## Positionnement et vérification

Deux limites de MapReduce motivent ce choix : ses écritures intermédiaires pénalisent la réutilisation des paiements et les itérations de graphes ; son modèle batch convient peu au suivi presque temps réel. Spark optimise un DAG et permet le traitement incrémental, tout en restant soumis aux coûts du disque et du shuffle.

Le contrôle du 19 novembre a affiché **Spark 3.5.3**, master `spark://spark-master:7077`, appName `SahlPay - Partie 1` et `defaultParallelism=2`, puis exécuté une somme distribuée. Cette dernière valeur décrit l'application contrôlée, pas un inventaire universel des cœurs du cluster.

<!-- pagebreak -->

# Partie 2 - RDD, DAG et lineage

Nous avons exécuté `producer.py --mode file --n 50000`, graine **42**, puis déposé le JSONL dans `lake/bronze/history/`. Le contrôle retrouve **2 418 retards (4,836 %)**, **992 doublons exacts (1,984 %)**, un retard maximal injecté de **900 s** et un référentiel de **300 commerçants**.

## Calculs distribués et résultats

Après `sc.textFile()` et `json.loads`, nous filtrons COMPLETED. Le total par ville utilise map/reduceByKey ; la moyenne réduit en un passage les tuples (somme, nombre). Le top 5 filtre aussi P2M et utilise takeOrdered. Les doublons d'entrée sont conservés ici ; leur suppression intervient en Silver.

Tableau 1 - Montants des événements COMPLETED par ville, en MAD ; arrondis de lecture, sorties intégrales dans rdd_batch.txt.

| Ville | Total MAD | Moyenne MAD |
|---|---|---|
| Agadir | 4 468 634,31 | 1 891,89 |
| Casablanca | 4 465 622,76 | 1 901,07 |
| Fes | 4 475 967,88 | 1 897,40 |
| Marrakech | 4 471 109,62 | 1 885,75 |
| Rabat | 4 437 284,13 | 1 894,66 |
| Tanger | 4 456 454,76 | 1 884,34 |

Le top 5 P2M validés est **M-138 (66), M-002 (65), M-038 (64), M-105 (64), M-135 (64)** ; les égalités sont départagées par identifiant. Le total par ville a pris **13,216 s**, sur les stages **0 et 1** ; l'ensemble RDD a pris **15,542 s**, démarrage des Executors compris.

{{figure:dag}}

Figure 3 - DAG du job RDD, extrait du History Server capturé le 7 décembre. Le passage entre stages matérialise la dépendance de shuffle.

{{figure:shuffle}}

Figure 4 - Stages 0 et 1 : deux extraits du même tableau Spark, agrandis à échelle identique. Le stage 0 écrit 497 octets de shuffle, relus par le stage 1.

## Évaluation paresseuse et tolérance aux pannes

`map`, `filter`, `reduceByKey` et `mapValues` décrivent des transformations lazy ; `collect` et `takeOrdered` déclenchent les actions. Le DAG relie les partitions. reduceByKey combine localement puis redistribue les valeurs d'une même ville : cette dépendance large sépare les stages. Notre `toDebugString()` contient ShuffledRDD.

Le lineage permet de reconstruire une partition perdue à partir des transformations et de Bronze, si la source reste disponible [2]. Cette propriété est expliquée au niveau du mécanisme ; aucune mesure de panne de Worker ne lui est attribuée.

<!-- pagebreak -->

# Partie 3 - DataFrames et Spark SQL

Nous lisons le JSONL et merchants.json avec deux **StructType explicites**, sans inférence. Les agrégations par ville sont reproduites avec groupBy/agg, puis createOrReplaceTempView et spark.sql. La jointure sélectionne P2M COMPLETED, rapproche payee_id de merchant_id et somme les montants par catégorie et ville de transaction.

## Plans, Catalyst et Tungsten

La sortie `explain(True)` distingue plan parsé, plan analysé (résolution des types/noms), plan logique optimisé par **Catalyst** et plan physique. Les filtres status/type précèdent la jointure et la projection réduit les colonnes du référentiel. La diffusion explicite des 300 commerçants conduit à **BroadcastHashJoin, BuildRight**, avec BroadcastExchange. Une autre volumétrie ou configuration pourrait conduire à SortMergeJoin.

Un **RDD** porte des objets et fonctions générales ; Catalyst ne connaît pas la sémantique d'une lambda Python. Un **DataFrame** fournit schéma et expressions optimisables. Un **Dataset Scala** ajoute le typage statique par Encoder ; côté JVM, un DataFrame est un Dataset[Row]. PySpark n'offre pas cette même API statiquement typée [3]. **Tungsten** améliore représentation mémoire/binaire et génération de code JVM, sans supprimer les coûts réseau, disque ou Python [4].

## UDF et expression native

amount_band classe les montants : micro en dessous de **50 MAD**, standard de **50 à 2 000 inclus**, eleve au-delà. Nous comparons une UDF Python et when/otherwise en collectant une agrégation par bande pour forcer leur évaluation. L'UDF est opaque à Catalyst et requiert des échanges/sérialisations Python-JVM ; l'expression native s'intègre au plan optimisé.

Tableau 2 - Temps réellement mesurés, en secondes ; l'ordre de passage et les charges ne sont pas neutralisés.

| Calcul | Durée (s) |
|---|---|
| RDD : total par ville | 13,216 |
| DataFrame : total + moyenne, premier passage | 16,465 |
| SQL : total + moyenne, passage suivant | 0,443 |
| UDF Python : trois passages | 1,452 / 0,363 / 0,414 |
| when/otherwise : trois passages | 0,406 / 0,272 / 0,225 |

Les deux versions donnent **2 348 micro, 24 076 standard et 23 576 eleve**. L'expression native est plus rapide dans cet essai. Le démarrage, les caches et la différence total seul/total+moyenne interdisent un classement général RDD/DataFrame. Aucun temps Dataset Scala n'est mesuré pour cette requête.

{{figure:sqlstages}}

Figure 5 - Stages SQL, extraits agrandis du tableau capturé le 7 décembre. Les colonnes Shuffle Read/Write rendent visibles les échanges entre stages.

## Publication Silver

Après nettoyage et dédoublonnage tx_id/status, nous écrivons **49 008 lignes** dans `lake/silver/transactions_history/`, en Parquet partitionné par city. Ce format favorise compression et projection ; la faible cardinalité des villes limite les partitions. DoubleType reste un choix d'exercice : une comptabilité demanderait DecimalType ou des centimes entiers et une consolidation des états, dont REVERSED.

<!-- pagebreak -->

# Partie 4 - Structured Streaming

Le producteur `--mode kafka --rate 20` a émis **1 200 événements en 60,029 s**. La Partie 4 a lu **51 201 événements** : 50 000 rejoués, 1 200 courants et une sonde temporelle. Nous distinguons ce test à débit constant du rejeu accéléré utilisé pour faire progresser le temps événementiel.

## Modèle source, transformation et sink

Kafka constitue une source rejouable. `readStream.format("kafka")` lit les messages, `from_json` applique le schéma de la Partie 3 et les transformations définissent une table de résultats mise à jour au fil d'une entrée non bornée. Chaque requête relie une source, un plan de transformation et un sink avec checkpoint dédié [5].

Nous publions le flux brut en console en **append** et conservons parallèlement le JSON original dans `lake/bronze/transactions_raw/`. Le sink texte préserve chaque message JSON sans le réencoder dans une chaîne JSON. Le comptage par city/status utilise **complete** ; une agrégation temporelle séparée sert à observer le watermark.

Tableau 3 - Modes de sortie et organisation temporelle du traitement.

| Élément | Principe et usage |
|---|---|
| append | Nouvelles lignes ; résultats de fenêtres une fois finalisés |
| update | Lignes modifiées depuis le micro-batch précédent, si le sink le permet |
| complete | Toute la table de résultats ; comptage city/status en console |
| Micro-batch | Lots incrémentaux ; trigger(processingTime="10 seconds") dans notre code |
| Continu | trigger(continuous=...) ; opérations limitées, garantie at-least-once ; mode non exécuté ici |

## Watermark de dix minutes : exemple observé

La sonde a été émise le **19 novembre 2026 à 21:15:37.172460 UTC**, avec event_time à **21:00:37.172460 UTC**, soit **900 s** de retard. Le watermark précédent était **21:05:17.369 UTC**. Au batch **7**, Spark lit une ligne et ne rejette aucune ligne par watermark.

{{diagram:watermark}}

Figure 6 - Position de la sonde et du watermark dans la fenêtre [21:00, 21:10[. La fenêtre demeure ouverte car sa borne de fin dépasse le watermark.

Un événement de quinze minutes de retard n'est donc pas automatiquement rejeté : ici, sa fenêtre finit après le watermark. Une fenêtre déjà finalisée peut exclure ces données. La garantie protège les événements suffisamment récents ; au-delà du délai, l'acceptation n'est pas garantie [5]. La preuve watermark_late_example.txt conserve logs, offset et métriques de cette observation.

## Mesures de progression

Sur les **33 micro-batches non vides** de production Silver de référence, les médianes sont **1,289 s** par trigger, **178,034 lignes/s** de débit traité déclaré par Spark et **1,316 s** d'âge du plus récent événement en fin de batch. Le rattrapage historique contribue à ces valeurs. Le débit traité n'est pas une capacité maximale soutenable ; l'âge du dernier événement n'est ni une latence par paiement ni un percentile de bout en bout.

<!-- pagebreak -->

# Partie 5 - Pipeline durable et reprise

Nous appliquons watermark 10 minutes puis `dropDuplicates(["tx_id", "status"])`, une jointure gauche stream-static avec merchants et amount_band natif. Les P2P gardent une catégorie nulle. Silver Parquet est partitionné par **city et date UTC**, placées en fin de schéma pour stabiliser la relecture.

Tableau 4 - Fenêtres sur event_time, publiées en append après finalisation.

| Fenêtre | Groupement et indicateur | Sink |
|---|---|---|
| Tumbling 10 min | Ville : nombre, montant total | Delta Gold |
| Sliding 10 min / pas 5 min | Ville : REJECTED / total | Parquet |
| Session / inactivité 5 min | Appareil : durée, nombre | Parquet |

Les tumbling sont disjointes ; les sliding se chevauchent. Les sessions fusionnent selon l'inactivité et leur durée end-start inclut l'intervalle terminal. Ces KPI comptent des **événements d'état**, pas un chiffre d'affaires consolidé. Silver sépare le dédoublonnage de chaque agrégation aval, avec des checkpoints distincts et le journal des fichiers committés. Sans event_time dans la clé de dropDuplicates, l'état peut rester non borné ; **numRowsRemoved=0** a été observé. dropDuplicatesWithinWatermark est une alternative Spark 3.5, différente de la consigne appliquée.

## Delta et conditions de l'exactly-once

Gold `kpi_city_10min/` utilise Delta : journal transactionnel, transactions ACID, relecture batch et DESCRIBE HISTORY [6]. DeltaSparkSessionExtension, DeltaCatalog et S3SingleDriverLogStore sont activés pour MinIO, avec **un Driver écrivain par table**. L'exactly-once associe source rejouable, checkpoint intact et sink transactionnel/idempotent [5], [6]. Un batch non committé peut être relu ; Delta et le journal du sink fichiers évitent sa republication sous la même identité. La console peut réimprimer un batch. Ces garanties supposent rétention Kafka suffisante, stockage intact et topologie à état compatible avec le checkpoint.

## Expérience d'arrêt et de redémarrage

Le script restart_experiment.py lance deux phases de **180 s** séparées par une pause mesurée de **120,564 s**, producteur toujours actif : **9 000 émissions en 450,023 s**.

Tableau 5 - État avant et après la reprise avec les mêmes checkpoints.

| Mesure | Avant | Après |
|---|---|---|
| Lignes Silver / Gold | 54 744 / 47 | 59 795 / 47 |
| Doublons Silver / Gold | 0 / 0 | 0 / 0 |
| Dernier batch Silver committé | 18 | 33 |
| Lag total à l'inspection | 878 | 0 |

Les anciennes lignes Gold, clés et valeurs, sont inchangées. Aucune nouvelle fenêtre n'a été finalisée ; le compte constant de 47 ne suffit donc pas seul à démontrer la reprise. Les offsets exclusifs finaux des partitions **0/1/2** sont **20 530 / 20 264 / 20 299**, égaux aux fins Kafka. Nous rapprochons offsets et derniers commits, sans confondre un offset préparé avec un batch publié.

{{diagram:reconciliation}}

Figure 7 - Rapprochement vérifié par assertion : 61 093 entrées = 59 795 lignes Silver + 1 184 doublons + 114 exclusions temporelles.

Le topic inclut plusieurs runs, dont un flux préliminaire ; l'identité suppose offsets initiaux nuls et événements synthétiques valides. Les exclusions temporelles ne sont pas des pertes de transport. `kafka-consumer-groups.sh --all-groups --describe` ne renvoie rien ; le préfixe sahlpay-production n'existe pas comme groupe classique. Spark conserve sa reprise dans les checkpoints, contrairement aux offsets committés dans Kafka d'un groupe traditionnel. Les preuves consignent commandes et codes retour. La conclusion porte sur cet arrêt/redémarrage, sans extrapolation à une perte MinIO ou de l'hôte.

<!-- pagebreak -->

# Partie 6 - Analyse des graphes

## 6.1 - Modèle du graphe et méthodes

Nous partons de la Silver historique, filtrons COMPLETED et dédoublonnons tx_id/status. Les sommets portent un identifiant stable préfixé par leur type. Les arêtes dirigées sont agrégées par src, dst et relation, avec **transaction_count** et **amount_total_mad**.

{{diagram:graph}}

Figure 8 - Modèle hétérogène : comptes, appareils et commerçants. Les trois relations conservent leur sens et leurs attributs agrégés.

## Construction et intégrité

GraphFrames reçoit vertices(id, type) et edges(src, dst, relationship, transaction_count, amount_total_mad). Des jointures semi-gauches sur les deux extrémités excluent les arêtes orphelines. Le contrôle retrouve **1 038 wallets, 792 appareils et 168 commerçants observés**, ainsi que **811 USES_DEVICE, 1 636 PAYS et 851 TRANSFERS_TO**, sans orpheline. Les 168 commerçants observés se distinguent du référentiel de 300 lignes.

Pour GraphX, nous calculons un **VertexId Long** à partir des **60 premiers bits de SHA-256**. Un contrôle d'unicité fait échouer le traitement en cas de collision. Le mapping et les mêmes tables de sommets/arêtes sont sauvegardés en Parquet, puis consommés en Scala.

## Motifs GraphFrames et algorithmes GraphX

Nous instancions `GraphFrame(vertices, edges)`. `find()` recherche les appareils partagés par deux comptes, les cycles dirigés de trois transferts et les chaînes compte vers compte vers commerçant [7]. Les filtres de relation, l'exclusion des auto-paires et la suppression des rotations évitent les confusions et répétitions. Nous exportons inDegrees/outDegrees du graphe complet et du sous-graphe de transferts.

Scala construit `Graph(verticesRDD, edgesRDD)` et calcule degrees, connectedComponents et pageRank sur **TRANSFERS_TO**, avec tous les wallets, y compris isolés. Les composantes sont faiblement connexes ; la tolérance de PageRank est **0,0001** [8]. Les relations sont structurelles, sans pondération par nombre ou montant : degré et volume de virements répondent à des questions différentes.

## Environnement reproductible

Tableau 6 - Versions validées et coordonnées des principales dépendances.

| Composant | Version ou coordonnée |
|---|---|
| Spark / Scala / Java / Python | 3.5.3 / 2.12.18 / 17.0.13 / 3.10.12 |
| GraphFrames | graphframes:graphframes:0.8.3-spark3.5-s_2.12 |
| Delta / connecteur Kafka | delta-spark 3.2.1 / spark-sql-kafka-0-10_2.12 3.5.3 |
| S3A / SDK AWS / sbt | hadoop-aws 3.3.4 / aws-java-sdk-bundle 1.12.262 / 1.10.2 |

Le script submit.sh transmet ces packages à spark-submit. Le build sbt compile le JAR, puis lance GraphX avec les ouvertures Java 17 et la distribution du code/S3A aux Executors. Notre guide technique détaille l'exécution Docker et la commande sbt package/run sur `s3a://lake/gold/graph_analysis`.

<!-- pagebreak -->

# 6.2 - Résultats et interprétation

## Seuils et validation des scénarios

Nous synthétisons les alertes de cas_suspects.csv selon nos seuils paramétrables. Une chaîne compte-compte-commerçant reste un motif descriptif.

Tableau 7 - Synthèse des anomalies, d'après les cas suspects et l'évaluation du graphe.

| Type et entité | Seuil de signalement | Mesure observée | Interprétation |
|---|---|---|---|
| Appareil D-SHARED | Au moins 5 comptes | 20 comptes | 1 appareil injecté retrouvé |
| Collecteur W-COLLECTOR | Au moins 20 virements et 5 émetteurs | 1 478 virements ; 30 émetteurs | 1 compte injecté retrouvé |
| Cycle W-CYCLE-A/B/C | Cycle dirigé de longueur 3 | 3 comptes ; arcs de 47, 49 et 48 transactions | 3 comptes injectés retrouvés |
| Composantes de transferts | Au moins 25 wallets | 69 et 31 wallets | 2 alertes hors injections |

Nous retrouvons les **cinq entités attendues** et obtenons **sept alertes distinctes**. Les deux composantes hors injections représentent **deux faux positifs estimés**, sous l'hypothèse synthétique que tout cas non injecté est négatif. Cette hypothèse ne mesure pas un taux réel de fraude.

{{figure:suspect}}

Figure 9 - Sous-graphe suspect produit par le script. Les arcs indiquent les nombres de transactions COMPLETED agrégées : 47, 49 et 48.

## Comparaison des API sur les mêmes données

Les degrés concordent sur **1 038 wallets, sans écart**, après jointure externe par identifiant. GraphFrames facilite motifs et filtres SQL ; GraphX propose VertexRDD/EdgeRDD et des algorithmes Scala.

Tableau 8 - Temps mesurés sur le même sous-graphe de transferts, en secondes.

| Traitement | GraphFrames | GraphX |
|---|---|---|
| Degrés | 1,412 | 3,996 |
| Composantes connexes | 6,395, via algorithm="graphx" | 3,585 |
| PageRank | Non chronométré ici | 8,016 |

Les composantes GraphFrames utilisent donc aussi le moteur GraphX, avec une passerelle ; ces temps ne comparent pas deux moteurs indépendants. Les caches et démarrages ne sont pas neutralisés. Le collecteur arrive premier au PageRank avec **9,391825**. Ce score mesure une structure, jamais une probabilité ni une preuve automatique de fraude. Une collecte associative ou un appareil familial peuvent expliquer une alerte ; une revue humaine reste nécessaire.

## Restitution pour la conformité

Sommets, arêtes, mapping, degrés, métriques GraphX, motifs et anomalies sont écrits sous `lake/gold/graph_analysis/` ; motifs/anomalies sont partitionnés par **anomaly_type**. cas_suspects.csv motive chaque cas par sa mesure, son seuil et son lien avec la vérité terrain. Ces tables alimentent une restitution conformité : comptes par appareil, virements et émetteurs reçus, taille des composantes, degrés et centralité. Le périmètre livré fournit ces indicateurs sans tableau de bord applicatif séparé.

<!-- pagebreak -->

# Conclusion générale

Nous avons réalisé les six parties d'une chaîne Big Data reproductible : déploiement distribué, calcul RDD, SQL optimisé, ingestion Kafka, pipeline durable et analyse de graphes. Les preuves relient les résultats aux exécutions. La reprise montre un rattrapage des offsets, des clés uniques et la conservation des fenêtres Gold antérieures ; les scénarios synthétiques de graphes sont retrouvés selon des règles explicites.

La portée reste celle d'une preuve de concept : API/PostgreSQL simulés, Kafka et MinIO uniques, montants DoubleType et événements d'état non consolidés en comptabilité. Les perspectives concernent DecimalType, politique métier des retards/annulations, état de dédoublonnage borné, haute disponibilité et calibration des alertes avec un analyste. Aucun résultat de panne globale ou de capacité maximale n'est déduit des essais réalisés.

## Inventaire des preuves vérifiées

Tableau 9 - Les 22 fichiers de référence présents dans docs/preuves/, regroupés par objet de vérification.

| Objet | Fichiers de référence |
|---|---|
| Contexte et stockage (2) | execution_context.txt ; mc_ls_recursive.txt |
| Batch et plans (3) | rdd_batch.txt ; dataframes_batch.txt ; explain_true_jointure.txt |
| Streaming et temps (3) | console_microbatches.txt ; watermark_late_example.txt ; stream_metrics.txt |
| Reprise et Delta (7) | counts_avant_apres_restart.txt ; checkpoint_offsets_before.txt ; checkpoint_offsets_after.txt ; restart_timing.txt ; silver_reconciliation.txt ; kafka_consumer_groups.txt ; describe_history_gold.txt |
| Graphes et restitution (7) | graph_inventory.txt ; graph_evaluation.txt ; graphframes_motifs.txt ; graphx_pagerank_top.txt ; comparaison_degres.txt ; cas_suspects.csv ; sous_graphe_suspect.png |

Les trois captures **spark_master_ui.png, spark_dag_partie2.png et spark_stages_partie3.png** portent l'ensemble à **25 fichiers**. Nous conservons les originaux dans le dépôt et rapprochons les résultats des sorties batch, des contrôles de reprise et des exports de graphes.

## Références bibliographiques

[1] Apache Spark. *Cluster Mode Overview*. Documentation 3.5.6. [Guide du cluster](https://spark.apache.org/docs/3.5.6/cluster-overview.html).

[2] Apache Spark. *RDD Programming Guide*. Documentation 3.5.6. [Guide RDD](https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html).

[3] Apache Spark. *Spark SQL, DataFrames and Datasets Guide*. Documentation 3.5.6. [Guide SQL](https://spark.apache.org/docs/3.5.6/sql-programming-guide.html).

[4] Zaharia, M., et al. *Apache Spark: A Unified Engine for Big Data Processing*. Communications of the ACM, 59(11), 56-65, 2016. DOI : 10.1145/2934664. [Article](https://www.databricks.com/sites/default/files/2018/12/Apache-Spark-A-Unified-Engine-for-Big-Data-Processing.pdf).

[5] Apache Spark. *Structured Streaming Programming Guide*. Documentation 3.5.6. [Guide streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html).

[6] Delta Lake. *Compatibility with Apache Spark* et *Table streaming reads and writes*. [Compatibilité](https://docs.delta.io/releases/) ; [écritures streaming](https://docs.delta.io/delta-streaming/).

[7] GraphFrames. *Motif finding* et distribution 0.8.3. [Motifs](https://graphframes.io/04-user-guide/04-motif-finding.html) ; [version 0.8.3](https://github.com/graphframes/graphframes/releases/tag/v0.8.3).

[8] Apache Spark. *GraphX Programming Guide*. Documentation 3.5.6. [Guide GraphX](https://spark.apache.org/docs/3.5.6/graphx-programming-guide.html).

Nous avons consulté les références en ligne le 8 décembre 2026. Les guides Spark concernent la branche 3.5.6 ; notre exécution utilise Spark 3.5.3 et les dépendances du tableau 6.
