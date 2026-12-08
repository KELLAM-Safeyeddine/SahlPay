<p align="center">
  <img src="rapport/assets/emsi_logo.png" alt="École Marocaine des Sciences de l'Ingénieur" width="310">
  &nbsp;&nbsp;&nbsp;
  <img src="rapport/assets/honoris_logo.png" alt="Honoris Educational Network" width="155">
</p>

<h1 align="center">SahlPay</h1>
<p align="center"><strong>Plateforme analytique Big Data pour un portefeuille mobile</strong><br>Écosystème Big Data 2 · EMSI · 2026-2027</p>

<p align="center">
  <img src="https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?logo=apachespark&amp;logoColor=white" alt="Apache Spark 3.5.3">
  <img src="https://img.shields.io/badge/Apache_Kafka-3.8.0-231F20?logo=apachekafka&amp;logoColor=white" alt="Apache Kafka 3.8.0">
  <img src="https://img.shields.io/badge/MinIO-S3-C72E49?logo=minio&amp;logoColor=white" alt="MinIO S3">
  <img src="https://img.shields.io/badge/Delta_Lake-3.2.1-00ADD8" alt="Delta Lake 3.2.1">
  <img src="https://img.shields.io/badge/Python-3.10.12-3776AB?logo=python&amp;logoColor=white" alt="Python 3.10.12">
  <img src="https://img.shields.io/badge/Scala-2.12.18-DC322F?logo=scala&amp;logoColor=white" alt="Scala 2.12.18">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&amp;logoColor=white" alt="Docker Compose">
</p>

<p align="center">
  <a href="rapport/rapport_sahlpay.pdf">Rapport PDF · 10 pages</a> ·
  <a href="docs/guide_technique.md">Guide technique</a> ·
  <a href="docs/preuves/">Preuves d'exécution</a>
</p>

## Présentation

Nous avons conçu une chaîne analytique pour **SahlPay.ma**, un portefeuille mobile fictif. Nous collectons des événements de paiement, les traitons en batch et en streaming, puis étudions les relations entre comptes, appareils et commerçants pour orienter une revue conformité.

Nous simulons la source API/PostgreSQL avec notre producteur Python. Nous utilisons Kafka pour transporter les événements, Spark pour les traitements distribués et MinIO pour conserver les couches Bronze, Silver et Gold. Nous complétons les agrégations par des motifs GraphFrames et des algorithmes GraphX.

| Notre équipe | Cadre académique |
|---|---|
| **KELLAM Safeyeddine · TOURAS Adam** | Ingénierie Data et Intelligence Artificielle · Groupe **5IASD-1** |
| Encadrement : **M. Emmanuel Nzobantou** | École Marocaine des Sciences de l'Ingénieur · **2026-2027** |

## Table des matières

- [Architecture](#architecture)
- [Résultats et indicateurs](#résultats-et-indicateurs)
- [Quick Start](#quick-start)
- [Interfaces et ports](#interfaces-et-ports)
- [Captures Spark](#captures-spark)
- [Graphe des transactions suspectes](#graphe-des-transactions-suspectes)
- [Organisation du dépôt](#organisation-du-dépôt)
- [Rapport et preuves](#rapport-et-preuves)
- [Limites et perspectives](#limites-et-perspectives)

## Architecture

Nous séparons les traitements batch et streaming, avec des données Silver rejouables et un checkpoint dédié à chaque requête.

```mermaid
flowchart LR
    producer["Producteur Python"]
    kafka["Kafka KRaft<br/>3 partitions"]
    spark["Spark<br/>Batch et streaming"]
    bronze["Bronze<br/>JSON"]
    silver["Silver<br/>Parquet"]
    graphs["GraphFrames<br/>GraphX"]
    gold["Gold<br/>Delta et Parquet"]

    producer --> kafka --> spark
    producer -->|Historique via Bronze| spark
    spark --> bronze
    spark --> silver
    silver -->|Fenêtres Spark| gold
    silver --> graphs --> gold

    classDef compute fill:#eaf3f7,stroke:#27718c,color:#17354a;
    classDef storage fill:#edf5f2,stroke:#127457,color:#17354a;
    class spark,graphs compute;
    class bronze,silver,gold storage;
```

Nous conservons les trois couches dans le bucket `lake` de MinIO : les messages bruts en Bronze, les transactions nettoyées en Silver Parquet, puis les KPI et analyses de graphes en Gold. Nous appliquons les fenêtres temporelles dans Spark et transmettons les tables Parquet avec leur mapping stable de GraphFrames à GraphX.

Nous déployons un Master Spark standalone et **deux Workers**, chacun doté d'un cœur et de **1 536 Mio**. Nous exécutons les applications depuis Jupyter avec deux Executors de **768 Mio** et un Driver de **1 Gio**. Nous conservons les journaux Spark dans le History Server pour consulter les applications terminées.

## Résultats et indicateurs

Nous présentons les mesures de référence des jalons exécutés le **19 novembre 2026**. Nous relions chaque indicateur à sa preuve ; nous détaillons les temps et leurs limites dans le [guide technique](docs/guide_technique.md#résultats-détaillés-et-validation).

| Notre contrôle | Résultat observé | Preuve |
|---|---|---|
| Historique batch | **50 000 événements**, **49 008 lignes Silver** après dédoublonnage | [Sortie DataFrames](docs/preuves/dataframes_batch.txt) |
| Retards et doublons injectés | **2 418 retards (4,836 %)** ; **992 doublons (1,984 %)** ; retard maximal **900 s** | [Contexte et provenance](docs/preuves/execution_context.txt), [validation du générateur](docs/guide_technique.md#résultats-détaillés-et-validation) |
| Reprise après interruption | Pause **120,564 s**, producteur actif ; Silver **54 744 → 59 795** ; lag final **0** | [Durée de pause](docs/preuves/restart_timing.txt), [comptages et offsets](docs/preuves/counts_avant_apres_restart.txt) |
| Conservation Gold | **47 lignes avant et après**, anciennes fenêtres inchangées, aucun doublon de clé | [Contrôle de reprise](docs/preuves/counts_avant_apres_restart.txt) |
| Détection des scénarios injectés | **5 entités attendues retrouvées sur 5**, **7 alertes**, **2 faux positifs estimés** | [Évaluation du graphe](docs/preuves/graph_evaluation.txt), [cas motivés](docs/preuves/cas_suspects.csv) |
| Concordance des degrés | **1 038 wallets**, **zéro écart** entre GraphFrames et GraphX | [Comparaison des degrés](docs/preuves/comparaison_degres.txt) |

Nous interprétons les **47 lignes Gold** avec les offsets et les contrôles d'unicité : aucune nouvelle fenêtre n'a été finalisée pendant cet essai. Nous estimons les faux positifs sous l'hypothèse synthétique que les cas hors injections sont négatifs. Nous n'assimilons pas cette estimation à un taux réel de fraude.

Lors du redéploiement autonome du dépôt complet, nous avons aussi obtenu **49 008 lignes Silver streaming et 36 fenêtres Gold** pour **50 000 événements rejoués**, avec rattrapage des trois partitions et sans doublon de clé. Nous conservons cet essai séparément dans le [contexte d'exécution](docs/preuves/execution_context.txt).

## Quick Start

Nous utilisons **Docker avec conteneurs Linux**, Docker Compose, Git et Bash. Nous prévoyons au moins **8 Gio de mémoire** pour Docker et environ **15 Gio de disque**. Nous fixons les versions et les dépendances dans notre [guide technique](docs/guide_technique.md#versions-et-prérequis).

### 1. Nous démarrons les services

```bash
git clone https://github.com/KELLAM-Safeyeddine/SahlPay.git
cd SahlPay
cp .env.example .env
docker compose up -d --build
docker compose ps -a
docker compose logs infra mc
```

Nous attendons la fin de l'initialisation : `infra` crée le topic **transactions à trois partitions**, et `mc` crée le bucket **lake**. Nous vérifions leur code de sortie **0** et les deux Workers **ALIVE** dans le Master. Nous conservons nos paramètres locaux dans `.env`, ignoré par Git ; les valeurs de `.env.example` servent à la démonstration.

### 2. Nous exécutons le batch

```bash
bash scripts/run_batch.sh
```

Nous générons et vérifions les **50 000 événements**, déposons l'historique dans Bronze, puis exécutons les Parties 1, 2 et 3 jusqu'à la Silver Parquet.

### 3. Nous poursuivons avec les flux et les graphes

Nous suivons les commandes du [guide technique](docs/guide_technique.md) pour lancer le producteur Kafka à **20 événements/s**, les Parties 4 et 5, l'expérience de reprise, puis GraphFrames et GraphX via sbt. Nous exécutons une seule application Spark à la fois pour respecter les ressources du cluster.

Nous dépendons de Maven Central, Spark Packages et Quay pour un premier téléchargement. Nous avons utilisé les images MinIO de même version déjà en cache lors de la validation, après un échec réseau vers Quay ; nous documentons cette condition dans les [prérequis](docs/guide_technique.md#versions-et-prérequis).

## Interfaces et ports

Nous utilisons les ports ci-dessous avec la configuration par défaut. Nous pouvons modifier les ports exposés indiqués dans `.env.example`.

| Service | Accès depuis notre machine | Usage |
|---|---|---|
| Spark Master | [localhost:8080](http://localhost:8080) | Nous contrôlons les deux Workers et les ressources |
| Spark History Server | [localhost:18080](http://localhost:18080) | Nous consultons jobs, DAG et stages archivés |
| Spark UI de l'application | [localhost:4040](http://localhost:4040) | Nous suivons une application active |
| JupyterLab | [localhost:8888](http://localhost:8888) | Nous exécutons PySpark ; token dans `.env` |
| MinIO Console | [localhost:9001](http://localhost:9001) | Nous explorons le bucket lake |
| MinIO API S3 | [localhost:9000](http://localhost:9000) | Nous accédons aux objets ; ce port expose l'API S3 |
| Kafka | `localhost:29092` | Nous accédons au broker depuis l'hôte ; ce port n'expose pas d'interface web |
| Spark Master / Kafka internes | `spark://spark-master:7077` / `kafka:9092` | Nous les utilisons depuis le réseau Docker |

Nous retrouvons le détail des services et les commandes de contrôle dans le [guide technique](docs/guide_technique.md#démarrage-autonome).

## Captures Spark

Nous avons pris ces captures le **7 décembre 2026**. Nous montrons le Master alors actif et les applications batch du redéploiement complet du **19 novembre**, consultées dans le History Server. Nous distinguons leurs chronométrages des mesures de référence des jalons.

### Spark Master

![Spark Master avec les deux Workers ALIVE](docs/preuves/spark_master_ui.png)

*Figure 1 - Nous vérifions les deux Workers ALIVE et les ressources du cluster.*

<details>
<summary><strong>Nous consultons le DAG de la Partie 2</strong></summary>

![DAG du job RDD et tableau des stages 0 et 1](docs/preuves/spark_dag_partie2.png)

*Figure 2 - Nous observons les stages 0 et 1 et les 497 octets de shuffle écrits puis relus.*

</details>

<details>
<summary><strong>Nous consultons les stages de la Partie 3</strong></summary>

![Stages des traitements DataFrames et SQL](docs/preuves/spark_stages_partie3.png)

*Figure 3 - Nous suivons les tâches et les échanges Shuffle Read/Write de nos traitements SQL.*

</details>

## Graphe des transactions suspectes

Nous construisons notre graphe depuis les événements **COMPLETED** de Silver, dédoublonnés par tx_id/status. Nous agrégeons le nombre et le montant des transactions sur chaque relation.

```mermaid
flowchart LR
    wallet["Compte source<br/>wallet:W-*"] -->|USES_DEVICE| device["Appareil<br/>device:D-*"]
    wallet -->|PAYS| merchant["Commerçant<br/>merchant:M-*"]
    wallet -->|TRANSFERS_TO| payee["Compte destinataire<br/>wallet:W-*"]
```

<p align="center">
  <img src="docs/preuves/sous_graphe_suspect.png" alt="Cycle de transferts entre W-CYCLE-A, W-CYCLE-B et W-CYCLE-C" width="680">
</p>

*Figure 4 - Nous retrouvons le cycle injecté ; les arcs portent les volumes agrégés de transactions COMPLETED : 47, 49 et 48.*

Nous recherchons les appareils partagés, les cycles et les chaînes compte-compte-commerçant avec GraphFrames. Nous calculons degrés, composantes connexes et PageRank avec GraphX sur le même sous-graphe de transferts. Nous motivons chaque alerte dans les [cas suspects](docs/preuves/cas_suspects.csv) : la centralité nous aide à prioriser une revue, elle ne constitue pas une preuve automatique de fraude.

## Organisation du dépôt

Nous avons organisé nos sources par partie et regroupé les explications détaillées dans `docs/`.

```text
SahlPay/
├── README.md
├── docker-compose.yml
├── .env.example
├── requirements.txt
├── conf/                        Résolution des dépendances JVM
├── docker/jupyter/Dockerfile     Environnement Spark, Jupyter et sbt
├── producer/producer.py          Génération fichier/Kafka et scénarios injectés
├── src/
│   ├── common.py                Schémas, sessions et fonctions partagées
│   ├── batch/                   Parties 1, 2 et 3
│   ├── streaming/               Parties 4 et 5
│   └── graphframes/             Partie 6 en PySpark
├── scala/graphx/                 Partie 6 en Scala avec sbt
├── scripts/                     Lancement et vérifications reproductibles
├── docs/
│   ├── guide_technique.md        Versions, commandes, méthodes et validation
│   └── preuves/                 Sorties d'exécution, captures et sous-graphe
└── rapport/                     Rapport PDF, source et logos institutionnels
```

Nous conservons les données générées, checkpoints, logs et caches hors Git. Nous avons également séparé les rendus intermédiaires dans [SahlPAY_Jalon1](https://github.com/KELLAM-Safeyeddine/SahlPAY_Jalon1) (Parties 1 à 3, échéance du **22 novembre 2026**) et [SahlPAY_Jalon2](https://github.com/KELLAM-Safeyeddine/SahlPAY_Jalon2) (Parties 4 à 6, échéance du **20 décembre 2026**). Nous réservons l'accès à ces deux dépôts privés aux personnes autorisées ; nous pouvons exécuter ce dépôt complet de manière autonome.

## Rapport et preuves

Nous fournissons les six parties et les livrables suivants :

| Notre livrable | Accès |
|---|---|
| Rapport académique, **10 pages couverture comprise** | [Consulter le PDF](rapport/rapport_sahlpay.pdf) · [Source du rapport](rapport/rapport.md) |
| Documentation technique | [Versions et prérequis](docs/guide_technique.md#versions-et-prérequis) · [Streaming](docs/guide_technique.md#partie-4--flux-brut-console-et-watermark) · [Reprise](docs/guide_technique.md#partie-5--production-et-reprise) · [Graphes et sbt](docs/guide_technique.md#partie-6--modèle-et-analyses) |
| **22 preuves de référence et 3 captures Spark** | [Parcourir les 25 fichiers](docs/preuves/) · [Inventaire commenté](docs/guide_technique.md#rapport-et-preuves-de-la-section-41) |
| Plans et stockage | [explain(True)](docs/preuves/explain_true_jointure.txt) · [Bronze/Silver/Gold](docs/preuves/mc_ls_recursive.txt) · [Historique Delta](docs/preuves/describe_history_gold.txt) |
| Flux et reprise | [Micro-batches console](docs/preuves/console_microbatches.txt) · [Offsets et comptages](docs/preuves/counts_avant_apres_restart.txt) · [Rapprochement Kafka/Silver](docs/preuves/silver_reconciliation.txt) |
| Analyse des graphes | [Motifs](docs/preuves/graphframes_motifs.txt) · [PageRank](docs/preuves/graphx_pagerank_top.txt) · [Cas motivés](docs/preuves/cas_suspects.csv) |

Nous expliquons nos choix techniques, les commandes et les hypothèses dans le [guide technique](docs/guide_technique.md). Nous conservons les résultats de référence et leurs preuves pour permettre leur examen indépendamment d'une nouvelle exécution.

## Limites et perspectives

Nous avons réalisé une preuve de concept avec une source simulée, un broker Kafka unique et un stockage MinIO unique. Nous validons la reprise d'une requête, sans démontrer la haute disponibilité de l'ensemble de la plateforme.

Nous comptons des événements d'état et utilisons DoubleType pour les montants : nos agrégations ne constituent pas une comptabilité consolidée. Nous conservons potentiellement un état de dédoublonnage non borné avec la clé tx_id/status, et nous documentons les exclusions possibles par watermark. Nous interprétons nos temps en tenant compte du démarrage, des caches et du rejeu historique.

Nous envisageons une source transactionnelle connectée, des montants DecimalType, une politique métier pour les annulations et retards, un état borné et une architecture à haute disponibilité. Nous souhaitons aussi calibrer nos seuils avec un analyste conformité et exploiter les tables Gold dans un tableau de bord métier.
