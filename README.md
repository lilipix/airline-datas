# Data Lakehouse — Analyse des retards aériens aux États-Unis

Projet Big Data de bout en bout pour analyser les vols domestiques américains de 2015, construire une architecture Médaillon sur HDFS avec PySpark et Delta Lake, puis restituer les résultats dans un tableau de bord Streamlit.

## Membres du groupe

- Dina CHAOUKI
- Cécile Audrée DEMEUNI
- Aurélie DEMURE

![Tableau de bord aéroportuaire](photos/image.png)

## Sommaire

- [Présentation générale du projet](#présentation-générale-du-projet)
- [Problématique métier](#problématique-métier)
- [Questions analytiques](#questions-analytiques)
- [Parcours des données](#parcours-des-données)
- [Objectifs du projet](#objectifs-du-projet)
- [Architecture](#architecture)
- [Sources de données](#sources-de-données)
- [Résultats et fonctionnalités](#résultats-et-fonctionnalités)
- [Prérequis](#prérequis)
- [Installation et démarrage](#installation-et-démarrage)
- [Utilisation des notebooks](#utilisation-des-notebooks)
- [Interface du tableau de bord](#aperçu-du-tableau-de-bord)
- [Tests et validation](#tests-et-validation)
- [Test de panne HDFS](#test-de-panne-hdfs)
- [Structure du dépôt](#structure-du-dépôt)
- [Dépannage](#dépannage)

---

## Présentation générale du projet

Ce projet simule une plateforme Big Data utilisée pour comprendre les retards des vols commerciaux aux États-Unis. Il ne se limite pas à produire quelques graphiques : les données traversent toute une chaîne de traitement, depuis les fichiers bruts jusqu'au tableau de bord décisionnel.

Le projet repose sur les vols effectués aux États-Unis en 2015. Le fichier central contient plusieurs millions de vols et les autres fichiers apportent les noms lisibles des compagnies, les informations géographiques des aéroports et les motifs d'annulation. Ces données sont jointes pour analyser les performances du trafic aérien selon plusieurs dimensions :

- la compagnie qui opère le vol ;
- l'aéroport de départ ;
- l'heure et le mois du départ ;
- la durée ou la distance du trajet ;
- l'existence et la durée d'un retard ;
- les causes déclarées dans le jeu de données ;
- les jours particuliers observés pendant l'année.

Le tableau de bord permet finalement de passer d'une question métier à une visualisation exploitable : quelles compagnies ont le plus de retards, quels aéroports concentrent le trafic, à quelles heures les départs sont les plus risqués, et quels motifs semblent associés aux perturbations.

## Problématique métier

Les retards aériens ont plusieurs conséquences : attentes des passagers, correspondances manquées, modifications d'horaires, hausse du coût opérationnel et difficulté pour les compagnies à optimiser leur réseau.

La problématique du projet est la suivante :

> Quels profils de vols, de compagnies, d'aéroports et de périodes présentent les retards les plus importants, et comment les distinguer à partir des données disponibles ?

Le projet cherche donc à transformer des données historiques en indicateurs compréhensibles. Il ne fournit pas une prédiction de retard pour un vol futur : les résultats sont principalement descriptifs et exploratoires. Ils permettent d'identifier des tendances sur l'année 2015, sans démontrer automatiquement une relation de causalité.

## Questions analytiques

Les analyses du projet permettent notamment de répondre aux questions suivantes :

1. Quelle proportion des vols décolle ou arrive en retard ?
2. Quelles compagnies aériennes enregistrent les retards les plus fréquents ou les plus importants ?
3. Quels aéroports concentrent le plus de départs et quels sont leurs taux de retard ?
4. La durée médiane du retard est-elle représentative, ou les valeurs extrêmes influencent-elles fortement la moyenne ?
5. À quelle heure les retards au départ sont-ils les plus fréquents ?
6. Existe-t-il une saisonnalité mensuelle dans le trafic ou dans les retards ?
7. Les retards varient-ils significativement selon les compagnies ou certaines périodes ?
8. Quels aéroports peuvent être regroupés selon leur volume de trafic et leur taux de retard ?
9. Certains jours particuliers, comme les fêtes nationales ou le Super Bowl, présentent-ils des profils distincts ?

Les réponses sont construites avec des agrégations SQL, des indicateurs robustes, des tests statistiques et des segmentations. Elles peuvent ensuite être consultées dans Streamlit.

## Parcours des données

Le projet suit une architecture en couches. Chaque couche a une responsabilité précise :

| Couche | Contenu | Traitements réalisés |
|---|---|---|
| Bronze | Copies proches des données sources | Ingestion HDFS, ajout des métadonnées, format Delta |
| Silver | Données nettoyées et jointes | Typage, gestion des valeurs manquantes, doublons, clés IATA et jointures |
| Gold | Résultats agrégés et prêts à analyser | Classement, Pareto, évolution mensuelle, statistiques quotidiennes et segmentation |

Le parcours du vol dans la plateforme est le suivant :

```text
Fichier CSV
  -> stockage dans HDFS
  -> lecture avec PySpark
  -> table Delta Bronze
  -> nettoyage et jointures
  -> table Delta Silver
  -> agrégations, statistiques et clustering
  -> tables Delta Gold
  -> consultation dans Streamlit
```

Un vol du fichier `flights.csv` est donc enrichi par son nom de compagnie depuis `airlines.csv`, ses informations d'aéroport depuis `airports.csv`, et les descriptions d'annulation depuis `cancellation_codes.csv`. L'ensemble forme une vue analytique plus lisible que les quatre fichiers bruts séparés.

---

## Objectifs du projet

Ce projet met en pratique une chaîne complète de traitement des données :

1. stocker des fichiers CSV bruts dans un cluster HDFS distribué ;
2. ingérer les données dans une couche Bronze avec Delta Lake ;
3. nettoyer, enrichir et joindre les sources pour produire la couche Silver ;
4. construire des agrégations métier et des tables statistiques dans la couche Gold ;
5. appliquer des fonctions de fenêtrage, des tests statistiques et un clustering ;
6. visualiser les indicateurs dans une application Streamlit ;
7. valider la tolérance aux pannes d'un cluster HDFS à trois DataNodes.

L'objectif métier est d'identifier les facteurs associés aux retards : compagnie aérienne, aéroport, heure de départ, mois, distance, annulation et causes déclarées.

---

## Architecture

```mermaid
flowchart LR
    CSV["CSV locaux<br/>data_raw/"] --> B["Bronze<br/>/lakehouse/bronze"]
    B --> C["Nettoyage<br/>Jointures<br/>Qualité"]
    C --> S["Silver<br/>/lakehouse/silver"]
    S --> G["Gold<br/>/lakehouse/gold"]
    G --> DASH["Dashboard<br/>Streamlit :8501"]
    S --> DASH

    subgraph HDFS["HDFS — 1 NameNode + 3 DataNodes"]
        NN["NameNode :9870 / :9000"]
        DN1["DataNode 1"]
        DN2["DataNode 2"]
        DN3["DataNode 3"]
    end

    B -.-> HDFS
    S -.-> HDFS
    G -.-> HDFS
```

La stack Docker contient :

| Composant | Rôle |
|---|---|
| NameNode | Métadonnées HDFS, espace de noms et localisation des blocs |
| 3 DataNodes | Stockage réparti des données, réplication à deux copies |
| Spark / JupyterLab | Calcul distribué, notebooks et kernel PySpark |
| Delta Lake | Transactions ACID, `_delta_log`, MERGE, historique et Time Travel |
| Streamlit | Tableau de bord interactif |

### Configuration HDFS

- taille des blocs : **16 Mo** ;
- facteur de réplication : **2** ;
- espace de stockage : `/lakehouse/bronze`, `/lakehouse/silver`, `/lakehouse/gold` ;
- magasin Spark : `/lakehouse/warehouse` ;
- URI du système de fichiers : `hdfs://namenode:9000`.

La taille réduite des blocs permet d'observer plus clairement la répartition du fichier `flights.csv` entre plusieurs DataNodes.

---

## Sources de données

Les données utilisées dans ce projet sont placées dans `data_raw/`.

| Fichier | Contenu | Utilisation principale |
|---|---|---|
| `flights.csv` | Vols américains de 2015 : horaires, retards, annulations et causes déclarées | Table centrale des faits |
| `airlines.csv` | Codes IATA et noms complets des compagnies | Enrichissement des compagnies |
| `airports.csv` | Codes, noms, villes, États, coordonnées des aéroports | Enrichissement géographique |
| `cancellation_codes.csv` | Description des motifs d'annulation | Lecture des annulations |

`flights.csv` fournit notamment :

- année, mois, jour et jour de semaine ;
- compagnie et numéro de vol ;
- aéroports de départ et d'arrivée ;
- horaires programmés et réels ;
- retard au départ et à l'arrivée ;
- distance parcourue ;
- annulation et motif ;
- minutes attribuées aux causes de retard : compagnie, système aérien, sécurité, retard précédent et météo.

Les colonnes dédiées aux causes représentent des **causes déclarées par les données aériennes**. Elles ne constituent pas une observation météorologique de température, vent ou précipitations.

---

## Travail réalisé dans les notebooks

Les quatre notebooks décrivent une progression d'ingénierie des données vers l'analyse décisionnelle :

```mermaid
flowchart LR
    J1["J1 — HDFS & Bronze"] --> J2["J2 — Nettoyage & Silver"]
    J2 --> J3["J3 — SQL & Gold"]
    J3 --> J4["J4 — Statistiques & Dashboard"]
```

### Traité dans le notebook J1

- copie des fichiers bruts vers HDFS ;
- lecture de la configuration Spark/HDFS ;
- inspection des blocs de 16 Mo ;
- observation de la localisation des données ;
- démarrage et arrêt d'un DataNode ;
- vérification de la réplication et de l'auto-réparation ;
- création des tables Delta Bronze.

### Traité dans le notebook J2

- chargement et diagnostic des tables Bronze ;
- contrôle des valeurs manquantes et des doublons ;
- typage des colonnes ;
- harmonisation des clés IATA ;
- jointures avec les compagnies, les aéroports et les motifs d'annulation ;
- Broadcast Hash Join et Sort Merge Join ;
- création de `flights_enriched` dans la couche Silver ;
- exploration des garanties ACID, du `_delta_log`, du MERGE et du Time Travel ;
- analyse exploratoire des distributions et des retards.

### Traité dans le notebook J3

- comparaison moyenne / médiane ;
- calcul du skewness ;
- écart interquartile ;
- classement des compagnies ;
- courbe cumulée de type Pareto ;
- évolution mensuelle avec `LAG()` ;
- agrégations SQL Gold ;
- analyse des jours fériés et du Super Bowl ;
- analyse horaire et quotidienne ;
- compaction des tables Delta avec `OPTIMIZE`.

Les notebooks J1 et J2 intègrent déjà les observations horaires [NOAA ISD-Lite](https://noaa-isd-pds.s3.amazonaws.com/isd-lite/isd-lite-format.txt) de 2015 : elles sont associées dans Silver à la station proche de l'aéroport de départ et à l'heure programmée du vol. Ces relevés comprennent notamment la température, le vent, la pression et les précipitations. Ils sont disponibles pour l'analyse, mais ne sont pas encore représentés dans les graphiques du tableau de bord. Les analyses Gold qui utilisent `weather_delay` s'appuient, elles, sur la cause de retard déclarée dans le jeu de vols, et non sur les observations NOAA.

### Traité dans le notebook J4

- tests Mann-Whitney U ;
- test Kruskal-Wallis ;
- corrélation de Spearman ;
- standardisation des variables ;
- clustering K-Means ;
- segmentation des aéroports ;
- écriture des résultats dans les tables Gold ;
- restitution interactive dans Streamlit.

---

## Aperçu du tableau de bord

### Vue aéroportuaire

![Carte des aéroports](photos/image.png)

La vue aéroportuaire affiche les aéroports sur une carte des États-Unis, les volumes de départ, le taux de retard et les liaisons depuis l'aéroport sélectionné.

### Classement des compagnies

![Comparaison des compagnies](photos/image%20%281%29.png)

Les onglets permettent de comparer :

- le retard médian ;
- la part des vols en retard ;
- la dispersion IQR ;
- les effectifs et les minutes de retard ;
- les écarts entre compagnies.

### Tableau des aéroports

![Classement des aéroports](photos/image%20%284%29.png)

Le tableau présente les aéroports les plus fréquents ainsi que leur taux de retard, leurs annulations et leur statut opérationnel.

### Vue horaire

![Trafic et retards par heure](photos/image%20%287%29.png)

Cette vue montre le nombre de départs par heure et la part des vols dont le départ est déclaré en retard.

### Vue temps

![Évolution annuelle des retards](photos/image%20%2810%29.png)

L'onglet temporel compare le taux de retard quotidien avec les principaux événements sélectionnés dans le projet.

### Galerie complète

D'autres captures de résultats sont disponibles dans le dossier [`photos/`](photos/) :

- [image.png](photos/image.png)
- [image (1).png](photos/image%20%281%29.png)
- [image (2).png](photos/image%20%282%29.png)
- [image (3).png](photos/image%20%283%29.png)
- [image (4).png](photos/image%20%284%29.png)
- [image (5).png](photos/image%20%285%29.png)
- [image (6).png](photos/image%20%286%29.png)
- [image (7).png](photos/image%20%287%29.png)
- [image (8).png](photos/image%20%288%29.png)
- [image (9).png](photos/image%20%289%29.png)
- [image (10).png](photos/image%20%2810%29.png)
- [image (11).png](photos/image%20%2811%29.png)
- [image (12).png](photos/image%20%2812%29.png)
- [image (13).png](photos/image%20%2813%29.png)

---

## Prérequis

- Docker Desktop ou Docker Engine ;
- Docker Compose ;
- 8 Go de RAM recommandés ;
- 10 à 20 Go d'espace disque disponibles ;
- ports locaux disponibles : `8501`, `8888`, `9000`, `9870` ;
- pour VS Code : extension Jupyter ou Dev Containers, facultatif.

Versions principales du projet :

- Hadoop HDFS 3.5 ;
- PySpark 4.2 ;
- Delta Spark 4.4 ;
- JupyterLab 4.6 ;
- Streamlit ;
- Python 3.15 dans l'image workspace.

Vérifiez Docker :

```bash
docker version
docker compose version
```

---

## Installation et démarrage

### Option recommandée : Docker Compose

Depuis la racine du dépôt :

```bash
docker compose up -d --build
```

Attendez que les trois DataNodes soient enregistrés puis ouvrez :

| Service | Adresse |
|---|---|
| Tableau de bord | http://localhost:8501 |
| JupyterLab | http://localhost:8888 |
| HDFS NameNode | http://localhost:9870 |
| Spark Web UI | http://localhost:4040 |

Le token JupyterLab est :

```text
bigdata
```

### Avec `mise` et `go-task`

Si `mise` est installé :

```bash
mise trust
mise install
task up
```

`task up` construit les images, démarre les services et attend que HDFS, JupyterLab et Streamlit soient prêts.

### Arrêt

Conserver les données HDFS :

```bash
docker compose down
```

Ou avec Task :

```bash
task down
```

Supprimer les volumes HDFS et repartir d'une installation vide :

```bash
docker compose down -v --remove-orphans
```

Équivalent Task :

```bash
task clean
```

---

## Utilisation des notebooks

Ouvrez JupyterLab sur http://localhost:8888 avec le token `bigdata`, puis exécutez les notebooks dans cet ordre :

1. [J1_HDFS_Ingestion_Bronze.ipynb](notebooks/J1_HDFS_Ingestion_Bronze.ipynb)
2. [J2_Spark_Delta_Silver.ipynb](notebooks/J2_Spark_Delta_Silver.ipynb)
3. [J3_Analytics_SQL_Gold.ipynb](notebooks/J3_Analytics_SQL_Gold.ipynb)
4. [J4_Stats_Segmentation_Dashboard.ipynb](notebooks/J4_Stats_Segmentation_Dashboard.ipynb)

Dans Jupyter :

1. ouvrez `J1_HDFS_Ingestion_Bronze.ipynb` ;
2. exécutez toutes les cellules dans l'ordre ;
3. vérifiez les dossiers Bronze ;
4. poursuivez avec J2, J3 puis J4 ;
5. ouvrez ou rechargez http://localhost:8501.

Le Spark UI devient disponible sur http://localhost:4040 lorsqu'une SparkSession est active.

---

## Test de panne HDFS

Arrêter le second DataNode :

```bash
docker stop datanode2
```

Avec Task :

```bash
task hdfs:crash-dn2
```

Attendez environ 50 secondes, puis consultez http://localhost:9870.

Le NameNode doit détecter la perte du DataNode et répliquer les blocs sous-répliqués sur les nœuds disponibles. Lorsque le nœud est redémarré :

```bash
docker start datanode2
```

Ou :

```bash
task hdfs:restore-dn2
```

---

## Tests et validation

Afficher les commandes disponibles :

```bash
task
```

Vérifier HDFS, les trois DataNodes, JupyterLab et Streamlit :

```bash
task test:docker
```

Exécuter un notebook précis :

```bash
task test:j1
task test:j2
task test:j3
task test:j4
```

Exécuter toute la chaîne J1 à J4 :

```bash
task test:notebooks
```

Exécuter toutes les validations :

```bash
task test:all
```

L'état du cluster peut être consulté avec :

```bash
task status
task hdfs:ls
task hdfs:fsck
```

Les notebooks sont exécutés avec `nbconvert` sans modification du fichier source. La sortie est enregistrée dans `/tmp/J*_out.ipynb` dans le conteneur.

---

## Structure du dépôt

```text
.
├── app/
│   └── dashboard.py              # Application Streamlit
├── config/
│   ├── core-site.xml             # Point d'entrée HDFS
│   ├── hdfs-site.xml             # Blocs, réplication et délais
│   └── spark-defaults.conf       # Spark, HDFS et Delta Lake
├── data_raw/
│   ├── airlines.csv
│   ├── airports.csv
│   ├── cancellation_codes.csv
│   └── flights.csv
├── docker/
│   ├── hadoop/
│   │   └── Dockerfile
│   └── workspace/
│       ├── Dockerfile
│       └── requirements.txt
├── notebooks/
│   ├── J1_HDFS_Ingestion_Bronze.ipynb
│   ├── J2_Spark_Delta_Silver.ipynb
│   ├── J3_Analytics_SQL_Gold.ipynb
│   └── J4_Stats_Segmentation_Dashboard.ipynb
├── photos/
├── docker-compose.yml
├── Taskfile.yml
├── mise.toml
├── pyproject.toml
└── README.md
```

---

## Dépannage

### JupyterLab n'est pas accessible

```bash
docker compose ps
docker compose logs spark-jupyter
```

Vérifiez que http://localhost:8888/api répond et utilisez le token `bigdata`.

### Streamlit affiche que les tables Gold sont indisponibles

Exécutez J1, J2, J3 et J4 dans cet ordre. Streamlit lit notamment :

```text
/lakehouse/gold/flights_airline_pareto
/lakehouse/gold/flights_monthly
/lakehouse/gold/flights_airport_segments
```

### Les DataNodes ne passent pas à trois

```bash
docker compose ps
docker compose restart namenode datanode1 datanode2 datanode3
task status
```

Si le problème persiste :

```bash
docker compose logs namenode
docker compose logs datanode1
docker compose logs datanode2
docker compose logs datanode3
```

### Les ports sont déjà utilisés

Identifiez le processus qui utilise le port concerné, puis modifiez le `ports` correspondant dans `docker-compose.yml` ou arrêtez le service en conflit.

### Relancer proprement l'environnement

Si les anciennes données ou volumes provoquent des erreurs :

```bash
docker compose down -v --remove-orphans
docker compose up -d --build
task test:docker
```
