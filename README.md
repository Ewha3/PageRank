# PageRank Wikipedia avec PySpark

## Groupe et rendu

- Membres : Arthur CHEVREUX, Ewen HAMONO

## Spécifications et algorithmes

Les calculs sont faits avec les DataFrames PySpark, sans RDD ni GraphFrames.
L’ensemble des sommets est formé des identifiants source et cible présents dans
les liens. Les liens sortants déterminent le degré de sortie, et les pages sans
lien sortant sont conservées.

À chaque itération :

```text
r(p) = (1 - d) * v(p) + d * (somme(r(u) / deg(u), u -> p) + v(p) * D)
```

où `D` est la masse des pages sans lien sortant. Le calcul classique utilise
`v(p)=1/N`; le PPR utilise `v(Nantes)=1` et `v(p)=0` ailleurs. Le départ est
`r=v`, `d=0.85` et le nombre d’itérations par défaut est 20. Le programme
contrôle que la somme des scores vaut 1 (tolérance `1e-6`).

Le rapport `PPR/PR` est calculé pour les deux scores du même graphe. Par défaut,
les pages avec `PPR < 1e-8` sont exclues du classement du rapport : leur
probabilité individuelle est inférieure à un cent-millionième de la masse
totale et le quotient pourrait sinon être dominé par des scores PPR
négligeables. Ce seuil est réglable avec `--ratio-min-ppr`.

## Installation et lancement local

Installez Python et Java, puis toutes les dépendances :

```sh
python -m pip install -r requirements.txt
```

Lancer les deux classements et le rapport sur un échantillon de 10 % :

```sh
python src/main.py --year 2018 --portion 0.1 --master "local[*]" --explain
```

Le PPR seul est aussi disponible avec `--algorithm ppr`. Nantes est l’ID
`67453`. Pour tester le chargement et afficher le début du DataFrame sans faire
les calculs :

```sh
python src/load.py --year 2018 --portion 0.1 --master "local[*]"
```

## Lecture, partitionnement et lignée

Le fichier source `.csv.gz` est non découpable : sa première lecture est donc
faite par un seul lecteur Spark. `src/prepare_data.py` échantillonne une fois le
snapshot, le décompresse et écrit des fichiers TSV non compressés en parallèle
sur GCS (`96` partitions par défaut avec la graine `42`). Il est désormais
possible de réutiliser un jeu de données déjà préparé sur GCS en passant la
variable d'environnement `PREPARED_PATH` à `run_dataproc.sh`, évitant ainsi de
relancer cette étape à chaque test.

Pour le calcul, les arêtes sont redistribuées et triées par source; les scores
sont partitionnés par identifiant de page (`NUM_PARTITIONS = workers * 16`). La
jointure arêtes-scores et la détection des pages pendantes utilisent ces clés
co-partitionnées. La masse pendante est ajoutée sous une clé sentinelle, puis
agrégée avec les contributions par destination : l’agrégation des contributions
produit le shuffle d’itération.

Le plan physique compact est affiché avec `--explain` (mode `simple`) sur la
première itération. L’AQE est désactivée afin que Spark ne modifie pas le
partitionnement entre itérations. Afin d'éviter l'explosion exponentielle de
l'arbre logique Catalyst (*lineage explosion* menant à un `OutOfMemoryError: Java heap space` sur le driver vers la 10e itération), chaque nouveau DataFrame
de rangs tronque sa lignée via `.localCheckpoint(eager=False)` avant d'être
matérialisé avec `.persist()` et de libérer l'itération précédente avec
`.unpersist()`.

Le temps de préparation initial (`DATA_PREPARATION_SECONDS`), le
prétraitement du graphe (`GRAPH_PREPARATION_SECONDS`) et chaque itération
(`PAGERANK_ITERATION_n_SECONDS`, `PPR_ITERATION_n_SECONDS`) sont imprimés dans
les journaux.

## Expériences Dataproc

Dans Google Cloud, activez la facturation, ouvrez Cloud Shell, clonez le dépôt,
puis configurez le projet :

```sh
gcloud auth login
gcloud config set project PROJECT_ID
```

Le compte doit avoir les droits de création Dataproc et de gestion du bucket
Cloud Storage. Dataproc exige au moins deux workers, en plus du master : un
cluster doit donc avoir au minimum **3 nœuds au total** (1 master + 2 workers).
Le premier argument du script (`NODE_COUNT`) correspond au nombre total de nœuds
(le script calcule `WORKERS = NODE_COUNT - 1`). Avec `e2-standard-4` (4 vCPU par
nœud), les configurations testées vont de **3 à 7 nœuds au total** (soit **2 à 6
workers**, consommant de 12 à 28 vCPUs).

```sh
bash src/run_dataproc.sh 5 0.1 2018
```

Les quatre arguments sont facultatifs : leurs valeurs par défaut sont `3`
nœuds (2 workers), une portion de `0.1`, l’année `2018` et l’algorithme
`pagerank`. Le dernier argument choisit `pagerank`, `ppr` ou `comparison`.
`comparison` lance les deux calculs et affiche aussi le classement PPR/PR.
Exemple pour réutiliser un échantillon déjà préparé et lancer le rapport sur
5 nœuds (1 master + 4 workers) :

```sh
PREPARED_PATH=gs://PROJECT_ID-pagerank/prepared/2018/20261204-110359 bash src/run_dataproc.sh 5 0.1 2018 comparison
```

Le script prépare le snapshot choisi sur un cluster temporaire (sauf si
`PREPARED_PATH` est défini), puis exécute le calcul choisi sur **une seule
configuration** de cluster. Le seuil du rapport est réglable avec la variable
`RATIO_MIN_PPR` (défaut `1e-8`). L’option `--explain` est activée par défaut
pour afficher le plan physique de la première itération; définissez
`EXPLAIN=false` pour la désactiver. Le master et chaque worker
utilisent `e2-standard-4` (4 vCPU et 16 Go de RAM par nœud). Le total est donc
`4 × NODE_COUNT` vCPU.

Les clusters sont supprimés automatiquement après l’exécution. Les journaux
sont conservés dans `./results/` et dans
`gs://PROJECT_ID-pagerank/results/`.

Pour comparer les configurations, lancez le script une fois pour chaque taille
de cluster. Pour le bonus 2008, changez le troisième argument :

```sh
bash src/run_dataproc.sh 5 0.1 2008
```

### Résultats des exécutions Google Cloud (échantillon `portion=0.1`, 20 itérations)

Les valeurs ci-dessous proviennent directement des journaux d'exécution Dataproc
sur clusters `e2-standard-4` (`NODE_COUNT` = 1 master + `WORKERS`).

#### 1. Classements Top 20 et validation numérique

Les scores de PageRank obtenus sont déterministes et identiques (à 16 décimales
près) quelle que soit la taille du cluster testée pour une même année.

| Instantané | Nœuds totaux | Workers | Somme des rangs | Top 5 PageRank (score) | Top 20 PPR Nantes | Top 20 PPR/PR | Commentaire |
|---|---:|---:|---|---|---|---|---|
| 2018 | 3 à 7 | 2 à 6 | `0.999999999998` – `1.000000000000` | 1. United States (`0.00132032747246`)<br>2. Animal (`0.00064021334695`)<br>3. Association football (`0.00055360818229`)<br>4. India (`0.00053595265499`)<br>5. World War II (`0.00052250412378`) | Non exécuté (`pagerank` seul) | Non exécuté | Dilution des scores due à la taille du graphe ; domination des grandes catégories taxonomiques et pays. |
| 2008 (bonus) | 3 à 7 | 2 à 6 | `1.000000000000` | 1. United States (`0.00351846873910`)<br>2. 2007 (`0.00146815362938`)<br>3. United Kingdom (`0.00132770702102`)<br>4. 2006 (`0.00127008105146`)<br>5. England (`0.00115152277663`) | Non exécuté (`pagerank` seul) | Non exécuté | Scores 2,66× plus élevés qu'en 2018 (graphe plus petit) ; forte présence des années (`2000`–`2007`, 8 dans le Top 20) liée aux anciennes conventions de liens Wikipédia. |

<details>
<summary><strong>Afficher le détail complet des Top 20 (2018 vs 2008)</strong></summary>

| Rang | Page 2018 (`page_id`) | Score 2018 | Page 2008 (`page_id`) | Score 2008 |
|---:|---|---:|---|---:|
| 1 | United States (`3434750`) | `0.00132032747246` | United States (`3434750`) | `0.00351846873910` |
| 2 | Animal (`11039790`) | `0.00064021334695` | 2007 (`36165`) | `0.00146815362938` |
| 3 | Association football (`10568`) | `0.00055360818229` | United Kingdom (`31717`) | `0.00132770702102` |
| 4 | India (`14533`) | `0.00053595265499` | 2006 (`36164`) | `0.00127008105146` |
| 5 | World War II (`32927`) | `0.00052250412378` | England (`9316`) | `0.00115152277663` |
| 6 | Germany (`11867`) | `0.00051152043834` | Germany (`11867`) | `0.00109494360929` |
| 7 | Canada (`5042916`) | `0.00050210528300` | 2005 (`35984`) | `0.00102774005086` |
| 8 | United Kingdom (`31717`) | `0.00049706182018` | Canada (`5042916`) | `0.00102313432867` |
| 9 | Insect (`23366462`) | `0.00043567227286` | 2004 (`35524`) | `0.00091650973920` |
| 10 | Counties of Iran (`7429807`) | `0.00042331401055` | World War II (`32927`) | `0.00087485299225` |
| 11 | Arthropod (`19827221`) | `0.00041156375126` | Australia (`4689264`) | `0.00086396399749` |
| 12 | England (`9316`) | `0.00040912334806` | English language (`8569916`) | `0.00082119729984` |
| 13 | London (`17867`) | `0.00040622084685` | India (`14533`) | `0.00079844443473` |
| 14 | New York City (`645042`) | `0.00039976519356` | Japan (`15573`) | `0.00076172742575` |
| 15 | Australia (`4689264`) | `0.00039105923544` | Italy (`14532`) | `0.00075612702313` |
| 16 | List of sovereign states (`68253`) | `0.00038493323739` | 2003 (`36163`) | `0.00070014403087` |
| 17 | Italy (`14532`) | `0.00038129054622` | London (`17867`) | `0.00068181309780` |
| 18 | The New York Times (`30680`) | `0.00037519432795` | 2001 (`34551`) | `0.00067154400707` |
| 19 | Japan (`15573`) | `0.00037389829278` | 2002 (`35502`) | `0.00063382317321` |
| 20 | U.S. state (`18618239`) | `0.00036120368166` | 2000 (`34548`) | `0.00061636192921` |

</details>

#### 2. Temps d'exécution et analyse de scalabilité (3 à 7 nœuds totaux)

La préparation initiale du snapshot gzip (`DATA_PREPARATION_SECONDS` via `prepare_data.py` en 96 shards sur 3 nœuds) a pris **436.070 s** pour 2018, puis l'échantillon préparé sur GCS a été réutilisé pour les benchmarks ci-dessous.

| Instantané | Nœuds totaux | Workers | Préparation graphe (s) | Itération 1 (s) | Moy. itérations 2–20 (s/itér.) | Somme 20 itérations (s) | Calcul total (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **2018** | 3 | 2 | 54.635 | 20.720 | 11.036 | 230.408 | 285.043 |
| **2018** | 4 | 3 | 57.824 | 22.625 | 10.669 | 225.331 | 283.155 |
| **2018** | **5** | **4** | **62.094** | **22.926** | **9.872** | **210.493** | **272.587** |
| **2018** | 6 | 5 | 72.412 | 23.345 | 12.236 | 255.837 | 328.249 |
| **2018** | 7 | 6 | 61.609 | 23.817 | 12.878 | 268.508 | 330.117 |
| **2008** | 3 | 2 | 39.515 | 20.706 | 7.141 | 156.379 | 195.894 |
| **2008** | 4 | 3 | 44.794 | 19.705 | 7.096 | 154.525 | 199.319 |
| **2008** | **5** | **4** | **26.888** | **21.857** | **6.180** | **139.277** | **166.165** |
| **2008** | 6 | 5 | 49.926 | 18.956 | 7.543 | 162.282 | 212.208 |
| **2008** | 7 | 6 | 45.494 | 20.693 | 8.250 | 177.450 | 222.944 |

**Interprétation de la scalabilité :**
- **Optimum à 5 nœuds (1 master + 4 workers) :** Sur les deux jeux de données, le temps d'exécution atteint son minimum à **5 nœuds** (`272.587 s` en 2018, `166.165 s` en 2008), grâce à l'accélération des itérations en mémoire (`9.87 s/itér.` en 2018 et `6.18 s/itér.` en 2008).
- **Dégradation à 6 et 7 nœuds (5 et 6 workers) :** Au-delà de 5 nœuds, l'augmentation proportionnelle du nombre de partitions (`NUM_PARTITIONS`) fragmente trop l'échantillon de 10 %. Le coût fixe d'ordonnancement Spark et la latence réseau des échanges *all-to-all* (*shuffles*) lors de chaque itération dépassent le gain apporté par les cœurs CPU supplémentaires.

### Suppression des ressources

Le script supprime les clusters après les jobs. Si une exécution est
interrompue, ouvrez **Google Cloud Console > Dataproc > Clusters**, sélectionnez
la région utilisée (`europe-west1` par défaut), puis le cluster et **Delete**.
Depuis Cloud Shell :

```sh
gcloud dataproc clusters list --region=europe-west1
gcloud dataproc clusters delete CLUSTER_NAME --region=europe-west1 --project=PROJECT_ID
```

Le bucket et les données restent présents après la suppression des clusters.
Supprimez-les séparément quand ils ne sont plus nécessaires :

```sh
gcloud storage rm --recursive gs://PROJECT_ID-pagerank
```