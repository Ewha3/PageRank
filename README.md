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
l'arbre logique Catalyst (*lineage explosion* menant à un `OutOfMemoryError:
Java heap space` sur le driver vers la 10e itération), chaque nouveau DataFrame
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
cluster doit donc avoir au minimum 3 nœuds au total. Le premier argument du
script est le nombre de workers, hors master (correction de la variable
`WORKERS`). Avec `e2-standard-4` (4 vCPU par nœud) et un quota de 32 vCPU (ou
24 vCPU selon le projet, limitant alors à 5 workers max), les clusters testés
vont de 3 à 7 workers (4 à 8 nœuds au total).

```sh
bash src/run_dataproc.sh 5 0.1 2018
```

Les quatre arguments sont facultatifs : leurs valeurs par défaut sont `2`
workers, une portion de `0.1`, l’année `2018` et l’algorithme `pagerank`. Le
dernier argument choisit un seul calcul : `pagerank` ou `ppr`. Exemple pour
réutiliser un échantillon déjà préparé et lancer uniquement le PageRank
personnalisé :

```sh
PREPARED_PATH=gs://PROJECT_ID-pagerank/prepared/2018/20261204-110359 bash src/run_dataproc.sh 5 0.1 2018 ppr
```

Le script prépare le snapshot choisi sur un cluster temporaire (sauf si
`PREPARED_PATH` est défini), puis exécute uniquement l’algorithme sélectionné
sur **une seule configuration** de cluster. Le master s’ajoute au nombre de
workers et a le même matériel que chaque worker : `e2-standard-4` (4 vCPU et
16 Go de RAM par nœud). Le total est donc `4 × (workers + 1)` vCPU.

Les clusters sont supprimés automatiquement après l’exécution. Les journaux
sont conservés dans `./results/` et dans
`gs://PROJECT_ID-pagerank/results/`.

Pour comparer les configurations, lancez le script une fois pour chaque nombre
de workers. Pour le bonus 2008, changez le troisième argument :

```sh
bash src/run_dataproc.sh 5 0.1 2008
```

### Résultats des exécutions Google Cloud (échantillon `portion=0.1`, 20 itérations)

Les valeurs ci-dessous proviennent directement des journaux d'exécution Dataproc
sur clusters `e2-standard-4` (1 master + `N` workers).

#### 1. Classements Top 20 et validation numérique

| Instantané | Workers | Nœuds totaux | Somme des rangs | Top 5 PageRank (score) | Top 20 PPR Nantes | Top 20 PPR/PR | Commentaire |
|---|---:|---:|---|---|---|---|---|
| **2018** | 3 à 7 | 4 à 8 | `0.999999999998` à `1.000000000000` | 1. **United States** (`0.001320`)<br>2. **Animal** (`0.000640`)<br>3. **Association football** (`0.000554`)<br>4. **India** (`0.000536`)<br>5. **World War II** (`0.000523`) | Non exécuté | Non exécuté | Scores déterministes à $10^{-15}$ près quelle que soit la taille du cluster. Forte présence des catégories taxonomiques (*Animal*, *Insect*, *Arthropod*) et pays. |
| **2008 (bonus)** | 3 à 7 | 4 à 8 | `1.000000000000` | 1. **United States** (`0.003518`)<br>2. **2007** (`0.001468`)<br>3. **United Kingdom** (`0.001328`)<br>4. **2006** (`0.001270`)<br>5. **England** (`0.001152`) | Non exécuté | Non exécuté | Graphe plus petit : concentration des rangs 2,66× plus élevée. 8 années (`2000`–`2007`) figurent dans le Top 20 en raison des anciennes règles de liens internes de Wikipédia. |

**Détail complet des Top 20 PageRank obtenus :**

- **Wikipédia 2018 (échantillon 0.1) :** `United States` (0.001320), `Animal` (0.000640), `Association football` (0.000554), `India` (0.000536), `World War II` (0.000523), `Germany` (0.000512), `Canada` (0.000502), `United Kingdom` (0.000497), `Insect` (0.000436), `Counties of Iran` (0.000423), `Arthropod` (0.000412), `England` (0.000409), `London` (0.000406), `New York City` (0.000400), `Australia` (0.000391), `List of sovereign states` (0.000385), `Italy` (0.000381), `The New York Times` (0.000375), `Japan` (0.000374), `U.S. state` (0.000361).
- **Wikipédia 2008 (échantillon 0.1) :** `United States` (0.003518), `2007` (0.001468), `United Kingdom` (0.001328), `2006` (0.001270), `England` (0.001152), `Germany` (0.001095), `2005` (0.001028), `Canada` (0.001023), `2004` (0.000917), `World War II` (0.000875), `Australia` (0.000864), `English language` (0.000821), `India` (0.000798), `Japan` (0.000762), `Italy` (0.000756), `2003` (0.000700), `London` (0.000682), `2001` (0.000672), `2002` (0.000634), `2000` (0.000616).

#### 2. Temps d'exécution et analyse de scalabilité (2018 vs 2008)

| Instantané | Workers | Nœuds totaux | Préparation gzip/échantillon (s) | Préparation graphe (s) | Itération 1 (s) | Moyenne itér. 2–20 (s/itér.) | Total 20 itérations (s) | Calcul total Prép. + 20 itér. (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **2018** | 3 | 4 | 436.070 *(réutilisé)* | 54.635 | 20.720 | 11.04 | 230.408 | 285.043 |
| **2018** | 4 | 5 | *(réutilisé)* | 57.824 | 22.625 | 10.67 | 225.331 | 283.155 |
| **2018** | **5** | **6** | *(réutilisé)* | 62.094 | 22.926 | **9.87** | **210.493** | **272.587** *(Optimum)* |
| **2018** | 6 | 7 | *(réutilisé)* | 72.412 | 23.345 | 12.24 | 255.837 | 328.249 |
| **2018** | 7 | 8 | *(réutilisé)* | 61.609 | 23.817 | 12.88 | 268.508 | 330.117 |
| **2008** | 3 | 4 | *(réutilisé)* | 39.515 | 20.706 | 7.14 | 156.379 | 195.894 |
| **2008** | 4 | 5 | *(réutilisé)* | 44.794 | 19.705 | 7.10 | 154.525 | 199.319 |
| **2008** | **5** | **6** | *(réutilisé)* | **26.888** | 21.857 | **6.18** | **139.277** | **166.165** *(Optimum)* |
| **2008** | 6 | 7 | *(réutilisé)* | 49.926 | 18.956 | 7.54 | 162.282 | 212.208 |
| **2008** | 7 | 8 | *(réutilisé)* | 45.494 | 20.693 | 8.25 | 177.450 | 222.944 |

**Enseignements clés sur la scalabilité :**
1. **Optimum à 5 workers (6 nœuds) :** Sur les deux jeux de données, le temps total diminue jusqu'à 5 workers (`272.59 s` en 2018, `166.17 s` en 2008), porté par l'accélération des itérations en mémoire (`9.87 s/itér.` en 2018, `6.18 s/itér.` en 2008).
2. **Effet de sur-partitionnement au-delà de 5 workers :** À 6 et 7 workers, `NUM_PARTITIONS` (`workers * 16`, soit `96` à `112` partitions) fragmente trop l'échantillon de 10 %. Le coût fixe d'ordonnancement Spark et la latence des *shuffles* réseau *all-to-all* à chaque itération dépassent le gain CPU, entraînant une hausse du temps d'exécution (+20 % à +34 %).
3. **Impact de la taille du graphe (2008 vs 2018) :** Le graphe 2008 étant nettement moins dense que celui de 2018, son exécution est environ 30 % à 39 % plus rapide selon les configurations.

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