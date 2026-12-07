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

### Résultats des exécutions Google Cloud

Les classements récents utilisent les instantanés complets (`portion=1.0`) et
20 itérations. Les temps de benchmark plus anciens, indiqués séparément,
proviennent d'un échantillon `portion=0.1`. Les calculs ont été exécutés sur des
clusters `e2-standard-4` (`NODE_COUNT` = 1 master + `WORKERS`).

#### 1. Classements complets (`portion=1.0`)

Le classement 2018 provient de l'exécution `comparison` à 6 workers, qui calcule
PageRank, PPR depuis Nantes (`page_id=67453`) et le rapport PPR/PR. Le classement
PageRank 2008 provient de l'exécution à 6 workers. Les sommes des scores valent
`1.0` dans les deux cas.

| Instantané | Workers | Somme des rangs | Top 5 PageRank (score) | Top 5 PPR Nantes (score) | Top 5 PPR/PR (ratio) |
|---|---:|---|---|---|---|
| 2018 | 6 | `1.000000000000` | United States (`0.00141488329493`), World War II (`0.000655100887725`), United Kingdom (`0.000618781717648`), Germany (`0.000557521686340`), The New York Times (`0.000527306437957`) | Nantes (`0.152199469919`), Departments of France (`0.00190914550707`), Communes of France (`0.00169093231053`), Paris (`0.00122190766034`), World War II (`0.00106060517552`) | Nantes (`14066.49`), Château des Ducs de Bretagne (`8275.60`), Ile de Nantes (`8275.60`), Brittany (region) (`8275.60`), West France (`7851.29`) |
| 2008 (bonus) | 6 | `1.000000000000` | United States (`0.00349879027990`), United Kingdom (`0.00141233775915`), 2007 (`0.00129392051845`), Germany (`0.00119909448783`), 2006 (`0.00118278857431`) | Non exécuté | Non exécuté |

Les tableaux détaillés des quatre classements sont fournis ci-dessous. Le rapport
PPR/PR est trié par ratio décroissant et exclut les pages dont le PPR est
inférieur à `1e-8`.

<details>
<summary><strong>PageRank 2018 — Top 20</strong></summary>

| Rang | Page (`page_id`) | PageRank |
|---:|---|---:|
| 1 | United States (`3434750`) | `0.001414883294931834` |
| 2 | World War II (`32927`) | `0.0006551008877245807` |
| 3 | United Kingdom (`31717`) | `0.000618781717648185` |
| 4 | Germany (`11867`) | `0.0005575216863403272` |
| 5 | The New York Times (`30680`) | `0.0005273064379573398` |
| 6 | Association football (`10568`) | `0.0005261077848818749` |
| 7 | List of sovereign states (`68253`) | `0.0005238665105954389` |
| 8 | Race and ethnicity in the United States Census (`273285`) | `0.0005001766668508523` |
| 9 | India (`14533`) | `0.0004917292979757143` |
| 10 | Canada (`5042916`) | `0.00046866032976809367` |
| 11 | New York City (`645042`) | `0.0004433850701017696` |
| 12 | Animal (`11039790`) | `0.0004122546259189385` |
| 13 | Catholic Church (`606848`) | `0.0004094745499291359` |
| 14 | China (`5405`) | `0.00040642734649648716` |
| 15 | Australia (`4689264`) | `0.0003970956273810133` |
| 16 | Italy (`14532`) | `0.000387554410135772` |
| 17 | London (`17867`) | `0.0003850095413511157` |
| 18 | Japan (`15573`) | `0.0003826858376477721` |
| 19 | Russia (`25391`) | `0.000379828210052948` |
| 20 | England (`9316`) | `0.0003797292483501385` |
</details>

<details>
<summary><strong>PPR Nantes 2018 — Top 20</strong></summary>

| Rang | Page (`page_id`) | PPR |
|---:|---|---:|
| 1 | Nantes (`67453`) | `0.15219946991904146` |
| 2 | Departments of France (`38523`) | `0.0019091455070668153` |
| 3 | Communes of France (`410219`) | `0.001690932310527813` |
| 4 | Paris (`22989`) | `0.001221907660337189` |
| 5 | World War II (`32927`) | `0.001060605175523894` |
| 6 | Loire-Atlantique (`90579`) | `0.0010468218599944447` |
| 7 | Loire (`31464821`) | `0.0010395807849559564` |
| 8 | United States (`3434750`) | `0.0010377053333603774` |
| 9 | Brittany (`38748`) | `0.0008417610307571182` |
| 10 | Pays de la Loire (`198748`) | `0.0008362211165606029` |
| 11 | Germany (`11867`) | `0.0008250646251481297` |
| 12 | United Kingdom (`31717`) | `0.0008072891447702879` |
| 13 | Communes of the Loire-Atlantique department (`196444`) | `0.0007648156880243483` |
| 14 | Prefectures in France (`74493`) | `0.000719475847972148` |
| 15 | Italy (`14532`) | `0.0006886994125479661` |
| 16 | Marseille (`40888948`) | `0.0006807944607371804` |
| 17 | Latin (`17730`) | `0.0006647692450459725` |
| 18 | Nantes Metropolis (`1570341`) | `0.0006443723045241578` |
| 19 | French Revolution (`11188`) | `0.0006377830938060923` |
| 20 | Spain (`26667`) | `0.0005994161495415167` |
</details>

<details>
<summary><strong>Rapport PPR/PR 2018 — Top 20</strong></summary>

| Rang | Page (`page_id`) | PPR/PR |
|---:|---|---:|
| 1 | Nantes (`67453`) | `14066.486568923672` |
| 2 | Château des Ducs de Bretagne (`15757179`) | `8275.603835640055` |
| 3 | Ile de Nantes (`34872912`) | `8275.603835640055` |
| 4 | Brittany (region) (`2426951`) | `8275.603835640055` |
| 5 | West France (`18002187`) | `7851.294425422567` |
| 6 | Passage Pommeraye (`3126238`) | `7820.678009512408` |
| 7 | Coupes de France (`41532084`) | `7751.189448587966` |
| 8 | Palais de la Bourse (Nantes) (`27729729`) | `7512.844070167164` |
| 9 | Cantons of Nantes (`54412906`) | `7497.7341492385385` |
| 10 | Paul-Louis Rossi (`24309540`) | `7317.526158080175` |
| 11 | Fouace (`42457253`) | `7118.368458163844` |
| 12 | Île de Nantes (`32688942`) | `6710.9421666126655` |
| 13 | Tour Bretagne (`24437379`) | `6384.733508318131` |
| 14 | Johanna Rolland (`47475651`) | `6230.245892717019` |
| 15 | Order of the Ladies of the Cord (`37841509`) | `6075.492403268122` |
| 16 | Estuaire (biennale) (`11586986`) | `6070.437070728656` |
| 17 | A Little Tour in France (`3379422`) | `5985.7618438599875` |
| 18 | Timeline of Nantes (`45138510`) | `5738.0736102773435` |
| 19 | École de design Nantes Atlantique (`40827317`) | `5250.950438505703` |
| 20 | Piriac-sur-Mer (`15810211`) | `5241.912242000672` |
</details>

<details>
<summary><strong>PageRank 2008 — Top 20</strong></summary>

| Rang | Page (`page_id`) | PageRank |
|---:|---|---:|
| 1 | United States (`3434750`) | `0.003498790279898533` |
| 2 | United Kingdom (`31717`) | `0.0014123377591508228` |
| 3 | 2007 (`36165`) | `0.0012939205184479864` |
| 4 | Germany (`11867`) | `0.0011990944878336198` |
| 5 | 2006 (`36164`) | `0.001182788574312263` |
| 6 | England (`9316`) | `0.0011591447632990305` |
| 7 | Race and ethnicity in the United States Census (`273285`) | `0.0011013419224049261` |
| 8 | Canada (`5042916`) | `0.0010724808316054113` |
| 9 | 2005 (`35984`) | `0.0009907868057497241` |
| 10 | World War II (`32927`) | `0.0009046360327085393` |
| 11 | Australia (`4689264`) | `0.0008280990474918842` |
| 12 | 2004 (`35524`) | `0.0008150962463987495` |
| 13 | Japan (`15573`) | `0.0007995673242995463` |
| 14 | English language (`8569916`) | `0.0007721670478116737` |
| 15 | India (`14533`) | `0.000768721147246079` |
| 16 | Italy (`14532`) | `0.0007220386379553305` |
| 17 | 2003 (`36163`) | `0.0006590795656569591` |
| 18 | London (`17867`) | `0.0006439705923695633` |
| 19 | Spain (`26667`) | `0.0006129410277564823` |
| 20 | 2001 (`34551`) | `0.0006031943727287122` |
</details>

#### 2. Temps d'exécution et analyse de scalabilité (`portion=1.0`, 20 itérations)

Les temps ci-dessous viennent des exécutions complètes dans `results/`. Le
temps total de calcul additionne la préparation du graphe et les 20 itérations;
il n'inclut pas la préparation préalable des fichiers sur GCS. Les lignes
marquées `comparison` utilisent la même exécution combinée à 6 workers pour
PageRank et PPR.

| Instantané | Algorithme | Workers | Préparation graphe (s) | Itération 1 (s) | Moy. itérations 2–20 (s/itér.) | Somme 20 itérations (s) | Calcul total (s) |
|---|---|---:|---:|---:|---:|---:|---:|
| 2018 | PageRank | 2 | 141.860 | 52.603 | 51.684 | 1034.599 | 1176.459 |
| 2018 | PageRank | 4 | 130.384 | 37.139 | 38.266 | 764.193 | 894.577 |
| 2018 | PageRank (`comparison`) | 6 | 109.456 | 40.059 | 27.067 | 554.335 | 663.791 |
| 2018 | PPR | 2 | 200.778 | 76.839 | 71.554 | 1436.372 | 1637.150 |
| 2018 | PPR | 4 | 132.650 | 46.225 | 38.874 | 784.826 | 917.476 |
| 2018 | PPR (`comparison`) | 6 | 109.456 | 31.209 | 25.528 | 516.248 | 625.704 |
| 2008 | PageRank | 2 | 63.222 | 21.491 | 12.788 | 264.463 | 327.685 |
| 2008 | PageRank | 4 | 63.495 | 22.923 | 20.285 | 408.340 | 471.835 |
| 2008 | PageRank | 6 | 67.420 | 20.564 | 9.964 | 209.885 | 277.305 |

**Interprétation de la scalabilité :**
- **2018 :** Les 6 workers donnent le temps de calcul le plus court pour
  PageRank (`663.791 s`) et PPR (`625.704 s`). Le coût moyen d'une itération
  après la première baisse aussi nettement entre 2 et 6 workers.
- **2008 :** Le meilleur temps mesuré est à 6 workers (`277.305 s`). Le run à
  4 workers est plus lent qu'à 2 (`471.835 s` contre `327.685 s`), ce qui montre
  que l'ajout de workers ne garantit pas une accélération sur chaque exécution.
- Ces mesures couvrent uniquement les configurations présentes dans les logs
  complets (`2`, `4` et `6` workers); elles ne permettent pas de conclure sur
  une configuration intermédiaire ni sur les performances de PPR en 2008.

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