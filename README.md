# PageRank Wikipedia 2026-2027

XMS3IU020 - Gestion des données distribuées à large échelle

Arthur CHEVREUX, Ewen HAMONO - M2 ATAL


## Spécifications et algorithmes

Les calculs sont faits avec les DataFrames PySpark.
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
probabilité individuelle est trop basse et le quotient pourrait être dominé par des scores PPR
négligeables. Ce seuil est réglable avec `--ratio-min-ppr`.

## Lecture, partitionnement et lignée

L'archive `.csv.gz` ne peut pas être lue en parallèle : Spark la lit donc avec
un seul lecteur. Le script conserve l'archive dans un bucket GCS; aux lancements
suivants, il la relit depuis ce bucket sans la télécharger de nouveau.
`src/prepare_data.py` extrait ensuite l'échantillon demandé et l'écrit en
fichiers TSV non compressés répartis sur GCS (`96` partitions par défaut, avec
la graine `42`). Ces fichiers servent au calcul dans le même lancement et sont
recréés au lancement suivant.

Pour le calcul, les arêtes sont redistribuées et triées par source; les scores
sont partitionnés par identifiant de page (`NUM_PARTITIONS = workers * 16`). La
jointure arêtes-scores et la détection des pages pendantes utilisent ces clés
co-partitionnées.

Le plan physique est affiché avec `--explain` (mode `simple`) sur la première
itération. Extrait du plan réel de l'exécution 2018 à 6 workers
([log complet](./results/2018-comparison-workers-6-portion-1-20261207-100651.log)) :

```text
*(9) HashAggregate(keys=[page_id#491L], functions=[sum(contribution#492)])
+- Exchange hashpartitioning(page_id#491L, 112), ENSURE_REQUIREMENTS
   +- *(8) HashAggregate(keys=[page_id#491L], functions=[partial_sum(contribution#492)])
      +- Union
         :- Project [destination#9L AS page_id#491L, rank#380 / out_degree#14L AS contribution#492]
         :  +- SortMergeJoin [page_id#118L], [source#8L], Inner
         :     :- Sort [page_id#118L ASC NULLS FIRST]
         :     :  +- InMemoryTableScan [page_id#118L, rank#380]
         :     +- InMemoryTableScan [source#8L, destination#9L, out_degree#14L]
         :- Project [page_id#118L, 0.0 AS contribution#495]
         :  +- InMemoryTableScan [page_id#118L]
         +- Project [-1 AS page_id#477L, rank#506 AS contribution#478]
            +- SortMergeJoin [page_id#505L], [source#8L], LeftAnti
               :- Scan ExistingRDD[page_id#505L,rank#506]
               +- InMemoryTableScan [source#8L]
```

Le seul `Exchange` de l'itération est celui qui redistribue les contributions
par page de destination avant leur agrégation. Les jointures rangs/arêtes et
rangs/pages pendantes n'introduisent pas d'`Exchange` dans l'itération : leurs
entrées sont co-partitionnées. Le plan complet contient aussi des `Exchange`
dans les plans internes des `InMemoryRelation`; ils correspondent à la
préparation du graphe, matérialisée avant les itérations, et non à des shuffles
répétés à chaque tour.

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
Cloud Storage. Le sujet demande des clusters de 2, 4 et 6 nœuds. Dataproc
n'accepte pas un cluster avec seulement 1 master + 1 worker : nous avons
donc utilisé 1 master + le nombre demandé de workers, soit 3, 5 et 7 nœuds
au total pour les configurations 2, 4 et 6. Le premier argument du script
(`WORKER_COUNT`) désigne les workers, sans compter le master. Avec `e2-standard-4` (4 vCPU par
nœud), la limite de 32 vCPU est respectée.

```sh
bash src/run_dataproc.sh 5 1.0 2018
```

Les quatre arguments sont facultatifs : leurs valeurs par défaut sont `2`
workers (3 nœuds au total), une portion de `0.1`, l’année `2018` et l’algorithme
`pagerank`. Le dernier argument choisit `pagerank`, `ppr` ou `comparison`.
`comparison` lance les deux calculs et affiche aussi le classement PPR/PR.
Exemple pour lancer les deux calculs et le rapport sur 4 workers (1 master + 4
workers, soit 5 nœuds au total) :

```sh
bash src/run_dataproc.sh 4 1.0 2018 comparison
```

Le script prépare le snapshot choisi sur un cluster temporaire, puis exécute le
calcul choisi sur **une seule configuration** de cluster. Le seuil du rapport
est réglable avec la variable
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
bash src/run_dataproc.sh 4 1.0 2008
```

### Résultats des exécutions Google Cloud

Les classements récents utilisent les instantanés complets (`portion=1.0`) et
20 itérations. Les calculs ont été exécutés sur des clusters `e2-standard-4` (`NODE_COUNT` = 1 master + `WORKERS`).

#### 1. Classements complets

Le classement 2018 provient de l'exécution `comparison` à 6 workers, qui calcule
PageRank, PPR depuis Nantes (`page_id=67453`) et le rapport PPR/PR. Le classement
PageRank 2008 provient de l'exécution à 6 workers. Les sommes des scores valent
`1.0` dans les deux cas.

| Instantané | Workers | Somme des rangs | Top 5 PageRank (score) | Top 5 PPR Nantes (score) | Top 5 PPR/PR (ratio) |
|---|---:|---|---|---|---|
| 2018 | 6 | `1.000000000000` | United States (`0.00141488329493`), World War II (`0.000655100887725`), United Kingdom (`0.000618781717648`), Germany (`0.000557521686340`), The New York Times (`0.000527306437957`) | Nantes (`0.152199469919`), Departments of France (`0.00190914550707`), Communes of France (`0.00169093231053`), Paris (`0.00122190766034`), World War II (`0.00106060517552`) | Nantes (`14066.49`), Château des Ducs de Bretagne (`8275.60`), Ile de Nantes (`8275.60`), Brittany (region) (`8275.60`), West France (`7851.29`) |
| 2008 (bonus) | 6 | `1.000000000000` | United States (`0.00349879027990`), United Kingdom (`0.00141233775915`), 2007 (`0.00129392051845`), Germany (`0.00119909448783`), 2006 (`0.00118278857431`) | Non exécuté | Non exécuté |

Les tableaux détaillés des quatre classements sont fournis dans les dépliants
ci-dessous. Le rapport PPR/PR est trié par ratio décroissant et exclut les
pages dont le PPR est inférieur à `1e-8`.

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

**Interprétation des classements :** en 2018, les États-Unis arrivent en tête
du PageRank classique (`0.001415`) : c'est l'entité la plus centrale du graphe. 
Le PPR brut place Nantes très nettement en tête, mais les
places suivantes mêlent des éléments qui lui sont liés à des pages globalement centrales comme Paris et la Seconde Guerre
mondiale. Le rapport PPR/PR fait davantage ressortir les pages spécifiques à
Nantes (Île de Nantes, Tour Bretagne) en rapportant leur
score local à leur centralité générale. Pour 2008, les pages d'années (2007,
2006, 2005...) sont particulièrement visibles dans le top PageRank, alors
qu'elles ne figurent plus dans le top 20 de 2018.

#### 2. Temps d'exécution (`portion=1.0`, 20 itérations)

Les temps ci-dessous viennent des exécutions complètes dans `results/`. La
préparation des fichiers sur GCS (`DATA_PREPARATION_SECONDS`: lecture,
échantillonnage, repartitionnement et écriture des fichiers TSV) est donnée
séparément de la préparation du graphe et des itérations. Le « calcul total »
additionne la préparation du graphe et les 20 itérations, mais exclut la
préparation des fichiers sur GCS. Les lignes `comparison` à 6 workers partagent
une même préparation des données et un même calcul du graphe pour PageRank et
PPR.

| Instantané | Algorithme | Workers | Nœuds totaux | Préparation fichiers GCS (s) | Préparation graphe (s) | Itération 1 (s) | Moy. itérations 2–20 (s/itér.) | Somme 20 itérations (s) | Calcul total (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2018 | PageRank | 2 | 3 | 674.987 | 141.860 | 52.603 | 51.684 | 1034.599 | 1176.459 |
| 2018 | PageRank | 4 | 5 | 591.554 | 130.384 | 37.139 | 38.266 | 764.193 | 894.577 |
| 2018 | PageRank (`comparison`) | 6 | 7 | 569.081 | 109.456 | 40.059 | 27.067 | 554.335 | 663.791 |
| 2018 | PPR | 2 | 3 | 578.270 | 200.778 | 76.839 | 71.554 | 1436.372 | 1637.150 |
| 2018 | PPR | 4 | 5 | 592.590 | 132.650 | 46.225 | 38.874 | 784.826 | 917.476 |
| 2018 | PPR (`comparison`) | 6 | 7 | 569.081 | 109.456 | 31.209 | 25.528 | 516.248 | 625.704 |
| 2008 | PageRank | 2 | 3 | 219.099 | 63.222 | 21.491 | 12.788 | 264.463 | 327.685 |
| 2008 | PageRank | 4 | 5 | 130.969 | 63.495 | 22.923 | 20.285 | 408.340 | 471.835 |
| 2008 | PageRank | 6 | 7 | 185.318 | 67.420 | 20.564 | 9.964 | 209.885 | 277.305 |

**Interprétation de la scalabilité :**
- **2018 :** Les 6 workers donnent le temps de calcul le plus court pour
  PageRank (`663.791 s`) et PPR (`625.704 s`). Le coût moyen d'une itération
  après la première baisse aussi nettement entre 2 et 6 workers.
- **2008 :** Le meilleur temps mesuré est à 6 workers (`277.305 s`). Le run à
  4 workers est plus lent qu'à 2 (`471.835 s` contre `327.685 s`), ce qui montre
  que l'ajout de workers ne garantit pas une accélération sur chaque exécution.
- Ces mesures couvrent les configurations de 2, 4 et 6 workers (soit 3, 5 et
  7 nœuds au total); elles ne permettent pas de conclure sur une configuration
  intermédiaire ni sur les performances de PPR en 2008.