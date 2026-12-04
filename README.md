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
sur GCS. Chaque invocation de `run_dataproc.sh` relit le snapshot gzip et
recrée l’échantillon avec la graine `42` : comparer 2/4/6 nœuds relance donc
aussi cette étape de préparation à chaque fois.

Pour le calcul, les arêtes sont redistribuées et triées par source; les scores
sont partitionnés par identifiant de page. Le jointure arêtes-scores et la
détection des pages pendantes utilisent ces clés co-partitionnées. La masse
pendante est ajoutée sous une clé sentinelle, puis agrégée avec les
contributions par destination : l’agrégation des contributions produit le
shuffle d’itération. Le plan physique compact est affiché avec `--explain`
(mode `simple`). Dans le script Dataproc, cet affichage est désactivé par défaut
et peut être activé avec `EXPLAIN=true`. L’AQE est désactivée afin que Spark ne modifie pas le
partitionnement entre itérations. Chaque nouveau DataFrame de rangs est
matérialisé avec `persist()` avant que l’ancien soit libéré; le plan imprimé
permet de vérifier le scan du cache et l’absence de shuffles sur les jointures.

Le temps de préparation initial (`DATA_PREPARATION_SECONDS`), le
prétraitement du graphe (`GRAPH_PREPARATION_SECONDS`) et chaque itération
(`PAGERANK_ITERATION_n_SECONDS`, `PPR_ITERATION_n_SECONDS`) sont imprimés dans
les journaux. Vérifiez le plan affiché pour la première itération de
chaque calcul : si la jointure montre un `Exchange`, le résultat ne satisfait
pas l’objectif de partitionnement et il faut conserver ce plan dans le rapport.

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
script est le nombre de workers, hors master. Avec `e2-standard-4` (4 vCPU par
nœud) et une limite de 32 vCPU, toute valeur entière de 2 à 7 workers est
acceptée : cela représente de 3 à 8 nœuds au total.

```sh
bash src/run_dataproc.sh 2 0.1 2018
```

Les quatre arguments sont facultatifs : leurs valeurs par défaut sont `2`
workers, une portion de `0.1`, l’année `2018` et l’algorithme `pagerank`. Le
nombre de workers doit être un entier de `2` à `7`; la portion doit rester dans
`(0, 1]`. Le dernier argument choisit un seul calcul :
`pagerank` ou `ppr`. Exemple pour lancer uniquement le PageRank personnalisé :

```sh
bash src/run_dataproc.sh 4 0.1 2018 ppr
```

Le script prépare le snapshot choisi sur un cluster temporaire, puis exécute
uniquement l’algorithme sélectionné sur **une seule configuration** de cluster.
Le master s’ajoute au nombre de workers et a le même matériel que chaque worker :
`e2-standard-4` (4 vCPU et 16 Go de RAM par nœud). Le total est donc
`4 × (workers + 1)` vCPU : 12 vCPU au minimum et 32 au maximum.

Les clusters sont supprimés automatiquement après l’exécution. Les journaux
sont conservés dans `./results/` et dans
`gs://PROJECT_ID-pagerank/results/`.

Pour comparer les configurations, lancez le script une fois pour chaque nombre
de workers. Pour le bonus 2008, changez le troisième argument :

```sh
bash src/run_dataproc.sh 4 0.1 2008
```

### Résultats à compléter après les exécutions Google Cloud

Les résultats numériques et les temps réels ne sont pas préremplis : ils
doivent provenir des journaux des exécutions, et non de valeurs estimées.

| Instantané | Workers | Nœuds totaux | Top 20 PageRank | Top 20 PPR Nantes | Top 20 PPR/PR | Commentaire |
|---|---:|---:|---|---|---|---|
| 2018 | 2 | 3 | À compléter | À compléter | À compléter | À compléter |
| 2018 | 4 | 5 | À compléter | À compléter | À compléter | À compléter |
| 2018 | 6 | 7 | À compléter | À compléter | À compléter | À compléter |
| 2008 (bonus) | À préciser | À préciser | À compléter | À compléter | À compléter | À compléter |

Les lignes 2/4/6 workers sont des exemples de comparaison; ajoutez une ligne
pour chaque autre taille testée.

| Workers | Nœuds totaux | Préparation gzip/échantillon (s) | Préparation graphe (s) | PageRank (s/itération) | PPR (s/itération) |
|---:|---:|---:|---:|---:|---:|
| 2 | 3 | À compléter | À compléter | À compléter | À compléter |
| 4 | 5 | À compléter | À compléter | À compléter | À compléter |
| 6 | 7 | À compléter | À compléter | À compléter | À compléter |

Si le plan a été généré avec `EXPLAIN=true`, joignez-le sous ce tableau en
vérifiant le nombre de `Exchange` et les jointures arêtes-scores.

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
