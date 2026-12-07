#!/usr/bin/env bash
# Usage: bash src/run_dataproc.sh [WORKER_COUNT] [PORTION] [YEAR] [ALGORITHM]
# Example: bash src/run_dataproc.sh 4 0.1 2018
# WORKER_COUNT excludes the master; Dataproc requires at least two workers.
# WORKER_COUNT must be from 2 to 7 to stay within the 32-vCPU budget.
# ALGORITHM selects pagerank (default), ppr, or comparison (both plus PPR/PR).
set -euo pipefail
# Run from the repository root so the Spark application paths resolve correctly.
cd "$(dirname "$0")/.."

# Read optional positional arguments, using defaults for omitted values.
WORKER_COUNT=${1:-2}
PORTION=${2:-0.1}
YEAR=${3:-2018}
ALGORITHM=${4:-pagerank}
RATIO_MIN_PPR=${RATIO_MIN_PPR:-1e-8}

# Configure the Google Cloud resources and the PageRank run.
PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
REGION=${REGION:-europe-west1}
ITERATIONS=${ITERATIONS:-20}
BUCKET=${BUCKET:-gs://${PROJECT}-pagerank}
MACHINE_TYPE=${MACHINE_TYPE:-e2-standard-4}
PREP_PARTITIONS=${PREP_PARTITIONS:-96}
EXPLAIN=${EXPLAIN:-true}
RUN_ID=$(date +%Y%m%d-%H%M%S)

# Build stable input locations and unique output paths for this run.
DATASET_NAME="enwiki.wikilink_graph.${YEAR}-03-01.csv.gz"
DATASET_URL="https://zenodo.org/records/2539424/files/${DATASET_NAME}?download=1"
SOURCE_PATH="${BUCKET}/source/${DATASET_NAME}"
PREPARED_DATA_PATH="${BUCKET}/prepared/${YEAR}/${RUN_ID}"
DATASET_FILE=

# Track the active cluster so the exit handler can remove it after failures.
CLUSTER=
CLUSTER_CREATED=false

# Clean up the active Dataproc cluster and local download on success or error.
cleanup() {
  local status=$?
  trap - EXIT
  if [[ "$CLUSTER_CREATED" == true ]]; then
    echo "Deleting Dataproc cluster ${CLUSTER}..."
    gcloud dataproc clusters delete "$CLUSTER" \
      --region="$REGION" --project="$PROJECT" --quiet ||
      echo "Delete ${CLUSTER} manually in Dataproc > Clusters." >&2
  fi
  if [[ -n "$DATASET_FILE" ]]; then
    rm -f "$DATASET_FILE"
  fi
  exit "$status"
}
trap cleanup EXIT

# Fail early when the cloud project or requested sampling parameters are invalid.
if [[ -z "$PROJECT" || "$PROJECT" == "(unset)" ]]; then
  echo "Set PROJECT or run: gcloud config set project PROJECT_ID" >&2
  exit 1
fi
if ! [[ "$WORKER_COUNT" =~ ^[2-7]$ ]]; then
  echo "WORKER_COUNT must be an integer from 2 to 7 (plus one master; maximum 32 vCPU)." >&2
  exit 1
fi
if [[ "$MACHINE_TYPE" != "e2-standard-4" ]]; then
  echo "MACHINE_TYPE is fixed to e2-standard-4 to preserve the benchmark hardware." >&2
  exit 1
fi
TOTAL_NODES=$((WORKER_COUNT + 1))
if ! awk -v portion="$PORTION" 'BEGIN { exit !(portion > 0 && portion <= 1) }'; then
  echo "PORTION must be greater than 0 and at most 1." >&2
  exit 1
fi
if [[ "$PREP_PARTITIONS" -lt 1 ]]; then
  echo "PREP_PARTITIONS must be at least 1" >&2
  exit 1
fi
if [[ "$ALGORITHM" != "pagerank" && "$ALGORITHM" != "ppr" && "$ALGORITHM" != "comparison" ]]; then
  echo "ALGORITHM must be pagerank, ppr, or comparison." >&2
  exit 1
fi
if ! awk -v threshold="$RATIO_MIN_PPR" 'BEGIN { exit !(threshold >= 0) }'; then
  echo "RATIO_MIN_PPR must be greater than or equal to 0." >&2
  exit 1
fi
if [[ "$EXPLAIN" != "true" && "$EXPLAIN" != "false" ]]; then
  echo "EXPLAIN must be true or false." >&2
  exit 1
fi
EXPLAIN_ARGS=()
if [[ "$EXPLAIN" == "true" ]]; then
  EXPLAIN_ARGS+=(--explain)
fi
MAIN_ALGORITHM=$ALGORITHM
if [[ "$ALGORITHM" == "comparison" ]]; then
  MAIN_ALGORITHM=all
fi

# Enable the required APIs and create the GCS bucket if it does not exist.
echo "### Project: $PROJECT | Region: $REGION | Bucket: $BUCKET"
gcloud services enable dataproc.googleapis.com storage.googleapis.com \
  --project="$PROJECT"
if ! gcloud storage buckets describe "$BUCKET" --project="$PROJECT" >/dev/null 2>&1; then
  gcloud storage buckets create "$BUCKET" \
    --location="$REGION" --project="$PROJECT"
fi

# Reuse the compressed snapshot in GCS, downloading it only when it is missing.
if gcloud storage objects describe "$SOURCE_PATH" --project="$PROJECT" >/dev/null 2>&1; then
  echo "Reusing WikiLinkGraphs ${YEAR} snapshot at ${SOURCE_PATH}."
else
  echo "Downloading WikiLinkGraphs ${YEAR} snapshot..."
  DATASET_FILE=$(mktemp "${TMPDIR:-/tmp}/wikilink_graph_XXXXXX.csv.gz")
  curl --fail --location --retry 3 "$DATASET_URL" --output "$DATASET_FILE"
  gcloud storage cp "$DATASET_FILE" "$SOURCE_PATH"
fi

# Use a temporary Dataproc cluster to read the unsplittable gzip, sample it,
# and write parallel uncompressed shards for the benchmark run.
mkdir -p results
PREP_LOG="results/${YEAR}-prepare-${RUN_ID}.log"
CLUSTER="pagerank-prepare-${RUN_ID}"
echo "### Preparing the ${PORTION} sample from ${YEAR} as ${PREP_PARTITIONS} uncompressed shards"
gcloud dataproc clusters create "$CLUSTER" \
  --region="$REGION" --project="$PROJECT" \
  --num-workers="$WORKER_COUNT" \
  --master-machine-type="$MACHINE_TYPE" \
  --worker-machine-type="$MACHINE_TYPE" \
  --master-boot-disk-size=100 \
  --worker-boot-disk-size=100 \
  --image-version=2.2-debian12 \
  --max-idle=30m
CLUSTER_CREATED=true
gcloud dataproc jobs submit pyspark src/prepare_data.py \
  --cluster="$CLUSTER" --region="$REGION" --project="$PROJECT" \
  --py-files=src/load.py \
  -- \
  --input-path "$SOURCE_PATH" \
  --output-path "$PREPARED_DATA_PATH" \
  --portion "$PORTION" \
  --num-partitions "$PREP_PARTITIONS" \
  --seed 42 2>&1 | tee "$PREP_LOG"
gcloud storage cp "$PREP_LOG" "${BUCKET}/results/"
gcloud dataproc clusters delete "$CLUSTER" \
  --region="$REGION" --project="$PROJECT" --quiet
CLUSTER_CREATED=false

# Choose shuffle partitions based on all machines, including the master.
NUM_PARTITIONS=$((TOTAL_NODES * 16))
CLUSTER="pagerank-${WORKER_COUNT}w-${RUN_ID}"
LOG_PATH="results/${YEAR}-${ALGORITHM}-workers-${WORKER_COUNT}-portion-${PORTION}-${RUN_ID}.log"

# Create the requested benchmark cluster with identical master/worker hardware.
echo "### ${WORKER_COUNT} workers: 1 master + ${WORKER_COUNT} workers" \
  "(${TOTAL_NODES} total nodes)"
gcloud dataproc clusters create "$CLUSTER" \
  --region="$REGION" --project="$PROJECT" \
  --num-workers="$WORKER_COUNT" \
  --master-machine-type="$MACHINE_TYPE" \
  --worker-machine-type="$MACHINE_TYPE" \
  --master-boot-disk-size=100 \
  --worker-boot-disk-size=100 \
  --image-version=2.2-debian12 \
  --max-idle=30m
CLUSTER_CREATED=true

# Run the selected calculation and save its output. Comparison maps to main.py's
# combined mode, which prints PageRank, PPR, and the PPR/PR ratio.
gcloud dataproc jobs submit pyspark src/main.py \
  --cluster="$CLUSTER" --region="$REGION" --project="$PROJECT" \
  --py-files=src/load.py,src/pagerank.py \
  -- \
  --input-path "$PREPARED_DATA_PATH" \
  --portion 1 \
  --iterations "$ITERATIONS" \
  --algorithm "$MAIN_ALGORITHM" \
  --source-page-id 67453 \
  --num-partitions "$NUM_PARTITIONS" \
  --ratio-min-ppr "$RATIO_MIN_PPR" \
  "${EXPLAIN_ARGS[@]}" \
  2>&1 | tee "$LOG_PATH"

# Copy the benchmark log to GCS, remove the cluster, and report the log location.
gcloud storage cp "$LOG_PATH" "${BUCKET}/results/"
gcloud dataproc clusters delete "$CLUSTER" \
  --region="$REGION" --project="$PROJECT" --quiet
CLUSTER_CREATED=false

echo "${ALGORITHM} benchmark log: ${LOG_PATH} (${BUCKET}/results/)"
