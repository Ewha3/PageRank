"""Download WikiLinkGraphs data and load it into a Spark DataFrame."""

import argparse
import os
import tempfile
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType


DATASET_URL = (
    "https://zenodo.org/records/2539424/files/"
    "enwiki.wikilink_graph.{year}-03-01.csv.gz?download=1"
)


def download_dataset(url, download_dir=None):
    """Download a dataset URL to a temporary gzip file and return its path."""
    if download_dir is not None:
        os.makedirs(download_dir, exist_ok=True)
    fd, file_path = tempfile.mkstemp(
        prefix="wikilink_graph_",
        suffix=".csv.gz",
        dir=download_dir,
    )
    download_complete = False
    try:
        with os.fdopen(fd, "wb") as output:
            with urllib.request.urlopen(url, timeout=60) as response:
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    output.write(chunk)
        download_complete = True
    finally:
        if not download_complete:
            os.remove(file_path)
    return file_path


def load(file, part=1.0, seed=42, spark=None):
    """Load the TSV links as a Spark DataFrame, optionally taking a seeded sample."""
    if not 0 < part <= 1:
        raise ValueError("part must be greater than 0 and at most 1")

    schema = StructType(
        [
            StructField("page_id_from", LongType(), nullable=False),
            StructField("page_title_from", StringType(), nullable=False),
            StructField("page_id_to", LongType(), nullable=False),
            StructField("page_title_to", StringType(), nullable=False),
        ]
    )
    if spark is None:
        spark = SparkSession.builder.getOrCreate()

    links = (
        spark.read.option("header", True)
        .option("sep", "\t")
        .schema(schema)
        .csv(file)
    )
    if part < 1:
        links = links.sample(withReplacement=False, fraction=part, seed=seed)
    return links


def build_parser():
    """Build the command-line parser for dataset preparation."""
    parser = argparse.ArgumentParser(
        description="Download WikiLinkGraphs and prepare a sampled Spark DataFrame."
    )
    parser.add_argument(
        "--year",
        type=int,
        choices=(2008, 2018),
        default=2018,
        help="WikiLinkGraphs snapshot year (default: 2018)",
    )
    parser.add_argument("--url", help="Override the Zenodo URL for the dataset")
    parser.add_argument(
        "--input-path",
        help="Existing Spark-readable input path, for example a gs:// URL",
    )
    parser.add_argument(
        "--portion",
        "--part",
        dest="portion",
        type=float,
        default=0.1,
        help="Fraction of links to sample, in (0, 1] (default: 0.1)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Seed for reproducible sampling (default: 42)",
    )
    parser.add_argument(
        "--download-dir",
        help="Temporary download directory (use a path shared by cluster nodes)",
    )
    parser.add_argument(
        "--master",
        help="Optional Spark master URL, for example local[*]",
    )
    return parser


def with_loaded_links(args, process):
    """Load links once, run a callback, then stop Spark and remove any download."""
    if not 0 < args.portion <= 1:
        raise ValueError("portion must be greater than 0 and at most 1")
    if args.input_path and args.url:
        raise ValueError("--input-path cannot be combined with --url")

    download_path = None
    spark = None
    try:
        if args.input_path:
            data_path = args.input_path
        else:
            url = args.url or DATASET_URL.format(year=args.year)
            download_path = download_dataset(url, args.download_dir)
            data_path = download_path

        builder = (
            SparkSession.builder.appName("WikiLinkGraphs-PageRank")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        )
        num_partitions = getattr(args, "num_partitions", None)
        if num_partitions:
            builder = builder.config(
                "spark.sql.shuffle.partitions", str(num_partitions)
            )
        if args.master:
            builder = builder.master(args.master)
        spark = builder.getOrCreate()
        if num_partitions is None:
            num_partitions = max(1, spark.sparkContext.defaultParallelism)
        spark.conf.set("spark.sql.shuffle.partitions", str(num_partitions))
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

        links = load(data_path, part=args.portion, seed=args.seed, spark=spark)
        return process(links, spark)
    finally:
        try:
            if spark is not None:
                spark.stop()
        finally:
            if download_path is not None:
                os.remove(download_path)


def _show_preview(links, spark):
    print("Aperçu des cinq premières lignes :")
    links.show(5, truncate=False)
    row_count = links.count()
    print("Loaded {0} links.".format(row_count))
    return row_count


def main(argv=None):
    """Download or read a snapshot and display the DataFrame head."""
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return with_loaded_links(args, _show_preview)
    except ValueError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
