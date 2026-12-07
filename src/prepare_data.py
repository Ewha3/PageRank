"""Split the sampled compressed graph into parallel Spark-readable files."""

import time

from load import build_parser, with_loaded_links


def main(argv=None):
    parser = build_parser()
    parser.description = "Prepare a sampled WikiLinkGraphs snapshot for PageRank."
    parser.add_argument("--output-path", required=True, help="Output GCS directory")
    parser.add_argument(
        "--num-partitions",
        type=int,
        required=True,
        help="Number of uncompressed output files to write",
    )
    args = parser.parse_args(argv)
    if not args.input_path:
        parser.error("--input-path is required for preparation")
    if args.url:
        parser.error("--url cannot be combined with --input-path")
    if args.num_partitions < 1:
        parser.error("--num-partitions must be at least 1")
    if not 0 < args.portion <= 1:
        parser.error("--portion must be greater than 0 and at most 1")

    def split_graph(links, spark):
        started = time.perf_counter()
        (
            links.repartition(args.num_partitions, "page_id_from")
            .sortWithinPartitions("page_id_from")
            .write.mode("overwrite")
            .option("header", True)
            .option("sep", "\t")
            .csv(args.output_path)
        )
        print(
            "DATA_PREPARATION_SECONDS={0:.3f}".format(
                time.perf_counter() - started
            )
        )
        print("PREPARED_DATA_PATH={0}".format(args.output_path))
        return args.output_path

    try:
        return with_loaded_links(args, split_graph)
    except ValueError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
