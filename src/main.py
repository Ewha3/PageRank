"""Run PageRank, personalized PageRank, and the PPR/PR comparison."""

from pyspark.sql import functions as F

from load import build_parser, with_loaded_links
from pagerank import (
    page_rank,
    page_rank_comparison,
    personalized_page_rank,
)


def main(argv=None):
    parser = build_parser()
    parser.description = "Run PageRank on a WikiLinkGraphs snapshot."
    parser.add_argument(
        "--algorithm",
        choices=("all", "pagerank", "ppr"),
        default="all",
        help="Calculate both algorithms and their ratio by default",
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=20,
        help="Number of PageRank iterations (default: 20)",
    )
    parser.add_argument(
        "--damping-factor",
        type=float,
        default=0.85,
        help="Damping factor in [0, 1] (default: 0.85)",
    )
    parser.add_argument(
        "--source-page-id",
        type=int,
        default=67453,
        help="Personalization page ID for PPR (Nantes: 67453)",
    )
    parser.add_argument(
        "--ratio-min-ppr",
        type=float,
        default=1e-8,
        help="Exclude pages with PPR below this absolute score from the ratio",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=20,
        help="Number of top pages to display (default: 20)",
    )
    parser.add_argument(
        "--num-partitions",
        type=int,
        help="Number of co-partitions and shuffle partitions",
    )
    parser.add_argument(
        "--explain",
        action="store_true",
        help="Print the physical plan for the first iteration of each algorithm",
    )
    args = parser.parse_args(argv)

    if not 0 < args.portion <= 1:
        parser.error("--portion must be greater than 0 and at most 1")
    if args.input_path and args.url:
        parser.error("--input-path cannot be combined with --url")
    if args.iterations < 0:
        parser.error("--iterations must not be negative")
    if not 0 <= args.damping_factor <= 1:
        parser.error("--damping-factor must be between 0 and 1")
    if args.ratio_min_ppr < 0:
        parser.error("--ratio-min-ppr must not be negative")
    if args.top < 1:
        parser.error("--top must be at least 1")
    if args.num_partitions is not None and args.num_partitions < 1:
        parser.error("--num-partitions must be at least 1")

    def run(links, spark):
        cached_rank = None
        if args.algorithm == "all":
            scores = page_rank_comparison(
                links,
                source_page_id=args.source_page_id,
                d=args.damping_factor,
                iterations=args.iterations,
                num_partitions=args.num_partitions,
                explain=args.explain,
            )
        elif args.algorithm == "pagerank":
            cached_rank = page_rank(
                links,
                d=args.damping_factor,
                iterations=args.iterations,
                num_partitions=args.num_partitions,
                explain=args.explain,
            )
            scores = cached_rank.withColumnRenamed("rank", "pagerank").withColumn(
                "ppr", F.lit(None).cast("double")
            )
        else:
            cached_rank = personalized_page_rank(
                links,
                source_page_id=args.source_page_id,
                d=args.damping_factor,
                iterations=args.iterations,
                num_partitions=args.num_partitions,
                explain=args.explain,
            )
            scores = cached_rank.withColumnRenamed("rank", "ppr").withColumn(
                "pagerank", F.lit(None).cast("double")
            )

        try:
            page_titles = (
                links.select(
                    F.col("page_id_from").alias("page_id"),
                    F.col("page_title_from").alias("page_title"),
                )
                .unionByName(
                    links.select(
                        F.col("page_id_to").alias("page_id"),
                        F.col("page_title_to").alias("page_title"),
                    )
                )
                .dropDuplicates(["page_id"])
            )
            if args.algorithm in ("all", "ppr"):
                nantes_title = links.sparkSession.range(1).select(
                    F.lit(args.source_page_id).cast("long").alias("page_id"),
                    F.lit("Nantes").alias("page_title"),
                )
                page_titles = page_titles.unionByName(nantes_title).dropDuplicates(
                    ["page_id"]
                )
            if args.algorithm in ("all", "pagerank"):
                print("TOP_{0}_PAGERANK".format(args.top))
                (
                    scores.where(F.col("pagerank").isNotNull())
                    .join(page_titles, "page_id", "left")
                    .orderBy(F.desc("pagerank"))
                    .show(args.top, truncate=False)
                )
            if args.algorithm in ("all", "ppr"):
                print("TOP_{0}_PPR_NANTES_{1}".format(args.top, args.source_page_id))
                (
                    scores.where(F.col("ppr").isNotNull())
                    .join(page_titles, "page_id", "left")
                    .orderBy(F.desc("ppr"))
                    .show(args.top, truncate=False)
                )
            if args.algorithm == "all":
                print(
                    "TOP_{0}_PPR_PR_RATIO (ppr >= {1})".format(
                        args.top, args.ratio_min_ppr
                    )
                )
                (
                    scores.where(
                        (F.col("ppr") >= args.ratio_min_ppr)
                        & (F.col("pagerank") > 0)
                    )
                    .withColumn("ppr_pr_ratio", F.col("ppr") / F.col("pagerank"))
                    .join(page_titles, "page_id", "left")
                    .orderBy(F.desc("ppr_pr_ratio"))
                    .show(args.top, truncate=False)
                )
        finally:
            scores.unpersist()
            if cached_rank is not None:
                cached_rank.unpersist()

    return with_loaded_links(args, run)


if __name__ == "__main__":
    main()
