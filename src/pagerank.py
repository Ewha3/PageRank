"""PageRank computations over a co-partitioned Spark DataFrame graph."""

import time

from pyspark.sql import functions as F
from pyspark.sql import Window


_DANGLING_MARKER = -1


def _validate_parameters(d, iterations):
    if not 0 <= d <= 1:
        raise ValueError("d must be between 0 and 1")
    if iterations < 0:
        raise ValueError("iterations must not be negative")


class _PreparedGraph:
    def __init__(self, links, num_partitions=None, extra_page_ids=()):
        started = time.perf_counter()
        spark = links.sparkSession
        if num_partitions is None:
            num_partitions = max(1, spark.sparkContext.defaultParallelism)
        if num_partitions < 1:
            raise ValueError("num_partitions must be at least 1")
        spark.conf.set("spark.sql.shuffle.partitions", str(num_partitions))
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        self.num_partitions = num_partitions
        self.edges = None
        self.vertices = None
        prepared = False
        try:
            edges = (
                links.select(
                    F.col("page_id_from").alias("source"),
                    F.col("page_id_to").alias("destination"),
                )
                .where(
                    F.col("source").isNotNull()
                    & F.col("destination").isNotNull()
                )
                .repartition(num_partitions, "source")
                .sortWithinPartitions("source")
                .withColumn(
                    "out_degree",
                    F.count(F.lit(1)).over(Window.partitionBy("source")),
                )
                .persist()
            )
            self.edges = edges
            edges.count()

            vertices = (
                edges.select(F.col("source").alias("page_id"))
                .unionByName(
                    edges.select(F.col("destination").alias("page_id"))
                )
            )
            for page_id in extra_page_ids:
                extra_vertex = spark.range(1).select(
                    F.lit(page_id).cast("long").alias("page_id")
                )
                vertices = vertices.unionByName(extra_vertex)
            vertices = (
                vertices.distinct()
                .repartition(num_partitions, "page_id")
                .persist()
            )
            self.vertices = vertices
            self.vertex_count = vertices.count()
            if self.vertex_count == 0:
                raise ValueError("links must contain at least one edge")
            if vertices.where(F.col("page_id") == _DANGLING_MARKER).limit(1).count():
                raise ValueError("page IDs must not contain -1")
            prepared = True
        finally:
            if not prepared:
                self.close()

        print(
            "GRAPH_PREPARATION_SECONDS={0:.3f}".format(
                time.perf_counter() - started
            )
        )

    def close(self):
        if self.vertices is not None:
            self.vertices.unpersist()
            self.vertices = None
        if self.edges is not None:
            self.edges.unpersist()
            self.edges = None

    def _one_iteration(self, ranks, d, source, explain=False):
        dangling_sources = self.edges.select("source")
        dangling = (
            ranks.alias("r")
            .join(
                dangling_sources.alias("s"),
                F.col("r.page_id") == F.col("s.source"),
                "left_anti",
            )
            .select(
                F.lit(_DANGLING_MARKER).cast("long").alias("page_id"),
                F.col("r.rank").alias("contribution"),
            )
        )

        edge_contributions = (
            ranks.alias("r")
            .join(
                self.edges.alias("e"),
                F.col("r.page_id") == F.col("e.source"),
                "inner",
            )
            .select(
                F.col("e.destination").alias("page_id"),
                (
                    F.col("r.rank") / F.col("e.out_degree")
                ).alias("contribution"),
            )
        )
        zero_contributions = self.vertices.select(
            "page_id", F.lit(0.0).alias("contribution")
        )
        grouped = (
            edge_contributions.unionByName(zero_contributions)
            .unionByName(dangling)
            .groupBy("page_id")
            .agg(F.sum("contribution").alias("incoming_rank"))
            .persist()
        )
        next_ranks = None
        completed = False
        try:
            if explain:
                print("ITERATION_PHYSICAL_PLAN_BEGIN")
                grouped.explain(mode="simple")
                print("ITERATION_PHYSICAL_PLAN_END")
            grouped.count()
            marker = (
                grouped.where(F.col("page_id") == _DANGLING_MARKER)
                .select("incoming_rank")
                .first()
            )
            dangling_mass = marker["incoming_rank"] if marker else 0.0
            if source is None:
                base_rank = (1.0 - d + d * dangling_mass) / self.vertex_count
            else:
                base_rank = F.when(
                    F.col("page_id") == source,
                    F.lit(1.0 - d + d * dangling_mass),
                ).otherwise(F.lit(0.0))

            rank_expression = (
                F.lit(d) * F.coalesce(F.col("incoming_rank"), F.lit(0.0))
                + base_rank
            )
            next_ranks = (
                grouped.where(F.col("page_id") != _DANGLING_MARKER)
                .select("page_id", rank_expression.alias("rank"))
                .localCheckpoint(eager=False)
                .persist()
            )
            next_ranks.count()
            completed = True
            return next_ranks
        finally:
            grouped.unpersist()
            if not completed and next_ranks is not None:
                next_ranks.unpersist()

    def run(self, d, iterations, source=None, label="PageRank", explain=False):
        _validate_parameters(d, iterations)
        if source is not None and (
            self.vertices.where(F.col("page_id") == source).limit(1).count() == 0
        ):
            raise ValueError("source_page_id is not present in the graph")

        if source is None:
            initial_rank = F.lit(1.0 / self.vertex_count)
        else:
            initial_rank = F.when(F.col("page_id") == source, 1.0).otherwise(0.0)
        ranks = self.vertices.select(
            "page_id", initial_rank.alias("rank")
        ).localCheckpoint(eager=False).persist()
        completed = False
        try:
            ranks.count()
            for iteration in range(iterations):
                started = time.perf_counter()
                next_ranks = self._one_iteration(
                    ranks, d, source, explain=explain and iteration == 0
                )
                ranks.unpersist()
                ranks = next_ranks
                print(
                    "{0}_ITERATION_{1}_SECONDS={2:.3f}".format(
                        label.upper(), iteration + 1, time.perf_counter() - started
                    )
                )

            rank_sum = ranks.agg(F.sum("rank").alias("rank_sum")).first()["rank_sum"]
            print("{0}_RANK_SUM={1:.12f}".format(label.upper(), rank_sum))
            if rank_sum is None or abs(rank_sum - 1.0) > 1e-6:
                raise ArithmeticError(
                    "{0} ranks do not sum to 1 (sum={1})".format(label, rank_sum)
                )
            completed = True
            return ranks
        finally:
            if not completed:
                ranks.unpersist()


def page_rank_iteration(ranks, links, d=0.85, num_partitions=None):
    """Compute one classic PageRank iteration over Spark DataFrames."""
    _validate_parameters(d, 0)
    graph = _PreparedGraph(links, num_partitions)
    partitioned_ranks = (
        ranks.repartition(graph.num_partitions, "page_id")
        .sortWithinPartitions("page_id")
        .persist()
    )
    try:
        partitioned_ranks.count()
        return graph._one_iteration(partitioned_ranks, d, source=None)
    finally:
        partitioned_ranks.unpersist()
        graph.close()


def page_rank(links, d=0.85, iterations=20, num_partitions=None, explain=False):
    """Return classic PageRank scores in a DataFrame with ``page_id`` and ``rank``."""
    graph = _PreparedGraph(links, num_partitions)
    try:
        return graph.run(d, iterations, label="PageRank", explain=explain)
    finally:
        graph.close()


def personalized_page_rank(
    links,
    source_page_id=67453,
    d=0.85,
    iterations=20,
    num_partitions=None,
    explain=False,
):
    """Return personalized PageRank scores for one teleportation source."""
    graph = _PreparedGraph(
        links, num_partitions, extra_page_ids=(source_page_id,)
    )
    try:
        return graph.run(
            d,
            iterations,
            source=source_page_id,
            label="PPR",
            explain=explain,
        )
    finally:
        graph.close()


def page_rank_comparison(
    links,
    source_page_id=67453,
    d=0.85,
    iterations=20,
    num_partitions=None,
    explain=False,
):
    """Calculate classic and personalized ranks from one prepared graph."""
    graph = _PreparedGraph(
        links, num_partitions, extra_page_ids=(source_page_id,)
    )
    pagerank_scores = None
    ppr_scores = None
    comparison = None
    keep_comparison = False
    try:
        pagerank_scores = graph.run(
            d, iterations, label="PageRank", explain=explain
        )
        ppr_scores = graph.run(
            d,
            iterations,
            source=source_page_id,
            label="PPR",
            explain=explain,
        )
        comparison = (
            pagerank_scores.alias("pr")
            .join(
                ppr_scores.alias("ppr"),
                F.col("pr.page_id") == F.col("ppr.page_id"),
                "inner",
            )
            .select(
                F.col("pr.page_id").alias("page_id"),
                F.col("pr.rank").alias("pagerank"),
                F.col("ppr.rank").alias("ppr"),
            )
            .persist()
        )
        comparison.count()
        keep_comparison = True
        return comparison
    finally:
        if pagerank_scores is not None:
            pagerank_scores.unpersist()
        if ppr_scores is not None:
            ppr_scores.unpersist()
        if comparison is not None and not keep_comparison:
            comparison.unpersist()
        graph.close()
