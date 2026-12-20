"""Distributed reference implementation. All Spark operations are explicit calls.

Inputs are DataFrames supplied by the caller. No API credentials or cloud paths
are stored here. See docs/methods.md for assumptions and the execution contract.
"""
from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from pyspark.sql import Window, functions as F

from .workflow import context, validate_reply


def build_graph(posts):
    """posts: unique id, type, parent, timestamp, descendants, title."""
    if posts.where(F.col("id").isNull()).limit(1).count() or (
            posts.groupBy("id").count().where("count > 1").limit(1).count()):
        raise ValueError("Graph requires unique, non-null IDs")
    vertices = posts.select("id", "type")
    edges = (posts.where("type = 'comment' AND parent IS NOT NULL")
             .selectExpr("parent AS src", "id AS dst")
             .join(vertices.selectExpr("id AS src"), "src", "left_semi"))
    return GraphFrame(vertices, edges)


def assign_stories(graph, checkpoint_dir, max_depth=3):
    """Pass labels down directed edges and verify connectivity independently."""
    spark = graph.vertices.sparkSession
    spark.sparkContext.setCheckpointDir(checkpoint_dir)
    components = graph.connectedComponents().select("id", "component")
    story = F.col("type") == "story"
    nodes = graph.vertices.select("id", "type", F.when(story, F.col("id")).alias("story_id"),
                                  F.when(story, 0).alias("depth"))
    for _ in range(max_depth + 1):
        msg = GraphFrame(nodes, graph.edges).aggregateMessages(
            F.first(AM.msg, ignorenulls=True).alias("path"),
            sendToDst=F.when(AM.src["depth"] < max_depth, F.struct(
                AM.src["story_id"].alias("root"), (AM.src["depth"] + 1).alias("level"))))
        try:
            nodes = (nodes.join(msg, "id", "left")
                     .select("id", "type", F.coalesce("story_id", "path.root").alias("story_id"),
                             F.coalesce("depth", "path.level").alias("depth"))
                     .checkpoint(eager=True))
        finally:
            msg.unpersist()
    kept = nodes.where("story_id IS NOT NULL")
    roots = components.selectExpr("id AS story_id", "component AS root_component")
    bad = (kept.join(components, "id", "left").join(roots, "story_id", "left")
           .where("component IS NULL OR root_component IS NULL OR component <> root_component"))
    if bad.limit(1).count():
        raise ValueError("Story and comment components differ")
    return kept, components


def sample(posts, kept, seed=42, cap=100, budget=20_000):
    """Choose whole capped threads, stopping before the first over-budget story."""
    if min(cap, budget) <= 0:
        raise ValueError("Expected a positive cap and budget")
    replies = (kept.where("type = 'comment'").join(
        posts.select("id", "parent", "timestamp"), "id"))
    eligible = (posts.where("type = 'story' AND descendants >= 3")
                .where(F.to_date("timestamp") != F.lit("2023-12-25").cast("date"))
                .selectExpr("id AS story_id", "title"))
    w = (Window.orderBy(F.xxhash64("story_id", F.lit(seed)), "story_id")
         .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    chosen = (replies.groupBy("story_id").count().join(eligible, "story_id")
              .withColumn("used", F.least("count", F.lit(cap)))
              .withColumn("running", F.sum("used").over(w)).where(F.col("running") < budget))
    level = Window.partitionBy("story_id").orderBy("depth", "timestamp", "id")
    selected = (replies.join(F.broadcast(chosen.select("story_id")), "story_id", "left_semi")
                .withColumn("rank", F.row_number().over(level)).where(F.col("rank") <= cap))
    return selected, chosen


def pair_counts(selected, labels, task):
    """One provider at a time. labels has one row per cleaned comment_id."""
    if task not in ("tone", "stance"):
        raise ValueError("Unknown annotation task")
    nodes = selected.select("id", "depth").join(
        labels.selectExpr("comment_id AS id", task), "id", "inner")
    edges = selected.where("depth > 1").selectExpr("parent AS src", "id AS dst")
    edges = (edges.join(nodes.selectExpr("id AS src"), "src", "left_semi")
             .join(nodes.selectExpr("id AS dst"), "dst", "left_semi"))
    pairs = GraphFrame(nodes, edges).find("(p)-[]->(c)")
    return (pairs.selectExpr("p.depth AS parent_depth", "c.depth AS child_depth",
                             f"p.{task} AS parent", f"c.{task} AS child")
            .dropna().groupBy("parent_depth", "child_depth", "parent", "child").count())


def annotate_partitioned(rows, make_adapter):
    """Inject a partition-local callable (system, user) -> (JSON string, usage dict).

    Pass only pending rows with comment_id, story_title, depth, parent_text,
    comment_text. Persist a single action before inspecting the result.
    """
    from .workflow import PROMPTS
    system = (PROMPTS / "annotation_v1.txt").read_text(encoding="utf-8")
    template = (PROMPTS / "context.txt").read_text(encoding="utf-8")

    def process(batches):
        import pandas as pd
        submit = make_adapter()
        for batch in batches:
            records = []
            for row in batch.itertuples(index=False):
                user = context(row.story_title, row.depth, row.parent_text, row.comment_text,
                               template=template)
                try:
                    raw, usage = submit(system, user)
                except (TimeoutError, ConnectionError) as exc:
                    records.append((int(row.comment_id), "failed", None, None, type(exc).__name__))
                    continue
                try:
                    result = validate_reply(raw)
                    status, error = "ok", None
                except (TypeError, ValueError) as exc:
                    result, status, error = {}, "failed", type(exc).__name__
                records.append((int(row.comment_id), status, json.dumps(result),
                                json.dumps(usage), error))
            yield pd.DataFrame(records, columns=["comment_id", "status", "result", "usage", "error"])

    schema = "comment_id long, status string, result string, usage string, error string"
    return rows.mapInPandas(process, schema)


def prepare_context(selected, chosen, texts):
    """Use the full text lookup before applying the minimum child length."""
    import html
    import re

    @F.udf("string")
    def clean(value):
        if value is None:
            return None
        plain = html.unescape(re.sub(r"<[^>]+>", " ", value))
        return " ".join(plain.split())

    parents = texts.selectExpr("id AS parent", "text AS parent_raw")
    return (selected.join(texts.select("id", "text"), "id")
            .join(parents, "parent", "left")
            .join(chosen.select("story_id", "title"), "story_id")
            .select(F.col("id").alias("comment_id"), "story_id", "depth",
                    F.col("title").alias("story_title"),
                    F.when(F.col("depth") > 1, clean("parent_raw")).alias("parent_text"),
                    clean("text").alias("comment_text"))
            .where(F.length("comment_text") >= 20))
