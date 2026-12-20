# Data and methods

[Overview](../README.md) · [Technical report](technical_report.pdf) · [Result tables](../results/)

## Population and graph

I queried [bigquery-public-data.hacker_news.full](https://console.cloud.google.com/bigquery?p=bigquery-public-data&d=hacker_news&t=full&page=table) for stories and comments posted from January 1, 2023 through December 31, 2023, using a half-open timestamp interval. The [source queries](query.sql) separate graph metadata from text retrieval. The original run used the Spark BigQuery connector and Cloud Storage Parquet checkpoints.

| Stage | Count | Interpretation |
|---|---:|---|
| Stories | 402,921 | Story vertices, including unavailable items |
| Comments | 4,221,940 | Comment vertices before text cleaning |
| Valid edges | 4,218,822 | Parent and child both exist in the extract |
| Components | 406,039 | 402,921 story roots and 3,118 orphan roots |
| Within three levels of a story | 2,706,997 | 917,397 at depth 1, 994,407 at depth 2 and 795,193 at depth 3 |
| Sampled | 19,948 | Up to 100 replies per selected story |
| Cleaned | 18,627 | 6,761, 7,381 and 4,485 at depths 1, 2 and 3 |
| Labeled pairs | 11,633 | 7,220 from depth 1 to 2 and 4,413 from depth 2 to 3 |

I retained unavailable posts as vertices and dropped edges to parents outside the extract. I checked for multiple parents and compared the observed connected-component count with the forest identity, vertices minus edges. The observed count matched. A component ID identifies a connected set. It does not necessarily identify its story.

Story vertices started at depth zero. I propagated story IDs and depths along outgoing edges for three levels with an extra stability pass. The original run found zero mismatches between the component of a retained comment and its assigned story.

## Sampling and context

Stories needed at least three recorded descendants and a reply in the first three levels. The original study excluded December 25, 2023 as a course sampling rule. This is a specific date exclusion. The source window still includes the rest of December.

I ordered eligible stories by Spark xxhash64 of story ID and seed 42, breaking ties by ID. Each story counted for the smaller of 100 and its retained reply count. The prefix with cumulative count below 20,000 contained 680 stories. Within each story the order was depth, timestamp and ID. This is a level-first selection, with chronological ordering inside each level.

The text join supplied the story title and immediate parent. I removed markup, decoded HTML entities, normalized whitespace and filtered comments shorter than 20 characters. Filtering occurred after the parent text join. A parent could supply context without qualifying for its own prediction.

## Model protocol

The historical provider identifiers were `claude-haiku-5-5` and `gpt-5.4-nano`. I ranked comment IDs with the same hash rule. The first 50 formed the pilot and the next 200 formed the human evaluation set. A further 40 distributed test comments per provider excluded both sets. The pilot and distributed tests contributed 90 accepted V1 outputs per provider to the full run.

- [V1](../prompts/annotation_v1.txt) defines four tone labels, four stance labels and integer confidence from 1 through 5.
- [V2](../prompts/annotation_v2.txt) expands the stance rules. Both models agreed on 44 versus 45 tone labels and 31 versus 29 stance labels under V1 versus V2. Simultaneous agreement fell from 28 to 26. I selected V1 before evaluating the human sample.
- The [user template](../prompts/context.txt) changes the target from the story at depth 1 to the immediate parent at depths 2 and 3. Self-reported confidence is excluded from accuracy and F1.

### Failure recovery

I wrote batch attempts before inspecting the responses. The retry queue excluded committed successes. After ordinary retries, 18,590 Claude and 18,625 GPT outputs were valid. One Claude response contained valid JSON with an extra preamble. The other 36 Claude responses supplied an invalid stance and two GPT responses supplied an invalid tone. Schema-constrained retries resolved all 38. The final table has one accepted result for each model and comment. Spark retries can repeat external work before a commit, so this approach does not guarantee exactly-once API invocation.

| Accepted responses only | Claude | GPT |
|---|---:|---:|
| Input tokens including cached input | 27,532,319 | 16,367,284 |
| Cache reads | 22,246,638 | 0 |
| Cache writes | 6,312 | 0 |
| Output tokens | 529,611 | 369,714 |
| Mean response time, seconds | 0.6648 | 0.6469 |
| 95th percentile, seconds | 0.7774 | 0.8141 |

These measurements exclude rejected requests. Parallel response durations overlap. Token totals alone cannot establish which provider cost less.

## Evaluation and limitations

For each task, accuracy is the diagonal sum divided by the matrix total. Class F1 is twice the true positives divided by human support plus predicted support. Macro F1 averages all four class scores with equal weight. An absent class with zero support and predictions receives zero in this implementation.

I was the only annotator. As a non-native English speaker, I may have interpreted sarcasm and indirect objections differently from another reader. Only four comments received my hostile label. A single changed prediction moves recall for that class by 25 percentage points. The 200 comments provide a descriptive comparison for this sample. They cannot establish a general ranking of models.

A parent with several labeled replies contributes one pair per reply. Stance always refers to the immediate target, so two adjacent disagreement labels can concern different claims. Pair shares are conditional on the predicted parent class. Depth shares include every labeled comment at that level.

## Reproduction boundaries

The [offline analysis](../hnstudy/analysis.py) reconstructs the results from the aggregate inputs below. It cannot independently reconstruct record-level joins, determine which two models were correct on a particular comment, or repeat the original API calls.

| Input in [data/](../data/) | Grain and origin |
|---|---|
| [flow.json](../data/flow.json) | Counts transcribed from saved graph and annotation checks, plus model identifiers |
| [pilot.csv](../data/pilot.csv) | Agreement counts recovered from the 50-item pilot percentages |
| [confusion.csv](../data/confusion.csv) | Human row × predicted column, by model and task, including zero cells |
| [evaluation_by_depth.csv](../data/evaluation_by_depth.csv) | Pairwise matches recovered from the exported unrounded agreement rates and stratum sizes |
| [labels_by_depth.csv](../data/labels_by_depth.csv) | Model label counts at each depth across all cleaned comments |
| [parent_child.csv](../data/parent_child.csv) | Pair counts by model, task, adjacent depth and both predicted labels |
| [usage.csv](../data/usage.csv) | Accepted-response token counts and timing summaries |

The [distributed reference](../hnstudy/spark_pipeline.py) separates data preparation from the provider interface. The original environment used Spark 4.1.2, GraphFrames 0.9.2 for Scala 2.13 and the matching Python package, Pandas and Arrow. The historical SDK versions were anthropic 2.10.0 and openai 3.53.0. No cloud SDK is needed for the notebooks in this repository.

With those Spark dependencies available, distribute the hnstudy package to the executors and supply the two input DataFrames from the source queries. Use a writable checkpoint directory you control. The processing order is:

```python
from hnstudy import spark_pipeline as pipeline

graph = pipeline.build_graph(posts)
kept, components = pipeline.assign_stories(graph, checkpoint_dir)
selected, stories = pipeline.sample(posts, kept)
context_rows = pipeline.prepare_context(selected, stories, texts)
```

For an existing label table, call `pipeline.pair_counts(selected, labels, "tone")` or use `"stance"`. Supply one label per cleaned comment for one provider, with columns `comment_id`, `tone` and `stance`. The function returns observed combinations. Reindex missing combinations to zero when constructing a full matrix.

The optional `annotate_partitioned` function takes pending rows and a caller-provided factory returning a callable that accepts system and user strings and returns a JSON response plus usage metadata. The repository ships no live adapter. A live job needs its own access controls, budget, rate limits, durable attempt log and failure handling. The local tests cover pure Python logic. They do not launch Spark or verify vendor services.
