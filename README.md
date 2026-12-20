# Evaluating LLMs on Hacker News reply trees

**Wuhao Xia** · Applied AI, distributed data processing and model evaluation

Claude Haiku 5.5 and GPT-5.4 nano each matched **48 of 70** human stance labels on direct replies to stories. On replies to other comments, Claude matched **94 of 130** and GPT matched **64 of 130**. Splitting the benchmark by reply target revealed where the entire 15-percentage-point gap in overall stance accuracy came from.

[Technical report (PDF)](docs/technical_report.pdf) · [Evaluation notebook](notebooks/03_evaluation_and_analysis.ipynb) · [Spark implementation](hnstudy/spark_pipeline.py) · [Data and methods](docs/methods.md)

![Claude and GPT matched 48 of 70 direct replies each. Claude matched 94 nested replies and GPT matched 64.](assets/model_comparison.png)

## Reproduce the results

From the repository root, run these commands with Python 3.10 or newer. The analysis uses the standard library and the included aggregate counts. It runs offline without credentials.

```bash
python -m hnstudy
python -m unittest discover -s tests -v
```

The first command checks the sample counts, recomputes all four result tables and compares them with the checked-in CSVs. To regenerate those files, run `python -m hnstudy --write`.

| Task | Claude accuracy | GPT accuracy | Claude macro F1 | GPT macro F1 |
|:---|---:|---:|---:|---:|
| Tone | 82.5% | 76.5% | 0.7461 | 0.6624 |
| Stance | 71.0% | 56.0% | 0.6902 | 0.5180 |

**Tone** describes how a reply sounds. **Stance** describes whether it agrees with the story title or the immediate parent comment. A polite counterexample can sound neutral and still express disagreement.

I independently labeled 200 comments, separate from the 50 used to compare prompts. Accuracy measures agreement with my judgments. The two models agreed with each other on 81.5% of tone labels and 61.5% of stance labels.

## How the pipeline worked

![BigQuery records became a reply graph and a sample of 19,948 comments. Cleaning left 18,627 comments for two models, a 200-comment evaluation and 11,633 labeled parent–reply pairs.](assets/pipeline_architecture.png)

1. **Reconstruct context.** I built a directed graph from 4,624,861 Hacker News records in BigQuery. GraphFrames connected components provided an independent check on the story IDs propagated down the reply tree.
2. **Control the sample.** I selected 680 stories in seeded order and kept at most 100 comments per story, prioritizing shallow replies. The three-level limit and the per-story cap favor early replies.
3. **Run distributed annotation.** I used Spark’s `mapInPandas` with one API client per partition. Each batch was saved to Parquet before validation. Of 39 unresolved responses, one contained an intact JSON object and 38 required a schema-constrained retry. Neither recovery method affected the human evaluation set.
4. **Compare replies.** I joined predictions by comment ID and used a directed GraphFrames motif to recover parent–reply pairs. I excluded 233 nested comments without a labeled parent.

## How discussion depth changed the estimates

![Predicted disagreement increased from 12.9% to 38.3% for Claude and from 17.8% to 26.6% for GPT between depths one and three.](assets/stance_by_depth.png)

Both models assigned more disagreement at greater depths, but the estimates diverged. At depth 3, the two estimates differed by **11.8 percentage points** (1,718 versus 1,191 of 4,485 replies). The reference changes from a story title to another person’s comment after depth 1. Topic mix and sampling also change, so the trend has no causal interpretation.

A practical follow-up would hold the nested replies fixed and vary how much of each preceding exchange the model sees.

## Explore the implementation

| Entry point | What to inspect |
|---|---|
| [01 · Reply trees](notebooks/01_data_and_graph.ipynb) | Graph counts and a small synthetic thread showing why depth comes before time |
| [02 · Annotation](notebooks/02_llm_annotation.ipynb) | Prompt comparison, validation failures and retry eligibility |
| [03 · Evaluation](notebooks/03_evaluation_and_analysis.ipynb) | Model scores, reply targets and parent-conditioned rates |
| [Distributed functions](hnstudy/spark_pipeline.py) | GraphFrames, Spark SQL DataFrames, sampling and a partition-local adapter |
| [Methods and data dictionary](docs/methods.md) | Input definitions, resource usage, limitations and reproduction boundaries |
| [Generated results](results/) | Machine-readable tables for the four analyses |

## Scope and provenance

This is a portfolio adaptation of my Columbia University project using the [Hacker News public dataset on BigQuery](https://console.cloud.google.com/bigquery?p=bigquery-public-data&d=hacker_news&t=full&page=table), covering posts from 2023. The code in the notebooks runs locally. The original study used Google Cloud, PySpark and GraphFrames.

The public-facing files contain aggregate counts, prompts and synthetic examples. Source comments, individual labels, cloud paths, credentials and course handouts are excluded. The [Spark module](hnstudy/spark_pipeline.py) is a refactored reference for the distributed stages. Repeating the full study requires a separately configured environment, data access and model adapters.
