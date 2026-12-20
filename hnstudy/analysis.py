"""Rebuild the published tables from counts, with no third-party dependencies."""

import csv
import io
import json
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
LABELS = {"tone": ("supportive", "neutral", "critical", "hostile"),
          "stance": ("agree", "disagree", "mixed", "unclear")}
MODELS = ("claude", "openai")


def read(name):
    with (DATA / f"{name}.csv").open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def score(matrix):
    """Rows are reference labels, columns are predictions. Absent classes score 0."""
    k = len(matrix)
    check(k and all(len(row) == k for row in matrix), "Expected a square matrix")
    check(all(type(n) is int and n >= 0 for row in matrix for n in row), "Invalid count")
    support = list(map(sum, matrix))
    predicted = list(map(sum, zip(*matrix)))
    n = sum(support)
    check(n > 0, "Empty matrix")
    hits = sum(matrix[i][i] for i in range(k))
    f1 = [2 * matrix[i][i] / max(1, support[i] + predicted[i]) for i in range(k)]
    return hits, hits / n, sum(f1) / k


def cube(name, keys):
    cells = {}
    for row in read(name):
        key = tuple(row[col] for col in keys.split())
        check(key not in cells and int(row["n"]) >= 0, f"Invalid cell {key}")
        cells[key] = int(row["n"])
    return cells


def performance():
    counts = cube("confusion", "task model human prediction")
    check(len(counts) == 64, "Expected four 4x4 confusion matrices")
    for task, labels in LABELS.items():
        baseline = None
        for model in MODELS:
            matrix = [[counts[task, model, x, y] for y in labels] for x in labels]
            support = list(map(sum, matrix))
            check(baseline in (None, support), "Inconsistent reference totals")
            baseline = support
            hits, accuracy, f1 = score(matrix)
            yield task, model, sum(support), hits, f"{accuracy:.4f}", f"{f1:.4f}"


def evaluation():
    groups = defaultdict(Counter)
    seen = set()
    for r in read("evaluation_by_depth"):
        task, left, right = r["task"], r["left"], r["right"]
        d, n, hits = int(r["depth"]), int(r["n"]), int(r["matches"])
        key = (task, left, right, d)
        check(key not in seen and 0 <= hits <= n and d in (1, 2, 3), "Bad evaluation row")
        seen.add(key)
        for level in ("all", "direct" if d == 1 else "nested"):
            groups[task, left, right, level].update(n=n, hits=hits)
    check(len(seen) == 18, "Missing depth stratum")
    for (task, left, right, level), v in sorted(groups.items()):
        yield task, left, right, level, v["n"], v["hits"], f'{v["hits"]/v["n"]:.6f}'


def distributions():
    cells = cube("labels_by_depth", "task model depth label")
    check(len(cells) == 48, "Expected 48 label totals")
    for task, labels in LABELS.items():
        for model in MODELS:
            for d in ("1", "2", "3"):
                values = [cells[task, model, d, x] for x in labels]
                for x, n in zip(labels, values):
                    yield task, model, d, x, n, sum(values), f"{n/sum(values):.6f}"


def transitions():
    cells = cube("parent_child", "model task parent_depth child_depth parent child")
    check(len(cells) == 128, "Expected eight 4x4 transition matrices")
    for task, labels in LABELS.items():
        for model in MODELS:
            for x in labels:
                totals = [sum(cells[model, task, str(d), str(d+1), x, y]
                              for d in (1, 2)) for y in labels]
                for y, n in zip(labels, totals):
                    yield task, model, x, y, n, sum(totals), f"{n/sum(totals):.6f}"


def validate():
    f = json.loads((DATA / "flow.json").read_text(encoding="utf-8"))
    check(f["comments"] - f["edges"] == f["orphans"], "Missing parents")
    check(f["stories"] + f["orphans"] == f["components"], "Component count")
    check(f["cleaned"] <= f["sampled"] < 20000, "Sampling budget")
    by_group = {r[:4]: r[4:6] for r in evaluation()}
    sizes = Counter()
    totals = Counter()
    for task, model, d, _, n, *_ in distributions():
        sizes[task, model, d] += n
    for task, model, _, _, n, *_ in transitions():
        totals[task, model] += n
    for task, model, n, hits, *_ in performance():
        check((n, hits) == by_group[task, "human", model, "all"], "Evaluation mismatch")
        check(n == 200, "Human sample size")
        check(sum(sizes[task, model, d] for d in "123") == f["cleaned"], "Label total")
        expected = f["cleaned"] - sizes[task, model, "1"] - f["excluded_pairs"]
        check(totals[task, model] == expected, "Pair denominator")
        for d in "123":
            check(sizes[task, model, d] == sizes["tone", "claude", d], "Depth total")
    for provider in MODELS:
        check(sum(f[k][provider] for k in ("accepted_before_recovery", "locally_recovered",
                                           "schema_recovered")) == f["cleaned"], "Recovery total")
    usage = read("usage")
    check(sorted(r["provider"] for r in usage) == list(MODELS), "Usage providers")
    for r in usage:
        check(int(r["successful"]) == f["cleaned"], "Usage denominator")
    return f


def tables():
    return {
        "model_performance": ("task model n matches accuracy macro_f1", performance()),
        "evaluation_groups": ("task left right group n matches agreement", evaluation()),
        "depth_analysis": ("task model depth label count total share", distributions()),
        "transitions": ("task model parent child count total share", transitions()),
    }


def serialize(header, rows):
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(header.split())
    writer.writerows(rows)
    return buf.getvalue()
