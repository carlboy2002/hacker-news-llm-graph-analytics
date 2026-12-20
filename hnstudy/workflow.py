"""Small, network-free implementations of traversal and response validation."""
import json
from collections import defaultdict
from pathlib import Path

from .analysis import LABELS

PROMPTS = Path(__file__).resolve().parents[1] / "prompts"


def thread(story, comments, max_depth=3, cap=100):
    """Traverse one story. Input rows are (id, parent, time); reject duplicate IDs."""
    children = defaultdict(list)
    seen = {story}
    for cid, parent, time in comments:
        if cid in seen:
            raise ValueError("Duplicate ID")
        seen.add(cid)
        children[parent].append((time, cid))
    frontier = [story]
    result = []
    for depth in range(1, max_depth + 1):
        layer = sorted((time, cid, p) for p in frontier for time, cid in children[p])
        frontier = []
        for _, cid, parent in layer:
            if len(result) >= cap:
                return result
            result.append((cid, parent, story, depth))
            frontier.append(cid)
    return result


def context(story_title, depth, parent_text, comment_text, template=None):
    target = "The story itself" if depth == 1 else parent_text or "[parent comment unavailable]"
    if template is None:
        template = (PROMPTS / "context.txt").read_text(encoding="utf-8")
    return template.format(
        story_title=story_title, depth=depth, target=target, comment_text=comment_text)


def unique_fields(items):
    if len(dict(items)) != len(items):
        raise ValueError("Duplicate field")
    return dict(items)


def validate_reply(raw):
    obj = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(obj, dict) or set(obj) != {"tone", "stance", "confidence"}:
        raise ValueError("Unexpected fields")
    for task, labels in LABELS.items():
        if obj[task] not in labels:
            raise ValueError(f"Invalid {task}")
    if type(obj["confidence"]) is not int or not 1 <= obj["confidence"] <= 5:
        raise ValueError("Invalid confidence")
    return obj


def pending(ids, log, max_attempts=2):
    """Plan one provider and prompt version at a time from committed attempt rows."""
    pool = set(ids)
    good = set()
    counts = defaultdict(int)
    for cid, status in log:
        if cid not in pool or status not in {"ok", "failed"}:
            raise ValueError("Unexpected attempt")
        counts[cid] += 1
        if status == "ok":
            good.add(cid)
    return sorted(cid for cid in pool - good if counts[cid] < max_attempts)
