import unittest

from hnstudy.analysis import evaluation, performance, score, transitions, validate
from hnstudy.workflow import context, pending, thread, validate_reply


class Study(unittest.TestCase):
    def test_forest(self):
        flow = validate()
        self.assertEqual(sum(flow["linked_by_depth"]), 2_706_997)

    def test_traversal(self):
        rows = [(2, 1, 1), (3, 2, 2), (4, 1, 3), (5, 3, 4), (6, 5, 5), (7, 99, 6)]
        self.assertEqual([r[0] for r in thread(1, rows)], [2, 4, 3, 5])
        self.assertEqual([r[0] for r in thread(1, rows, cap=2)], [2, 4])
        with self.assertRaises(ValueError):
            thread(1, rows + [rows[0]])

    def test_target(self):
        self.assertIn("The story itself", context("Test", 1, None, "Reply"))
        self.assertIn("Parent", context("Test", 2, "Parent", "Reply"))
        self.assertIn("unavailable", context("Test", 3, None, "Reply"))

    def test_schema(self):
        valid = '{"tone":"critical","stance":"disagree","confidence":4}'
        self.assertEqual(validate_reply(valid)["confidence"], 4)
        for bad in ("{}", valid.replace("disagree", "critical"), valid.replace("4", "true"),
                    valid.replace("4", "6"), valid.replace("4", '2,"confidence":3')):
            with self.assertRaises(ValueError):
                validate_reply(bad)

    def test_resume(self):
        log = [(1, "failed"), (1, "ok"), (2, "failed"), (2, "failed"), (4, "failed")]
        self.assertEqual(pending([1, 2, 3, 4], log), [3, 4])
        with self.assertRaises(ValueError):
            pending([1], [(2, "ok")])

    def test_metrics(self):
        self.assertEqual(score([[2, 0], [0, 0]]), (2, 1.0, 0.5))
        with self.assertRaises(ValueError):
            score([[1, 0], [-1, 2]])
        self.assertEqual([(r[3], r[5]) for r in performance()],
                         [(165, "0.7461"), (153, "0.6624"), (142, "0.6902"), (112, "0.5180")])

    def test_stance_by_target(self):
        values = {(r[2], r[3]): r[4:6] for r in evaluation() if r[:2] == ("stance", "human")}
        for model, hits in (("claude", 94), ("openai", 64)):
            self.assertEqual(values[model, "direct"], (70, 48))
            self.assertEqual(values[model, "nested"], (130, hits))

    def test_parent_pairs(self):
        rows = list(transitions())
        for model in ("claude", "openai"):
            for task in ("stance", "tone"):
                self.assertEqual(sum(r[4] for r in rows if r[:2] == (task, model)), 11633)
