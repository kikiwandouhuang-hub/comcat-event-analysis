import csv
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
sys.path.insert(0, str(ROOT / "quake/rt"))
from rt_to_es import parse, score


def rows(path):
    with (RESULTS / path).open(encoding="utf8") as source:
        return list(csv.DictReader(source))


class SnapshotTests(unittest.TestCase):
    def test_monthly_counts(self):
        months = rows("monthly_audit.csv")
        self.assertEqual(len({row["month"] for row in months}), 323)
        self.assertEqual(sum(int(row["rows"]) for row in months), 3489663)
        october = next(row for row in months if row["month"] == "2018-10")
        self.assertEqual(int(october["rows"]), 12407)

    def test_spatial_validation(self):
        metrics = rows("out/ads_model_metrics.csv")
        main = [r for r in metrics if (r["exp_id"], r["model"], r["split_type"], r["feature_set"]) == ("A", "gbt", "spatial", "TS")]
        self.assertEqual(len(main), 5)
        self.assertEqual(sum(int(r["n_test"]) for r in main), 2750516)
        self.assertAlmostEqual(sum(float(r["auc_pr"]) for r in main)/5, 0.8999, places=4)

    def test_replay_scores(self):
        model = json.loads((RESULTS / "lite_lr.json").read_text())
        expected = {r["event_id"]: float(r["p_blast"]) for r in rows("rt_scores.csv")}
        actual = {}
        for line in (RESULTS / "stream.tsv").read_text().splitlines():
            event = parse(line)
            self.assertNotIn(event["event_id"], actual)
            actual[event["event_id"]] = round(score(event, model), 4)
        self.assertEqual(len(actual), 208)
        self.assertEqual(actual, expected)
