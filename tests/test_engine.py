"""Tests for the local proof engine.

Run with either:
    python -m unittest discover -s tests -v
    python -m pytest -q
"""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse_reliability_lab.engine import (  # noqa: E402
    CurrentOrder,
    OrderEvent,
    apply_updates,
    build_gold_daily,
    count_history_overlaps,
    dedupe_events,
    run_pipeline,
    split_valid,
    validation_reasons,
)


def event(**overrides) -> OrderEvent:
    values = {
        "order_id": "ORD-1",
        "customer_id": "CUST-1",
        "order_ts": "2026-09-10T10:00:00+00:00",
        "region": "East",
        "channel": "web",
        "product_category": "home",
        "quantity": 2,
        "unit_price": 50.0,
        "discount_pct": 0.10,
        "order_status": "placed",
        "updated_at": "2026-09-10T23:59:00+00:00",
        "source_file": "test.json",
        "ingested_at": "2026-09-11T06:00:00+00:00",
        "event_seq": 1,
        "promo_code": None,
    }
    values.update(overrides)
    return OrderEvent(**values)


class ValidationTests(unittest.TestCase):
    def test_valid_event_has_no_reasons(self):
        self.assertEqual(validation_reasons(event()), [])

    def test_bad_rows_are_quarantined_with_reasons(self):
        rows = [
            event(order_id=None, event_seq=1),
            event(customer_id=None, event_seq=2),
            event(quantity=-1, event_seq=3),
            event(region="Northwest", event_seq=4),
            event(discount_pct=0.85, event_seq=5),
        ]
        valid, quarantine = split_valid(rows, "test")
        self.assertEqual(valid, [])
        self.assertEqual(len(quarantine), 5)
        reasons = {reason for row in quarantine for reason in row["reasons"]}
        self.assertEqual(
            reasons,
            {
                "missing_order_id",
                "missing_customer_id",
                "non_positive_quantity",
                "invalid_region",
                "discount_out_of_range",
            },
        )

    def test_schema_drift_promo_code_is_accepted(self):
        self.assertEqual(validation_reasons(event(promo_code="FALL10")), [])


class DedupeAndMergeTests(unittest.TestCase):
    def test_dedupe_keeps_newest_event(self):
        older = event(event_seq=1, order_status="placed")
        newer = event(
            event_seq=2,
            order_status="shipped",
            updated_at="2026-09-12T12:00:00+00:00",
        )
        deduped, removed = dedupe_events([older, newer, older])
        self.assertEqual(removed, 2)
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].order_status, "shipped")

    def test_stale_update_is_rejected(self):
        current = {"ORD-1": CurrentOrder.from_event(event())}
        history = []
        apply_updates(current, history, [event()])
        stale = event(
            order_status="cancelled",
            updated_at="2026-09-01T12:00:00+00:00",
            event_seq=99,
        )
        stats = apply_updates(current, history, [stale])
        self.assertEqual(stats["stale_or_duplicate_rejected"], 1)
        self.assertEqual(current["ORD-1"].order_status, "placed")

    def test_rerun_is_idempotent(self):
        current = {}
        history = []
        first = event()
        update = event(
            order_status="delivered",
            updated_at="2026-09-15T12:00:00+00:00",
            event_seq=2,
        )
        apply_updates(current, history, [first])
        apply_updates(current, history, [update])
        version_after = current["ORD-1"].version
        history_after = len(history)
        stats = apply_updates(current, history, [update])
        self.assertEqual(stats["stale_or_duplicate_rejected"], 1)
        self.assertEqual(current["ORD-1"].version, version_after)
        self.assertEqual(len(history), history_after)

    def test_new_order_update_inserts(self):
        current = {}
        history = []
        stats = apply_updates(current, history, [event(order_id="ORD-NEW")])
        self.assertEqual(stats["inserted"], 1)
        self.assertIn("ORD-NEW", current)


class HistoryAndGoldTests(unittest.TestCase):
    def test_scd2_intervals_do_not_overlap(self):
        current = {}
        history = []
        apply_updates(current, history, [event()])
        apply_updates(
            current,
            history,
            [
                event(
                    order_status="shipped",
                    updated_at="2026-09-12T12:00:00+00:00",
                    event_seq=2,
                ),
                event(
                    order_status="delivered",
                    updated_at="2026-09-15T12:00:00+00:00",
                    event_seq=3,
                ),
            ],
        )
        self.assertEqual(len(history), 3)
        self.assertEqual(sum(1 for row in history if row.is_current), 1)
        self.assertEqual(count_history_overlaps(history), 0)
        self.assertEqual(history[0].valid_to, history[1].valid_from)
        self.assertEqual(history[1].valid_to, history[2].valid_from)

    def test_gold_totals_reconcile_to_silver(self):
        current = {}
        history = []
        apply_updates(
            current,
            history,
            [
                event(order_id="ORD-1", order_status="delivered"),
                event(order_id="ORD-2", order_status="refunded", event_seq=2),
                event(
                    order_id="ORD-3",
                    region="West",
                    channel="mobile",
                    order_status="delivered",
                    event_seq=3,
                ),
            ],
        )
        gold = build_gold_daily(current)
        silver_recognized = round(
            sum(o.net_amount for o in current.values() if o.order_status == "delivered"),
            2,
        )
        gold_recognized = round(sum(row["recognized_net_revenue"] for row in gold), 2)
        self.assertEqual(silver_recognized, gold_recognized)


class FullPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.output = run_pipeline()

    def test_designed_defects_are_measured(self):
        metrics = self.output.metrics
        self.assertEqual(metrics["bronze_order_rows"], 12790)
        self.assertEqual(metrics["bronze_update_rows"], 1800)
        self.assertEqual(metrics["quarantined_rows"], 490)
        self.assertEqual(metrics["duplicate_bronze_rows_removed"], 300)
        self.assertEqual(metrics["updates_inserted"], 100)
        self.assertGreaterEqual(metrics["stale_or_duplicate_updates_rejected"], 330)

    def test_all_boolean_checks_pass(self):
        self.assertTrue(all(self.output.metrics["checks"].values()))

    def test_current_and_history_counts_match(self):
        metrics = self.output.metrics
        self.assertEqual(metrics["current_orders"], 12100)
        self.assertEqual(metrics["scd2_current_rows"], metrics["current_orders"])
        self.assertEqual(metrics["scd2_interval_overlaps"], 0)

    def test_revenue_reconciles_exactly(self):
        metrics = self.output.metrics
        self.assertEqual(metrics["recognized_revenue_reconciliation_diff"], 0.0)
        self.assertEqual(metrics["net_revenue_reconciliation_diff"], 0.0)

    def test_genie_expected_answers_cover_questions(self):
        questions_path = ROOT / "evals" / "genie_questions.json"
        payload = json.loads(questions_path.read_text(encoding="utf-8"))
        questions = payload["questions"]
        self.assertGreaterEqual(len(questions), 25)
        for question in questions:
            key = question["answer_key"]
            self.assertIn(key, self.output.genie_answers)
            self.assertEqual(question["expected_answer"], self.output.genie_answers[key])


if __name__ == "__main__":
    unittest.main()
