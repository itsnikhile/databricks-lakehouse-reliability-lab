"""Deterministic local proof engine for the Databricks Lakehouse Reliability Lab.

This module uses only the Python standard library. It models the same
reliability decisions that the Databricks notebooks implement with Delta Lake
and Unity Catalog: validation, quarantine, deduplication, stale update
rejection, MERGE style upsert, SCD Type 2 history, gold aggregates, and
reconciliation checks.

Local results prove the logic. They do not prove Databricks runtime behavior,
which must be measured in the workspace before any public claim is made.
"""

from __future__ import annotations

import json
import random
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Iterable

REGIONS = ("East", "Central", "South", "West")
CHANNELS = ("web", "mobile", "store")
CATEGORIES = ("electronics", "home", "fitness", "beauty", "grocery")
STATUSES = ("placed", "shipped", "delivered", "cancelled", "refunded")
VALID_REGIONS = set(REGIONS)
VALID_CHANNELS = set(CHANNELS)
VALID_CATEGORIES = set(CATEGORIES)
VALID_STATUSES = set(STATUSES)
START_DATE = date(2026, 9, 1)
DAYS = 90
SEED = 20261221


@dataclass(frozen=True)
class OrderEvent:
    order_id: str | None
    customer_id: str | None
    order_ts: str
    region: str
    channel: str
    product_category: str
    quantity: int
    unit_price: float
    discount_pct: float
    order_status: str
    updated_at: str
    source_file: str
    ingested_at: str
    event_seq: int
    promo_code: str | None = None

    @property
    def gross_amount(self) -> float:
        return round(self.quantity * self.unit_price, 2)

    @property
    def net_amount(self) -> float:
        return round(self.gross_amount * (1.0 - self.discount_pct), 2)

    @property
    def order_date(self) -> str:
        return self.order_ts[:10]


@dataclass
class CurrentOrder:
    order_id: str
    customer_id: str
    order_ts: str
    region: str
    channel: str
    product_category: str
    quantity: int
    unit_price: float
    discount_pct: float
    order_status: str
    updated_at: str
    promo_code: str | None = None
    version: int = 1

    @property
    def gross_amount(self) -> float:
        return round(self.quantity * self.unit_price, 2)

    @property
    def net_amount(self) -> float:
        return round(self.gross_amount * (1.0 - self.discount_pct), 2)

    @property
    def order_date(self) -> str:
        return self.order_ts[:10]

    @classmethod
    def from_event(cls, event: OrderEvent) -> "CurrentOrder":
        return cls(
            order_id=str(event.order_id),
            customer_id=str(event.customer_id),
            order_ts=event.order_ts,
            region=event.region,
            channel=event.channel,
            product_category=event.product_category,
            quantity=event.quantity,
            unit_price=event.unit_price,
            discount_pct=event.discount_pct,
            order_status=event.order_status,
            updated_at=event.updated_at,
            promo_code=event.promo_code,
        )

    def apply(self, event: OrderEvent) -> None:
        self.customer_id = str(event.customer_id)
        self.region = event.region
        self.channel = event.channel
        self.product_category = event.product_category
        self.quantity = event.quantity
        self.unit_price = event.unit_price
        self.discount_pct = event.discount_pct
        self.order_status = event.order_status
        self.updated_at = event.updated_at
        self.promo_code = event.promo_code
        self.version += 1


@dataclass
class HistoryRow:
    order_id: str
    version: int
    order_status: str
    net_amount: float
    valid_from: str
    valid_to: str | None
    is_current: bool


@dataclass
class PipelineOutput:
    bronze_orders: list[OrderEvent]
    bronze_updates: list[OrderEvent]
    quarantine: list[dict]
    current: dict[str, CurrentOrder]
    history: list[HistoryRow]
    gold_daily: list[dict]
    metrics: dict
    genie_answers: dict


def iso(day: date, hour: int = 12, minute: int = 0) -> str:
    return datetime.combine(day, time(hour, minute), tzinfo=timezone.utc).isoformat()


def make_event(
    rng: random.Random,
    index: int,
    seq: int,
    *,
    order_id: str | None = None,
    customer_id: str | None = None,
    status: str | None = None,
    updated_at: str | None = None,
    source_file: str = "orders_2026_09_01_to_2026_11_29.json",
    promo_code: str | None = None,
) -> OrderEvent:
    order_day = START_DATE + timedelta(days=rng.randrange(DAYS))
    ingested_day = order_day + timedelta(days=rng.choice((0, 0, 0, 1, 2, 5)))
    return OrderEvent(
        order_id=order_id or f"ORD-{index:06d}",
        customer_id=customer_id or f"CUST-{rng.randrange(1, 3501):05d}",
        order_ts=iso(order_day, rng.randrange(0, 24), rng.randrange(0, 60)),
        region=rng.choice(REGIONS),
        channel=rng.choice(CHANNELS),
        product_category=rng.choice(CATEGORIES),
        quantity=rng.randint(1, 5),
        unit_price=round(rng.uniform(9.99, 499.99), 2),
        discount_pct=rng.choice((0.0, 0.0, 0.05, 0.10, 0.15, 0.20)),
        order_status=status or rng.choices(
            STATUSES, weights=(18, 24, 48, 5, 5), k=1
        )[0],
        updated_at=updated_at or iso(order_day, 23, 59),
        source_file=source_file,
        ingested_at=iso(ingested_day, 6, 0),
        event_seq=seq,
        promo_code=promo_code,
    )


def replace_event(event: OrderEvent, **changes) -> OrderEvent:
    values = asdict(event)
    values.update(changes)
    return OrderEvent(**values)


def generate_synthetic_data(
    base_orders: int = 12000,
) -> tuple[list[OrderEvent], list[OrderEvent], dict]:
    """Generate deterministic messy bronze data and the expected defect counts."""
    rng = random.Random(SEED)
    seq = 1
    orders: list[OrderEvent] = []
    for index in range(1, base_orders + 1):
        promo = "FALL10" if index % 17 == 0 else None
        orders.append(make_event(rng, index, seq, promo_code=promo))
        seq += 1

    design = {
        "base_orders": base_orders,
        "exact_duplicate_rows": 300,
        "null_customer_rows": 180,
        "negative_quantity_rows": 120,
        "invalid_region_rows": 90,
        "invalid_discount_rows": 60,
        "missing_order_id_rows": 40,
        "update_events": 1800,
        "stale_update_events": 250,
        "new_order_update_events": 100,
        "duplicate_update_events": 80,
    }

    for source in orders[: design["exact_duplicate_rows"]]:
        orders.append(replace_event(source, event_seq=seq, ingested_at=iso(date(2026, 12, 1), 6)))
        seq += 1

    defect_start = base_orders + 1
    for offset in range(design["null_customer_rows"]):
        event = make_event(rng, defect_start + offset, seq)
        orders.append(replace_event(event, customer_id=None))
        seq += 1
    defect_start += design["null_customer_rows"]
    for offset in range(design["negative_quantity_rows"]):
        event = make_event(rng, defect_start + offset, seq)
        orders.append(replace_event(event, quantity=-abs(event.quantity)))
        seq += 1
    defect_start += design["negative_quantity_rows"]
    for offset in range(design["invalid_region_rows"]):
        event = make_event(rng, defect_start + offset, seq)
        orders.append(replace_event(event, region="Northwest"))
        seq += 1
    defect_start += design["invalid_region_rows"]
    for offset in range(design["invalid_discount_rows"]):
        event = make_event(rng, defect_start + offset, seq)
        orders.append(replace_event(event, discount_pct=0.85))
        seq += 1
    defect_start += design["invalid_discount_rows"]
    for offset in range(design["missing_order_id_rows"]):
        event = make_event(rng, defect_start + offset, seq)
        orders.append(replace_event(event, order_id=None))
        seq += 1

    rng.shuffle(orders)
    orders = [replace_event(event, event_seq=i + 1) for i, event in enumerate(orders)]
    seq = len(orders) + 1

    valid_base = orders[:]
    # Updates reference known valid base order ids from the first generated set.
    # The ids are deterministic even after shuffle because they encode the index.
    updates: list[OrderEvent] = []
    update_rng = random.Random(SEED + 1)
    normal_updates = (
        design["update_events"]
        - design["stale_update_events"]
        - design["new_order_update_events"]
        - design["duplicate_update_events"]
    )
    for i in range(normal_updates):
        order_index = update_rng.randrange(1, base_orders + 1)
        event = make_event(
            update_rng,
            order_index,
            seq,
            order_id=f"ORD-{order_index:06d}",
            status=update_rng.choices(
                ("shipped", "delivered", "cancelled", "refunded"),
                weights=(25, 55, 8, 12),
                k=1,
            )[0],
            updated_at=iso(date(2026, 12, 2) + timedelta(days=update_rng.randrange(0, 10)), 12),
            source_file="order_updates_2026_12.json",
            promo_code="LOYAL5" if i % 23 == 0 else None,
        )
        updates.append(event)
        seq += 1

    for i in range(design["stale_update_events"]):
        order_index = update_rng.randrange(1, base_orders + 1)
        event = make_event(
            update_rng,
            order_index,
            seq,
            order_id=f"ORD-{order_index:06d}",
            status="placed",
            updated_at=iso(date(2026, 8, 15), 12),
            source_file="order_updates_stale_replay.json",
        )
        updates.append(event)
        seq += 1

    for i in range(design["new_order_update_events"]):
        order_index = 900000 + i + 1
        event = make_event(
            update_rng,
            order_index,
            seq,
            order_id=f"ORD-{order_index:06d}",
            status="placed",
            updated_at=iso(date(2026, 12, 5), 12),
            source_file="order_updates_2026_12.json",
        )
        updates.append(event)
        seq += 1

    for source in updates[: design["duplicate_update_events"]]:
        updates.append(replace_event(source, event_seq=seq))
        seq += 1

    update_rng.shuffle(updates)
    updates = [
        replace_event(event, event_seq=len(orders) + i + 1)
        for i, event in enumerate(updates)
    ]
    return orders, updates, design


def validation_reasons(event: OrderEvent) -> list[str]:
    reasons: list[str] = []
    if not event.order_id:
        reasons.append("missing_order_id")
    if not event.customer_id:
        reasons.append("missing_customer_id")
    if event.quantity <= 0:
        reasons.append("non_positive_quantity")
    if event.unit_price <= 0:
        reasons.append("non_positive_unit_price")
    if event.discount_pct < 0 or event.discount_pct > 0.60:
        reasons.append("discount_out_of_range")
    if event.region not in VALID_REGIONS:
        reasons.append("invalid_region")
    if event.channel not in VALID_CHANNELS:
        reasons.append("invalid_channel")
    if event.product_category not in VALID_CATEGORIES:
        reasons.append("invalid_product_category")
    if event.order_status not in VALID_STATUSES:
        reasons.append("invalid_order_status")
    return reasons


def split_valid(
    events: Iterable[OrderEvent], source_layer: str
) -> tuple[list[OrderEvent], list[dict]]:
    valid: list[OrderEvent] = []
    quarantine: list[dict] = []
    for event in events:
        reasons = validation_reasons(event)
        if reasons:
            quarantine.append(
                {
                    "source_layer": source_layer,
                    "order_id": event.order_id,
                    "event_seq": event.event_seq,
                    "reasons": reasons,
                    "source_file": event.source_file,
                }
            )
        else:
            valid.append(event)
    return valid, quarantine


def dedupe_events(events: Iterable[OrderEvent]) -> tuple[list[OrderEvent], int]:
    """Keep the newest event per order id, using event sequence as tie breaker."""
    best: dict[str, OrderEvent] = {}
    total = 0
    for event in events:
        total += 1
        key = str(event.order_id)
        current = best.get(key)
        if current is None or (event.updated_at, event.event_seq) > (
            current.updated_at,
            current.event_seq,
        ):
            best[key] = event
    deduped = sorted(best.values(), key=lambda item: str(item.order_id))
    return deduped, total - len(deduped)


def apply_updates(
    current: dict[str, CurrentOrder],
    history: list[HistoryRow],
    updates: Iterable[OrderEvent],
) -> dict:
    """Apply MERGE style upserts with a stale update guardrail.

    An update is accepted only when its updated_at is newer than the current
    record. Equal timestamps are rejected, which makes a rerun idempotent.
    """
    stats = Counter()
    ordered = sorted(updates, key=lambda item: (item.updated_at, item.event_seq))
    open_history = {row.order_id: row for row in history if row.is_current}
    for event in ordered:
        order_id = str(event.order_id)
        existing = current.get(order_id)
        if existing is None:
            created = CurrentOrder.from_event(event)
            current[order_id] = created
            row = HistoryRow(
                order_id=order_id,
                version=1,
                order_status=created.order_status,
                net_amount=created.net_amount,
                valid_from=event.updated_at,
                valid_to=None,
                is_current=True,
            )
            history.append(row)
            open_history[order_id] = row
            stats["inserted"] += 1
            continue
        if event.updated_at <= existing.updated_at:
            stats["stale_or_duplicate_rejected"] += 1
            continue
        previous = open_history[order_id]
        previous.valid_to = event.updated_at
        previous.is_current = False
        existing.apply(event)
        row = HistoryRow(
            order_id=order_id,
            version=existing.version,
            order_status=existing.order_status,
            net_amount=existing.net_amount,
            valid_from=event.updated_at,
            valid_to=None,
            is_current=True,
        )
        history.append(row)
        open_history[order_id] = row
        stats["updated"] += 1
    return dict(stats)


def build_gold_daily(current: dict[str, CurrentOrder]) -> list[dict]:
    groups: dict[tuple[str, str, str, str], dict] = {}
    for order in current.values():
        key = (order.order_date, order.region, order.channel, order.product_category)
        row = groups.setdefault(
            key,
            {
                "order_date": key[0],
                "region": key[1],
                "channel": key[2],
                "product_category": key[3],
                "orders": 0,
                "delivered_orders": 0,
                "cancelled_orders": 0,
                "refunded_orders": 0,
                "gross_revenue": 0.0,
                "net_revenue": 0.0,
                "recognized_net_revenue": 0.0,
            },
        )
        row["orders"] += 1
        row["gross_revenue"] += order.gross_amount
        row["net_revenue"] += order.net_amount
        if order.order_status == "delivered":
            row["delivered_orders"] += 1
            row["recognized_net_revenue"] += order.net_amount
        elif order.order_status == "cancelled":
            row["cancelled_orders"] += 1
        elif order.order_status == "refunded":
            row["refunded_orders"] += 1
    result = []
    for row in groups.values():
        for field_name in ("gross_revenue", "net_revenue", "recognized_net_revenue"):
            row[field_name] = round(row[field_name], 2)
        result.append(row)
    return sorted(
        result,
        key=lambda item: (
            item["order_date"],
            item["region"],
            item["channel"],
            item["product_category"],
        ),
    )


def money(value: float) -> float:
    return round(value + 1e-9, 2)


def build_genie_answers(
    current: dict[str, CurrentOrder], gold_daily: list[dict], metrics: dict
) -> dict:
    orders = list(current.values())
    recognized = [o for o in orders if o.order_status == "delivered"]
    by_region: Counter = Counter()
    by_channel_orders: Counter = Counter()
    by_category: Counter = Counter()
    by_date: Counter = Counter()
    for order in recognized:
        by_region[order.region] += order.net_amount
        by_category[order.product_category] += order.net_amount
        by_date[order.order_date] += order.net_amount
    for order in orders:
        by_channel_orders[order.channel] += 1
    customer_counts = Counter(o.customer_id for o in orders)
    max_date = max(o.order_date for o in orders)
    max_day = date.fromisoformat(max_date)
    last_30_start = (max_day - timedelta(days=29)).isoformat()
    last_30 = [o for o in recognized if o.order_date >= last_30_start]
    top_region, top_region_revenue = by_region.most_common(1)[0]
    top_category, top_category_revenue = by_category.most_common(1)[0]
    best_date, best_date_revenue = by_date.most_common(1)[0]
    answers = {
        "current_orders": len(orders),
        "unique_customers": len(customer_counts),
        "repeat_customers": sum(1 for count in customer_counts.values() if count > 1),
        "recognized_net_revenue": money(sum(o.net_amount for o in recognized)),
        "gross_revenue_all_statuses": money(sum(o.gross_amount for o in orders)),
        "net_revenue_all_statuses": money(sum(o.net_amount for o in orders)),
        "delivered_orders": len(recognized),
        "cancelled_orders": sum(1 for o in orders if o.order_status == "cancelled"),
        "refunded_orders": sum(1 for o in orders if o.order_status == "refunded"),
        "refund_rate_pct": round(
            100.0
            * sum(1 for o in orders if o.order_status == "refunded")
            / len(orders),
            4,
        ),
        "average_recognized_order_value": money(
            sum(o.net_amount for o in recognized) / len(recognized)
        ),
        "top_region_by_recognized_revenue": top_region,
        "top_region_recognized_revenue": money(top_region_revenue),
        "top_category_by_recognized_revenue": top_category,
        "top_category_recognized_revenue": money(top_category_revenue),
        "best_recognized_revenue_date": best_date,
        "best_recognized_revenue_amount": money(best_date_revenue),
        "recognized_revenue_last_30_order_days": money(
            sum(o.net_amount for o in last_30)
        ),
        "delivered_orders_last_30_order_days": len(last_30),
        "gold_daily_rows": len(gold_daily),
        "quarantined_rows": metrics["quarantined_rows"],
        "duplicate_bronze_rows_removed": metrics["duplicate_bronze_rows_removed"],
        "stale_or_duplicate_updates_rejected": metrics[
            "stale_or_duplicate_updates_rejected"
        ],
        "scd2_history_rows": metrics["scd2_history_rows"],
        "scd2_current_rows": metrics["scd2_current_rows"],
    }
    for region in REGIONS:
        answers[f"recognized_revenue_{region.lower()}"] = money(by_region[region])
    for channel in CHANNELS:
        answers[f"orders_{channel}"] = by_channel_orders[channel]
    for category in CATEGORIES:
        answers[f"recognized_revenue_{category}"] = money(by_category[category])
    return answers


def run_pipeline(base_orders: int = 12000) -> PipelineOutput:
    bronze_orders, bronze_updates, design = generate_synthetic_data(base_orders)
    valid_orders, quarantine_orders = split_valid(bronze_orders, "bronze_orders")
    valid_updates, quarantine_updates = split_valid(bronze_updates, "bronze_updates")
    deduped_orders, duplicate_removed = dedupe_events(valid_orders)

    current: dict[str, CurrentOrder] = {}
    history: list[HistoryRow] = []
    initial_stats = apply_updates(current, history, deduped_orders)
    update_stats = apply_updates(current, history, valid_updates)

    # Idempotency proof: replay the same valid updates against a copy of the
    # state shape by checking the guardrail condition for every update.
    replay_rejected = sum(
        1
        for event in valid_updates
        if str(event.order_id) in current
        and event.updated_at <= current[str(event.order_id)].updated_at
    )

    gold_daily = build_gold_daily(current)
    quarantine = quarantine_orders + quarantine_updates
    reason_counts = Counter(
        reason for row in quarantine for reason in row["reasons"]
    )
    status_counts = Counter(order.order_status for order in current.values())
    silver_recognized = money(
        sum(o.net_amount for o in current.values() if o.order_status == "delivered")
    )
    gold_recognized = money(sum(row["recognized_net_revenue"] for row in gold_daily))
    silver_net_all = money(sum(o.net_amount for o in current.values()))
    gold_net_all = money(sum(row["net_revenue"] for row in gold_daily))
    history_current = sum(1 for row in history if row.is_current)
    overlaps = count_history_overlaps(history)

    metrics = {
        "run_type": "local_python_simulation",
        "databricks_workspace_run": "not_run_yet",
        "seed": SEED,
        "design": design,
        "bronze_order_rows": len(bronze_orders),
        "bronze_update_rows": len(bronze_updates),
        "valid_bronze_order_rows": len(valid_orders),
        "valid_update_rows": len(valid_updates),
        "quarantined_rows": len(quarantine),
        "quarantine_reason_counts": dict(sorted(reason_counts.items())),
        "duplicate_bronze_rows_removed": duplicate_removed,
        "silver_initial_inserted": initial_stats.get("inserted", 0),
        "updates_inserted": update_stats.get("inserted", 0),
        "updates_applied": update_stats.get("updated", 0),
        "stale_or_duplicate_updates_rejected": update_stats.get(
            "stale_or_duplicate_rejected", 0
        ),
        "replay_updates_that_would_be_rejected": replay_rejected,
        "current_orders": len(current),
        "status_counts": dict(sorted(status_counts.items())),
        "scd2_history_rows": len(history),
        "scd2_current_rows": history_current,
        "scd2_interval_overlaps": overlaps,
        "gold_daily_rows": len(gold_daily),
        "silver_recognized_net_revenue": silver_recognized,
        "gold_recognized_net_revenue": gold_recognized,
        "recognized_revenue_reconciliation_diff": money(
            silver_recognized - gold_recognized
        ),
        "silver_net_revenue_all_statuses": silver_net_all,
        "gold_net_revenue_all_statuses": gold_net_all,
        "net_revenue_reconciliation_diff": money(silver_net_all - gold_net_all),
        "checks": {
            "one_current_history_row_per_order": history_current == len(current),
            "no_scd2_interval_overlaps": overlaps == 0,
            "recognized_revenue_reconciles": silver_recognized == gold_recognized,
            "net_revenue_reconciles": silver_net_all == gold_net_all,
            "all_designed_bad_rows_quarantined": len(quarantine)
            == design["null_customer_rows"]
            + design["negative_quantity_rows"]
            + design["invalid_region_rows"]
            + design["invalid_discount_rows"]
            + design["missing_order_id_rows"],
        },
    }
    genie_answers = build_genie_answers(current, gold_daily, metrics)
    metrics["genie_expected_answer_count"] = len(genie_answers)
    return PipelineOutput(
        bronze_orders=bronze_orders,
        bronze_updates=bronze_updates,
        quarantine=quarantine,
        current=current,
        history=history,
        gold_daily=gold_daily,
        metrics=metrics,
        genie_answers=genie_answers,
    )


def count_history_overlaps(history: list[HistoryRow]) -> int:
    by_order: dict[str, list[HistoryRow]] = defaultdict(list)
    for row in history:
        by_order[row.order_id].append(row)
    overlaps = 0
    for rows in by_order.values():
        ordered = sorted(rows, key=lambda item: item.version)
        for previous, current in zip(ordered, ordered[1:]):
            if previous.valid_to is None or previous.valid_to != current.valid_from:
                overlaps += 1
            if previous.is_current:
                overlaps += 1
    return overlaps


def results_payload(output: PipelineOutput) -> dict:
    return {
        "project": "databricks-lakehouse-reliability-lab",
        "evidence_level": "local simulation only, Databricks workspace run pending",
        "metrics": output.metrics,
        "genie_expected_answers": output.genie_answers,
        "gold_daily_preview": output.gold_daily[:10],
        "quarantine_preview": output.quarantine[:10],
    }


def render_results_markdown(payload: dict) -> str:
    metrics = payload["metrics"]
    lines = [
        "# Local proof results",
        "",
        "Evidence level: local Python simulation only. Databricks workspace run is pending.",
        "",
        "| Check | Result |",
        "| --- | ---: |",
        f"| Bronze order rows | {metrics['bronze_order_rows']:,} |",
        f"| Bronze update rows | {metrics['bronze_update_rows']:,} |",
        f"| Quarantined rows | {metrics['quarantined_rows']:,} |",
        f"| Duplicate bronze rows removed | {metrics['duplicate_bronze_rows_removed']:,} |",
        f"| Updates applied | {metrics['updates_applied']:,} |",
        f"| Updates inserted as new orders | {metrics['updates_inserted']:,} |",
        f"| Stale or duplicate updates rejected | {metrics['stale_or_duplicate_updates_rejected']:,} |",
        f"| Current orders | {metrics['current_orders']:,} |",
        f"| SCD2 history rows | {metrics['scd2_history_rows']:,} |",
        f"| SCD2 current rows | {metrics['scd2_current_rows']:,} |",
        f"| SCD2 interval overlaps | {metrics['scd2_interval_overlaps']:,} |",
        f"| Gold daily rows | {metrics['gold_daily_rows']:,} |",
        f"| Silver recognized net revenue | {metrics['silver_recognized_net_revenue']:,.2f} |",
        f"| Gold recognized net revenue | {metrics['gold_recognized_net_revenue']:,.2f} |",
        f"| Recognized revenue reconciliation diff | {metrics['recognized_revenue_reconciliation_diff']:,.2f} |",
        f"| Genie expected answers | {metrics['genie_expected_answer_count']:,} |",
        "",
        "## Boolean checks",
        "",
    ]
    for name, value in metrics["checks"].items():
        lines.append(f"- {name}: {str(value).lower()}")
    lines.extend(
        [
            "",
            "## Quarantine reasons",
            "",
        ]
    )
    for reason, count in metrics["quarantine_reason_counts"].items():
        lines.append(f"- {reason}: {count:,}")
    lines.append("")
    return "\n".join(lines)


def write_results(output: PipelineOutput, results_dir: Path) -> dict:
    results_dir.mkdir(parents=True, exist_ok=True)
    payload = results_payload(output)
    (results_dir / "results.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (results_dir / "results.md").write_text(
        render_results_markdown(payload), encoding="utf-8"
    )
    return payload
