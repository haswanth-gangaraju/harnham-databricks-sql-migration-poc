"""Tests for PySparkTransformer — dedup, running total, merge, aggregation, incremental."""

import sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).parent.parent))
from migration.pyspark_transformer import PySparkTransformer, TransformResult


TRADES = [
    {"trade_id": "T001", "account_id": "A001", "amount": 1000, "trade_date": "2024-01-10", "updated_at": "2024-01-10T09:00:00"},
    {"trade_id": "T002", "account_id": "A002", "amount": 500,  "trade_date": "2024-01-10", "updated_at": "2024-01-10T10:00:00"},
    {"trade_id": "T003", "account_id": "A001", "amount": 2000, "trade_date": "2024-01-11", "updated_at": "2024-01-11T08:00:00"},
    {"trade_id": "T001", "account_id": "A001", "amount": 1100, "trade_date": "2024-01-10", "updated_at": "2024-01-10T11:00:00"},  # dup
]


# --- Deduplication ---

def test_dedup_removes_duplicates():
    t = PySparkTransformer()
    result, stats = t.deduplicate_by_key(TRADES, key_cols=["trade_id"], order_col="updated_at", keep="latest")
    ids = [r["trade_id"] for r in result]
    assert ids.count("T001") == 1
    assert stats.source_rows == 4 and stats.output_rows == 3

def test_dedup_keeps_latest():
    t = PySparkTransformer()
    result, _ = t.deduplicate_by_key(TRADES, key_cols=["trade_id"], order_col="updated_at", keep="latest")
    t001 = next(r for r in result if r["trade_id"] == "T001")
    assert t001["amount"] == 1100  # latest record

def test_dedup_keeps_earliest():
    t = PySparkTransformer()
    result, _ = t.deduplicate_by_key(TRADES, key_cols=["trade_id"], order_col="updated_at", keep="earliest")
    t001 = next(r for r in result if r["trade_id"] == "T001")
    assert t001["amount"] == 1000  # earliest record

def test_dedup_empty_input():
    t = PySparkTransformer()
    result, stats = t.deduplicate_by_key([], key_cols=["trade_id"], order_col="updated_at")
    assert result == [] and stats.source_rows == 0

def test_dedup_no_duplicates_unchanged():
    unique = TRADES[:3]
    t = PySparkTransformer()
    result, stats = t.deduplicate_by_key(unique, key_cols=["trade_id"], order_col="updated_at")
    assert stats.output_rows == 3


# --- Running total ---

def test_running_total_cumulates_within_partition():
    records = [
        {"account_id": "A001", "trade_date": "2024-01-10", "amount": 100},
        {"account_id": "A001", "trade_date": "2024-01-11", "amount": 200},
        {"account_id": "A001", "trade_date": "2024-01-12", "amount": 300},
    ]
    t = PySparkTransformer()
    result = t.add_running_total(records, partition_col="account_id", order_col="trade_date", value_col="amount")
    totals = [r["running_total"] for r in result]
    assert totals == [100.0, 300.0, 600.0]

def test_running_total_resets_per_partition():
    records = [
        {"account_id": "A001", "trade_date": "2024-01-10", "amount": 100},
        {"account_id": "A002", "trade_date": "2024-01-10", "amount": 50},
    ]
    t = PySparkTransformer()
    result = t.add_running_total(records, partition_col="account_id", order_col="trade_date", value_col="amount")
    by_account = {r["account_id"]: r["running_total"] for r in result}
    assert by_account["A001"] == 100.0 and by_account["A002"] == 50.0


# --- Incremental merge ---

def test_merge_inserts_new_rows():
    existing = [{"trade_id": "T001", "amount": 1000, "status": "open"}]
    incoming = [{"trade_id": "T002", "amount": 500, "status": "open"}]
    t = PySparkTransformer()
    merged, stats = t.apply_incremental_merge(existing, incoming, key_col="trade_id", update_cols=["amount", "status"])
    assert stats["inserts"] == 1 and len(merged) == 2

def test_merge_updates_changed_rows():
    existing = [{"trade_id": "T001", "amount": 1000, "status": "open"}]
    incoming = [{"trade_id": "T001", "amount": 1100, "status": "closed"}]
    t = PySparkTransformer()
    merged, stats = t.apply_incremental_merge(existing, incoming, key_col="trade_id", update_cols=["amount", "status"])
    assert stats["updates"] == 1
    updated = next(r for r in merged if r["trade_id"] == "T001")
    assert updated["amount"] == 1100 and updated["status"] == "closed"

def test_merge_unchanged_row_not_counted_as_update():
    existing = [{"trade_id": "T001", "amount": 1000, "status": "open"}]
    incoming = [{"trade_id": "T001", "amount": 1000, "status": "open"}]
    t = PySparkTransformer()
    _, stats = t.apply_incremental_merge(existing, incoming, key_col="trade_id", update_cols=["amount", "status"])
    assert stats["unchanged"] == 1 and stats["updates"] == 0


# --- Aggregation mart ---

def test_aggregate_sums_by_group():
    records = [
        {"account_id": "A001", "currency": "GBP", "amount": 100},
        {"account_id": "A001", "currency": "GBP", "amount": 200},
        {"account_id": "A002", "currency": "USD", "amount": 50},
    ]
    t = PySparkTransformer()
    result = t.aggregate_to_mart(records, group_cols=["account_id", "currency"], sum_cols=["amount"])
    a001 = next(r for r in result if r["account_id"] == "A001")
    assert a001["amount_total"] == 300.0

def test_aggregate_empty_returns_empty():
    t = PySparkTransformer()
    result = t.aggregate_to_mart([], group_cols=["account_id"], sum_cols=["amount"])
    assert result == []


# --- Incremental filter ---

def test_incremental_filter_returns_newer_records():
    records = [
        {"trade_id": "T001", "updated_at": "2024-01-10T10:00:00"},
        {"trade_id": "T002", "updated_at": "2024-01-11T10:00:00"},
        {"trade_id": "T003", "updated_at": "2024-01-12T10:00:00"},
    ]
    t = PySparkTransformer({"watermark_col": "updated_at"})
    filtered, new_wm = t.filter_incremental(records, watermark_value="2024-01-10T10:00:00")
    ids = [r["trade_id"] for r in filtered]
    assert "T001" not in ids and "T002" in ids and "T003" in ids
    assert new_wm == "2024-01-12T10:00:00"

def test_incremental_filter_full_load_on_none_watermark():
    records = [
        {"trade_id": "T001", "updated_at": "2024-01-10T10:00:00"},
        {"trade_id": "T002", "updated_at": "2024-01-11T10:00:00"},
    ]
    t = PySparkTransformer({"watermark_col": "updated_at"})
    filtered, new_wm = t.filter_incremental(records, watermark_value=None)
    assert len(filtered) == 2
    assert new_wm == "2024-01-11T10:00:00"
