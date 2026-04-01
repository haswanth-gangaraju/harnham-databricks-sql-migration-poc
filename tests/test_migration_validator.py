"""Tests for migration_validator — row-count reconciliation, column comparison, metric parity."""

import sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).parent.parent))
from validation.migration_validator import (
    reconcile_row_counts,
    compare_columns,
    validate_metric_parity,
    generate_validation_summary,
)


# --- Row-count reconciliation ---

def test_reconcile_exact_match():
    r = reconcile_row_counts(1000, 1000, "trades")
    assert r.passed is True and "PASS" in r.message

def test_reconcile_within_tolerance():
    r = reconcile_row_counts(1000, 999, "trades", tolerance=0.002)
    assert r.passed is True

def test_reconcile_fails_large_discrepancy():
    r = reconcile_row_counts(1000, 800, "trades")
    assert r.passed is False and "FAIL" in r.message

def test_reconcile_dedup_reduction_allowed():
    # 5% reduction due to deduplication — should pass
    r = reconcile_row_counts(1000, 950, "trades", allow_dedup_reduction=0.10)
    assert r.passed is True

def test_reconcile_dedup_reduction_too_large():
    # 20% reduction exceeds dedup tolerance
    r = reconcile_row_counts(1000, 800, "trades", allow_dedup_reduction=0.10)
    assert r.passed is False

def test_reconcile_zero_source():
    r = reconcile_row_counts(0, 0, "empty")
    assert r.passed is False and "source_count=0" in r.message


# --- Column comparison ---

SOURCE = [
    {"account_id": "A001", "amount": 1000, "currency": "GBP"},
    {"account_id": "A002", "amount": None, "currency": "USD"},
    {"account_id": "A003", "amount": 500, "currency": "GBP"},
]

TARGET = [
    {"account_id": "A001", "amount": 1000, "currency": "GBP"},
    {"account_id": "A002", "amount": None, "currency": "USD"},
    {"account_id": "A003", "amount": 500, "currency": "GBP"},
]

def test_column_comparison_passes_identical():
    comps = compare_columns(SOURCE, TARGET, ["account_id", "amount", "currency"])
    assert all(c.passed for c in comps)

def test_column_comparison_detects_null_increase():
    bad_target = [
        {"account_id": None, "amount": 1000, "currency": "GBP"},
        {"account_id": None, "amount": None, "currency": "USD"},
        {"account_id": "A003", "amount": 500, "currency": "GBP"},
    ]
    comps = compare_columns(SOURCE, bad_target, ["account_id"], null_rate_tolerance=0.01)
    id_comp = next(c for c in comps if c.column_name == "account_id")
    assert id_comp.passed is False

def test_column_comparison_cardinality_noted():
    different_target = [
        {"currency": "GBP"},
        {"currency": "USD"},
        {"currency": "EUR"},  # new value
    ]
    comps = compare_columns(SOURCE, different_target, ["currency"])
    curr_comp = next(c for c in comps if c.column_name == "currency")
    # null rates match (0%) — should pass, but notes about cardinality
    assert curr_comp.source_unique_count == 2
    assert curr_comp.target_unique_count == 3


# --- Metric parity ---

def test_metric_parity_passes():
    src = {"total_trades": 1500.0, "avg_amount": 750.25}
    tgt = {"total_trades": 1500.0, "avg_amount": 750.25}
    results = validate_metric_parity(src, tgt)
    assert all(r.passed for r in results)

def test_metric_parity_fails_on_difference():
    src = {"total_notional": 10_000_000.0}
    tgt = {"total_notional": 9_500_000.0}
    results = validate_metric_parity(src, tgt, tolerance=0.001)
    assert results[0].passed is False

def test_metric_parity_fails_missing_metric():
    src = {"total_trades": 100.0, "avg_notional": 50000.0}
    tgt = {"total_trades": 100.0}
    results = validate_metric_parity(src, tgt)
    missing = next(r for r in results if r.check_name == "avg_notional")
    assert missing.passed is False

def test_validation_summary_format():
    r = reconcile_row_counts(500, 498, "positions")
    summary = generate_validation_summary([r])
    assert "MIGRATION VALIDATION REPORT" in summary
    assert "PASS" in summary or "FAIL" in summary
