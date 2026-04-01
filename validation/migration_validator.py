"""
Migration Validation Framework.

Validates migrated datasets between SQL Server (source) and Databricks (target):
- Row-count reconciliation with configurable tolerance
- Column-level completeness comparison
- Value distribution spot-checks
- Calculated metric parity checks
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


@dataclass
class ColumnComparison:
    column_name: str
    source_null_rate: float
    target_null_rate: float
    null_rate_diff: float
    source_unique_count: int
    target_unique_count: int
    passed: bool
    notes: str = ""


@dataclass
class ValidationResult:
    check_name: str
    passed: bool
    source_value: float
    target_value: float
    diff_pct: float
    tolerance: float
    message: str
    column_comparisons: List[ColumnComparison] = field(default_factory=list)


def reconcile_row_counts(
    source_count: int,
    target_count: int,
    label: str,
    tolerance: float = 0.001,
    allow_dedup_reduction: float = 0.10,
) -> ValidationResult:
    """
    Reconcile row counts between SQL Server source and Databricks target.

    Args:
        source_count: Row count from SQL Server
        target_count: Row count from Databricks after migration
        label: Descriptive label for reporting
        tolerance: Acceptable deviation (default 0.1%)
        allow_dedup_reduction: Max allowed reduction due to deduplication (default 10%)

    Returns:
        ValidationResult with pass/fail and diagnostic message
    """
    if source_count == 0:
        return ValidationResult(
            check_name=label,
            passed=False,
            source_value=0,
            target_value=target_count,
            diff_pct=0.0,
            tolerance=tolerance,
            message=f"FAIL '{label}': source_count=0 — no data to validate",
        )

    diff = abs(source_count - target_count) / source_count
    reduction = (source_count - target_count) / source_count

    # Allow target to be smaller than source (deduplication is expected)
    if target_count < source_count and reduction <= allow_dedup_reduction:
        return ValidationResult(
            check_name=label,
            passed=True,
            source_value=source_count,
            target_value=target_count,
            diff_pct=diff * 100,
            tolerance=tolerance,
            message=(
                f"PASS '{label}': source={source_count} target={target_count} "
                f"({diff:.2%} reduction — within deduplication tolerance {allow_dedup_reduction:.0%})"
            ),
        )

    if diff > tolerance:
        return ValidationResult(
            check_name=label,
            passed=False,
            source_value=source_count,
            target_value=target_count,
            diff_pct=diff * 100,
            tolerance=tolerance,
            message=(
                f"FAIL '{label}': source={source_count} target={target_count} "
                f"({diff:.2%} > tolerance {tolerance:.2%})"
            ),
        )

    return ValidationResult(
        check_name=label,
        passed=True,
        source_value=source_count,
        target_value=target_count,
        diff_pct=diff * 100,
        tolerance=tolerance,
        message=f"PASS '{label}': source={source_count} target={target_count} ({diff:.4%} deviation)",
    )


def compare_columns(
    source_records: List[Dict],
    target_records: List[Dict],
    columns: List[str],
    null_rate_tolerance: float = 0.02,
) -> List[ColumnComparison]:
    """
    Compare null rates and cardinality between source and target for each column.

    Args:
        source_records: Rows from SQL Server
        target_records: Rows from Databricks after migration
        columns: Columns to compare
        null_rate_tolerance: Max acceptable null rate difference (default 2%)
    """
    comparisons = []
    n_src = len(source_records) or 1
    n_tgt = len(target_records) or 1

    for col in columns:
        src_nulls = sum(1 for r in source_records if r.get(col) is None or r.get(col) == "")
        tgt_nulls = sum(1 for r in target_records if r.get(col) is None or r.get(col) == "")
        src_null_rate = src_nulls / n_src
        tgt_null_rate = tgt_nulls / n_tgt
        null_diff = abs(src_null_rate - tgt_null_rate)

        src_unique = len({r.get(col) for r in source_records if r.get(col) is not None})
        tgt_unique = len({r.get(col) for r in target_records if r.get(col) is not None})

        passed = null_diff <= null_rate_tolerance

        notes = ""
        if not passed:
            notes = f"Null rate diff {null_diff:.1%} exceeds tolerance {null_rate_tolerance:.1%}"
        elif src_unique != tgt_unique:
            notes = f"Cardinality differs: source={src_unique} target={tgt_unique} (informational)"

        comparisons.append(ColumnComparison(
            column_name=col,
            source_null_rate=src_null_rate,
            target_null_rate=tgt_null_rate,
            null_rate_diff=null_diff,
            source_unique_count=src_unique,
            target_unique_count=tgt_unique,
            passed=passed,
            notes=notes,
        ))

    return comparisons


def validate_metric_parity(
    source_metrics: Dict[str, float],
    target_metrics: Dict[str, float],
    tolerance: float = 0.001,
) -> List[ValidationResult]:
    """
    Compare calculated metrics between SQL Server stored procedure output
    and Databricks dbt mart model output.

    Args:
        source_metrics: {metric_name: value} from SQL Server
        target_metrics: {metric_name: value} from Databricks mart
        tolerance: Acceptable relative difference (default 0.1%)
    """
    results = []
    for metric, src_val in source_metrics.items():
        tgt_val = target_metrics.get(metric)
        if tgt_val is None:
            results.append(ValidationResult(
                check_name=metric,
                passed=False,
                source_value=src_val,
                target_value=0.0,
                diff_pct=100.0,
                tolerance=tolerance,
                message=f"FAIL '{metric}': metric missing from target",
            ))
            continue

        if src_val == 0:
            passed = tgt_val == 0
            diff_pct = 0.0 if passed else 100.0
        else:
            diff = abs(src_val - tgt_val) / abs(src_val)
            passed = diff <= tolerance
            diff_pct = diff * 100

        results.append(ValidationResult(
            check_name=metric,
            passed=passed,
            source_value=src_val,
            target_value=tgt_val,
            diff_pct=diff_pct,
            tolerance=tolerance,
            message=(
                f"{'PASS' if passed else 'FAIL'} '{metric}': "
                f"source={src_val:.4f} target={tgt_val:.4f} ({diff_pct:.4f}% diff)"
            ),
        ))

    return results


def generate_validation_summary(results: List[ValidationResult]) -> str:
    """Format validation results as a human-readable migration checkpoint report."""
    total = len(results)
    passed = sum(1 for r in results if r.passed)
    lines = [
        "=" * 60,
        "MIGRATION VALIDATION REPORT",
        "=" * 60,
        f"Checks: {passed}/{total} PASSED",
        "",
    ]
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        lines.append(f"  [{status}] {r.message}")
        for cc in r.column_comparisons:
            cc_status = "PASS" if cc.passed else "FAIL"
            lines.append(
                f"         [{cc_status}] {cc.column_name}: "
                f"null_rate {cc.source_null_rate:.1%} → {cc.target_null_rate:.1%}"
                + (f" — {cc.notes}" if cc.notes else "")
            )
    lines.append("=" * 60)
    return "\n".join(lines)
