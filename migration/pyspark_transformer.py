"""
PySpark Transformation Layer.

Implements PySpark equivalents of common SQL Server stored procedure patterns —
aggregations, window calculations, deduplication, and incremental merge logic
that map to the dbt intermediate/mart layer in Databricks.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


@dataclass
class TransformResult:
    source_rows: int
    output_rows: int
    columns_written: List[str]
    warnings: List[str]

    @property
    def row_reduction_pct(self) -> float:
        if self.source_rows == 0:
            return 0.0
        return (self.source_rows - self.output_rows) / self.source_rows * 100


class PySparkTransformer:
    """
    Implements PySpark transformation patterns that replace T-SQL stored procedures.
    Works with plain Python dicts to mirror the Databricks DataFrame API
    without requiring a Spark cluster in the test environment.
    """

    def __init__(self, config: Optional[Dict] = None):
        self.config = config or {}
        self.partition_col = self.config.get("partition_col", "trade_date")
        self.watermark_col = self.config.get("watermark_col", "updated_at")

    def deduplicate_by_key(
        self,
        records: List[Dict],
        key_cols: List[str],
        order_col: str,
        keep: str = "latest",
    ) -> Tuple[List[Dict], TransformResult]:
        """
        Deduplicates records by key columns, keeping the latest (or earliest) by order_col.
        Mirrors: ROW_NUMBER() OVER (PARTITION BY key_cols ORDER BY order_col DESC) = 1
        """
        if not records:
            return [], TransformResult(0, 0, [], [])

        grouped: Dict[tuple, List[Dict]] = {}
        for r in records:
            key = tuple(r.get(c) for c in key_cols)
            grouped.setdefault(key, []).append(r)

        result = []
        for _, group in grouped.items():
            valid = [r for r in group if r.get(order_col) is not None]
            if not valid:
                continue
            reverse = (keep == "latest")
            winner = sorted(valid, key=lambda r: str(r[order_col]), reverse=reverse)[0]
            result.append(winner)

        warnings = []
        multi_row_keys = sum(1 for g in grouped.values() if len(g) > 1)
        if multi_row_keys:
            warnings.append(
                f"Deduplication removed {len(records) - len(result)} duplicate rows across {multi_row_keys} keys"
            )

        output_cols = list(records[0].keys()) if records else []
        return result, TransformResult(len(records), len(result), output_cols, warnings)

    def add_running_total(
        self,
        records: List[Dict],
        partition_col: str,
        order_col: str,
        value_col: str,
        output_col: str = "running_total",
    ) -> List[Dict]:
        """
        Adds a running total column within partitions ordered by order_col.
        Mirrors: SUM(value_col) OVER (PARTITION BY partition_col ORDER BY order_col)
        """
        if not records:
            return []

        grouped: Dict = {}
        for r in records:
            key = r.get(partition_col)
            grouped.setdefault(key, []).append(r)

        result = []
        for _, group in grouped.items():
            sorted_group = sorted(group, key=lambda r: str(r.get(order_col, "")))
            running = 0.0
            for r in sorted_group:
                val = r.get(value_col)
                try:
                    running += float(val) if val is not None else 0.0
                except (ValueError, TypeError):
                    pass
                result.append({**r, output_col: round(running, 4)})

        return result

    def apply_incremental_merge(
        self,
        existing: List[Dict],
        incoming: List[Dict],
        key_col: str,
        update_cols: List[str],
    ) -> Tuple[List[Dict], Dict[str, int]]:
        """
        Implements MERGE (UPSERT) logic: updates matching rows, inserts new ones.
        Mirrors: MERGE target USING source ON key_col WHEN MATCHED ... WHEN NOT MATCHED ...

        Returns:
            (merged_records, stats: {inserts, updates, unchanged})
        """
        existing_map = {r[key_col]: r.copy() for r in existing if r.get(key_col) is not None}
        stats = {"inserts": 0, "updates": 0, "unchanged": 0}

        for new_row in incoming:
            key = new_row.get(key_col)
            if key is None:
                continue
            if key in existing_map:
                old_row = existing_map[key]
                changed = any(old_row.get(c) != new_row.get(c) for c in update_cols)
                if changed:
                    existing_map[key] = {**old_row, **{c: new_row[c] for c in update_cols}}
                    stats["updates"] += 1
                else:
                    stats["unchanged"] += 1
            else:
                existing_map[key] = new_row.copy()
                stats["inserts"] += 1

        return list(existing_map.values()), stats

    def aggregate_to_mart(
        self,
        records: List[Dict],
        group_cols: List[str],
        sum_cols: List[str],
        count_col: Optional[str] = None,
    ) -> List[Dict]:
        """
        Group-by aggregation with SUM and COUNT — replaces T-SQL GROUP BY stored procedures.
        Outputs mart-layer records suitable for BI consumption.
        """
        if not records:
            return []

        grouped: Dict[tuple, Dict] = {}
        for r in records:
            key = tuple(r.get(c) for c in group_cols)
            if key not in grouped:
                grouped[key] = {c: r.get(c) for c in group_cols}
                for col in sum_cols:
                    grouped[key][f"{col}_total"] = 0.0
                if count_col:
                    grouped[key]["record_count"] = 0

            for col in sum_cols:
                val = r.get(col)
                try:
                    grouped[key][f"{col}_total"] += float(val) if val is not None else 0.0
                except (ValueError, TypeError):
                    pass

            if count_col:
                grouped[key]["record_count"] += 1

        return list(grouped.values())

    def filter_incremental(
        self,
        records: List[Dict],
        watermark_value: Optional[str],
        watermark_col: Optional[str] = None,
    ) -> Tuple[List[Dict], str]:
        """
        Filters records newer than the watermark (incremental load pattern).
        Returns (filtered_records, new_watermark_value).
        """
        col = watermark_col or self.watermark_col

        if watermark_value is None:
            timestamps = [str(r[col]) for r in records if r.get(col) is not None]
            new_wm = max(timestamps) if timestamps else ""
            return records, new_wm

        filtered = [
            r for r in records
            if r.get(col) is not None and str(r[col]) > str(watermark_value)
        ]
        all_ts = [str(r[col]) for r in records if r.get(col) is not None]
        new_wm = max(all_ts) if all_ts else watermark_value
        return filtered, new_wm
