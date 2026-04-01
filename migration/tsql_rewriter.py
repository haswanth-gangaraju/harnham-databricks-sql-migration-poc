"""
T-SQL Pattern Analyser & Databricks SQL Rewrite Helpers.

Analyses SQL Server stored procedures and views for migration compatibility,
classifying constructs by rewrite complexity and generating Databricks SQL equivalents.
"""

import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Tuple


class RewriteComplexity(Enum):
    DIRECT = "direct"       # 1:1 syntax mapping
    MODERATE = "moderate"   # minor rewrites needed
    COMPLEX = "complex"     # logic restructuring required


@dataclass
class TSQLPattern:
    pattern_name: str
    complexity: RewriteComplexity
    occurrences: int = 0
    examples: List[str] = field(default_factory=list)
    databricks_notes: str = ""


@dataclass
class MigrationAnalysis:
    object_name: str
    object_type: str  # "stored_procedure" | "view" | "function"
    patterns: List[TSQLPattern] = field(default_factory=list)
    estimated_complexity: RewriteComplexity = RewriteComplexity.DIRECT
    line_count: int = 0
    warnings: List[str] = field(default_factory=list)

    @property
    def complexity_score(self) -> int:
        weights = {RewriteComplexity.DIRECT: 1, RewriteComplexity.MODERATE: 3, RewriteComplexity.COMPLEX: 7}
        return sum(weights[p.complexity] * p.occurrences for p in self.patterns)


# Patterns that differ between T-SQL and Databricks SQL
TSQL_PATTERNS = {
    "isnull": (r"\bISNULL\s*\(", RewriteComplexity.DIRECT, "Replace ISNULL(a,b) → COALESCE(a,b) or IFNULL(a,b)"),
    "top_n": (r"\bTOP\s+\d+\b", RewriteComplexity.DIRECT, "Replace TOP N → LIMIT N (move to end of query)"),
    "nolock_hint": (r"\bWITH\s*\(\s*NOLOCK\s*\)", RewriteComplexity.DIRECT, "Remove WITH(NOLOCK) — not applicable in Databricks"),
    "temp_table": (r"#\w+", RewriteComplexity.MODERATE, "Replace #temp → CREATE OR REPLACE TEMP VIEW or cache DataFrame"),
    "table_variable": (r"DECLARE\s+@\w+\s+TABLE", RewriteComplexity.MODERATE, "Replace @table_var → CREATE TEMP VIEW or in-memory DataFrame"),
    "cursor": (r"\bDECLARE\s+\w+\s+CURSOR\b", RewriteComplexity.COMPLEX, "Rewrite cursor loops as set-based PySpark or SQL operations"),
    "dynamic_sql": (r"\bEXEC\s+\(\s*@", RewriteComplexity.COMPLEX, "Dynamic SQL requires parameterised Databricks jobs or notebooks"),
    "xml_path": (r"\bFOR\s+XML\b", RewriteComplexity.COMPLEX, "XML aggregation → use COLLECT_LIST + array functions or concat_ws"),
    "window_function": (r"\bOVER\s*\(", RewriteComplexity.DIRECT, "Window functions: same syntax in Databricks SQL"),
    "cte": (r"\bWITH\s+\w+\s+AS\s*\(", RewriteComplexity.DIRECT, "CTEs supported natively in Databricks SQL"),
    "pivot": (r"\bPIVOT\s*\(", RewriteComplexity.MODERATE, "PIVOT → rewrite using CASE WHEN aggregations or Spark pivot()"),
    "string_agg": (r"\bSTRING_AGG\s*\(", RewriteComplexity.DIRECT, "STRING_AGG supported in Databricks SQL 10.4+"),
    "getdate": (r"\bGETDATE\s*\(\s*\)", RewriteComplexity.DIRECT, "Replace GETDATE() → CURRENT_TIMESTAMP() or NOW()"),
    "convert_date": (r"\bCONVERT\s*\(\s*(DATE|DATETIME)", RewriteComplexity.DIRECT, "Replace CONVERT(date, ...) → CAST(... AS DATE)"),
    "identity_col": (r"\bIDENTITY\s*\(\s*1\s*,\s*1\s*\)", RewriteComplexity.MODERATE, "IDENTITY → use GENERATED ALWAYS AS IDENTITY or monotonically_increasing_id()"),
}


def analyse_tsql(sql_text: str, object_name: str, object_type: str = "stored_procedure") -> MigrationAnalysis:
    """
    Analyse T-SQL text and classify migration patterns by complexity.

    Args:
        sql_text: The full T-SQL stored procedure/view/function body
        object_name: Name of the database object
        object_type: One of "stored_procedure", "view", "function"

    Returns:
        MigrationAnalysis with detected patterns and complexity estimate
    """
    analysis = MigrationAnalysis(
        object_name=object_name,
        object_type=object_type,
        line_count=len(sql_text.splitlines()),
    )

    for pattern_key, (regex, complexity, notes) in TSQL_PATTERNS.items():
        matches = re.findall(regex, sql_text, re.IGNORECASE)
        if matches:
            pattern = TSQLPattern(
                pattern_name=pattern_key,
                complexity=complexity,
                occurrences=len(matches),
                examples=matches[:3],
                databricks_notes=notes,
            )
            analysis.patterns.append(pattern)

    # Derive overall complexity
    if analysis.complexity_score == 0:
        analysis.estimated_complexity = RewriteComplexity.DIRECT
    elif analysis.complexity_score <= 5:
        analysis.estimated_complexity = RewriteComplexity.MODERATE
    else:
        analysis.estimated_complexity = RewriteComplexity.COMPLEX

    # Warnings for high-risk patterns
    complex_patterns = [p for p in analysis.patterns if p.complexity == RewriteComplexity.COMPLEX]
    for p in complex_patterns:
        analysis.warnings.append(f"HIGH RISK: '{p.pattern_name}' ({p.occurrences}x) — {p.databricks_notes}")

    return analysis


def rewrite_common_functions(sql_text: str) -> Tuple[str, List[str]]:
    """
    Apply direct 1:1 T-SQL → Databricks SQL rewrites.

    Returns:
        (rewritten_sql, list_of_changes_applied)
    """
    changes = []
    result = sql_text

    rewrites = [
        (r"\bISNULL\s*\(", "COALESCE(", "ISNULL → COALESCE"),
        (r"\bGETDATE\s*\(\s*\)", "CURRENT_TIMESTAMP()", "GETDATE() → CURRENT_TIMESTAMP()"),
        (r"\bGETUTCDATE\s*\(\s*\)", "CURRENT_TIMESTAMP()", "GETUTCDATE() → CURRENT_TIMESTAMP()"),
        (r"\bLEN\s*\(", "LENGTH(", "LEN → LENGTH"),
        (r"\bCHARINDEX\s*\(([^,]+),\s*([^)]+)\)", r"INSTR(\2, \1)", "CHARINDEX → INSTR (args reversed)"),
        (r"\bWITH\s*\(\s*NOLOCK\s*\)", "", "Remove WITH(NOLOCK)"),
        (r"\bNOCOUNT\s+ON\b", "-- NOCOUNT ON (removed)", "SET NOCOUNT ON removed"),
    ]

    for pattern, replacement, description in rewrites:
        new_result = re.sub(pattern, replacement, result, flags=re.IGNORECASE)
        if new_result != result:
            changes.append(description)
            result = new_result

    return result, changes


def generate_migration_report(analyses: List[MigrationAnalysis]) -> str:
    """Generate a text migration assessment report for a set of database objects."""
    direct = [a for a in analyses if a.estimated_complexity == RewriteComplexity.DIRECT]
    moderate = [a for a in analyses if a.estimated_complexity == RewriteComplexity.MODERATE]
    complex_ = [a for a in analyses if a.estimated_complexity == RewriteComplexity.COMPLEX]

    lines = [
        "=" * 60,
        "SQL SERVER → DATABRICKS MIGRATION ASSESSMENT",
        "=" * 60,
        f"Total objects analysed: {len(analyses)}",
        f"  Direct (1:1 rewrite):    {len(direct)}",
        f"  Moderate (minor changes): {len(moderate)}",
        f"  Complex (restructure):   {len(complex_)}",
        "",
    ]

    if complex_:
        lines.append("HIGH RISK OBJECTS (require manual review):")
        for a in complex_:
            lines.append(f"  [{a.object_type}] {a.object_name} (score: {a.complexity_score})")
            for w in a.warnings:
                lines.append(f"    ! {w}")
        lines.append("")

    lines.append("PATTERN FREQUENCY ACROSS ALL OBJECTS:")
    pattern_totals: Dict[str, int] = {}
    for a in analyses:
        for p in a.patterns:
            pattern_totals[p.pattern_name] = pattern_totals.get(p.pattern_name, 0) + p.occurrences
    for name, count in sorted(pattern_totals.items(), key=lambda x: -x[1]):
        lines.append(f"  {name}: {count} occurrences")

    lines.append("=" * 60)
    return "\n".join(lines)
