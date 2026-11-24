"""Deterministic filter for non-domain document-artifact and pipeline-leakage entities.

Targets paper-structure hubs (Figure 2B, Table 1, S1 Fig, Supporting Information),
MinerU/RAG preprocessing leakage (Mineru Docs Only, /home/jovyan/..., Removed Images),
and raw filenames (*.md, *.pdf, *.csv) while avoiding biological false positives
(e.g. LINEs, pLATE52, Group A/B/I).
"""

from __future__ import annotations

import re

# Named (category, RE2-and-Python-compatible regex) rules.
# Every pattern uses standard syntax supported identically by Python `re` and DuckDB RE2.
NOISE_RULES: tuple[tuple[str, str], ...] = (
    (
        "figure_table_panel",
        r"(?i)^(?:(?:supplementary|supplemental|supporting|extended\s+data|appendix)\s+)?"
        r"(?:fig\.?|figs\.?|figure|figures|table|tables|tab\.?|panel|panels|scheme|schemes|"
        r"box|chart|dataset|data\s+s|file|movie|video|audio|equation|eq\.?|section|sec\.?|"
        r"appendix|chapter)\s+"
        r"(?:s?\d+[a-z0-9\-\.,\(\)\/]*(?:\s*(?:and|to|-)\s*s?\d+[a-z0-9\-\.,\(\)\/]*)?|"
        r"[a-z]|i{1,3}|iv|v|vi{0,3})\s*$",
    ),
    (
        "compact_fig_tab",
        r"(?i)^(?:fig|figs|tab|eq|sec)\.\s*s?\d+[a-z0-9\-\.,\(\)\/]*\s*$",
    ),
    (
        "plos_supplementary",
        r"(?i)^s\d+\s+(?:fig\.?|figure|table|file|text|data|appendix|dataset|video|movie|"
        r"checklist)\b.*$",
    ),
    (
        "paper_boilerplate",
        r"(?i)^(?:supporting information|supplementary information|supplementary material|"
        r"supplementary materials|supplementary data|supplementary files?|"
        r"additional file\s*\d*|extended data|source data|data availability|"
        r"acknowledg(?:e)?ments?|author contributions?|competing interests?|"
        r"conflicts? of interest|funding|references|bibliography|abstract|introduction|"
        r"materials and methods|methods|results|discussion|conclusions?|graphical abstract|"
        r"highlights|keywords|table of contents|list of figures|list of tables|"
        r"figure legends?|source file|character count|removed characters?)$",
    ),
    (
        "mineru_pipeline_leak",
        r"(?i)(?:mineru[_\s-]*docs?|/home/jovyan|/home/zczhao|rag[_\s-]*clean(?:ing|ed)|"
        r"removed[_\s]+(?:images|details blocks|sections|lines|chars|characters)|"
        r"original[_\s]+chars|cleaned[_\s]+chars)",
    ),
    (
        "filesystem_path",
        r"(?i)^/(?:home|usr|var|tmp|opt|mnt|data|shared|srv|etc)/.+",
    ),
    (
        "raw_filename",
        r"(?i)\.(?:pdf|md|txt|json|jsonl|csv|tsv|xlsx?|docx?|png|jpe?g|svg|tiff?)$",
    ),
)

_COMPILED_RULES: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (category, re.compile(pattern)) for category, pattern in NOISE_RULES
)


def classify_artifact_noise_entity(name: str) -> str | None:
    """Return the matched noise category for an entity name, or None if clean."""
    cleaned = name.strip()
    if not cleaned:
        return None
    for category, pattern in _COMPILED_RULES:
        if pattern.search(cleaned):
            return category
    return None


def is_artifact_noise_entity(name: str) -> bool:
    """Return True when an entity name matches a known non-domain artifact pattern."""
    return classify_artifact_noise_entity(name) is not None


def artifact_noise_sql_predicate(column: str = "name") -> str:
    """Build a DuckDB RE2 boolean SQL expression matching NOISE_RULES."""
    clauses: list[str] = []
    for _, pattern in NOISE_RULES:
        escaped = pattern.replace("'", "''")
        clauses.append(f"regexp_matches(trim({column}), '{escaped}')")
    return "(" + " OR ".join(clauses) + ")"
