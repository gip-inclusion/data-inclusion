from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import records
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.inference import (
    clusters,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Matcher


class InvalidResultsError(Exception):
    pass


def check(*, rows: list[dict]) -> None:
    """What whoever reads the results relies on: a structure is in one
    cluster only, and every value is there."""
    problems = []
    ids = [row["structure_id"] for row in rows]
    repeated = len(ids) - len(set(ids))
    if repeated > 0:
        problems.append(f"{repeated} structures are in several clusters")
    for column in ("structure_id", "cluster_id", "score"):
        missing = sum(
            row[column] is None or row[column] != row[column]  # nan
            for row in rows
        )
        if missing > 0:
            problems.append(f"{missing} rows have no {column}")
    if problems:
        raise InvalidResultsError("; ".join(problems))


def deduplicate(
    *,
    data: list[dict[str, Any]],
    matcher: Matcher,
    exclusions: records.Exclusions = records.Exclusions(),
) -> list[dict]:
    """Group the structures that are the same one.

    Takes structures with the columns of `records.INPUT_COLUMNS`, and returns
    one row (`structure_id`, `cluster_id`, `score`) per structure that has at
    least one duplicate.
    """
    prepared = records.prepare(structures=data, exclusions=exclusions)
    # a matcher needs at least a pair to work on
    if len(prepared) < 2:
        return []
    rows = clusters.to_rows(clusters=matcher.predict(records=prepared))
    check(rows=rows)
    return rows
