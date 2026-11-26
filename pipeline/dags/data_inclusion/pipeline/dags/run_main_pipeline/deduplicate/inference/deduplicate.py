from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import records
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.inference import (
    clusters,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Matcher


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
    return clusters.to_rows(clusters=matcher.predict(records=prepared))
