"""What a human reads to decide whether a model can replace the previous one.

The summary only holds figures and ids: it can be pasted in a pull request.
The detail shows data from the structures: it stays on the machine.
"""

from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Pair
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    annotation,
    labels as lbl,
    selection,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training.evaluation import (  # noqa: E501
    Counts,
    Evaluation,
    Result,
)

SIZE_BUCKETS = [(2, 2), (3, 5), (6, 20), (21, 50), (51, None)]
# pairs listed in the summary, per section
MAX_LISTED = 50


def _ratio(value: float | None) -> str:
    return "-" if value is None else f"{value:.3f}"


def _interval(interval: tuple[float, float]) -> str:
    return f"{interval[0]:.3f} to {interval[1]:.3f}"


def _table(*, header: list[str], rows: list[list[Any]]) -> str:
    lines = [header, ["---"] * len(header), *rows]
    return "\n".join(
        "| " + " | ".join(str(cell) for cell in line) + " |" for line in lines
    )


def _metrics(counts: Counts) -> list[str]:
    return [
        _ratio(counts.precision),
        _interval(counts.precision_interval),
        _ratio(counts.recall),
        _interval(counts.recall_interval),
        _ratio(counts.f_half),
        counts.tp,
        counts.fp,
        counts.fn,
        counts.tn,
    ]


METRICS_HEADER = [
    "precision",
    "95% interval",
    "recall",
    "95% interval",
    "F0.5",
    "TP",
    "FP",
    "FN",
    "TN",
]


def _sizes(result: Result) -> list[str]:
    """Clusters per size, averaged over the clusterings behind a result."""
    cells = []
    for low, high in SIZE_BUCKETS:
        total = sum(
            count
            for sizes in result.sizes
            for size, count in sizes.items()
            if size >= low and (high is None or size <= high)
        )
        cells.append(f"{total / len(result.sizes):.0f}" if result.sizes else "-")
    return cells


SIZES_HEADER = [
    f"{low}" if low == high else f"{low}+" if high is None else f"{low} to {high}"
    for low, high in SIZE_BUCKETS
]


def summary(
    *,
    evaluation: Evaluation,
    n_records: int,
    target: float,
    selected: tuple[float, float] | None,
    label_by_pair: dict[Pair, str],
) -> str:
    counts = evaluation.labels
    parts = [
        "# Deduplication model evaluation",
        f"{n_records} structures. Labels used:"
        f" {counts[lbl.MATCH]} `match`, {counts[lbl.DISTINCT]} `distinct`,"
        f" {counts[lbl.UNSURE]} `unsure` (neither right nor wrong, not learnt from)."
        f" {evaluation.missing} labels left out: a structure is not in the dataset.",
        "How to read this:\n\n"
        f"- Candidates are judged on pairs they did not learn from"
        f" ({evaluation.n_folds} folds, the figures of all folds added up)."
        " The committed model is judged on all pairs, and may have learnt from"
        " some of them.\n"
        "- Labelled pairs are not a random sample of the pairs a model merges:"
        " most were drawn among those the committed model merges or scores"
        " above 0.2. Precision and recall hold for these pairs, and favour the"
        " committed model.\n"
        f"- A candidate qualifies when the lower bound of its precision interval"
        f" reaches {target}.",
        "## References",
        _table(
            header=["", *METRICS_HEADER, "unsure merged"],
            rows=[
                [name, *_metrics(result.counts), result.unsure_merged]
                for name, result in [
                    ("committed model", evaluation.committed),
                    ("same SIRET", evaluation.baseline),
                ]
            ],
        ),
        "## Candidates",
        _table(
            header=[
                "recall",
                "threshold",
                *METRICS_HEADER,
                "unsure merged",
                "largest cluster",
                "clusters above 20",
                "above 50",
                "",
            ],
            rows=[
                [
                    recall,
                    threshold,
                    *_metrics(result.counts),
                    result.unsure_merged,
                    result.largest_cluster,
                    result.clusters_above(20),
                    result.clusters_above(50),
                    "**selected**"
                    if (recall, threshold) == selected
                    else "qualifies"
                    if result.counts.precision is not None
                    and result.counts.precision_interval[0] >= target
                    else "",
                ]
                for (recall, threshold), result in sorted(evaluation.candidates.items())
            ],
        ),
    ]

    if selected is None:
        parts.append(f"No candidate reaches a precision of {target}.")
        return "\n\n".join(parts) + "\n"

    result = evaluation.candidates[selected]
    parts += [
        f"## Selected: recall {selected[0]}, threshold {selected[1]}",
        "The qualifying candidate that finds the most duplicates.",
        "### Per pair of sources",
        _table(
            header=["sources", "precision", "recall", "TP", "FP", "FN", "TN"],
            rows=[
                [
                    " / ".join(sources),
                    _ratio(counts.precision),
                    _ratio(counts.recall),
                    counts.tp,
                    counts.fp,
                    counts.fn,
                    counts.tn,
                ]
                for sources, counts in sorted(result.by_sources.items())
            ],
        ),
        "### Clusters per size",
        "On the whole dataset. For the candidate, the average over the folds.",
        _table(
            header=["", *SIZES_HEADER, "largest"],
            rows=[
                [name, *_sizes(model), model.largest_cluster]
                for name, model in [
                    ("committed model", evaluation.committed),
                    ("selected", result),
                ]
            ],
        ),
        "### Labelled pairs on which it differs from the committed model",
    ]
    for title, pairs in [
        ("Merged by the candidate only", result.merged - evaluation.committed.merged),
        (
            "Merged by the committed model only",
            evaluation.committed.merged - result.merged,
        ),
    ]:
        by_label = {
            value: sum(label_by_pair[pair] == value for pair in pairs)
            for value in lbl.VALUES
        }
        parts.append(
            f"{title}: {len(pairs)} pairs ("
            + ", ".join(f"{count} `{value}`" for value, count in by_label.items())
            + ")."
        )
        if pairs:
            parts.append(
                "\n".join(
                    f"- `{left}` / `{right}`: {label_by_pair[(left, right)]}"
                    for left, right in sorted(pairs)[:MAX_LISTED]
                )
            )
    return "\n\n".join(parts) + "\n"


def diff_summary(*, changes: dict[str, list[Pair]], n_old: int, n_new: int) -> str:
    """What changes on the whole dataset when the new model replaces the old one."""
    return (
        "\n## New model against the committed one, on the whole dataset\n\n"
        + _table(
            header=["pairs merged before", "after", "gained", "lost"],
            rows=[
                [
                    n_old,
                    n_new,
                    len(changes[selection.GAINED]),
                    len(changes[selection.LOST]),
                ]
            ],
        )
        + "\n"
    )


def detail(
    *,
    sections: dict[str, list[Pair]],
    structures: dict[str, dict[str, Any]],
    label_by_pair: dict[Pair, str],
) -> str:
    """The structures of some pairs, side by side. Not to be shared."""
    parts = []
    for title, pairs in sections.items():
        parts.append(f"=== {title}: {len(pairs)} pairs ===")
        for left, right in pairs:
            parts.append(
                f"label: {label_by_pair.get((left, right), 'none')}\n"
                + annotation.render(left=structures[left], right=structures[right])
            )
    return "\n\n".join(parts) + "\n"
