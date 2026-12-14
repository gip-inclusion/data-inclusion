from collections import Counter

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    labels,
    report,
    selection,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training.evaluation import (  # noqa: E501
    Blocking,
    Counts,
    Evaluation,
    Result,
)


@pytest.fixture
def evaluation():
    return Evaluation(
        labels=Counter({labels.MATCH: 4, labels.DISTINCT: 3, labels.UNSURE: 1}),
        missing=2,
        pairs=frozenset(LABEL_BY_PAIR),
        n_folds=5,
        candidates={
            0.5: Result(
                counts=Counts(tp=4, fp=0, fn=0, tn=3),
                by_sources={("dora", "soliguide"): Counts(tp=4, tn=3)},
                merged=frozenset({("a", "b")}),
                sizes=(Counter({2: 3, 4: 1}), Counter({2: 5, 30: 1})),
            ),
            0.7: Result(counts=Counts(tp=2, fp=1, fn=2, tn=2)),
        },
        folds={
            0.5: (
                Result(counts=Counts(tp=20, tn=3), unsure_merged=1),
                Result(counts=Counts(tp=20, tn=3), unsure_merged=2),
            ),
            0.7: (
                Result(counts=Counts(tp=10, fn=10, tn=3)),
                Result(counts=Counts(tp=10, fn=10, tn=3)),
            ),
        },
        candidates_blocking=Blocking(
            pairs=1200,
            compared=frozenset({("a", "b"), ("c", "d")}),
        ),
        committed=Result(
            counts=Counts(tp=3, fp=1, fn=1, tn=2),
            merged=frozenset({("c", "d")}),
            sizes=(Counter({2: 6}),),
        ),
        committed_pairs=frozenset({("c", "d")}),
        committed_blocking=Blocking(pairs=900, compared=frozenset({("c", "d")})),
        baseline=Result(counts=Counts(tp=1, fp=0, fn=3, tn=3)),
    )


LABEL_BY_PAIR = {
    ("a", "b"): labels.MATCH,
    ("c", "d"): labels.DISTINCT,
    ("e", "f"): labels.MATCH,
}


def test_summary(evaluation):
    summary = report.summary(
        evaluation=evaluation,
        n_records=1000,
        target=0.5,
        selected=0.5,
        label_by_pair=LABEL_BY_PAIR,
    )

    assert "4 `match`, 3 `distinct`, 1 `unsure`" in summary
    assert "| committed model | 0.750 |" in summary
    assert "| same SIRET | 1.000 |" in summary
    assert "| 0.5 | 1.000 | 0.510 to 1.000 | 1.000 |" in summary
    assert "| 30 | 1 | 0 | **selected** |" in summary
    # each fold at the threshold the other one selects, added up
    assert "| 40 | 0 | 0 | 6 | 3 | 0.5, 0.5 |" in summary
    # of the two labelled duplicates
    assert "| committed model | 900 | 0 |" in summary
    assert "| candidates | 1200 | 1 |" in summary
    assert "Labelled duplicates the candidates do not compare: 1." in summary
    assert "- `e` / `f`" in summary
    assert "| dora / soliguide | 1.000 | 1.000 | 4 | 0 | 0 | 3 |" in summary
    # clusters of 2, 3 to 5, 6 to 20, 21 to 50, above: the average of both folds
    assert "| selected | 4 | 0 | 0 | 0 | 0 | 30 |" in summary
    assert "Merged by the candidate only: 1 pairs (1 `match`" in summary
    assert "- `c` / `d`: distinct" in summary


def test_summary_without_selection(evaluation):
    summary = report.summary(
        evaluation=evaluation,
        n_records=1000,
        target=0.98,
        selected=None,
        label_by_pair=LABEL_BY_PAIR,
    )

    assert "No candidate reaches a precision of 0.98." in summary
    assert "**selected**" not in summary
    assert "## Selected" not in summary


def test_diff_summary():
    summary = report.diff_summary(
        changes={selection.GAINED: [("a", "b")], selection.LOST: []},
        n_old=10,
        n_new=11,
    )

    assert "| 10 | 11 | 1 | 0 |" in summary


def test_detail(structure_factory):
    detail = report.detail(
        sections={"gained": [("a", "b")], "lost": []},
        structures={
            "a": structure_factory(id="a", nom="nom a"),
            "b": structure_factory(id="b", nom="nom b"),
        },
        label_by_pair=LABEL_BY_PAIR,
    )

    assert "=== gained: 1 pairs ===" in detail
    assert "label: match" in detail
    assert "nom a" in detail
    assert "=== lost: 0 pairs ===" in detail
