import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    labels,
    selection,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training.evaluation import (  # noqa: E501
    Counts,
    Result,
)


def test_select():
    candidates = {
        # precise, misses many duplicates
        (0.9, 0.7): Result(counts=Counts(tp=300, fp=0, fn=100)),
        # precise, misses fewer
        (0.9, 0.5): Result(counts=Counts(tp=350, fp=0, fn=50)),
        # misses fewest, not precise enough
        (0.9, 0.3): Result(counts=Counts(tp=390, fp=10, fn=10)),
        # merges nothing
        (0.9, 0.9): Result(counts=Counts(fn=400)),
    }

    assert selection.select(candidates=candidates, target=0.98) == (0.9, 0.5)


def test_select_between_equals():
    candidates = {
        (1.0, 0.5): Result(counts=Counts(tp=350, fp=0, fn=50)),
        (0.9, 0.6): Result(counts=Counts(tp=350, fp=0, fn=50)),
        (0.9, 0.5): Result(counts=Counts(tp=350, fp=0, fn=50)),
        (0.8, 0.5): Result(counts=Counts(tp=350, fp=1, fn=50)),
    }

    assert selection.select(candidates=candidates, target=0.98) == (0.9, 0.5)


def test_select_without_qualifying_parameters():
    candidates = {(0.9, 0.5): Result(counts=Counts(tp=297, fp=3, fn=0))}

    with pytest.raises(selection.NoQualifyingParametersError, match="0.971"):
        selection.select(candidates=candidates, target=0.98)


def test_usable_labels():
    all_labels = [
        labels.make(left="a", right="b", label=labels.MATCH),
        labels.make(left="a", right="c", label=labels.DISTINCT),
        labels.make(left="b", right="c", label=labels.UNSURE),
        labels.make(left="a", right="gone", label=labels.MATCH),
    ]

    assert (
        selection.usable_labels(labels=all_labels, ids={"a", "b", "c"})
        == all_labels[:2]
    )


def test_diff():
    changes = selection.diff(
        old={("a", "b"), ("c", "d")},
        new={("c", "d"), ("e", "f"), ("a", "c")},
    )

    assert changes == {
        selection.GAINED: [("a", "c"), ("e", "f")],
        selection.LOST: [("a", "b")],
    }


def test_diff_batch():
    changes = {
        selection.GAINED: [(f"a{index:02}", f"b{index:02}") for index in range(30)],
        selection.LOST: [("c", "d"), ("e", "f")],
    }

    batch = selection.diff_batch(changes=changes, labelled={("c", "d")}, size=10)

    assert [pair["stratum"] for pair in batch] == [selection.GAINED] * 10 + [
        selection.LOST
    ]
    assert batch[-1] == {"left": "e", "right": "f", "stratum": selection.LOST}
    assert batch == selection.diff_batch(
        changes=changes, labelled={("c", "d")}, size=10
    )
