import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    evaluation,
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
        0.7: Result(counts=Counts(tp=300, fp=0, fn=100)),
        # precise, misses fewer
        0.5: Result(counts=Counts(tp=350, fp=0, fn=50)),
        # misses fewest, not precise enough
        0.3: Result(counts=Counts(tp=390, fp=10, fn=10)),
        # merges nothing
        0.9: Result(counts=Counts(fn=400)),
    }

    assert selection.select(candidates=candidates, target=0.98) == 0.5


def test_select_between_equals():
    candidates = {
        0.6: Result(counts=Counts(tp=350, fp=0, fn=50)),
        0.5: Result(counts=Counts(tp=350, fp=0, fn=50)),
        0.4: Result(counts=Counts(tp=350, fp=1, fn=50)),
    }

    assert selection.select(candidates=candidates, target=0.98) == 0.5


def test_select_without_qualifying_parameters():
    candidates = {0.5: Result(counts=Counts(tp=297, fp=3, fn=0))}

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


def test_select_leaves_out_candidates_without_known_duplicates():
    candidates = {
        # no `match` among the labels: nothing to rank it on
        0.5: Result(counts=Counts(tn=300)),
        0.6: Result(counts=Counts(tp=350, fp=0, fn=50)),
        0.7: Result(counts=Counts(tp=300, fp=0, fn=100)),
    }

    assert selection.select(candidates=candidates, target=0.98) == 0.6


def test_select_without_any_known_duplicate():
    candidates = {
        0.5: Result(counts=Counts(tn=300)),
        0.6: Result(counts=Counts(tn=300)),
    }

    with pytest.raises(selection.NoQualifyingParametersError):
        selection.select(candidates=candidates, target=0.98)


def test_out_of_fold():
    folds = {
        # precise in the first fold only
        0.5: (
            Result(counts=Counts(tp=400, fp=0, fn=10), unsure_merged=3),
            Result(counts=Counts(tp=300, fp=100, fn=10), unsure_merged=4),
        ),
        # precise in both, finds less
        0.7: (
            Result(counts=Counts(tp=300, fp=0, fn=110), unsure_merged=1),
            Result(counts=Counts(tp=290, fp=0, fn=20), unsure_merged=2),
        ),
    }

    honest = selection.out_of_fold(folds=folds, target=0.98)

    # the second fold disqualifies 0.5 for the first one, which is judged at
    # 0.7. the first fold selects 0.5 for the second one, where it does badly
    assert honest.thresholds == (0.7, 0.5)
    assert honest.result.counts == Counts(tp=600, fp=100, fn=120)
    assert honest.result.unsure_merged == 5
    # where selecting on all the labels would have reported no wrong merge
    assert (
        selection.select(
            candidates={
                threshold: evaluation.pool(results=list(results))
                for threshold, results in folds.items()
            },
            target=0.98,
        )
        == 0.7
    )


def test_out_of_fold_when_the_other_folds_select_nothing():
    folds = {
        0.5: (Result(counts=Counts(tp=3, fp=3)), Result(counts=Counts(tp=3, fp=3))),
        0.9: (Result(counts=Counts(tp=2, fp=1)), Result(counts=Counts(tp=2, fp=2))),
    }

    honest = selection.out_of_fold(folds=folds, target=0.98)

    # the most cautious threshold
    assert honest.thresholds == (0.9, 0.9)
    assert honest.result.counts == Counts(tp=4, fp=3)


def test_out_of_fold_needs_two_folds():
    assert selection.out_of_fold(folds={0.5: (Result(),)}) is None
    assert selection.out_of_fold(folds={}) is None
