from collections import Counter

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Cluster
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.tests.conftest import (
    ScoringMatcher,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    evaluation,
    labels,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training.evaluation import (  # noqa: E501
    Counts,
)


@pytest.mark.parametrize(
    ("successes", "total", "expected"),
    [
        pytest.param(297, 297, (0.9872, 1.0), id="all"),
        pytest.param(297, 300, (0.9710, 0.9966), id="most"),
        pytest.param(0, 10, (0.0, 0.2775), id="none"),
        pytest.param(0, 0, (0.0, 1.0), id="no observation"),
    ],
)
def test_wilson(successes, total, expected):
    interval = evaluation.wilson(successes=successes, total=total)

    assert interval == pytest.approx(expected, abs=1e-4)


def test_counts():
    counts = Counts(tp=8, fp=2, fn=8, tn=5)

    assert counts.precision == 0.8
    assert counts.recall == 0.5
    # (1 + 0.5²) × P × R / (0.5² × P + R)
    assert counts.f_half == pytest.approx(1.25 * 0.8 * 0.5 / (0.25 * 0.8 + 0.5))
    assert counts.precision_interval == evaluation.wilson(successes=8, total=10)
    assert counts.recall_interval == evaluation.wilson(successes=8, total=16)


def test_counts_without_pairs():
    counts = Counts()

    assert counts.precision is None
    assert counts.recall is None
    assert counts.f_half is None


def test_measure():
    records = {
        "a": {"source": "dora"},
        "b": {"source": "soliguide"},
        "c": {"source": "dora"},
        "d": {"source": "dora"},
    }

    result = evaluation.measure(
        labels=[
            labels.make(left="a", right="b", label=labels.MATCH),
            labels.make(left="a", right="c", label=labels.MATCH),
            labels.make(left="b", right="c", label=labels.DISTINCT),
            labels.make(left="b", right="d", label=labels.DISTINCT),
            labels.make(left="a", right="d", label=labels.UNSURE),
            labels.make(left="c", right="d", label=labels.UNSURE),
        ],
        records=records,
        merged_pairs={("a", "b"), ("b", "c"), ("a", "d")},
        clusters=[Cluster(members=("a", "b", "c", "d"), scores=(1.0,) * 4)],
    )

    assert result.counts == Counts(tp=1, fp=1, fn=1, tn=1)
    assert result.by_sources == {
        ("dora", "soliguide"): Counts(tp=1, fp=1, tn=1),
        ("dora", "dora"): Counts(fn=1),
    }
    assert result.unsure_merged == 1
    assert result.merged == {("a", "b"), ("b", "c"), ("a", "d")}
    assert result.sizes == (Counter({4: 1}),)


def test_result_cluster_sizes():
    result = evaluation.Result(
        sizes=(Counter({2: 10, 21: 1}), Counter({2: 8, 30: 2, 60: 1}))
    )

    assert result.largest_cluster == 60
    assert result.clusters_above(20) == 3
    assert result.clusters_above(50) == 1


def test_same_siret_pairs():
    records = {
        "c": {"siret": "1"},
        "a": {"siret": "1"},
        "b": {"siret": "2"},
        "d": {"siret": None},
        "e": {"siret": None},
    }

    assert evaluation.same_siret_pairs(records=records) == {("a", "c")}


def test_split_keeps_structures_in_one_fold():
    # a chain of 4 structures, and pairs that share nothing
    all_labels = [
        labels.make(left="a", right="b", label=labels.MATCH),
        labels.make(left="b", right="c", label=labels.DISTINCT),
        labels.make(left="c", right="d", label=labels.UNSURE),
        *[
            labels.make(left=f"e{index}", right=f"f{index}", label=labels.MATCH)
            for index in range(8)
        ],
    ]

    folds = evaluation.split(labels=all_labels, n_folds=3)

    assert sorted((label for fold in folds for label in fold), key=labels.key) == (
        sorted(all_labels, key=labels.key)
    )
    ids_by_fold = [
        {id_ for label in fold for id_ in labels.key(label)} for fold in folds
    ]
    for index, ids in enumerate(ids_by_fold):
        for other in ids_by_fold[index + 1 :]:
            assert ids.isdisjoint(other)


def test_split_spreads_each_label():
    all_labels = [
        labels.make(
            left=f"a{index}",
            right=f"b{index}",
            label=labels.MATCH if index < 10 else labels.DISTINCT,
        )
        for index in range(30)
    ]

    folds = evaluation.split(labels=all_labels, n_folds=5)

    assert [Counter(label["label"] for label in fold) for fold in folds] == [
        {labels.MATCH: 2, labels.DISTINCT: 4}
    ] * 5


def test_split_is_deterministic():
    all_labels = [
        labels.make(left=f"a{index}", right=f"b{index}", label=labels.MATCH)
        for index in range(20)
    ]

    assert evaluation.split(labels=all_labels, n_folds=5) == evaluation.split(
        labels=list(reversed(all_labels)), n_folds=5
    )
    assert evaluation.split(labels=all_labels, n_folds=5) != evaluation.split(
        labels=all_labels, n_folds=5, seed=1
    )


def test_run():
    records = {
        id_: {"source": "dora", "siret": siret}
        for id_, siret in [
            ("a", "1"),
            ("b", "1"),
            ("c", "2"),
            ("d", "3"),
            ("e", "4"),
            ("f", "4"),
            ("g", None),
            ("h", None),
            ("i", None),
            ("j", None),
        ]
    }
    all_labels = [
        labels.make(left="a", right="b", label=labels.MATCH),
        labels.make(left="c", right="d", label=labels.MATCH),
        labels.make(left="e", right="f", label=labels.DISTINCT),
        labels.make(left="g", right="h", label=labels.DISTINCT),
        labels.make(left="i", right="j", label=labels.UNSURE),
        labels.make(left="a", right="gone", label=labels.MATCH),
    ]
    scores = {
        ("a", "b"): 0.9,
        ("c", "d"): 0.5,
        ("e", "f"): 0.7,
        ("g", "h"): 0.1,
        ("i", "j"): 0.9,
    }
    fitted_on = []

    def fit(*, records, labels):
        fitted_on.append(labels)
        return ScoringMatcher(scores=scores)

    # the committed model does not compare two of the labelled pairs
    committed_scores = {
        pair: score
        for pair, score in scores.items()
        if pair not in {("c", "d"), ("g", "h")}
    }

    result = evaluation.run(
        records=records,
        labels=all_labels,
        fit=fit,
        committed=ScoringMatcher(scores=committed_scores, threshold=0.6),
        thresholds=(0.4, 0.6),
        n_folds=2,
    )

    assert result.labels == {labels.MATCH: 2, labels.DISTINCT: 2, labels.UNSURE: 1}
    assert result.missing == 1
    assert result.pairs == set(scores)
    assert {key: candidate.counts for key, candidate in result.candidates.items()} == {
        0.4: Counts(tp=2, fp=1, fn=0, tn=1),
        0.6: Counts(tp=1, fp=1, fn=1, tn=1),
    }
    assert result.candidates[0.6].unsure_merged == 1
    assert result.candidates[0.6].merged == {("a", "b"), ("e", "f"), ("i", "j")}
    # one clustering of the dataset per fold
    assert len(result.candidates[0.6].sizes) == 2
    assert result.candidates_blocking == evaluation.Blocking(
        pairs=5,
        compared=frozenset(scores),
    )
    assert result.committed.counts == Counts(tp=1, fp=1, fn=1, tn=1)
    assert result.committed_pairs == {("a", "b"), ("e", "f"), ("i", "j")}
    assert result.committed_blocking == evaluation.Blocking(
        pairs=3,
        compared=frozenset(committed_scores),
    )
    assert result.baseline.counts == Counts(tp=1, fp=1, fn=1, tn=1)

    # each matcher learns from the labels of the other fold, without the
    # unsure ones or those of missing structures
    first, second = ({labels.key(label) for label in fold} for fold in fitted_on)
    assert first.isdisjoint(second)
    assert first | second == {("a", "b"), ("c", "d"), ("e", "f"), ("g", "h")}
