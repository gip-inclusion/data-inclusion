from collections import Counter

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import labels


def test_committed_labels():
    committed = labels.load()

    # the labels of the former `deduplication/labels.json`, without duplicates.
    # labelling only adds to these
    assert len(committed) >= 201
    counts = Counter(label["label"] for label in committed)
    assert counts[labels.MATCH] >= 27
    assert counts[labels.DISTINCT] >= 166
    assert counts[labels.UNSURE] >= 8


def test_committed_labels_are_written_in_canonical_form(tmp_path):
    path = tmp_path / "labels.json"

    labels.write(labels=labels.load(), path=path)

    assert path.read_text() == labels.LABELS_PATH.read_text()


def test_make():
    assert labels.make(left="b", right="a", label=labels.MATCH, date="2026-01-01") == {
        "left": "a",
        "right": "b",
        "label": "match",
        "date": "2026-01-01",
    }


def test_validate():
    labels.validate(
        labels=[
            {"left": "a", "right": "b", "label": "match"},
            {"left": "a", "right": "c", "label": "distinct", "stratum": "merged"},
            {"left": "b", "right": "c", "label": "unsure", "date": "2026-01-01"},
        ]
    )


@pytest.mark.parametrize(
    ("invalid", "message"),
    [
        pytest.param(
            [{"left": "a", "right": "b", "label": "same"}],
            "unknown label",
            id="unknown label",
        ),
        pytest.param(
            [{"left": "b", "right": "a", "label": "match"}],
            "not in order",
            id="ids not in order",
        ),
        pytest.param(
            [{"left": "a", "right": "a", "label": "match"}],
            "paired with itself",
            id="same structure twice",
        ),
        pytest.param(
            [
                {"left": "a", "right": "b", "label": "match"},
                {"left": "a", "right": "b", "label": "match"},
            ],
            "more than once",
            id="duplicate",
        ),
        pytest.param(
            [
                {"left": "a", "right": "b", "label": "match"},
                {"left": "a", "right": "b", "label": "distinct"},
            ],
            "more than once",
            id="conflict",
        ),
        pytest.param(
            [{"left": "a", "right": "b"}],
            "unexpected keys",
            id="missing key",
        ),
        pytest.param(
            [{"left": "a", "right": "b", "label": "match", "nom": "x"}],
            "unexpected keys",
            id="data from the structure",
        ),
    ],
)
def test_validate_invalid(invalid, message):
    with pytest.raises(labels.InvalidLabelsError, match=message):
        labels.validate(labels=invalid)


def test_validate_reports_every_problem():
    with pytest.raises(labels.InvalidLabelsError) as error:
        labels.validate(
            labels=[
                {"left": "b", "right": "a", "label": "match"},
                {"left": "c", "right": "d", "label": "same"},
            ]
        )

    assert len(str(error.value).splitlines()) == 2


def test_merge():
    merged = labels.merge(
        labels=[
            {"left": "c", "right": "d", "label": "match"},
            {"left": "a", "right": "b", "label": "match"},
        ],
        new=[
            {"left": "a", "right": "b", "label": "distinct"},
            {"left": "a", "right": "a2", "label": "unsure"},
        ],
    )

    assert merged == [
        {"left": "a", "right": "a2", "label": "unsure"},
        {"left": "a", "right": "b", "label": "distinct"},
        {"left": "c", "right": "d", "label": "match"},
    ]


def test_write_then_load(tmp_path):
    path = tmp_path / "labels.json"
    unordered = [
        {"left": "c", "right": "d", "label": "match", "stratum": "merged"},
        {"left": "a", "right": "b", "label": "distinct"},
    ]

    labels.write(labels=unordered, path=path)

    assert labels.load(path=path) == [unordered[1], unordered[0]]
    assert len(path.read_text().splitlines()) == 4


def test_write_invalid(tmp_path):
    path = tmp_path / "labels.json"

    with pytest.raises(labels.InvalidLabelsError):
        labels.write(labels=[{"left": "b", "right": "a", "label": "match"}], path=path)

    assert not path.exists()


def test_key_puts_ids_in_order():
    assert labels.key({"left": "b", "right": "a"}) == ("a", "b")
    assert labels.key({"left": "a", "right": "b"}) == ("a", "b")


def test_write_replaces_the_file_at_once(tmp_path):
    path = tmp_path / "labels.json"
    labels.write(labels=[{"left": "a", "right": "b", "label": "match"}], path=path)

    labels.write(labels=[{"left": "a", "right": "b", "label": "distinct"}], path=path)

    assert [label["label"] for label in labels.load(path=path)] == ["distinct"]
    # written aside then swapped in: nothing else is left behind
    assert [file.name for file in tmp_path.iterdir()] == ["labels.json"]
