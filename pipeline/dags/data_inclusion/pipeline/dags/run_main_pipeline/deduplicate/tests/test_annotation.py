import io

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    annotation,
    labels,
)

PAIRS = [
    {"left": "a", "right": "b", "stratum": "merged", "score": 0.9},
    {"left": "a", "right": "c", "stratum": "grey_zone", "score": 0.4},
    {"left": "b", "right": "c", "stratum": "same_siret", "score": None},
]


@pytest.fixture
def structures(structure_factory):
    return {id_: structure_factory(id=id_, nom=f"nom {id_}") for id_ in "abc"}


@pytest.fixture
def run(structures):
    """Run a session with the given keystrokes, one per line."""

    def run(*, answers, pairs=PAIRS, existing=()):
        saved = []
        output = io.StringIO()
        result = annotation.annotate(
            pairs=pairs,
            structures=structures,
            existing=list(existing),
            input=io.StringIO(answers),
            output=output,
            today="2026-01-01",
            save=saved.append,
        )
        return result, saved, output.getvalue()

    return run


def test_annotate(run):
    result, saved, output = run(answers="m\nd\nu\n")

    assert result == [
        {
            "left": "a",
            "right": "b",
            "label": "match",
            "date": "2026-01-01",
            "stratum": "merged",
        },
        {
            "left": "a",
            "right": "c",
            "label": "distinct",
            "date": "2026-01-01",
            "stratum": "grey_zone",
        },
        {
            "left": "b",
            "right": "c",
            "label": "unsure",
            "date": "2026-01-01",
            "stratum": "same_siret",
        },
    ]
    # saved after each answer
    assert [len(labels) for labels in saved] == [1, 2, 3]
    assert saved[-1] == result
    assert "--- 3/3 ---" in output
    assert "nom a" in output and "nom b" in output


def test_annotate_skip(run):
    result, saved, _ = run(answers="s\nm\ns\n")

    assert [(label["left"], label["right"]) for label in result] == [("a", "c")]
    assert len(saved) == 1


@pytest.mark.parametrize(
    "answers",
    [
        pytest.param("m\nq\nm\n", id="quit"),
        pytest.param("m\n", id="end of input"),
    ],
)
def test_annotate_interrupted(run, answers):
    result, _, _ = run(answers=answers)

    assert [(label["left"], label["right"]) for label in result] == [("a", "b")]


def test_annotate_asks_again_after_an_unknown_answer(run):
    result, _, output = run(answers="x\n\nM\nq\n")

    assert [label["label"] for label in result] == ["match"]
    assert output.count(annotation.PROMPT) == 4


def test_annotate_resumes(run):
    existing = [{"left": "a", "right": "b", "label": "distinct"}]

    result, _, output = run(answers="m\nm\n", existing=existing)

    # the pair already labelled is not asked again, and keeps its label
    assert "--- 2/2 ---" in output
    assert "2 pairs to annotate (1 already labelled" in output
    assert [label["label"] for label in result] == ["distinct", "match", "match"]


def test_annotate_skips_structures_missing_from_the_dataset(run):
    pairs = [*PAIRS, {"left": "a", "right": "gone", "stratum": "merged"}]

    result, _, output = run(answers="m\nm\nm\nm\n", pairs=pairs)

    assert len(result) == 3
    assert "gone" not in output
    assert "1 with a structure missing from the dataset" in output


def test_annotate_without_stratum(run):
    result, _, _ = run(answers="m\n", pairs=[{"left": "a", "right": "b"}])

    assert result == [
        {"left": "a", "right": "b", "label": "match", "date": "2026-01-01"}
    ]


def test_render(structure_factory):
    rendered = annotation.render(
        left=structure_factory(id="a", commune="Mâcon", telephone=None),
        right=structure_factory(id="b", commune="Lyon", telephone=None),
    )

    lines = {line.split()[0]: line for line in rendered.splitlines() if line.strip()}
    assert "≠" in lines["commune"]
    assert "Mâcon" in lines["commune"] and "Lyon" in lines["commune"]
    assert "≠" not in lines["nom"]
    assert "≠" not in lines["telephone"]


def test_render_wraps_long_values(structure_factory):
    rendered = annotation.render(
        left=structure_factory(id="a", adresse="mot " * 40),
        right=structure_factory(id="b"),
    )

    assert max(len(line) for line in rendered.splitlines()) <= 120


LABELS = [
    {"left": "a", "right": "b", "label": "match", "stratum": "merged"},
    {"left": "a", "right": "c", "label": "distinct", "date": "2026-01-01"},
    {"left": "b", "right": "c", "label": "unsure"},
    {"left": "a", "right": "gone", "label": "match"},
]


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        pytest.param({}, [("a", "b"), ("a", "c"), ("b", "c")], id="all, but missing"),
        pytest.param({"values": ["match", "unsure"]}, [("a", "b"), ("b", "c")]),
        pytest.param({"strata": ["merged"]}, [("a", "b")], id="stratum"),
        pytest.param({"dates": ["2026-01-01"]}, [("a", "c")], id="date"),
        pytest.param({"ids": ["c"]}, [("a", "c"), ("b", "c")], id="structure"),
        pytest.param({"pairs": {("b", "c")}}, [("b", "c")], id="pairs"),
        pytest.param({"sources": ["dora"]}, [("a", "b")], id="within a source"),
        pytest.param(
            {"sources": ["dora", "soliguide"]},
            [("a", "b"), ("a", "c"), ("b", "c")],
            id="within and between sources",
        ),
        pytest.param({"sources": ["dora"], "values": ["unsure"]}, [], id="both"),
    ],
)
def test_select(structure_factory, filters, expected):
    structures = {
        "a": structure_factory(id="a", source="dora"),
        "b": structure_factory(id="b", source="dora"),
        "c": structure_factory(id="c", source="soliguide"),
    }

    selected = annotation.select(labels=LABELS, structures=structures, **filters)

    assert [(label["left"], label["right"]) for label in selected] == expected


def test_show(structures):
    output = io.StringIO()

    annotation.show(labels=LABELS[:2], structures=structures, output=output)

    shown = output.getvalue()
    assert "--- 1/2 --- match (stratum merged)" in shown
    assert "--- 2/2 --- distinct (date 2026-01-01)" in shown
    assert "nom a" in shown and "nom c" in shown


def test_annotate_recognises_a_pair_written_in_the_other_order(run):
    existing = [{"left": "a", "right": "b", "label": "distinct"}]

    result, saved, output = run(
        answers="m\n",
        pairs=[{"left": "b", "right": "a"}],
        existing=existing,
    )

    # it is not asked again, and its label is not replaced
    assert "0 pairs to annotate (1 already labelled" in output
    assert result == existing
    assert saved == []


def test_select_recognises_pairs_written_in_the_other_order(structures):
    selected = annotation.select(
        labels=LABELS,
        structures=structures,
        pairs={labels.key({"left": "c", "right": "b"})},
    )

    assert [(label["left"], label["right"]) for label in selected] == [("b", "c")]
