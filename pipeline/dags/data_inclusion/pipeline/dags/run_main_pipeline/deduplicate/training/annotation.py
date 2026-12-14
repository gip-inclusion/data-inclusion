"""Asking a human, in the terminal, whether two structures are the same one."""

import textwrap
from collections.abc import Callable
from typing import Any, TextIO

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import preprocessing
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import labels

ANSWERS = {"m": labels.MATCH, "d": labels.DISTINCT, "u": labels.UNSURE}
SKIP = "s"
QUIT = "q"
PROMPT = "(m)atch, (d)istinct, (u)nsure, (s)kip, (q)uit ? "

FIELDS = [column for column in preprocessing.INPUT_COLUMNS if column != "id"]
WIDTH = 48
NAME_WIDTH = max(len(field) for field in FIELDS)


def render(*, left: dict[str, Any], right: dict[str, Any]) -> str:
    """The two structures side by side, one field per row."""
    rows = [("", left["id"], right["id"])] + [
        (field, left[field], right[field]) for field in FIELDS
    ]
    lines = []
    for field, left_value, right_value in rows:
        columns = [
            textwrap.wrap("" if value is None else str(value), width=WIDTH) or [""]
            for value in (left_value, right_value)
        ]
        for index in range(max(len(column) for column in columns)):
            left_line, right_line = (
                column[index] if index < len(column) else "" for column in columns
            )
            name = field if index == 0 else ""
            # a field that differs is flagged, to help the eye
            mark = "≠" if index == 0 and field and left_value != right_value else " "
            lines.append(
                f"{name:<{NAME_WIDTH}} {mark} {left_line:<{WIDTH}} | {right_line}"
            )
    return "\n".join(lines)


def select(
    *,
    labels: list[dict],
    structures: dict[str, dict[str, Any]],
    values: list[str] | None = None,
    sources: list[str] | None = None,
    strata: list[str] | None = None,
    dates: list[str] | None = None,
    ids: list[str] | None = None,
    pairs: set[tuple[str, str]] | None = None,
) -> list[dict]:
    """The labels that pass every filter given. Those with a structure missing
    from the dataset are left out: there is nothing to show for them.

    `sources`: both structures come from one of them. `ids`: one of the two
    structures is one of them.
    """

    def keep(label: dict) -> bool:
        left, right = structures.get(label["left"]), structures.get(label["right"])
        if left is None or right is None:
            return False
        return (
            (values is None or label["label"] in values)
            and (sources is None or {left["source"], right["source"]} <= set(sources))
            and (strata is None or label.get("stratum") in strata)
            and (dates is None or label.get("date") in dates)
            and (ids is None or bool({label["left"], label["right"]} & set(ids)))
            and (pairs is None or (label["left"], label["right"]) in pairs)
        )

    return [label for label in labels if keep(label)]


def show(
    *,
    labels: list[dict],
    structures: dict[str, dict[str, Any]],
    output: TextIO,
) -> None:
    """Print labels with the two structures they are about, side by side."""
    for index, label in enumerate(labels, start=1):
        details = ", ".join(
            f"{key} {label[key]}" for key in ("date", "stratum") if key in label
        )
        print(
            f"\n--- {index}/{len(labels)} --- {label['label']}"
            + (f" ({details})" if details else ""),
            file=output,
        )
        print(
            render(left=structures[label["left"]], right=structures[label["right"]]),
            file=output,
        )


def annotate(
    *,
    pairs: list[dict],
    structures: dict[str, dict[str, Any]],
    existing: list[dict],
    input: TextIO,
    output: TextIO,
    today: str,
    save: Callable[[list[dict]], None],
) -> list[dict]:
    """Ask for the pairs that have no label yet, and return all the labels.

    `save` is called with all the labels after each answer, so that a session
    can be interrupted and resumed. Pairs with a structure missing from the
    dataset are skipped.
    """
    all_labels = list(existing)
    labelled = {labels.key(label) for label in all_labels}
    unlabelled = [pair for pair in pairs if labels.key(pair) not in labelled]
    todo = [
        pair
        for pair in unlabelled
        if pair["left"] in structures and pair["right"] in structures
    ]
    print(
        f"{len(todo)} pairs to annotate"
        f" ({len(pairs) - len(unlabelled)} already labelled,"
        f" {len(unlabelled) - len(todo)} with a structure missing from the dataset)",
        file=output,
    )

    for index, pair in enumerate(todo, start=1):
        print(f"\n--- {index}/{len(todo)} ---", file=output)
        print(
            render(left=structures[pair["left"]], right=structures[pair["right"]]),
            file=output,
        )

        answer = None
        while answer not in {*ANSWERS, SKIP, QUIT}:
            print(PROMPT, end="", file=output, flush=True)
            line = input.readline()
            # the end of the input ends the session
            answer = line.strip().lower() if line else QUIT

        if answer == QUIT:
            break
        if answer == SKIP:
            continue

        extra = {"date": today}
        if pair.get("stratum") is not None:
            extra["stratum"] = pair["stratum"]
        label = labels.make(
            left=pair["left"],
            right=pair["right"],
            label=ANSWERS[answer],
            **extra,
        )
        all_labels = labels.merge(labels=all_labels, new=[label])
        save(all_labels)

    return all_labels
