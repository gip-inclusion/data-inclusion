"""The ground truth: pairs of structures judged by a human.

A label is a dict with the ids of two structures (`left` < `right`) and a
`label`. It can also keep where the pair comes from (`stratum`) and when it was
judged (`date`). No data from the structures is stored, only their ids.
"""

import json
import os
from pathlib import Path

LABELS_PATH = Path(__file__).parent / "labels.json"

MATCH = "match"
DISTINCT = "distinct"
UNSURE = "unsure"
VALUES = (MATCH, DISTINCT, UNSURE)

REQUIRED_KEYS = {"left", "right", "label"}
OPTIONAL_KEYS = {"stratum", "date"}


class InvalidLabelsError(Exception):
    pass


def key(label: dict) -> tuple[str, str]:
    """The pair a label is about, the smallest id first.

    Labels are stored in that order, but a pair written by hand may not be:
    it must still be recognised as the same pair.
    """
    left, right = sorted((label["left"], label["right"]))
    return (left, right)


def make(*, left: str, right: str, label: str, **extra: str) -> dict:
    """A label with its ids in order."""
    left, right = sorted((left, right))
    return {"left": left, "right": right, "label": label, **extra}


def validate(*, labels: list[dict]) -> None:
    """Raise with every problem found in the labels."""
    problems = []
    seen = set()
    for index, label in enumerate(labels):
        where = f"label {index}"
        keys = set(label)
        if not REQUIRED_KEYS <= keys or not keys <= REQUIRED_KEYS | OPTIONAL_KEYS:
            problems.append(f"{where}: unexpected keys {sorted(keys)}")
            continue
        where = f"{where} ({label['left']}, {label['right']})"
        if label["label"] not in VALUES:
            problems.append(f"{where}: unknown label {label['label']!r}")
        if label["left"] == label["right"]:
            problems.append(f"{where}: a structure paired with itself")
        elif label["left"] > label["right"]:
            problems.append(f"{where}: ids are not in order")
        if key(label) in seen:
            problems.append(f"{where}: pair labelled more than once")
        seen.add(key(label))
    if problems:
        raise InvalidLabelsError("\n".join(problems))


def merge(*, labels: list[dict], new: list[dict]) -> list[dict]:
    """Add labels to existing ones. A pair judged again takes its new label."""
    merged = {key(label): label for label in labels}
    merged.update({key(label): label for label in new})
    return sorted(merged.values(), key=key)


def load(*, path: Path = LABELS_PATH) -> list[dict]:
    labels = json.loads(path.read_text())
    validate(labels=labels)
    return labels


def write(*, labels: list[dict], path: Path = LABELS_PATH) -> None:
    """Write the labels sorted, one per line, so that changes are easy to review."""
    validate(labels=labels)
    lines = [json.dumps(label, ensure_ascii=False) for label in sorted(labels, key=key)]
    # written aside, then swapped in: an interrupted write leaves the labels
    # as they were, where it would have left half a file
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.write_text("[\n" + ",\n".join(lines) + "\n]\n")
    os.replace(temporary, path)
