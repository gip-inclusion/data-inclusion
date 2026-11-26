"""A model bundle: the matcher state, its parameters and where it comes from.

This is the only module that knows where and how a model is stored.
"""

import importlib.metadata
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.dedupe_matcher import (
    DedupeMatcher,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Matcher
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import (
    Exclusions,
)

logger = logging.getLogger(__name__)

# the committed bundle, i.e. the production model
MODEL_PATH = Path(__file__).parent / "model"

MATCHERS: dict[str, type[Matcher]] = {"dedupe": DedupeMatcher}

# the matcher state is a pickle: it is only safe to load with the versions
# of these libraries it was written with
PINNED_LIBRARIES = ["dedupe", "scikit-learn"]


class IncompatibleBundleError(Exception):
    pass


@dataclass(frozen=True)
class Bundle:
    matcher: Matcher
    exclusions: Exclusions
    params: dict[str, Any]
    metadata: dict[str, Any]


def installed_versions() -> dict[str, str]:
    return {
        library: importlib.metadata.version(library) for library in PINNED_LIBRARIES
    }


def check_versions(
    *,
    recorded: dict[str, str | None],
    installed: dict[str, str],
) -> None:
    """Raise if the bundle was written with other versions than the installed ones.

    A bundle that did not record a version cannot be checked: this is logged.
    """
    for library in PINNED_LIBRARIES:
        if recorded.get(library) is None:
            logger.warning(
                "the model does not record its %s version (installed: %s)",
                library,
                installed[library],
            )
        elif recorded[library] != installed[library]:
            raise IncompatibleBundleError(
                f"the model was written with {library}=={recorded[library]},"
                f" but {library}=={installed[library]} is installed"
            )


def new_matcher(*, params: dict[str, Any]) -> Matcher:
    """A matcher to fit, with the parameters of a bundle or others like them."""
    return MATCHERS[params["algorithm"]].new(params=params)


def save(
    *,
    matcher: Matcher,
    exclusions: Exclusions,
    metadata: dict[str, Any],
    path: Path = MODEL_PATH,
) -> None:
    """Write a fitted matcher as a bundle, replacing the one at this path.

    `metadata` says where the model comes from. The versions of the libraries
    are added here.
    """
    path.mkdir(parents=True, exist_ok=True)
    matcher.save(path=path / "matcher.bin")
    params = {
        **matcher.params,
        "exclusions": {
            "max_id_length": exclusions.max_id_length,
            "sources": list(exclusions.sources),
        },
    }
    metadata = {**metadata, "versions": installed_versions()}
    for name, content in [("params.json", params), ("metadata.json", metadata)]:
        (path / name).write_text(
            json.dumps(content, indent=2, ensure_ascii=False) + "\n"
        )


def load(*, path: Path = MODEL_PATH) -> Bundle:
    params = json.loads((path / "params.json").read_text())
    metadata = json.loads((path / "metadata.json").read_text())

    check_versions(recorded=metadata["versions"], installed=installed_versions())

    matcher = MATCHERS[params["algorithm"]].load(
        path=path / "matcher.bin",
        params=params,
    )
    exclusions = Exclusions(
        max_id_length=params["exclusions"]["max_id_length"],
        sources=tuple(params["exclusions"]["sources"]),
    )
    return Bundle(
        matcher=matcher,
        exclusions=exclusions,
        params=params,
        metadata=metadata,
    )
