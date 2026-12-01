import json
import logging
import shutil

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import (
    algorithms,
    bundle,
    records,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.algorithms.dedupe.matcher import (  # noqa: E501
    DedupeMatcher,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.conftest import (
    ScoringMatcher,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    MissingThresholdError,
)

INSTALLED = {"dedupe": "3.0.3", "scikit-learn": "1.9.1"}


def test_check_versions_same():
    bundle.check_versions(recorded=dict(INSTALLED), installed=INSTALLED)


@pytest.mark.parametrize("library", bundle.PINNED_LIBRARIES)
def test_check_versions_mismatch(library):
    recorded = {**INSTALLED, library: "0.0.1"}

    with pytest.raises(bundle.IncompatibleBundleError, match=library):
        bundle.check_versions(recorded=recorded, installed=INSTALLED)


@pytest.mark.parametrize("library", bundle.PINNED_LIBRARIES)
def test_check_versions_not_recorded(library, caplog):
    recorded = {**INSTALLED, library: None}

    with caplog.at_level(logging.WARNING):
        bundle.check_versions(recorded=recorded, installed=INSTALLED)

    assert [library in message for message in caplog.messages] == [True]


def test_load_committed_model():
    model = bundle.load()

    assert isinstance(model.matcher, DedupeMatcher)
    assert model.matcher.threshold == model.params["threshold"]
    assert model.exclusions == records.Exclusions(max_id_length=256, sources=())


def test_committed_params_describe_the_committed_model():
    # `params.json` is a record for humans: it must say what the model in
    # `matcher.bin` is really made of
    model = bundle.load()

    assert model.params == bundle.to_params(
        matcher=model.matcher,
        exclusions=model.exclusions,
    )


def test_load_unknown_algorithm(tmp_path):
    path = tmp_path / "model"
    shutil.copytree(bundle.MODEL_PATH, path)
    params = json.loads((path / "params.json").read_text())
    params["algorithm"] = "guesswork"
    (path / "params.json").write_text(json.dumps(params))

    with pytest.raises(algorithms.UnknownAlgorithmError):
        bundle.load(path=path)


def test_load_incompatible_model(tmp_path):
    path = tmp_path / "model"
    shutil.copytree(bundle.MODEL_PATH, path)
    metadata = json.loads((path / "metadata.json").read_text())
    metadata["versions"]["dedupe"] = "0.0.1"
    (path / "metadata.json").write_text(json.dumps(metadata))

    with pytest.raises(bundle.IncompatibleBundleError):
        bundle.load(path=path)


def test_load_model_without_recorded_versions(tmp_path, caplog):
    path = tmp_path / "model"
    shutil.copytree(bundle.MODEL_PATH, path)
    metadata = json.loads((path / "metadata.json").read_text())
    del metadata["versions"]
    (path / "metadata.json").write_text(json.dumps(metadata))

    with caplog.at_level(logging.WARNING):
        bundle.load(path=path)

    # it cannot be checked, which is said, and it is loaded
    assert len(caplog.messages) == len(bundle.PINNED_LIBRARIES)


def test_save_refuses_a_matcher_without_threshold(tmp_path):
    with pytest.raises(MissingThresholdError):
        bundle.save(
            matcher=ScoringMatcher(scores={}),
            exclusions=records.Exclusions(),
            metadata={},
            path=tmp_path / "model",
        )

    assert not (tmp_path / "model").exists()
