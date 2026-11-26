import ast
from pathlib import Path

import pytest

PACKAGE = Path(__file__).parent

# what runs in the pipeline: the shared modules, the matchers and the inference
IN_PIPELINE = sorted(
    path
    for path in [
        *PACKAGE.glob("*.py"),
        *PACKAGE.glob("algorithms/*.py"),
        *PACKAGE.glob("algorithms/*/matcher.py"),
        *PACKAGE.glob("inference/*.py"),
    ]
    if not path.name.startswith("test_") and path.name != "conftest.py"
)


def imported_modules(path: Path) -> list[str]:
    """The modules imported when this one is, not those imported on demand."""
    modules = []
    for statement in ast.parse(path.read_text()).body:
        if isinstance(statement, ast.Import):
            modules += [alias.name for alias in statement.names]
        elif isinstance(statement, ast.ImportFrom):
            modules += [f"{statement.module}.{alias.name}" for alias in statement.names]
    return modules


@pytest.mark.parametrize(
    "path",
    IN_PIPELINE,
    ids=lambda path: str(path.relative_to(PACKAGE)),
)
def test_the_pipeline_does_not_load_training_code(path):
    # labelling, evaluating and fitting need a dataset and a human: none of it
    # must be needed, or loaded, to find duplicates in the pipeline
    for module in imported_modules(path):
        assert ".deduplicate.training" not in module
        assert not module.endswith(".fitting")


def test_training_does_not_load_inference_code():
    for path in PACKAGE.glob("training/*.py"):
        for module in imported_modules(path):
            assert ".deduplicate.inference" not in module
