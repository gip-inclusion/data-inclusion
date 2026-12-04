import polars as pl
import pytest

from data_inclusion.pipeline.dags.extract_publics import model


def make_services_df(publics_precisions: list[str | None]) -> pl.DataFrame:
    return pl.DataFrame(
        data={"publics_precisions": publics_precisions},
        schema={"publics_precisions": pl.String},
    )


def int__extracted_profiles(
    extractions: dict[str, dict | None],
    run_id: str = "some-run",
    existing_df: pl.DataFrame | None = None,
) -> pl.DataFrame | None:
    return model.int__extracted_profiles(
        extractions=extractions,
        model="some-model",
        prompt_hash="some-hash",
        run_id=run_id,
        existing_df=existing_df,
    )


@pytest.mark.parametrize(
    "publics_precisions",
    [None, "", "   ", "\n\t", "-", "/", "...", "123"],
)
def test_select_inputs_skips_texts_without_letters(publics_precisions):
    services_df = make_services_df(publics_precisions=[publics_precisions])

    assert model.select_inputs(services_df=services_df) == []


def test_select_inputs_collapses_whitespaces():
    services_df = make_services_df(publics_precisions=["a  b", " a b\n", "a b", "a b"])

    assert model.select_inputs(services_df=services_df) == ["a b"]


def test_select_inputs_keeps_short_texts():
    services_df = make_services_df(publics_precisions=["RSA"])

    assert model.select_inputs(services_df=services_df) == ["RSA"]


def test_select_inputs_skips_existing_inputs():
    existing_df = int__extracted_profiles(extractions={"first": {"profils": []}})

    inputs = model.select_inputs(
        services_df=make_services_df(publics_precisions=["first", "second"]),
        existing_df=existing_df,
    )

    assert inputs == ["second"]


def test_select_inputs_limit():
    services_df = make_services_df(publics_precisions=["first", "second", "third"])

    assert len(model.select_inputs(services_df=services_df, limit=2)) == 2
    assert len(model.select_inputs(services_df=services_df, limit=None)) == 3


def test_int__extracted_profiles():
    profils = [{"age": {"max": 30}}, {"allocation": "rsa"}]

    results_df = int__extracted_profiles(
        extractions={"some precision": {"profils": profils}}
    )

    assert results_df is not None
    assert results_df.drop("extracted_at").to_dicts() == [
        {
            "input__publics_precisions": "some precision",
            "output__profils": profils,
            "model": "some-model",
            "prompt_hash": "some-hash",
            "run_id": "some-run",
        }
    ]


def test_int__extracted_profiles_records_inputs_without_profile():
    results_df = int__extracted_profiles(
        extractions={"some precision": {"profils": []}}
    )

    assert results_df is not None
    assert results_df["output__profils"].to_list() == [[]]


def test_int__extracted_profiles_leaves_out_failed_extractions():
    assert int__extracted_profiles(extractions={"some precision": None}) is None


def test_int__extracted_profiles_incremental():
    existing_df = int__extracted_profiles(
        extractions={"first": {"profils": []}},
        run_id="first-run",
    )

    results_df = int__extracted_profiles(
        extractions={"second": {"profils": []}},
        run_id="second-run",
        existing_df=existing_df,
    )

    assert results_df is not None
    assert results_df.select("input__publics_precisions", "run_id").to_dicts() == [
        {"input__publics_precisions": "first", "run_id": "first-run"},
        {"input__publics_precisions": "second", "run_id": "second-run"},
    ]


def test_int__extracted_profiles_does_not_duplicate_existing_inputs():
    existing_df = int__extracted_profiles(extractions={"first": {"profils": []}})

    results_df = int__extracted_profiles(
        extractions={"first": {"profils": []}},
        existing_df=existing_df,
    )

    assert results_df is None
