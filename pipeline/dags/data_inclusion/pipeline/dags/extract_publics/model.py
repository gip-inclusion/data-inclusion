import pendulum
import polars as pl


def validate_services_df(services_df: pl.DataFrame) -> pl.DataFrame:
    expected = pl.Schema(
        {
            "publics_precisions": pl.String,
        },
    )

    return services_df.match_to_schema(
        schema=expected,
        extra_columns="ignore",
    )


def normalize_services_df(services_df: pl.DataFrame) -> pl.DataFrame:
    # collapse whitespaces and discard texts without any letter
    precisions = (
        pl.col("publics_precisions").str.replace_all(r"\s+", " ").str.strip_chars()
    )

    return services_df.with_columns(
        publics_precisions=pl.when(precisions.str.contains(r"\p{L}"))
        .then(precisions)
        .otherwise(None)
    )


def validate_extractions_df(extractions_df: pl.DataFrame) -> pl.DataFrame:
    # one row per distinct input
    expected = pl.Schema(
        {
            "input__publics_precisions": pl.String,
            # list of profiles (dicts), empty if the input does not describe any
            "output__profils": pl.Object,
            "extracted_at": pl.Datetime(time_zone="UTC"),
            "model": pl.String,
            "prompt_hash": pl.String,
            "run_id": pl.String,
        },
    )

    return extractions_df.with_columns(
        pl.col("extracted_at").dt.convert_time_zone("UTC"),
    ).match_to_schema(schema=expected)


def validate_existing_df(existing_df: pl.DataFrame | None) -> pl.DataFrame | None:
    if existing_df is None or len(existing_df) == 0:
        return None

    return validate_extractions_df(existing_df)


def select_inputs(
    services_df: pl.DataFrame,
    existing_df: pl.DataFrame | None = None,
    limit: int | None = None,
) -> list[str]:
    """Return the distinct usable texts that still have to be extracted."""
    services_df = validate_services_df(services_df)
    services_df = normalize_services_df(services_df=services_df)
    existing_df = validate_existing_df(existing_df)

    inputs_df = (
        services_df.filter(pl.col("publics_precisions").is_not_null())
        .select(input__publics_precisions=pl.col("publics_precisions"))
        .unique(maintain_order=True)
    )

    if existing_df is not None:
        # incremental run: consider only unseen inputs
        inputs_df = inputs_df.join(
            other=existing_df,
            on="input__publics_precisions",
            how="anti",
        )

    print(f"Extractions to do: {len(inputs_df)}")

    if limit is not None and len(inputs_df) > limit:
        inputs_df = inputs_df.sample(n=limit, shuffle=True)

    return inputs_df["input__publics_precisions"].to_list()


def int__extracted_profiles(
    extractions: dict[str, dict | None],
    model: str,
    prompt_hash: str,
    run_id: str,
    existing_df: pl.DataFrame | None = None,
) -> pl.DataFrame | None:
    """Build the extractions table from the extractions of a batch, by input."""
    existing_df = validate_existing_df(existing_df)
    existing_inputs = (
        set(existing_df["input__publics_precisions"])
        if existing_df is not None
        else set()
    )

    inputs = [
        input
        for input, extraction in extractions.items()
        # failed extractions are left out, in order to be retried by the next run
        if extraction is not None
        # a batch loaded twice must not duplicate its inputs
        and input not in existing_inputs
    ]

    if len(inputs) == 0:
        print("No new extraction, skipping.")
        return None

    results_df = pl.DataFrame(
        data={
            "input__publics_precisions": pl.Series(values=inputs, dtype=pl.String),
            # built as a series: polars would otherwise pad the profiles with null keys
            "output__profils": pl.Series(
                values=[extractions[input].get("profils") or [] for input in inputs],
                dtype=pl.Object,
            ),
        }
    )

    results_df = validate_extractions_df(
        results_df.with_columns(
            extracted_at=pl.lit(pendulum.now(tz="Europe/Paris")),
            model=pl.lit(model),
            prompt_hash=pl.lit(prompt_hash),
            run_id=pl.lit(run_id),
        )
    )

    if existing_df is not None:
        # incremental run: append results to existing_df
        results_df = pl.concat([existing_df, results_df])

    return results_df
