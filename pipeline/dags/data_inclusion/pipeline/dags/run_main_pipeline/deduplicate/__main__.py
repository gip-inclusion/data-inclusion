"""Commands to improve the deduplication model.

    python -m data_inclusion.pipeline.dags.run_main_pipeline.deduplicate --help

The dataset is a local copy of the marts `structures.parquet`. It holds data
from the structures: keep it, and what `sample` writes, out of git.
"""

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import (
    annotation,
    bundle,
    labels,
    records,
    sampling,
)


def read_dataset(*, path: Path) -> list[dict[str, Any]]:
    import polars as pl

    return pl.read_parquet(path, columns=records.INPUT_COLUMNS).to_dicts()


def sample(args: argparse.Namespace) -> None:
    model = bundle.load()
    prepared = records.prepare(
        structures=read_dataset(path=args.dataset),
        exclusions=model.exclusions,
    )
    scored_pairs = model.matcher.score_pairs(records=prepared)
    batch = sampling.draw(
        records=prepared,
        scored_pairs=scored_pairs,
        clusters=model.matcher.cluster_pairs(pairs=scored_pairs),
        labelled={labels.key(label) for label in labels.load(path=args.labels)},
        sizes={
            sampling.MERGED: args.merged,
            sampling.GREY_ZONE: args.grey_zone,
            sampling.SAME_SIRET: args.same_siret,
        },
        seed=args.seed,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(batch, indent=1) + "\n")

    for stratum in [sampling.MERGED, sampling.GREY_ZONE, sampling.SAME_SIRET]:
        count = sum(pair["stratum"] == stratum for pair in batch)
        print(f"{stratum}: {count} pairs")
    print(f"written to {args.out}")


def label(args: argparse.Namespace) -> None:
    structures = {
        structure["id"]: structure for structure in read_dataset(path=args.dataset)
    }
    before = labels.load(path=args.labels)
    after = annotation.annotate(
        pairs=json.loads(args.pairs.read_text()),
        structures=structures,
        existing=before,
        input=sys.stdin,
        output=sys.stdout,
        today=date.today().isoformat(),
        save=lambda all_labels: labels.write(labels=all_labels, path=args.labels),
    )
    print(f"\n{len(after) - len(before)} labels added to {args.labels}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(required=True)

    def add_command(function, help):
        command = commands.add_parser(function.__name__, help=help, description=help)
        command.set_defaults(function=function)
        command.add_argument(
            "--dataset",
            type=Path,
            required=True,
            help="local copy of the marts structures.parquet",
        )
        command.add_argument(
            "--labels",
            type=Path,
            default=labels.LABELS_PATH,
            help="labels file (default: the committed one)",
        )
        return command

    sample_command = add_command(
        sample,
        help="draw pairs of structures to annotate, with the committed model",
    )
    sample_command.add_argument(
        "--out",
        type=Path,
        required=True,
        help="file to write the batch to (ids, strata and scores only)",
    )
    sample_command.add_argument("--seed", type=int, default=0)
    for stratum, size in sampling.DEFAULT_SIZES.items():
        sample_command.add_argument(
            f"--{stratum.replace('_', '-')}",
            type=int,
            default=size,
            help=f"number of pairs in the {stratum} stratum (default: {size})",
        )

    label_command = add_command(
        label,
        help="annotate pairs in the terminal, and add them to the labels",
    )
    label_command.add_argument(
        "--pairs",
        type=Path,
        required=True,
        help="batch written by the sample command",
    )

    args = parser.parse_args()
    args.function(args)


# dedupe starts worker processes, which import this module again
if __name__ == "__main__":
    main()
