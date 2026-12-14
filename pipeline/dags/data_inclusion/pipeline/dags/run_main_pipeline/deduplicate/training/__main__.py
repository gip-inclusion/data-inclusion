"""Commands to improve the deduplication model.

    python -m data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training --help

The dataset is a local copy of the marts `structures.parquet`. It holds data
from the structures: keep it, and what `sample` writes, out of git.
"""

import argparse
import hashlib
import json
import subprocess
import sys
import time
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import (
    bundle,
    fitting,
    preprocessing,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import to_pairs
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    annotation,
    evaluation,
    labels,
    report,
    sampling,
    selection,
)


def read_dataset(*, path: Path) -> list[dict[str, Any]]:
    import polars as pl

    return pl.read_parquet(path, columns=preprocessing.INPUT_COLUMNS).to_dicts()


def sample(args: argparse.Namespace) -> None:
    model = bundle.load()
    prepared = preprocessing.prepare(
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


def show(args: argparse.Namespace) -> None:
    structures = {
        structure["id"]: structure for structure in read_dataset(path=args.dataset)
    }
    all_labels = labels.load(path=args.labels)
    selected = annotation.select(
        labels=all_labels,
        structures=structures,
        values=args.label,
        sources=args.source,
        strata=args.stratum,
        dates=args.date,
        ids=args.id,
        pairs=None
        if args.pairs is None
        else {labels.key(pair) for pair in json.loads(args.pairs.read_text())},
    )
    print(f"{len(selected)} labels of {len(all_labels)}")
    annotation.show(labels=selected, structures=structures, output=sys.stdout)


def _evaluate(args: argparse.Namespace) -> dict[str, Any]:
    """Run the evaluation and write its report. Returns what `train` goes on with."""
    start = time.monotonic()

    def log(message: str) -> None:
        print(f"[{time.monotonic() - start:6.0f} s] {message}", flush=True)

    model = bundle.load()
    structures = read_dataset(path=args.dataset)
    # candidates and the committed model are judged on the same structures:
    # those the next model will be fitted on
    prepared = preprocessing.prepare(
        structures=structures, exclusions=preprocessing.EXCLUSIONS
    )
    all_labels = labels.load(path=args.labels)
    fit = fitting.fit

    result = evaluation.run(
        records=prepared,
        labels=all_labels,
        fit=fit,
        committed=model.matcher,
        thresholds=tuple(args.thresholds),
        n_folds=args.folds,
        seed=args.seed,
        log=log,
    )
    log("evaluation done")

    try:
        selected = selection.select(
            candidates=result.candidates,
            target=args.precision_target,
        )
    except selection.NoQualifyingParametersError:
        selected = None

    label_by_pair = {labels.key(label): label["label"] for label in all_labels}
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "summary.md").write_text(
        report.summary(
            evaluation=result,
            n_records=len(prepared),
            target=args.precision_target,
            selected=selected,
            label_by_pair=label_by_pair,
        )
    )
    sections = {
        "distinct structures merged by a candidate": sorted(
            report.wrong_merges(evaluation=result, label_by_pair=label_by_pair)
        ),
    }
    if selected is not None:
        candidate = result.candidates[selected]
        sections |= {
            "merged by the selected candidate only": sorted(
                candidate.merged - result.committed.merged
            ),
            "merged by the committed model only": sorted(
                result.committed.merged - candidate.merged
            ),
        }
    (args.out / "detail.txt").write_text(
        report.detail(
            sections=sections,
            structures={structure["id"]: structure for structure in structures},
            label_by_pair=label_by_pair,
        )
    )
    print(f"report written to {args.out}")

    return {
        "model": model,
        "prepared": prepared,
        "labels": all_labels,
        "evaluation": result,
        "selected": selected,
        "fit": fit,
        "log": log,
    }


def evaluate(args: argparse.Namespace) -> None:
    _evaluate(args)


def _git(*arguments: str) -> str:
    return subprocess.run(
        ["git", *arguments],
        cwd=Path(__file__).parent,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _git_state() -> dict[str, Any]:
    """The commit a model is fitted from, and whether the code differs from it.

    With uncommitted changes, the commit alone does not say what code fitted
    the model.
    """
    return {
        "git_sha": _git("rev-parse", "HEAD"),
        "git_dirty": _git("status", "--porcelain", "--untracked-files=no") != "",
    }


def _metrics(counts: evaluation.Counts) -> dict[str, Any]:
    return {
        "precision": counts.precision,
        "precision_interval": counts.precision_interval,
        "recall": counts.recall,
        "recall_interval": counts.recall_interval,
        "f_half": counts.f_half,
    }


def train(args: argparse.Namespace) -> None:
    # first: outside a git checkout, this fails before the long work, not after
    git_state = _git_state()
    context = _evaluate(args)
    result, prepared, log = context["evaluation"], context["prepared"], context["log"]
    if context["selected"] is None:
        sys.exit(
            f"no threshold reaches a precision of {args.precision_target}:"
            " the model is left as it is. See the report."
        )
    threshold = context["selected"]

    log(f"fitting on all labels, threshold {threshold}")
    matcher = context["fit"](
        records=prepared,
        labels=selection.usable_labels(labels=context["labels"], ids=set(prepared)),
        threshold=threshold,
    )
    new_pairs = to_pairs(clusters=matcher.predict(records=prepared))
    changes = selection.diff(old=result.committed_pairs, new=new_pairs)

    counts = result.candidates[threshold].counts
    honest = selection.out_of_fold(folds=result.folds, target=args.precision_target)
    bundle.save(
        matcher=matcher,
        exclusions=preprocessing.EXCLUSIONS,
        metadata={
            "dataset": {"key": args.dataset_key, "structures": len(prepared)},
            "labels": {
                "sha256": hashlib.sha256(args.labels.read_bytes()).hexdigest(),
                "counts": dict(Counter(label["label"] for label in context["labels"])),
            },
            **git_state,
            # on held-out labels, by models fitted with the same parameters
            "metrics": {
                "threshold": threshold,
                "folds": args.folds,
                # the threshold was chosen on these
                **_metrics(counts),
                # and not on these: each fold at the threshold the others select
                "out_of_fold": None
                if honest is None
                else {
                    "thresholds": list(honest.thresholds),
                    **_metrics(honest.result.counts),
                },
            },
        },
        path=args.model,
    )
    log(f"model written to {args.model}")

    with (args.out / "summary.md").open("a") as file:
        file.write(
            report.diff_summary(
                changes=changes,
                n_old=len(result.committed_pairs),
                n_new=len(new_pairs),
            )
        )
    batch = selection.diff_batch(
        changes=changes,
        labelled={labels.key(label) for label in context["labels"]},
        seed=args.seed,
    )
    (args.out / "diff_pairs.json").write_text(json.dumps(batch, indent=1) + "\n")
    print(
        f"{len(changes[selection.GAINED])} pairs gained,"
        f" {len(changes[selection.LOST])} lost."
        f" To annotate: label --pairs {args.out / 'diff_pairs.json'}"
    )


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

    show_command = add_command(
        show,
        help="print labels with the two structures they are about, side by side."
        " filters add up. the output holds data from the structures",
    )
    show_command.add_argument(
        "--label",
        nargs="+",
        choices=labels.VALUES,
        help="verdicts to show (default: all)",
    )
    show_command.add_argument(
        "--source",
        nargs="+",
        help="sources both structures must come from: one for the pairs within"
        " a source, two for the pairs within and between them",
    )
    show_command.add_argument("--stratum", nargs="+", help="strata of the batches")
    show_command.add_argument("--date", nargs="+", help="dates of annotation")
    show_command.add_argument(
        "--id",
        nargs="+",
        help="structure ids: the labels with one of them",
    )
    show_command.add_argument(
        "--pairs",
        type=Path,
        help="a file of pairs, like a batch: the labels of these pairs",
    )

    evaluate_command = add_command(
        evaluate,
        help="measure candidate models against the labels, and write a report",
    )
    train_command = add_command(
        train,
        help="evaluate, then replace the model with the best candidate",
    )
    for command in [evaluate_command, train_command]:
        command.add_argument(
            "--out",
            type=Path,
            required=True,
            help="directory to write the report to. keep it out of git:"
            " detail.txt shows data from the structures",
        )
        command.add_argument(
            "--thresholds",
            type=float,
            nargs="+",
            default=evaluation.DEFAULT_THRESHOLDS,
            help="scores above which structures are merged",
        )
        command.add_argument("--folds", type=int, default=evaluation.DEFAULT_FOLDS)
        command.add_argument("--seed", type=int, default=0)
        command.add_argument(
            "--precision-target",
            type=float,
            default=selection.PRECISION_TARGET,
            help="what the lower bound of a candidate's precision must reach",
        )
    train_command.add_argument(
        "--model",
        type=Path,
        default=bundle.MODEL_PATH,
        help="where to write the model (default: over the committed one)",
    )
    train_command.add_argument(
        "--dataset-key",
        required=True,
        help="where the dataset comes from in the datalake, to keep with the model",
    )

    args = parser.parse_args()
    args.function(args)


# dedupe starts worker processes, which import this module again
if __name__ == "__main__":
    main()
