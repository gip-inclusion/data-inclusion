# `deduplicate`

Finds the structures that are the same one, known from several sources or entered twice.

- In the pipeline, a task runs the committed model (`model/`) on all the structures and writes
  `public_intermediate.int__resultats_deduplication_v1`: one row per structure that has duplicates,
  with the id of its cluster.
- On a developer's machine, the commands below improve that model: annotate pairs, measure
  candidates, replace the model.

The model is what is committed in `model/`. Changing it is a pull request.

## Layout

The top level is shared. `inference/` is what the pipeline runs, `training/` what a developer
runs; neither imports the other, and the pipeline loads no training code (`test_layout.py`).

| Where | Role |
|---|---|
| `records.py` | The only preprocessing of structures, shared by training and inference. |
| `matcher.py` | What the package needs from an algorithm: a `Matcher`, which finds duplicates, and a function that fits one. |
| `bundle.py` | Reads and writes `model/`. Refuses a model written with other library versions. |
| `model/` | The committed model: see below. |
| `algorithms/dedupe/` | The only algorithm for now, the [dedupe](https://github.com/dedupeio/dedupe) library. `matcher.py` finds duplicates with a fitted model; `fitting.py` fits one, and is where the variables are defined. |
| `inference/` | The step (`deduplicate.py`, `clusters.py`), its Airflow task and its DAG. |
| `training/labels.py`, `labels.json` | The ground truth: pairs judged by a human. Ids only. |
| `training/sampling.py`, `annotation.py` | Drawing pairs to annotate, and asking in the terminal. |
| `training/evaluation.py`, `selection.py`, `report.py` | Measuring candidates, choosing one, reporting. |
| `training/__main__.py` | The commands. |

## The model

| File | Content | Read when finding duplicates |
|---|---|---|
| `matcher.bin` | The fitted state. For dedupe: the variables, the weights and the blocking rules. | All of it. |
| `params.json` | What the model is made of and was fitted with: variables, blocking rules, `recall`, `threshold`, exclusions. | `algorithm`, `threshold` and `exclusions` only. |
| `metadata.json` | Where it comes from: dataset, labels, commit, library versions, metrics. | The library versions. |

`params.json` is a record, written when a model is saved: it lets a pull request show what
changed in a model. Fitting never reads it. What the *next* model is fitted with is in the code:
the variables in `algorithms/dedupe/fitting.py`, the exclusions in `records.py`. A test checks
that `params.json` says what is really in `matcher.bin`.

## Labels

`labels.json` holds pairs of structure ids with a verdict. It holds no data from the structures,
so it does not depend on their schema and exposes nothing from our providers.

| Verdict | When |
|---|---|
| `match` | The data are the same, typos aside, and there is no doubt. |
| `distinct` | The structures have nothing to do with each other. |
| `unsure` | The structures are related but could be distinct: one is a service of the other, or depends on it (a town hall and its CCAS). Any doubt means `unsure`. |

`unsure` pairs are neither learnt from nor counted as right or wrong. They are reported apart:
each one is a question about what we call a structure, or about data we lack to tell them apart.

## Commands

From `pipeline/`, with the dev environment (`make setup`):

```bash
uv run python -m data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training <command> --help
```

All commands take `--dataset`, a local copy of the marts `structures.parquet` from the datalake.
The dataset, the batches and the reports hold data from the structures or are derived from it:
keep them in `pipeline/data/`, which git ignores.

`sample` takes a few minutes, `evaluate` and `train` about an hour, and up to 4 GB of memory.
dedupe also writes temporary files that can reach several GB: where `/tmp` is kept in memory, set
`TMPDIR` to a directory on disk.

| Command | What it does |
|---|---|
| `sample --out <file>` | Scores the dataset with the committed model and draws pairs to annotate: pairs it merges, pairs it hesitates on, pairs with the same SIRET that it does not merge. Pairs already labelled are left out. |
| `label --pairs <file>` | Shows each pair of a batch side by side and asks for a verdict. `labels.json` is saved after each answer: a session can be stopped and resumed. |
| `evaluate --out <directory>` | Measures candidate models against the labels and writes `summary.md` (figures and ids only) and `detail.txt` (data from the structures, not to be shared). Changes nothing. |
| `train --out <directory>` | Runs `evaluate`, fits the best candidate on all the labels, **overwrites `model/`**, and writes `diff_pairs.json`: the pairs the new model merges and the committed one did not, and the reverse. |

### How candidates are measured

- A candidate is a pair of parameters: `recall`, the share of known duplicates that dedupe must
  be able to compare, and `threshold`, the score above which structures are merged.
- Labels are split in 5 folds, such that no structure is in two folds. Each fold is judged by a
  model fitted on the 4 others, on the whole dataset, as in production.
- Precision is the share of merged pairs that are duplicates; recall is the share of duplicates
  that are merged. Both come with a 95% Wilson interval.
- A candidate qualifies when the lower bound of its precision interval reaches the target (0.98):
  a false duplicate hides a structure, a missed one only shows it twice. Among those, the one
  with the best recall is selected.
- The committed model and the rule "same SIRET" are measured on the same pairs, for reference.

Labelled pairs are not a random sample of what a model merges: they were drawn from what the
committed model merges or hesitates on. The figures compare models; they are not the precision a
user would observe.

Two runs on the same data can give slightly different models: dedupe draws samples with generators
it seeds itself.

## Promoting a model

1. `sample`, then `label`, when more labels are needed. Commit `labels.json` on its own.
2. `train`. If no candidate qualifies, the model is left as it is: more labels are needed, or a
   decision.
3. `label --pairs <out>/diff_pairs.json`: annotate what the new model gains and loses. Commit the
   labels, and run `train` again if they change the selection.
4. Check that the new model is no worse than the committed one: recall, share of `match` among the
   gained pairs, largest clusters (all in `summary.md`).
5. Commit `model/` on its own and open a pull request with `summary.md` in its description. A
   human reviews and merges: the model in production is the one on `main`.

`pytest` on this directory includes a regression test against the committed model
(`inference/test_deduplicate.py`): if a new model fails it, that is a finding to explain.
