# `deduplicate`

Finds the structures that are the same one, known from several sources or entered twice.

- In the pipeline, a task of `run_main_pipeline` runs the committed model (`model/`) on all the
  structures and writes `public_intermediate.int__resultats_deduplication_v1`: one row per
  structure that has duplicates, with the number of its cluster. `int__doublons_structures_v1`
  reads it right after, to fill `_cluster_id` in the marts.
- On a developer's machine, the commands below improve that model: annotate pairs, measure
  candidates, replace the model.

The model is what is committed in `model/`. Changing it is a pull request.

## Goals

- One implementation of preprocessing and prediction, used by training and by the pipeline.
- A retrain is one command, reproducible, and leaves a complete record next to the model.
- Quality numbers that can be trusted, and compared between algorithms.
- The production model is always identifiable: version, data, labels, code, parameters.

Not goals, for now: labelling or judging pairs with an LLM, enforcing labels when finding
duplicates, tracking runs and models in MLflow (see below), deduplicating services, a labelling
UI, scheduled retraining.

## Layout

The top level is shared. `inference.py` and `tasks.py` are what the pipeline runs, `training/`
what a developer runs; neither imports the other, and the pipeline loads no training code (`tests/test_layout.py`).

| Where | Role |
|---|---|
| `preprocessing.py` | The only preprocessing of structures, shared by training and inference. |
| `matcher.py` | Finds duplicates with a fitted model, using the [dedupe](https://github.com/dedupeio/dedupe) library. |
| `fitting.py` | Fits a model, and is where the variables and the blocking rules are defined. Not loaded by the pipeline. |
| `bundle.py` | Reads and writes `model/`. Refuses a model written with other library versions. |
| `inference.py` | The step: structures in, one row per structure that has duplicates out. |
| `tasks.py` | The Airflow task of `run_main_pipeline` that runs the step. |
| `model/` | The committed model: see below. |
| `training/labels.py`, `labels.json` | The ground truth: pairs judged by a human. Ids only. |
| `training/sampling.py`, `annotation.py` | Drawing pairs to annotate, and asking in the terminal. |
| `training/evaluation.py`, `selection.py`, `report.py` | Measuring candidates, choosing one, reporting. |
| `training/__main__.py` | The commands. |

### Other algorithms

The package assumes dedupe: there is no interface for other algorithms, and one would be
written with the second. Labels, evaluation and reports only need what `DedupeMatcher` offers:
something that scores pairs and groups them. None has been tried yet. The one worth trying
first:

- [splink](https://github.com/moj-analytical-services/splink), a probabilistic record linkage
  library. Where dedupe fits a classifier on labelled pairs, splink estimates its weights from
  the data alone, without labels: ours would only be used to measure it. Each field is compared
  through levels we write (exact, close, different, missing), each with a weight that can be
  read, so a merge can be explained field by field. Comparisons run as SQL, in DuckDB or in
  Postgres.

## The model

| File | Content | Read when finding duplicates |
|---|---|---|
| `matcher.bin` | The fitted state: the variables, the weights and the blocking rules. | All of it. |
| `params.json` | What the model is made of and was fitted with: variables, blocking rules, `threshold`, exclusions. | `threshold` and `exclusions` only. |
| `metadata.json` | Where it comes from: dataset, labels, commit, library versions, metrics. | The library versions. |

The model holds weights and rules, and no data from the structures: the repository is public,
and some sources are not published.

`params.json` is a record, written when a model is saved: it lets a pull request show what
changed in a model. Fitting never reads it. What the *next* model is fitted with is in the code:
the variables and the blocking rules in `fitting.py`, the exclusions in
`preprocessing.py`. A test checks that `params.json` says what is really in `matcher.bin`.

### Blocking rules

A model does not compare every structure with every other: it compares those that share what
one of its blocking rules asks for (the same SIRET, the same address and postal code...). Two
structures no rule puts together are never merged.

dedupe can learn these rules, from a sample it draws at random: two fits then compare different
pairs and merge different structures. The rules are written in `blocking_rules()` instead. A fit
only learns how much each variable counts, from the labels: the same code and labels give the
same model.

To change the rules: read the "Blocking" section of an evaluation report, which gives the number
of pairs compared and lists the labelled duplicates no rule compares; edit `blocking_rules()`;
run `evaluate` again to see what the change costs and finds. A change only reaches the pipeline
with a new model. Since the weights do not depend on the rules, the new model differs from the
previous one on the pairs the change adds or removes, and nowhere else.

## Labels

`labels.json` holds pairs of structure ids with a verdict. It holds no data from the structures,
so it does not depend on their schema and exposes nothing from our providers.

A structure is an organisation, at a place or behind its own contacts. Two records are the same
structure when they are the same organisation and either at the same place or reached through
the same contacts of their own.

| What the two records show | Verdict |
|---|---|
| The same organisation at the same place | `match` |
| The same organisation at two addresses, with the same phone or email of its own | `match` |
| Several activities, schemes or entities of one organisation behind one front door: the same address and the same contacts, whatever their names or legal forms | `match` |
| The same organisation at two addresses, with different contacts | `distinct` |
| The same organisation at two addresses, without contacts, with different SIRETs | `distinct` |
| Two organisations at the same address | `distinct` |
| Related entities at the same address, with different contacts | `unsure` |
| Not enough data to tell where a structure is | `unsure` |

A contact shared by a whole network (a national phone number, the website of the network) is not
a contact of its own: two agencies that only share those are `distinct`.

`unsure` pairs are neither learnt from nor counted as right or wrong. They are reported apart:
each one is a question about what we call a structure, or about data we lack to tell them apart.
Counting them all as `distinct` was measured: it breaks up the doubtful clusters and costs 17
points of recall, since many of them look, in the data, like real duplicates.

Merged structures are shown as one: a wrong `match` hides a place someone could have gone to.

## Commands

From `pipeline/`, with the dev environment (`make setup`):

```bash
uv run python -m data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training <command> --help
```

All commands take `--dataset`, a local copy of the marts `structures.parquet` from the datalake.
The dataset, the batches and the reports hold data from the structures or are derived from it:
keep them in `pipeline/data/`, which git ignores.

`sample` takes a few minutes, `evaluate` and `train` about a quarter of an hour, and up to 4 GB
of memory. dedupe also writes temporary files that can reach several GB: where `/tmp` is kept in
memory, set `TMPDIR` to a directory on disk.

| Command | What it does |
|---|---|
| `sample --out <file>` | Scores the dataset with the committed model and draws pairs to annotate: pairs it merges, pairs it hesitates on, pairs with the same SIRET that it does not merge. Pairs already labelled are left out. |
| `label --pairs <file>` | Shows each pair of a batch side by side and asks for a verdict. `labels.json` is saved after each answer: a session can be stopped and resumed. |
| `show` | Prints labels with the two structures they are about, side by side. Filters add up: `--label`, `--source`, `--stratum`, `--date`, `--id`, `--pairs <file>`. The output holds data from the structures. |
| `evaluate --out <directory>` | Measures candidate models against the labels and writes `summary.md` (figures and ids only) and `detail.txt` (data from the structures, not to be shared). Changes nothing. |
| `train --out <directory> --dataset-key <key>` | Runs `evaluate`, fits the best candidate on all the labels, **overwrites `model/`**, and writes `diff_pairs.json`: the pairs the new model merges and the committed one did not, and the reverse. The key says where the dataset comes from in the datalake: it is kept with the model. |

### Running the task of the pipeline

`airflow tasks test` hangs on tasks that run in a virtualenv. To run the task against a
warehouse, call its function, with the connection in the environment:

```bash
AIRFLOW_CONN_PG=postgresql://<user>:<password>@<host>:<port>/<database> uv run python -c "
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import tasks
tasks.int__resultats_deduplication_v1.function()"
```

### How candidates are measured

- A candidate is a `threshold`: the score above which structures are merged.
- Labels are split in 5 folds, such that no structure is in two folds. Each fold is judged by a
  model fitted on the 4 others, on the whole dataset, as in production.
- Precision is the share of merged pairs that are duplicates; recall is the share of duplicates
  that are merged. Both come with a 95% Wilson interval.
- A candidate qualifies when the lower bound of its precision interval reaches the target (0.98):
  a false duplicate hides a structure, a missed one only shows it twice. Among those, the one
  with the best recall is selected.
- The figures of the selected threshold are flattered: among several candidates, the one that
  passes is partly the one these labels favour. The report gives a second figure, where each
  fold is judged at the threshold the other folds select, so that no label serves both to choose
  and to judge. That one is the figure to quote; both are kept in `metadata.json`.
- The committed model and the rule "same SIRET" are measured on the same pairs, for reference.

Labelled pairs are not a random sample of what a model merges: they were drawn from what the
committed model merges or hesitates on. The figures compare models; they are not the precision a
user would observe.

## Promoting a model

1. `sample`, then `label`, when more labels are needed. Commit `labels.json` on its own.
2. `train`. If no candidate qualifies, the model is left as it is: more labels are needed, or a
   decision.
3. `label --pairs <out>/diff_pairs.json`: annotate what the new model gains and loses. Commit the
   labels, and run `train` again if they change the selection.
4. Check that the new model is no worse than the committed one: recall, share of `match` among the
   gained pairs, largest clusters (all in `summary.md`).
5. Commit `model/` on its own and open a pull request with `summary.md` in its description. A
   human reviews and merges: the model in production is the one on `main`, used by the
   pipeline from its next run.

`pytest` on this directory includes a regression test against the committed model
(`tests/test_inference.py`): if a new model fails it, that is a finding to explain.

## Known limits

- The model committed on 2026-12-01 clears the precision target by the narrowest margin, and
  merges about a third of the pairs labelled `unsure`. Whether those merges are acceptable is a
  judgement on each kind: the services of one organisation behind one front door are one
  structure by the labelling rule, and some sources (the benefit schemes in fredo) record
  services as structures, which is better fixed in their mapping.
- Some wrong merges resist every threshold: two agencies of one network in the same commune,
  two organisations in one building with no contact to tell them apart.
- Duplicates no blocking rule compares are invisible to the labels too, since the labels were
  drawn from what models compare. Probing them means labelling a sample drawn from a looser
  rule.

## Tried, not kept

- **Weighing the common words of the names less.** It takes the words of all the names, which
  the model then holds, and the model is public. No measurable gain either.
- **Comparing the name of a structure with the email of the other.** Where emails otherwise say
  nothing, the name found in the other's email is 145 duplicates against 5 on the labels. But
  the model already finds 123 of those 145, and the comparison pushes towards merging the
  services of one organisation.
- **Comparing the dates of update by year**, to tolerate fields that drift over time. The
  duplicates the model misses are no further apart in time than those it finds.

## To do: MLflow

Runs are not tracked. A report stays on the machine of whoever ran `evaluate` or `train`, two
runs are compared by reading two files, and the model is a binary in git, with what it was
fitted on written by hand in a commit message.

This should move to [MLflow](https://github.com/mlflow/mlflow):

- each `evaluate` and `train` as a run, with its parameters (variables, blocking rules,
  threshold), the dataset key, the hash of the labels, the metrics of every candidate, and the
  report as an artifact;
- the model in its registry instead of `model/`, promoting one being a change of version there
  that the pipeline follows;
- production: each run of the task in the pipeline, with the version of the model, the number
  of structures, of pairs compared and merged, and the sizes of the clusters. Nothing tells us
  today that a model merges more, or less, than the day before;
- annotation: the pairs to judge and the verdicts kept with the runs they come from, where
  they are a terminal session and `labels.json` today. How MLflow supports this is to be looked
  into.

`metadata.json` and `params.json` already hold what a training run would record.
