# Structure deduplication: target design

Status: the migration (§11) is done: the pipeline deduplicates with this package and the
retrained model, and the old implementation (the function in Postgres, its model, the notebook)
is removed. The sections below describe the code. How to use the package is in `README.md`.

## 0. Why

Before this work, `deduplication/` was one notebook that trained a `dedupe` model by hand, and
the pipeline ran that model in a `plpython3u` UDF inside Postgres. The problems, as they were
then, spanned both sides:

- **Three copies of the preprocessing**: the notebook, `pipeline/dbt/macros/udfs/deduplicate/deduplicate.py`,
  and the generated `udf__deduplicate.sql`. They already differ (source exclusions, `""` → `None`).
- **Threshold `0.56` hardcoded** in the UDF, separately from `metadata.json`.
- **The deployed model is not reproducible**: `datawarehouse/deduplicate-model.bin` differs from
  `deduplication/model.bin`, and `metadata.json` points at a 2024-11-19 dataset.
- **The evaluation is not credible**: 201 unique pairs (168 distinct / 27 match / 8 unsure), a single
  split, 7 matches in the test set, clustering evaluated on ~80 records while production clusters
  ~60k. The shipped model is trained on the train split only.
- **Unpinned environment**: dependencies are installed by `%pip install` in a cell; the training
  `dedupe` version is not tied to the `dedupe==3.0.3` that unpickles the model in Postgres.
- **`cluster_id` is an `enumerate` index**, unstable across runs, yet exposed as `_cluster_id` in the
  marts and used by the API (`doublons`, `exclure_doublons`).

## 1. Goals / non-goals

Goals

- One implementation of preprocessing and prediction, used by training and by the pipeline.
- A retrain is one command, reproducible, and leaves a complete record next to the model.
- Quality numbers that can be trusted, and compared between algorithms.
- The production model is always identifiable: version, data, labels, code, parameters.

Non-goals (now)

- LLM or decision-model labelling/judging (see §9).
- Enforcing labels at inference (see §10).
- MLflow tracking or registry (see §10).
- Deduplicating services. A labelling UI. Scheduled retraining.

## 2. Location and layout

Everything is in the pipeline. The top-level `deduplication/` directory is gone.

The pipeline side applies the pattern for moving Python steps out of Postgres, defined in
`pipeline/spec.md` on branch `vmttn/refactor/geocode-out-of-postgres` and piloted on `geocode`.
It does not depend on that branch being merged: work starts from `main`, and whichever lands second
resolves the overlaps. This spec adds the model lifecycle (labels, training, evaluation), which the
pattern does not cover.

Deviations from the pattern, all intentional:

- **No inputs model.** Geocoding is incremental; deduplication runs on the entire dataset on every
  run, so there is no selection to express in dbt.
- **The task lives in the package** (`deduplicate/tasks.py`), not in `run_main_pipeline/tasks.py`.
- **Shadow first** (§11), instead of replacing the function in one change.

New package next to the main DAG, like `run_main_pipeline/geocode/`:

```
pipeline/dags/data_inclusion/pipeline/dags/run_main_pipeline/deduplicate/
  preprocessing.py    # Record type + prepare(): the only preprocessing
  matcher.py          # DedupeMatcher: score, cluster, predict, save/load; Cluster type
  fitting.py          # the variables, the blocking rules, fit() -> DedupeMatcher
  bundle.py           # save/load model bundle, compatibility checks
  inference.py        # deduplicate(data, matcher): rows in, rows out, numbered clusters
  tasks.py            # Airflow task int__resultats_deduplication_v1
  model/              # committed bundle: matcher.bin, params.json, metadata.json
  training/
    labels.py         # load/validate/write labels
    labels.json       # ground truth, id-only
    sampling.py       # pairs worth annotating
    annotation.py     # asking a human in the terminal, showing labels
    evaluation.py     # protocol of §7
    selection.py      # choosing a threshold, diff against the committed model
    report.py         # summary and detail
    __main__.py       # argparse: sample / label / show / evaluate / train
  README.md           # how to use the package
  SPEC.md             # this document
  tests/              # all the tests of the package, and their fixtures
```

The top level is shared. `inference.py` and `tasks.py` are what the pipeline runs, `fitting.py`
and `training/` what a developer runs: neither side imports the other, and nothing the pipeline
loads imports `training/` or `fitting.py`. A test enforces it.

Dependencies: the shared `pipeline/requirements/tasks/requirements.txt`, as the pattern does, so
training and inference resolve the same lock. A dedicated requirements file is the fallback if
`dedupe`/`scikit-learn` do not resolve with the Airflow constraints.

## 3. Data contracts

### Input record (`preprocessing.py`)

`id, source, nom, commune, adresse, latitude, longitude, code_postal, code_insee, siret, telephone,
courriel, site_web, date_maj, _has_valid_address`.

Same columns for training (marts `structures.parquet` from the datalake) and inference. The
dataset is never committed; only its key in the datalake is recorded in `metadata.json`.

The task reads `int__structures_v1` directly and in full, restricted to these columns, joined to
`int__adresses_v1` for `_has_valid_address`, as the marts do. There is no inputs model.

### `prepare(structures) -> dict[id, Record]`

All cleaning lives here: lowercase/strip/unidecode, `""`/NaN → `None`, excluded sources, id
length filter, and the `nom IS NOT NULL` filter that the dbt model applies today. Phones are
taken as they come: they are formatted upstream. Exclusions are explicit parameters stored with
the model, not literals in two places.

It also derives what the model compares and the source does not give as such:

| Field | From |
|---|---|
| `siren` | the first nine digits of the SIRET |
| `location` | latitude and longitude |
| `nom_mots` | the words of the name, without those of the commune, the short ones and stop words |
| `domaines` | the domains of the email and of the website, without mail providers and platforms |
| `code_postal_verifie`, `code_insee_verifie` | the codes, when the address was found by the geocoding |

### Labels (`labels.json`)

- `{left, right, label}` with `label ∈ {match, distinct, unsure}`, and optionally the `date` of
  the verdict and the `stratum` of the batch the pair was drawn in.
- `left < right`, pairs unique, no conflicting labels. Validated by a test.
- Ids only, no provider data.
- What makes two records one structure is written in `README.md`: an organisation, at a place or
  behind its own contacts.

### Outputs table (`int__resultats_deduplication_v1`)

Written by the task in `public_intermediate`, fully replaced on every run in one transaction, with
explicit column types so that an empty result still creates it. Declared in the `python_models`
dbt source, next to the model that reads it (`004_finals/_sources.yml`).

That declaration carries no data test: the model that reads the table, built right after the
task, tests what it reads (`structure_id` unique, no missing value). The step does not check
its results itself.

Columns: `structure_id, cluster_id, score`. Singletons excluded.

- `cluster_id` = a number, as TEXT: clusters are numbered from 1 in the order of their first
  member. It tells the clusters of one run apart and nothing more: the same cluster can get
  another number on the next run, as with the function in Postgres. The smallest `structure_id`
  of the cluster was used at first, which is stable; it was dropped because it reads as a
  structure, and suggests that this one stands for the others.
- `score` ∈ [0, 1], matcher-defined membership confidence.

### Consumer (`int__doublons_structures_v1`)

The dbt model keeps its name and columns (`source` and `size` are added by the model). It
selects from the source instead of calling `processings.deduplicate`, and lives with the final
structures it is derived from (`004_finals`), where its tests run: `not_null`, `unique`, the
relationship to the structures, the score range and the size of clusters (30 warn, 50 error).
The marts `_cluster_id` and the API are unchanged.

It is built right after the task, in the same run (§6).

The three models that counted and paired duplicates for analytics
(`int__doublons_paires_structures_v1`, `int__doublons_nb_mono_source_v1`,
`int__doublons_nb_cross_source_v1`) were read by nothing and are removed.

## 4. The matcher

The package uses the `dedupe` library and nothing else: there is no interface between it and
the rest of the code. A matcher is a fitted model; `fitting.fit` returns one, and only the
matcher is needed in the pipeline.

```python
class DedupeMatcher:
    params: dict  # what it is made of, for params.json

    def score_pairs(self, *, records) -> list[ScoredPair]: ...
    def cluster_pairs(self, *, pairs, threshold=None) -> list[Cluster]: ...
    def predict(self, *, records) -> list[Cluster]: ...  # score, then cluster
    def save(self, *, path) -> None: ...
    @classmethod
    def load(cls, *, path, params) -> Self: ...


def fit(*, records, labels, threshold=None) -> DedupeMatcher: ...
```

- `params` is the content of `params.json` (§5). `load` takes from it only what the state file
  does not hold (the threshold), and only `bundle.py` reads the file.
- An interface (`Matcher` and `Fit` protocols, algorithms registered by name) was written first,
  for the algorithms of §9, and removed at the switch: with one implementation it only restated
  `DedupeMatcher`. The step and the evaluation still receive the matcher and the fit function
  as arguments, which is what lets the tests give them fake ones. An interface comes back with
  a second algorithm, drawn from two real cases.
- `DedupeMatcher` wraps blocking + scoring + clustering as one unit, because dedupe does.
- The design of the model is code, in `fitting.py`: the variables, what
  two structures are compared on, and the blocking rules, which structures get compared at all.
  dedupe can learn blocking rules, from a sample it draws at random; two fits then compare and
  merge different pairs. With the rules written, a fit only learns the weight of each variable
  from the labels: it takes seconds, and the same code and labels give the same model.
  `threshold` is the only parameter of a fit.
- Pairs scored under 0.05 are left out of the clustering: together they can link tens of
  thousands of structures in one group, which dedupe clusters in one piece.
- Future pair-level scorers (Splink, classifier, LLM, Jev) would compose candidate generation →
  pair scoring → clustering. That decomposition is not built now.

## 5. Model bundle (in git; MLflow later)

The model is a small directory committed next to the code (`model/`, a few kB). It holds weights
and rules, and no data from the structures: the repository is public, and some sources are not
published. Weighing the common words of the names less was tried; it takes the words of all the
names, which the model then holds, for no measurable gain.

- `matcher.bin`: matcher state (dedupe settings: variables, weights, blocking rules).
- `params.json`: algorithm, threshold, variables, blocking rules, exclusions. A record of
  what the model is made of, written from the model itself when it is saved, so that a pull
  request shows what changed. Fitting never reads it: the variables, the blocking rules and the
  exclusions of the next model are in the code. Loading reads the threshold and the
  exclusions. A test checks that the committed file says what is in `matcher.bin`.
- `metadata.json`: dataset key, labels hash + counts, commit of the training code and whether
  it had uncommitted changes, library versions, metrics with the threshold they are for.

Rules

- Code, dependency lock and model ship in one commit. The production model is whatever is on
  `main`; its history is `git log`.
- Promotion = a PR that replaces `model/`, with the evaluation report in the PR description.
  A human reviews and merges.
- `bundle.load(path)` fails loudly if the installed `dedupe` or `scikit-learn` version differs from
  the recorded one (the dedupe settings file pickles a scikit-learn estimator).
- The threshold is read from `params.json`. No threshold constant in code.
- `bundle.py` is the only module that knows where a model is stored, so MLflow can replace it later
  without touching training, evaluation or the task.

## 6. Inference in the pipeline

### Step

`deduplicate(data, matcher, exclusions)` in `inference.py`: a plain function, rows in and rows
out. It runs `prepare` → `matcher.predict` → cluster ids. The matcher is passed in, so tests inject
a fake one.
It does not know about dbt or Airflow.

### Task

`int__resultats_deduplication_v1` in `deduplicate/tasks.py`, written like
`int__resultats_geocodage_v1`:

- `@task.virtualenv` with `requirements/tasks/requirements.txt`, and a time limit of one hour;
- reads `public_intermediate.int__structures_v1`, joined to `int__adresses_v1`, through
  `PostgresHook(postgres_conn_id="pg")`, as plain rows;
- loads the model with `bundle.load()`, which returns the matcher and the exclusions stored with
  it, and calls `deduplicate(data=..., matcher=..., exclusions=...)`;
- writes the outputs table with `if_table_exists="replace"`, inside one transaction, with an
  explicit schema.

The task starts dedupe's worker processes with `fork`: Airflow runs a virtualenv task from a
generated script without a `__main__` guard, and with the default start method of Python 3.14
(forkserver) every worker would run that script, hence the whole task, again. A forked worker
only keeps the thread that forked it, and can wait forever for a lock another thread held: so
nothing that starts threads runs before the workers do. The structures are read without polars,
which only writes the results, and the time limit turns a worker that hangs into a failed run.

The task keeps no state between runs, and needs no network access and no credentials beyond the
warehouse connection. The wrapper has no unit test: it is checked by a real DAG run, or by calling
`tasks.int__resultats_deduplication_v1.function()` with `AIRFLOW_CONN_PG` set
(`airflow tasks test` hangs on virtualenv tasks).

### Orchestration

In `run_main_pipeline`, every hour:

```
build_enrichments_models -> build_finals_models -> dbt_build_marts -> export_dataset

build_finals_models, one task per model:

int__structures_v1 -> int__resultats_deduplication_v1 -> int__doublons_structures_v1
int__services_v1   -> int__criteres_qualite_v1
int__structures_v1, int__services_v1 -> int__erreurs_validation_v1
```

- The build of the finals is split by model, so that the task runs between the model it reads
  and the model it feeds: the clusters in the marts are those of the structures of the same run.
- Every task has the default trigger rule. The single build of the finals ran whatever happened
  upstream (`ALL_DONE`); the finals are no longer built when the enrichments fail.
- Each task is a `dbt build` of one model, with its tests: together they run the same tests as
  the single build did.

### Behaviour on failure

| What fails | What happens |
|---|---|
| The task | `int__doublons_structures_v1` and the marts are not rebuilt in this run: the previous marts and export stay, as when the function in Postgres failed. The other finals are built. |
| A test of `int__doublons_structures_v1` | The same: the marts are not rebuilt in this run. |

## 7. Training and evaluation

### Commands

`uv run python -m data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training …`, from
`pipeline/`. All take `--dataset`, a local copy of the marts `structures.parquet`.

- `sample`: scores the dataset with the committed model and draws pairs worth annotating.
- `label --pairs <batch>`: shows each pair side by side in the terminal and asks for a verdict,
  merged into `labels.json` in canonical form. It does not depend on dedupe.
- `show`: prints labels with the two structures they are about, with filters.
- `evaluate`: runs the protocol below and writes a report to a local, git-ignored directory.
- `train`: runs `evaluate`, then refits on **all** labels at the selected threshold and
  overwrites `model/`. The resulting diff is the promotion PR.

### Protocol

- **`unsure` pairs** are excluded from fitting and from headline metrics, and reported separately.
  Counting them all as `distinct` was measured: it breaks up the doubtful clusters and costs 17
  points of recall, since many of them look, in the data, like real duplicates.
- **Splits**: grouped, stratified 5-fold over connected components of the label graph, so a
  structure never sits on both sides of a split.
- **Production conditions**: cluster the full dataset, then read off the held-out pairs.
- **Metrics**: pairwise precision, recall, F0.5 with 95% Wilson intervals; breakdown per source pair;
  cluster size distribution; clusters above 20 and 50.
- **Parameter search**: one fit per fold, thresholds swept on the scores of that fit. A threshold
  qualifies when the lower bound of its precision interval reaches the target (0.98), since
  false duplicates cost more than missed ones; among those, the one with the best recall is
  selected. When none qualifies, `train` leaves the model as it is.
- **Two figures**: the selected threshold is chosen on the figures it is reported with, which
  flatters them. The report also judges each fold at the threshold the other folds select, at
  no extra fit: that figure is the one to quote. Selection still uses the first.
- **Blocking**: the report gives the number of pairs a model compares and lists the labelled
  duplicates it never compares, which no threshold can find.
- **Baseline always reported**: the "same SIRET" rule. dedupe must beat it to justify itself.
- **Diff against the committed model**: pairs gained/lost, with a sample of each to annotate.
- **Report in two parts**: a summary with metrics and ids only (safe to paste in the PR), and a
  local-only detail view showing the structures' fields. A human reads it and opens the PR.

Labelled pairs are not a random sample of what a model merges: they were drawn from what
successive models merged, nearly merged, gained or lost. The figures compare models; they are not
the precision a user would observe. What a model merges beyond the labels is checked by reading
its largest clusters.

### Label volume

The 201 pairs the notebook had, with 27 matches, could not support a decision. The target for a
first trusted evaluation was ≥ 1000 pairs with ≥ 200 matches. There are 1,343 as of 2026-12-01:
808 `match`, 310 `distinct`, 225 `unsure`.

## 8. Testing

- Tests live in `tests/` and run in the "Test pipeline python steps" CI step added by the
  geocode branch (pytest on `run_main_pipeline/`, excluding `integration`).
- Unit tests with a fake matcher injected (no mocks): `deduplicate`, `prepare`, labels
  validation, cluster ids, metrics, fold construction.
- One `DedupeMatcher` round trip (fit → save → load → predict) on synthetic fixtures, and a
  check that two fits on the same input give the same model.
- `params.json` says what is in the committed `matcher.bin`.
- The `test_deduplicate.py` case of the function in Postgres (two identical "LE PONT" records) is kept as a regression
  test against the committed `model/`. It runs in CI with no external service.

## 9. Alternatives to benchmark later

Same labels, same protocol. A second algorithm brings back an interface for matchers (§4).

| Candidate | Role | Why consider |
|---|---|---|
| Same-SIRET / SIRET + distance rules | whole matcher | free, explainable, the baseline |
| Splink (Fellegi–Sunter) | whole matcher | maintained, needs few labels, explainable weights, runs in SQL |
| Gradient-boosted classifier on pair features + own blocking | scorer | no pickle tied to a niche library |
| Embeddings for candidates | blocking | catches name variants that blocking rules miss |
| LLM judge on the grey zone | scorer / labelling | handles "mairie vs CCAS" style cases; needs a data-sharing decision |
| Jev (TypeSafe "System One" decision model) | scorer / labelling | typed same/different/review verdicts with probabilities, cheap per pair; hosted, young, architecture undisclosed; open lookalikes exist for self-hosting |

References on Jev:
[overview](https://simonwillison.net/2026/Sep/21/jev/),
[identity-resolution benchmark](https://www.slashid.dev/blog/jev-identity-resolution/),
[use-case catalog](https://github.com/vamsikrishna2421/jev-usecases),
[explainer](https://www.datacamp.com/blog/system-one-models-jev),
[evidence audit](https://arxiv.org/pdf/2609.32160).

## 10. Kept in mind, not built

- **Label overrides at inference** (must-link / cannot-link), as a post-processing step on clusters
  in `inference.py`. Needs no change to the matcher.
- **Field reports** of duplicates ingested into the labels.
- **MLflow**, in steps:
  1. `evaluate`/`train` log params, metrics and the report as runs, to compare algorithms.
  2. Registry + alias replaces the committed `model/`. Labels could then become an MLflow dataset.
  3. Production: each run of the task logged with the version of the model, the number of pairs
     compared and merged, and the sizes of the clusters.
  4. Annotation: the pairs to judge and the verdicts kept with the runs they come from.

  Prerequisite: artifact storage configured in prod.
- **Comparing the name of a structure with the email of the other.** Measured on the labels:
  where emails otherwise say nothing, the name found in the other's email is 145 duplicates
  against 5. But the model already finds 123 of those 145, and the comparison pushes towards
  merging the services of one organisation. Parked.
- **A date of update** compared by year, to tolerate fields that drift over time. Measured: the
  duplicates the model misses are no further apart in time than those it finds. Parked.
- **SIRETs reused within a source** (one per organisation, carried by many of its services):
  the larger the group sharing one, the less it identifies a structure. Treating them as missing
  above a group size was considered, not done.

## 11. Migration

The new implementation is added next to the old one and runs in production without being used,
until it is confirmed there. Nothing existing is modified or removed before the switch.

### Phase 1: shadow

Applies the step and outputs parts of the pattern, and defers the consumer, orchestration and
removal parts to phases 4 and 5. The outputs table is the shadow: it is written once a day by a
temporary DAG and read by nothing.

1. Add `dedupe` to `requirements/tasks/requirements.txt`. It has no wheels and builds from source
   on Python 3.14 (checked locally); it must still resolve against the Airflow constraints and
   build in the Airflow image. If not, use a dedicated requirements file.
2. Build the package with `deduplicate`, `prepare`, `DedupeMatcher` and tests. Commit the
   **current production** `datawarehouse/deduplicate-model.bin` (threshold 0.56) as the first
   `model/` bundle, with `metadata.json` stating that its training data and labels are unknown.
   Same model on both sides, so any difference in output comes from the new code path.
3. Add the task and declare `int__resultats_deduplication_v1` in the `python_models` source.
   - It runs in its own temporary DAG, `shadow_deduplicate_structures`, once a day, rather than
     on every hourly execution of `run_main_pipeline`, and at 03:30, not on the hour, when
     `run_main_pipeline` rebuilds the tables it reads. It deduplicates whatever
     `int__structures_v1` holds when it starts.
   - `run_main_pipeline` is not modified: if the task fails or is slow, marts and the API are
     unaffected.
   - `int__doublons_structures_v1` still calls the UDF. No dbt model, mart or API code reads the
     source. The source declaration is the only dbt change, and it carries no data test, so that
     the main pipeline never depends on the shadow table (§3).
   - The UDF, `datawarehouse/` image and `deduplication/` stay untouched.

4. Parity check, done locally since phases 1 and 2 ship in one pull request (the first production
   run already carries the retrained model): compare the pair sets of
   `int__resultats_deduplication_v1` and of `int__doublons_structures_v1` (a query, pairs
   gained/lost) and explain every difference.
   `cluster_id` values are expected to differ (deterministic ids), pair membership is not.
   This is the only moment both sides run the same model, so it is done before phase 2.

### Phase 2: improve the model

Done while the new implementation is still unused: the committed `model/` only feeds the outputs
table, so promoting a model carries no production risk. The UDF keeps its own model.

5. Annotation tools, then a first batch of about 500 pairs annotated before any retrain: 300 pairs
   merged by the current model (measures precision), 150 from the grey zone below the threshold,
   50 sharing a SIRET but not merged. Pair scores are computed locally with the committed model;
   the outputs table only holds clusters.
6. `evaluate` / `train` commands and report.
7. First retrain; promotion by a human (PR replacing `model/`) once precision reaches 0.98 on the
   lower bound of its interval, on the enlarged labels. Benchmark the "same SIRET" baseline; other
   alternatives can wait.

What happened. The first retrains, with the variables of the production model, did not beat it:
the design of the model was reworked (§3, §4), and each retrain merged thousands of pairs no
label covered, until the blocking rules were fixed. Batches were then drawn from what candidates
gained, lost and clustered the most, and a rule was written for what counts as one structure.

The model committed on 2026-12-01, on labels it did not learn from: precision 0.991 (0.980 to
0.996), recall 0.807, at a threshold of 0.8. The production model gets 0.954 and 0.573 on the
same labels, and the "same SIRET" rule 0.916 and 0.435. It merges about 38,000 pairs where the
production model merges 17,000.

### Phase 3: confirm in prod

8. Let the promoted model run in prod for several scheduled runs. Confirmed means:
   - the task succeeds on every run, within an acceptable duration and memory;
   - the differences with `int__doublons_structures_v1` are now expected (different model): pairs
     gained/lost are reviewed on a sample and judged an improvement;
   - the step's own checks pass (`structure_id` unique, no missing value: it fails otherwise),
     and a query on the outputs table shows cluster sizes within the bounds the consumer's tests
     enforce (20 warn, 50 error).

### Phase 4: switch

9. One PR: `int__doublons_structures_v1` selects from the source instead of calling the UDF and
   moves to the finals, the task moves into `run_main_pipeline` (§6), and the temporary DAG
   is deleted. Rollback = revert this PR.
   Note that this switches code path and model at once; the phase 1 parity check is what isolates
   the two.

What changed from the first design, decided at the switch: clusters are numbered (§3); the
consumer is one of the finals, whose build is split by model around the task, with the default
trigger rules (§6); the warning on cluster sizes moves from 20 to 30, the
largest cluster of the model holding 22 structures; the analytics models are removed (§3).

For users: about 38,000 pairs are merged where 17,000 were, so `exclure_doublons` hides more
structures, and every `_cluster_id` changes.

### Phase 5: clean up

10. Deleted:
    - `pipeline/dbt/macros/udfs/deduplicate/` and `udf__deduplicate()` in `create_udfs.sql`.
      In its place, `create_udfs` drops the function (`DROP FUNCTION IF EXISTS
      processings.deduplicate;`): each database loses it at its next run of the pipeline.
      That line can go once they all have.
    - the model and the dependencies of the function in `datawarehouse/`: `dedupe`, `btrees`,
      `dedupe-variable-datetime` and `unidecode`, which no other function uses
    - `dedupe-variable-datetime` in the requirements of the tasks: the model no longer
      compares dates
    - `DEDUPLICATE_MODEL_PATH` in CI
    - top-level `deduplication/`, with its 203 labels: none of them is about two structures
      that still exist

Left to do by hand, in each existing database: drop the tables of the three analytics models.

```sql
DROP TABLE IF EXISTS
    public_intermediate.int__doublons_paires_structures_v1,
    public_intermediate.int__doublons_nb_mono_source_v1,
    public_intermediate.int__doublons_nb_cross_source_v1;
```

In production, the pipeline is released before the warehouse image: the other way round, the
function would exist for a while without its libraries.

## 12. Open points

- The task now runs every hour instead of once a day: its duration and memory are to be
  watched on the first runs.
- The committed model clears the precision target by the narrowest margin, and merges 75 of the
  220 pairs labelled `unsure`. Whether those merges are acceptable is a judgement on each kind:
  the services of one organisation behind one front door are one structure by the labelling
  rule, and some sources (the benefit schemes in fredo) record services as structures, which is
  better fixed in their mapping.
- Some wrong merges resist every threshold: two agencies of one network in the same commune,
  two organisations in one building with no contact to tell them apart.
- Duplicates no blocking rule compares are invisible to the labels too, since the labels were
  drawn from what models compare. Probing them means labelling a sample drawn from a looser rule.
- The consumer's tests bound cluster sizes (30 warn, 50 error). The committed model's largest
  cluster holds 22 structures: clusters of services of one organisation are correct by the
  labelling rule and can grow.
