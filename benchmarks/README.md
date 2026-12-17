# Can three shards preserve the single-shard verdicts?

**On these 12 fictional tickets, yes.** Both model runs agreed with every reference label. Three parallel calls finished 0.79 seconds before one call in this trial. That small difference could be ordinary timing variation. For a batch this small, start with a single call.

| Method | Codex CLI calls | Processed | Correct | Wall time |
| --- | ---: | ---: | ---: | ---: |
| Literal substring `refund`, ignoring case | 0 | 12/12 | 6/12 | 0.04 s |
| Astra Ultra, 1 shard of 12, 1 worker | 1 | 12/12 | 12/12 | 11.44 s |
| Astra Ultra, 3 shards of 4, 3 workers | 3 | 12/12 | 12/12 | 10.65 s |

## What counts as a refund request?

The question was whether the customer wants a **new refund now**. The [tickets](tickets.jsonl) and [expected labels](labels.json) were fixed before the trial. Five ask for money back, six do not, and one customer is undecided. Only the ticket IDs, texts and classification instructions went into the model prompt.

- **03:** “Please put the extra $18 back on my card.” A request without the word *refund*.
- **05:** “I want a replacement, not a refund.” The word appears, but the customer rejects that remedy.
- **07:** The customer explicitly hasn't decided between another shipment and money back. The expected label is `uncertain`.

The literal rule missed 03 and 09, incorrectly flagged 02, 05 and 08, and could not express uncertainty on 07. These examples deliberately test meaning rather than word presence. The accuracy difference here is between classification and literal matching, **not between one and three shards**.

## Reproduce from the repository root

Run the local baseline or recalculate every score from the [saved predictions](sample.json). Neither command calls Codex.

```sh
python3 benchmarks/compare.py
python3 benchmarks/compare.py --score benchmarks/sample.json
```

Optional live trial, using the [Codex prerequisites](../README.md). This sends the synthetic tickets to Codex and may consume quota or incur charges. Use a new file for your result.

```sh
python3 benchmarks/compare.py --live > my-trial.json
```

Each trial runs the public CLI in order: keyword, single, parallel. It uses fresh output directories, no selector, no resume, zero runner retries and a 180-second timeout per Codex call. It stops after an incomplete case. The same task and response schema apply to both model cases; only batch size and worker count change. The snapshot stores per-ID predictions and timings, not transcripts. Rescoring checks labels, not timing or model provenance.

**Scoring:** Processed counts IDs with validated verdicts, including `uncertain`. Correct counts exact matches against all 12 labels; a missing verdict gets no credit. Evidence must pass the runner's verbatim quote checks. The benchmark does not independently judge the reasons or quality of each quote.

**Scope:** One pass on macOS arm64 with Python 3.9.6 and Codex CLI 0.176.0-alpha.10, requesting `gpt-6.3-astra` with Ultra reasoning. Wall time spans CLI startup through report writing, including network waits. Run order was fixed; service load and caching were uncontrolled. This small synthetic test measures neither production accuracy nor scaling or cost. Three calls do not imply three times the cost.

## Offline recovery: one missing shard out of 24

[Recovery script](recovery.py) · [Measured counts and output digest](recovery.json)

The script generates 240 synthetic tickets and runs the CLI with the deterministic keyword backend, four workers, ten records per shard and no retries. It instruments mapper calls and simulates an exception in shard 13. No other shard fails.

| Stage | Mapper calls | IDs processed in report | Missing IDs |
| --- | ---: | ---: | --- |
| Initial pass | 24 | 230/240 | 121–130 |
| Resume from checkpoints | 1 | 240/240 | None |
| Restart in empty directory | 24 | 240/240 | None |

Resuming avoided 23 of the 24 **recovery** calls. Including the common first pass, that is 25 calls with resume versus 48 with restart. The script verifies every expected verdict and the original ID order, then compares the final `results.jsonl` files byte for byte. This models a mapper exception, not a machine crash. It measures calls, not token savings or elapsed time. Live model outputs need not be byte-identical.

```sh
python3 benchmarks/recovery.py
```

## Offline regression check

```sh
python3 benchmarks/quality_loop.py
python3 benchmarks/quality_loop.py --iterations 3 --delay 0.5
```

Each pass runs the offline test suite (including local dashboard HTTP tests),
replays the 240-record recovery trial, runs the literal baseline, and re-scores
the saved Astra predictions. It does not rerun Astra, train a model, or start a
background process. The JSON report records the time, a SHA-256 of the tested
source, web assets, and fixtures, and counts from each check. The script stops
with a nonzero exit after a failure or skip, including when loopback sockets
are unavailable. It accepts one to five passes and up to 60 seconds between
passes.

## Scale: same shards, different worker counts

[Benchmark script](scale.py) · [All 18 trials](scale.json)

```sh
python3 -B benchmarks/scale.py
```

Three trials per configuration, with the 1/4/8-worker order rotated. Each
worker gets 100 rows per shard. The same keyword mapper adds a deterministic
6–48 ms sleep per shard to model wait-heavy service calls.

| Records | Shards | 1 worker | 4 workers | 8 workers |
| ---: | ---: | ---: | ---: | ---: |
| 2,400 | 24 | 0.707 s | 0.210 s | 0.135 s |
| 12,000 | 120 | 3.685 s | 1.008 s | 0.579 s |

Times are medians on one Mac and include validation, checkpoints and
reduction, but not process startup. All trials covered every ID and produced
byte-identical output within each record count. At 12,000 records the measured
peak active workers were 1/4/8, throughput was about 3,256/11,902/20,732 rows
per second, and median per-run p95 time inside the mapper was about 51–53 ms.
These trials measure overlapping simulated waits, not a gain in Astra speed,
provider rate limits, accuracy, or cost. The quality loop checks coverage,
calls, worker limits, and output hashes, not wall-clock cutoffs.

## What this reproduces, and what it doesn't

[Cognition's Agentic MapReduce](https://devin.ai/blog/agentic-map-reduce)
motivated the explicit work list, deterministic sharding, independent workers,
and reduction. Our bounded, read-only example takes a caller-supplied
selector, uses a deterministic reducer, and resumes the same input and
configuration. It does not reproduce the article's model-authored selector,
semantic synthesis of cross-shard findings, or reruns over changed inputs.
The article's known-case recall is not comparable to our synthetic label
agreement or our offline recovery and scheduling results.

[DocETL](https://github.com/ucbepic/docetl) already supports declarative LLM
map/filter/reduce, schema and retry handling, and checkpoints.
[Ray Data](https://docs.ray.io/en/latest/data/execution-configurations.html#configure-job-level-checkpointing)
also supports checkpoint recovery. Our focus is a small local runner with explicit
per-ID coverage, source quotes for matches, and a dashboard that shows failures
and reuse. None of this is a novelty or performance claim against those projects.

## Scale recovery: scattered failures and a burst

[Recovery script](scale_recovery.py) · [Results and checksums](scale_recovery.json)

```sh
python3 -B benchmarks/scale_recovery.py
```

Both scenarios use 12,000 records, 120 shards and 8 workers. With six
nonadjacent failures the initial pass finished 11,400/12,000 and resume
made 6 calls instead of 120. With a 24-shard burst the first pass finished
9,600/12,000 and resume made 24 calls instead of 120. That's 95% and 80%
fewer **recovery calls**, respectively, not a measured saving in tokens or
overall costs. Both reached 12,000/12,000 and matched a clean run byte for byte.
The checks also verify explicit missing IDs and checkpoint reuse events.
All faults are synthetic mapper exceptions, not a process termination.

## Does 100% coverage mean we considered everything?

[Fixture and script](holdout.py) · [Confusion matrices and metrics](holdout.json)

Run `python3 -B benchmarks/holdout.py --details` to see the exact notes,
reference labels, and verdicts. These 120 distinct hand-authored documentation
notes ask whether a current public UI or Help label must change to "workspace."
The test uses the same deliberately simple, frozen rules in both conditions;
it does not call Astra.

| Input selection | Selected IDs processed | All true matches surfaced | Precision | Abstentions |
| --- | ---: | ---: | ---: | ---: |
| Literal `team space` | 60/60 | 9/40 (22.5%) | 9/13 | 13 |
| Whole input | 120/120 | 19/40 (47.5%) | 19/34 | 28 |

The literal selector discarded 20 of 40 true positives before the mapper saw
them. Removing it surfaced 10 additional positives, but also 11 additional
false positives (counting uncertain references as not confirmed). Both runs
had 100% selected coverage. This is a synthetic stress case, not a production
estimate. Track selector recall, mapper precision and recall, execution
coverage, and abstentions independently.

## Additional live and regression evidence

- [Astra rename-note benchmark](astra_rename/README.md): one three-worker run on 24 fixed synthetic notes, with replayable scoring and exact source quotes.
- [Two offline regression passes](../evidence/offline-regression.json): 33 tests, zero skips per pass, scale, recovery, and selection checks. The tested digest is for the code before this evidence-only addition.
