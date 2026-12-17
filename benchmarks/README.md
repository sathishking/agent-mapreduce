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
