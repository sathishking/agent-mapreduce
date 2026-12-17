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
