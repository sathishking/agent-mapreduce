# Astra rename-check sample

One prospective comparison of the local frozen rules and GPT-6.3 Astra with Ultra requested in Codex. Both saw the same 24 synthetic public UI/help rename records without prefiltering. The weak rules are the unchanged `FrozenRules` mapper from [the 120-case suite](../holdout.py), not a tuned baseline.

## Frozen before the run

Rank source IDs by SHA-256 of `agent-mapreduce-rename-v1:` plus the original ID, walk the ranking once and keep the first eight of each reference class. The same order defines three fixed consecutive shards of eight. Use the first 16 hex digits of each digest as a blinded ID so the source case-number ranges cannot expose the reference label. [Fixture](fixture.jsonl) contains only the reassigned ID and text. [References](reference.json) separately records the labels, original IDs, task, order and digests. No selector was applied, and labels were not included in the model prompt.

## Reproduce

Offline, from the repository root:

```sh
D=benchmarks/astra_rename
python3 -B "$D/benchmark.py" --prepare
python3 -B "$D/benchmark.py" --baseline
python3 -B "$D/benchmark.py" --verify "$D/result.json"
```

The last command recomputes both scorecards from saved predictions and checks the evidence against the frozen fixture. It makes no network requests. To run the online arm again, use an existing Codex login with available quota. This sends the synthetic texts and criterion to Codex and may consume usage; the scorer does not initiate a model call.

```sh
D=benchmarks/astra_rename
RUN="$(mktemp -d)/run"
TASK="$(python3 -B "$D/benchmark.py" --task)"
python3 -B -m agent_mapreduce run "$D/fixture.jsonl" --out "$RUN" \
  --backend codex --model gpt-6.3-astra --task "$TASK" \
  --shard-size 8 --workers 3 --retries 0 --timeout 120
python3 -B "$D/benchmark.py" --score "$RUN"
```

## How to read it

In [the scorecard](result.json), rows are reference classes and columns are predicted classes (including missing outputs). Coverage counts any returned verdict. Precision is true matches divided by predicted matches; recall is true matches divided by all eight reference matches. Uncertain predictions are abstentions; they are not proof of error or success without checking the reference. The precision and recall trade-off here does not predict production behavior. This is one balanced, hand-authored sample of one task, with one reference annotator, one model pass, no adjudication, no confidence intervals, and a deliberately weak baseline. This is not a benchmark of speedup, costs, or the effect of parallelism; neither a sequential Astra pass nor a second model was run.
