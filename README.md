# Agent MapReduce

Ask the same question of many text records. Get a verdict for each processed ID, a quote for every match, and a list of selected IDs still missing a verdict.

For example, which launches **create meeting notes from a call**? A phrase search finds a tool that *searches* existing notes and misses one that *summarizes* conversations. Run the search locally first, then give those two records to a Codex worker to see the difference.

## Try both examples offline

Run from the repository root on macOS or Linux with Python 3.9+. The keyword backend uses only the Python standard library. It needs no account, extra packages, or network connection. Both sample files contain hand-written fictional records. Use a new or empty output directory for each run.

```sh
python3 -m agent_mapreduce run examples/launches.jsonl \
  --out runs/launches --backend keyword --keyword 'meeting notes' \
  --shard-size 5 --workers 2 --retries 2
cat runs/launches/report.md

python3 -m agent_mapreduce run examples/docs.jsonl \
  --out runs/docs --backend keyword --keyword 'team space'
cat runs/docs/report.md
```

| Input | Records processed | Matching records | Distinct matching texts |
| --- | ---: | ---: | ---: |
| [Launches](examples/launches.jsonl) | 18 | 6 | 5 |
| [Documentation](examples/docs.jsonl) | 12 | 5 | 5 |

The launches `jan-01` and `apr-02` have identical text. The report groups them together but counts both IDs. In the docs, `history` describes a past rename. It contains the old phrase but might be a poor candidate for a rewrite.

Expected excerpt from `runs/launches/report.json`:

```json
{
  "complete": true,
  "total": 18,
  "selected": 18,
  "processed": 18,
  "counts": {"match": 6, "no_match": 12, "uncertain": 0},
  "missing_ids": []
}
```

## Try one live Codex shard (optional)

**This sends the task and selected records to Codex.** Each attempt may use quota or incur charges. Use only authorized, non-sensitive inputs. Never include secrets. The run directory can contain source quotes and generated text. Keep it private.

Use a recent Codex CLI signed in with ChatGPT and an account with access to the requested model. To choose a specific trusted executable, set `AGENT_MAPREDUCE_CODEX_BIN` to its absolute path. Otherwise the runner looks for `codex` on `PATH`, then in the ChatGPT and Codex macOS app bundles. The worker uses a temporary directory and requests a read-only sandbox. It still depends on a trusted CLI and host.

```sh
python3 -m agent_mapreduce run examples/launches.jsonl \
  --out runs/semantic --backend codex --model gpt-6.3-astra \
  --task 'Does this product create written summaries or notes from a recorded call? Exclude products that only search existing notes.' \
  --offset 4 --limit 2 --shard-size 2 --workers 1 --retries 0 --timeout 180
cat runs/semantic/report.md
```

This asks for Ultra reasoning on `gpt-6.3-astra`. For another available model, change `--model` and use a fresh output directory. The runner does not silently switch models.

Check the two judgments yourself: `feb-02` searches notes someone already wrote; `feb-03` records a conversation and sends a summary. A useful result would reject the first and accept the second. Model output can vary. Even if coverage is 100%, this run covers **two of 18 records**.

## Install the command

```sh
python3 -m pip install git+https://github.com/sathishking/agent-mapreduce.git
agent-mapreduce --help
```

The tested [0.1.0 wheel](https://raw.githubusercontent.com/sathishking/agent-mapreduce/main/packages/agent_mapreduce-0.1.0-py3-none-any.whl) is also available for offline installation. Its SHA-256 is recorded in [packages/SHA256SUMS](packages/SHA256SUMS).

The runtime has no third-party Python dependencies. The optional Codex backend uses your existing Codex CLI.

## Watch a swarm run

In one terminal, start the local dashboard from the repository root:

```sh
python3 -m agent_mapreduce.dashboard --runs runs --port 8765
```

Open `http://127.0.0.1:8765/`. In another terminal, make a new run (for example, rerun the documentation example with `--out runs/docs-watch`). Each run appears as a separate swarm. The display shows queued, running, retried, completed, failed, and reused shards from the real `events.jsonl` stream. It does not show prompts, source text, credentials, or hidden model reasoning. The server binds only to this computer and is not a shared network service.

For a **live local demo with two synthetic swarms**, run `python3 examples/swarm_demo.py` in the second terminal. The script slows down offline workers, forces one shard failure, and resumes it, so you can watch the retryable gap close. It makes no model calls. Use non-sensitive run-directory names; they appear in the viewer.

For a static tour without running any models, open `http://127.0.0.1:8765/?demo=1` and use Play/Pause or the scrubber. The Vercel config serves only this static website and its clearly marked synthetic replay. It cannot read your local run logs. Design research used [Taste Search](https://tastelabs.com/search), with restrained status and terminal treatments drawn from [Superlog](https://superlog.sh/), [Bucket](https://bucket.co/), and [Linear](https://linear.app/).

## Use your own data

Supply a nonempty UTF-8 JSONL file. Put one object per line with exactly two nonblank string fields. Give each record a unique, printable ID with no surrounding whitespace.

```jsonl
{"id":"a1","text":"Create a summary from a recording."}
{"id":"a2","text":"Search the archive for previous summaries."}
```

1. **Select.** By default, every record is eligible. `--select TEXT` filters by a case-insensitive literal substring of the text. Then `--offset N` skips N eligible records and `--limit N` takes at most N, in input order. Unlike `--keyword`, which classifies every selected record, a selector keeps nonmatching records away from workers. Selecting `meeting notes` would have hidden `feb-03`.
2. **Map.** Choose `--backend keyword --keyword TEXT` for a case-insensitive literal test or `--backend codex --task TEXT` for a judgment. Each batch (shard) holds at most `--shard-size` records and 32 KiB of compact UTF-8 JSON. A single selected record too large to fit causes an error.
3. **Validate and reduce.** Every result needs the original `id`, a `verdict` (`match`, `no_match`, or `uncertain`), a nonblank `reason`, and `evidence`. Evidence must be a verbatim excerpt from that record; it can be empty for nonmatches and uncertain results. Python checks the results and combines them without a second model call. A real quote can still support the wrong conclusion.

## Read the output and resume

| File in the run directory | What to check |
| --- | --- |
| `manifest.json` | Input hash, settings, and which IDs belong to each shard |
| `checkpoints/` | Saved results for validated shards |
| `results.jsonl` | Individual verdicts, reasons, and quotes, including nonmatches |
| `report.md` | Human-readable summary |
| `report.json` | Counts, coverage, groups, failed shards, and missing IDs |

Read `selected` alongside `total`. Coverage measures `processed / selected`, not correctness or how many relevant records the filter missed. An `uncertain` verdict counts as processed; a failed shard leaves missing IDs, never automatic nonmatches. If zero records qualify, coverage is `null`.

To continue an interrupted run, repeat its command with `--resume`:

```sh
python3 -m agent_mapreduce run examples/launches.jsonl \
  --out runs/launches --backend keyword --keyword 'meeting notes' \
  --shard-size 5 --workers 2 --retries 2 --resume
```

Resume revalidates saved shards and reuses the valid ones. Changing the input bytes, selection, shard size, backend, model, or question requires a fresh directory. You can adjust concurrency, retries, and timeout. Use one runner per output directory. See [how validation, checkpoints, and recovery work](ARCHITECTURE.md).

**Control usage.** Start with `--limit 2 --workers 1 --retries 0`. For four shards, `--retries 2` allows up to 12 worker attempts in one invocation. `--workers` controls concurrency. `--timeout` is per Codex attempt in seconds. Neither sets a spending cap. See `python3 -m agent_mapreduce run --help` for all options.

## Verification

On the original Mac, 18 offline tests passed. Re-run the suite with `python3 -m unittest discover -s tests`.

In [one 12-ticket comparison](benchmarks/README.md), every approach returned a verdict for all 12 synthetic support tickets. Literal keyword matching agreed with 6 of the 12 reference labels (0.04 s). Codex with Astra 6.3 Ultra agreed with all 12 in one model call (11.44 s), and again in three concurrent calls (10.65 s). This is one run, not evidence of a general parallel speedup. The three-call run made three times as many model calls.

Rescore the saved predictions without making a live call:

```sh
python3 benchmarks/compare.py --score benchmarks/sample.json
```

## Scope and credit

An independent implementation inspired by Cognition’s [Agentic MapReduce](https://devin.ai/blog/agentic-map-reduce). Here you supply the records and optional text filter; only the Codex map step uses a model. The reducer groups matching or uncertain records by normalized full text and verdict. It does not infer relationships between shards, identify paraphrases as duplicates, or verify the truth of model judgments. This project does not use Devin internals.
