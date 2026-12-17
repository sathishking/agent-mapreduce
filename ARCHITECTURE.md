# How the runner accounts for records

Suppose a worker gets five IDs and returns four plausible verdicts. The runner accepts **none** of that batch. It retries the shard, then lists all five IDs as missing if the retries fail. A partial answer cannot silently turn the fifth record into a nonmatch.

## From file to verdicts

1. [Plan](agent_mapreduce/core.py). Read the entire input, validate even the rows outside the requested window, and hash the raw bytes with SHA-256. Ignore blank lines when counting records. Apply the literal selector, then the offset and limit. Pack the remaining records in order, respecting both the record limit and the 32 KiB serialized array limit. The manifest records the input hash, configuration, and IDs in each shard. The run ID hashes the compact manifest.
2. [Map](agent_mapreduce/runner.py). Keep at most `--workers` shards in flight. The keyword mapper runs locally. The [Codex mapper](agent_mapreduce/codex_backend.py) starts a fresh CLI process per attempt, passes the task and shard on stdin, and reads structured output. A retry may repeat work and use additional quota.
3. [Validate](agent_mapreduce/core.py). Accept exactly one result per assigned ID, regardless of return order. Reject missing, duplicate, or foreign IDs, extra fields, invalid verdicts, blank reasons, or quotes that are not exact substrings of the corresponding record. Matches require a quote. Restore input order before checkpointing.
4. [Reduce](agent_mapreduce/report.py). Count each accepted ID once. For the review queue, collapse whitespace and case-fold the **entire source text**, then group by that value and verdict. Two identical quotes do not make two different documents duplicates. Group evidence refers to the first ID. Read `results.jsonl` for each individual decision.

## Reading a run safely

- `manifest.json` distinguishes `total`, `selector_hits` before pagination, and `selected` after pagination. Only the selected IDs reach workers.
- In a finished report, `processed + len(missing_ids) == selected`. The three verdict counts sum to `processed`. A complete report can contain uncertain results or even zero selected records.
- On a fresh run or resume, the runner marks `report.json` incomplete before rebuilding the outputs. It writes the final JSON report last. Check it **after the command exits**. An interruption may leave only the incomplete marker and some checkpoints.
- The CLI exits with `0` for complete coverage of the selection, `1` for failed shards, `2` for input, configuration, or filesystem errors, and `130` for a keyboard interrupt.

## What resume protects

The runner locks a local output directory and atomically replaces individual files, not the directory as a whole. It compares the newly computed manifest with the saved one before reusing any work. Even changing a line outside the selected window changes the input hash and requires a new directory.

Each checkpoint binds its results to a run ID and shard index with a SHA-256 checksum. Resume checks the rows and reconstructs the expected checkpoint. A missing or damaged checkpoint causes a new map attempt for that shard. A valid one avoids another call. These checks catch accidental corruption, not deliberate tampering. They do not pin the CLI version, the model service, or its answers.

This is a single-host runner. It keeps the set of input IDs, selected records, and accumulated results in memory. A small shard limits worker context, not the coordinator’s total memory use.
