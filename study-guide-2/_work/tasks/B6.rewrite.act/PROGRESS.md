# B6.rewrite.act — SG2 draft for go/orchestrator/internal/activities

Scope: `classification == "rewrite"` AND `path.startswith("go/orchestrator/internal/activities/")`
in `_work/reports/legacy-blocks.jsonl`.

- Blocks in scope: **72** (manifest lists 89 blocks under this dir: 72 rewrite + 17 delete;
  the task brief said "约 78", the filter yields 72 — 17 are classified `delete`, out of scope).
- Output: `1/draft.jsonl` (one JSON per line: block_id/note_id/lines/source_checked/note)
- note_id prefix: `go6.`
- Every block re-read against current source before writing; line numbers in the manifest
  drifted by 7–10 lines in several files (comments were edited since classification), so all
  facts were re-verified from code, not from the manifest numbers.

## Progress

| done | cumulative | files covered |
|---|---|---|
| 23 | 23 | citation_agent.go (4), compression_activities.go (4), consensus_memory.go (4), context_compress.go (6), evaluate.go (3), intermediate_synthesis.go (2) |

## Verified fact corrections so far

- `citation_agent.go` placement path: facts said "代码按片段定位"; code locates by
  pre-numbered sentence index (`splitSentencesV2` + `addSentenceNumbers`), hash only
  prefix-compared (6 chars) and never fails a placement.
- `citation_agent.go` immutability check: threshold is 15% edit-distance ratio; on failure
  it returns the original report with `error == nil` and `ValidationPassed=false`.
- `context_compress.go` target_tokens: all four tiers (3000/12000/48000/75000) exceed the
  Python `le=2000` bound, so every request lands on 422 — facts only called out medium.
- `context_compress.go` summary id: comment claims "deterministic ... for deduplication",
  code is `uuid.New()`, and the real point ID is generated again in
  `vectordb.UpsertSummaryEmbedding` — no dedup happens.
- `compression_activities.go` `total_compressions` has the same `.(int)` type-drift as the
  rate-limit counters (resets to 1 after any Redis round-trip); facts omitted it.

## Remaining

49 blocks: memory_extract (7), p2p (6), research_plan (3), research_refine (2), session (5),
session_title (5), stream_messages (3), subquery_generator (3), supervisor_memory (6),
synthesis (7), synthesis_templates (2).
