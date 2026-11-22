# Features

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 2 — Sanjana Chaudhary**. This module transforms source lake tables into comparable
features while exposing information loss and extraction uncertainty.

- Input: `lake.candidates` and `lake.jobs` through table contracts, including
  source text and deletion state. Develop with fixtures without live ingestion.
- Output: `lake.candidate_features` and `lake.job_features`, carrying `id` (source
  candidate_id or job_id), `skills`, `extraction_confidence`, `unmapped_text_ratio`,
  `text_length`, `embedding`, `model_version`, and `run_id`; stage metrics in
  `lake.run_manifest`. The current shared key `(run_id, id)` is a development
  default requiring affected-owner agreement before freeze; Section 5 fixes `id`.
- Initial embedding model: `all-MiniLM-L6-v2`; store normalized 384-dimensional
  arrays. Use distributed `mapInPandas` with the model loaded once per executor,
  not a driver-side Python loop. Record model version and reproducible settings.
- Preprocess text and extract skills without hiding uncertainty or losing raw
  source context. Coordinate metric definitions with analysis; do not invent
  confidence interpretations or an extraction framework absent from the PLAN.
  Explain any lighter replacement for the proposal's Spark NLP in the report.
- Depend on `common/`, configuration, and `contracts/`; never import ingestion
  or matching implementations, even though Member 2 owns matching too. Do not
  alter Member 1's source/raw tables or Member 3's analysis/publication code.
- Future `run.py`, `core.py`, README, and fixture tests must follow the root CLI,
  validate output contracts and embedding shape/normalization, handle missing
  text explicitly, and support safe reruns and downstream deletion exclusion.

Shared source/raw/feature fixtures, schemas and utilities now exist; use
`README.md` to load and test them. Feature fixtures contain synthetic one-hot
embeddings, not MiniLM outputs. No actual feature/model logic is implemented.
Member 2 retains preprocessing, extraction, model-loading details, missing-text
handling and uncertainty definitions where the PLAN leaves them unspecified.
Review downstream nullability, keys and snapshot interfaces with affected owners
before freeze; Member 1's source/raw defaults are already finalized separately.
