# Features stage (Member 2)

Turns `lake.candidates` and `lake.jobs` into `lake.candidate_features` and
`lake.job_features`. See `AGENTS.md` for the module rules.

**Status:** implemented and tested on fixtures: text preprocessing, skill
extraction, distributed MiniLM embeddings and the `run.py` entry point.

## Run

```bash
docker compose exec -T spark spark-submit stages/features/run.py --config conf/local.yaml --run-id <id>
```

- Pins the raw candidate and job snapshots per run, using `inputs.snapshots`
  when supplied. The manifest records the pinned raw candidate snapshot.
- **Deleted entities get no features** (`is_deleted` rows are skipped), so they
  can never reach matching.
- **Full recomputation per run:** every live entity is featurized under the
  run ID. Each output is merged by `(run_id, id)` and tagged after the commit.
  Retry reuses the raw snapshots and skips committed outputs. Matching waits
  for the features success event.
- Appends one `features` manifest event; it fails if the rows written differ
  from the live entities read.

## Embeddings

`all-MiniLM-L6-v2` runs through its official ONNX export with `onnxruntime`
and `tokenizers` (`embedding.py`), reproducing the sentence-transformers
pipeline: lowercase WordPiece tokens (max 256), mean pooling over real tokens,
L2 normalization. Output: 384 doubles with unit norm.

- Distributed with `mapInPandas`; `load_encoder` caches one model per Python
  worker process, reused for later partitions on that worker. A multi-core
  executor can host multiple Python workers.
- The model is downloaded at image build by `infrastructure/fetch_model.py`,
  pinned to Hugging Face commit `fa97f6e7cb1a59073dff9e6b13e2715cf7475ac9`
  (ONNX file also SHA-256 checked) into `/opt/prismalake/models/all-MiniLM-L6-v2`.
  No download happens at run time.
- `model_version` = `sentence-transformers/all-MiniLM-L6-v2@<commit>;skill-dict-v1`
  (embedding model plus extraction rules).
- **Dataproc:** every executor needs `onnxruntime==1.20.1` and
  `tokenizers==0.21.0` (see `requirements.lock`), the model directory at the
  worker-local path. Set `PRISMALAKE_MODEL_PATH` for the driver and
  `PRISMALAKE_EXECUTOR_MODEL_PATH` for localized worker paths. Use the
  [Dataproc runbook](../../docs/dataproc.md) for code and runtime archives.
- Why ONNX instead of PyTorch: same model weights, far smaller dependency set
  and faster CPU inference. Empty text is embedded as the empty string.

## Run the tests

```bash
docker compose exec -T spark pl-python -m pytest stages/features/tests -p no:cacheprovider
```

The embedding and Spark tests use the real model baked into the image.

## Metric definitions

These definitions are Member 2 choices, made where the PLAN leaves them open.
They apply identically to candidates and jobs.

### Which text is used ("profile text")

| Entity | Fields joined, in order (missing or empty parts skipped) |
|---|---|
| Candidate | `title`, `resume_text`, `skills_text` |
| Job | `title`, `description`, `required_skills_text` |

Structured columns such as `experience_years`, `experience_required`,
`category` and `english_level` are **not** part of the profile text and never
count as extraction coverage.

The same cleaned text is used for skill extraction, all metrics and the
embedding (line breaks are replaced by spaces before embedding).

### Cleaning

Lowercase; collapse spaces and tabs; keep line breaks; keep `#`, `+` and `.`
so `c#`, `c++` and `.net` survive. Stopwords, punctuation and boilerplate are
**not** removed (see "Noise" below).

### `skills`

Whole-word matches against the skill dictionary in `core.py`
(`SKILL_ALIASES`, about 140 canonical skills with aliases). The longest alias
wins at any position (`react native` beats `react`). Output is sorted, unique
canonical names. It may be empty. This is a lighter, transparent replacement
for the proposal's Spark NLP; the report explains the deviation.

### `text_length`

Number of whitespace-separated words in the cleaned text. Punctuation stays
attached to its word, so it is never counted as a separate token.

### `unmapped_text_ratio`

1. Split the cleaned text into sentences (after `.`, `!`, `?`, `;` followed by
   whitespace) and lines. `8.2` and `.net` do not split.
2. A sentence is **mapped** if it contains at least one recognized skill.
   Only extracted skills count; no other field counts as mapped.
3. `unmapped_text_ratio = words in unmapped sentences / text_length`

Properties:

- **Unit:** words, the same unit as `text_length`, so
  `unmapped_text_ratio * text_length` = number of unmapped words.
- **Overlaps:** attribution is per sentence, so a sentence with several or
  overlapping skill mentions is counted once.
- **Noise:** nothing is removed from either the numerator or the denominator.
  Because whole sentences are attributed, stopwords and punctuation fall on
  the same side as the content around them and are not counted separately.
  The per-sentence granularity is coarse: one skill word marks its whole
  sentence as mapped.

### `extraction_confidence`

```
coverage  = min(number of skills, 5) / 5
confirmed = share of extracted skills that also appear in the structured
            field (skills_text / required_skills_text) or are mentioned 2+ times
extraction_confidence = 0.5 * coverage + 0.5 * confirmed
```

- It is a **heuristic score, not a calibrated probability**. Label it as a
  score.
- It is computed only from skill counts and confirmation. It never uses
  `unmapped_text_ratio`, though the two can be correlated (profiles with more
  skills tend to have fewer unmapped sentences). Check the correlation before
  treating them as independent signals.

### Special cases (no nulls; everything stays in 0-1)

| Case | `skills` | `text_length` | `unmapped_text_ratio` | `extraction_confidence` | How to identify |
|---|---|---|---|---|---|
| Empty or missing text | `[]` | `0` | `0.0` | `0.0` | `text_length == 0` |
| Text but no skills found | `[]` | > 0 | `1.0` | `0.0` | `size(skills) == 0 and text_length > 0` |

Report these two groups as their own buckets rather than mixing them into the
distributions.
