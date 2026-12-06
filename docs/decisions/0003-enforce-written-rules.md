# 3. Enforce the written rules with checks

- **Status:** Accepted
- **Date:** 2026-12-05
- **Decided by:** Ashley Goluoglu (Member 3, project architect)

## Context

AGENTS.md and [docs/glossary.md](../glossary.md) state coding rules that
nothing checked: specific exceptions, no swallowed errors, no module-level
`global`, UTC timestamps, parameterized SQL, no hard-coded credentials, small
functions, no imports across stages, a reason on every `# noqa`, one word per
concept, and working links. CI already runs Ruff (`E`, `F`, `W`, `I`, `N`, `B`,
`UP`) and `pytest tests/unit tests/contracts`. A rule that is only written
down gets skipped, and a check that has never failed cannot be told apart from
one that matches nothing.

## Decision

- Add Ruff rules `BLE`, `S110`, `TRY002`, `TRY004`, `TRY201`, `PGH004`, `DTZ`,
  `PLW0603`, `S105`, `S106`, `S107`, `S608` and `C901` (max complexity 10)
  in `pyproject.toml`.
- Add tests under `tests/unit/` that read the source tree, each taking its
  root folder as a parameter:
  - `test_stage_boundaries.py`: no module in `stages/<a>/` imports
    `stages.<b>`, with relative imports resolved first;
  - `test_noqa_reasons.py`: every `# noqa` names its codes and a reason;
  - `test_glossary_words.py`: the glossary's banned words stay out of
    identifiers, Python comments and strings, and the listed docs, and no
    function is named `fetch_table` or `load_table`. The glossary, this test
    and `docs/audits/` are skipped. `contracts/ASSUMPTIONS.md` alone may keep
    one phrase where the word means how a stage reads snapshots;
  - `test_markdown_links.py`: every relative link in AGENTS.md and the
    Markdown files it links resolves.
- Prove each check fires: one failing case per check in `tests/lint-cases/`,
  excluded from Ruff (`extend-exclude`) and pytest (`--ignore`).
  `test_ruff_rules.py` runs Ruff with the real `pyproject.toml` on each case;
  each tree test runs its check on its case folder.
- Today's three `C901` violators (`common/config.py` `load_config`,
  `scripts/render_contracts.py` `render`, `scripts/validate_fixtures.py`
  `validate_fixtures`) keep a `# noqa: C901` on their `def` line.
  `test_complexity_allow_list.py` fails if any other function or file is
  exempted (`# noqa`, `# ruff: noqa`, or any ignore setting in
  `pyproject.toml`), if `max-complexity` is not 10, or if a listed function
  loses its exemption or no longer needs it (Ruff `RUF100`). The list may
  only shrink, and shrinks when a function is fixed.
- Fix the other violations: `TypeError` for a non-mapping config (no caller
  or test relied on `ValueError`); `# noqa` with a reason for `S608` on table
  identifiers from config and for `S105` on the `<redacted>` marker.
- No gitleaks and no pre-commit hook. CI runs every check.

## Consequences

- A new violation fails CI's existing Ruff and unit-test steps; no workflow
  change is needed.
- Splitting one of the three complex functions removes its entry; adding an
  entry needs a new decision.
- Secrets in non-Python files and commit messages are not scanned.
- Naming by meaning (nouns, verbs, `is_` prefixes), single responsibility,
  DRY and TDD stay prose rules for review.

## References

- [AGENTS.md](../../AGENTS.md), "Coding guidelines" and "Architecture and
  stage interfaces"
- [docs/glossary.md](../glossary.md)
- [Ruff rules](https://docs.astral.sh/ruff/rules/)
- [Michael Nygard, Documenting architecture decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)
