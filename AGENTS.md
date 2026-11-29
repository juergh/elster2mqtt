# AGENTS.md — rules for this repo

## Commits

- One commit per concern. When implementing a multi-part change, split
  it along the file areas: bridge, HA sensors, HA dashboard, HA alerts,
  docs.
- Commit messages in natural-language paragraphs — no bullet lists.
  Focus on the *why* and *how*, keep it short; the diff carries the
  *what*. Prefix subjects with the area (`bridge:`, `ha/sensors:`,
  `ha/dashboard:`, `ha/alerts:`, `docs:`).
- End every commit message with the trailer `Assisted-by: LLM`.
- Never commit or push without explicit confirmation. Wait for review
  after each commit before making the next.

## Code

- Single-module bridge (`src/elster2mqtt/elster2mqtt.py`). Keep it
  simple; new behavior needs a test in `tests/`.
- Run `pytest -q` and `ruff check .` before committing code.
- `ha/*.yaml` files are merge-fragments for Home Assistant packages
  (see `ha/INSTALL.md`), not standalone configs — keep block structure
  and indentation conventions. Validate by parsing them as YAML.
- `docs/WPM3_REGISTERS.md` is the empirical register reference. Mark
  confidence (verified / observed / tentative) and record dead
  registers in its section 10 so nobody re-probes them blindly.
- If you change something documented in `README.md`,
  `docs/WPM3_REGISTERS.md` or `docs/TUNING_TODO.md`, update the doc in
  the same change.
