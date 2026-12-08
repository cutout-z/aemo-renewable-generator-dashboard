# Verify recipe — AEMO Renewable Generator Dashboard

Moved out of `AGENTS.md` § Verify on 2026-12-08 to keep that file under Antigravity's ~23.7 kB read limit.
The rule that the pipeline runs only with the owner's yes in the session stays in `AGENTS.md`.

```bash
cd <worktree> && python3 -m pytest -q tests      # offline; conftest blocks requests
python3 tests/validate_outputs.py                # the publish gate the lane runs
```

Run the pipeline only when the task needs it, with the owner's yes in this session: it fetches upstream (AEMO, Cloudflare-fronted). Use a
per-run temp dir, never a fixed shared path (concurrent agents would clobber it) and never the worktree's
`outputs/` or `data/`. `src.main` takes `--cache-dir` and `--output-dir` (`src/main.py`); the cache dir
must hold the committed reference files (`rez_*.feather`, the ISP crosswalk, `rez_forecast_history.csv`):

```bash
T=$(mktemp -d) && cp -R data "$T/data"
python3 -m src.main --cache-dir "$T/data" --output-dir "$T/out"
python3 tests/validate_outputs.py --outputs-dir "$T/out" --cache-dir "$T/data"   # flags: tests/validate_outputs.py
```

**Baseline (2026-11-18, `1aaf325`, fresh worktree): `pytest` 215 passed, 0 failed, 0 skipped (30 test files).**
`validate_outputs.py` exits 1 on a fresh checkout: `data/source_status.json missing`. That file is
gitignored and written only by a pipeline run, so this is environmental, not a regression.

**Local preview:** port **9370** (`AGENTS.md` on `origin/design/2026-10`, "9370 is this pass's port"):
`cd <worktree> && python3 -m http.server 9370 --bind 127.0.0.1`, then open
`http://127.0.0.1:9370/index.html` (`?theme=light|dark` forces a theme). The design-branch gates
hard-code **9381** (`scripts/verify-*.py` on `origin/design/2026-10`); serve there to run them. Verify a
page change in a real browser (rows render, heat cells filled, no JS errors), not by grep.
