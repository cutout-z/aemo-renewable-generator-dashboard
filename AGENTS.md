# Repo contract — AEMO Renewable Generator Dashboard

Read this before touching anything. It says how work in this repo is allowed to happen, for design
passes and logic/integrity passes alike; `README.md` says what the dashboard shows and how the pipeline
builds it. The family conventions and shared AEMO facts below are generated from the `agent-contracts`
repo; where this file's repo-specific rules are stricter, they win.

<!-- BEGIN agent-contracts:family -->
<!-- source: family/AGENTS.family.md sha256:38f7d7ed6209 — edit in cutout-z/agent-contracts, not here -->
## Family conventions (every repo, every agent)

*Generated from `agent-contracts/family/AGENTS.family.md`. Edit it there, never here: a drift check
reports any local edit.* These apply to every agent (Hermes, Claude Code, Codex or any other),
whatever app drives it. Where this repo's own rules (above or below this block) are stricter, they
win. Machine-specific conventions (which checkout is which, the lane runtime, where memory lives)
are in the owner's private contract, which reaches agents through their user-level instructions
where a harness supports it.

### Branches, concurrency, cleanup

- Work in a working clone, on a branch, never in a live or serving checkout: a live checkout is what
  serves or publishes, so an edit there goes out unreviewed. Merge to `main` only if this repo's
  contract says the agent may; otherwise push the branch and hand back for review.
- Other agents may be working in this repo right now. Fetch before you act. If a branch moved
  unexpectedly, or files you didn't touch changed, stop and report rather than reconcile.
- Use a worktree for parallel work, not a second clone. The exception is a live checkout: use a
  separate clone, because adding a worktree writes into the live checkout's `.git`. At session end,
  remove the worktrees you created and leave each checkout on the branch it was on when you arrived:
  a leftover worktree pins its branch, and a checkout left on your branch changes what the next
  agent, or a server running from it, sees.
- Push every branch you want kept. An unpushed branch is one disk failure from gone.

### Instructions and automation

- **`AGENTS.md` is the only instruction file.** `CLAUDE.md`, or any other harness-specific file, holds
  just a comment line and `@AGENTS.md`. Other harnesses never read those files, so a rule or fact put
  there reaches only one agent.
- **Nothing you depend on lives only in one harness or app.** Hooks, slash commands, plugins, app
  quick actions and app-scheduled tasks may speed things up. The only copy of any automation or rule
  goes in this repo (scripts, `AGENTS.md`) or the owner's scheduler, because the harness or app may be
  swapped.
- **Name the tier, not the model.** Briefs, skills and procedures say a tier and an effort (tier 0
  mechanical, 1 routine, 2 standard, 3 hard or review, 4 vision); `agent-contracts/tiers.yaml` maps
  each tier to a model per harness. Models change often, so a name in a skill goes stale.
- **A fact other agents need goes where they load it**: this repo's `AGENTS.md` Facts, with source
  and date. If it applies across repos, propose it for the shared facts block in your handback. Your
  own memory or skills are invisible to the other agents.

### Standing permissions and the owner's decisions

The owner's instruction in the current session covers that action only, not similar later ones:
the yes was for what the owner saw, not for what follows. A repo contract may record a standing
permission (e.g. "the agent merges to `main` once `check.sh` is green"). It counts only for the
actions and the agents it names, only in the repo whose contract records it, and only as that text
stands on `origin/main` when you start. It never covers adding, widening or rewording a standing
permission, or any other change to `AGENTS.md` or this block: those need the owner's yes in the
current session, and so does any widening of a harness's permissions. One kind of change
needs no yes: outside the stamped blocks, correcting a statement of fact in `AGENTS.md`, a README or
any other doc (a count, a path, a name, a version, a file layout, a deploy trigger, what code does
today) to match what you checked by running or reading the code or the live state, with that check
in the commit message. A line describing an instrument (a gate, a test, a verify step) or a
scheduled job's timing stays outside this: it changes with the instrument or the job, the way that
kind of change lands. Make the correction whenever you find the mismatch, as part of your change or
a small one of its own; the owner ruled on 2026-12-06 that these fixes are always a yes, so they are
never a decision to raise. A sentence that says what an agent, a tool or a check does or may do is a
rule, even when it reads as a fact, and a rule needs the yes.

**Fix on sight.** A defect you notice while working that one small commit fixes (a stale fact, a
typo, a broken link) goes into the change you are making, before that change's review, and lands
the way its kind of change lands (below). When it needs the owner's yes, raise it in the same turn,
the way the owner's private contract says decisions reach them (with none, a question in your
reply). An instrument you find wrong is the exception: say so and leave it, as below. Being outside
the task or the approved edit is a reason to ask, never a disposition.

The owner wants to decide, not approve. Finish the work, land it and roll it out yourself where the
owner's private contract or the repo contract says you may, and bring the owner only a **decision**:
a choice between materially different outcomes, a matter of taste, or a scope change. Put each one
where the owner reads decisions (the private contract says where), with the options and your pick,
and carry on with everything that doesn't depend on it. Never choose a default for a decision you
raised: the work that depends on it waits. The owner's private contract names the landing and
rollout scripts; an agent without it pushes the branch and hands back, as "Branches" above says.

Some things keep a condition however the work is landed, and some stay the owner's. Name each one
you touch in the handback:

- **Publishing**: anything that changes what other people can see (`main` on a published repo,
  Pages, public data files) lands only through the landing script with a reviewer's verdict on
  record.
- **Data and ETL**: data files, pipeline code and data contracts (columns, keys, paths, schemas)
  land only with a reviewer's verdict on record (the landing script takes it, quoted from the review that ran, never written for the flag). Lanes, dashboards
  and other repos read them, and a change breaks them silently.
- **The instruments**: `check.sh`, guard tests, audit and verify scripts. They are how anyone,
  including you, knows a change works. Never weaken one to make something pass. If one is wrong,
  say so and leave it.
- **Another agent's state**: another agent's memory, config or notes, and the vault notes other
  agents are generated from. The owner says which of these any agent may change without asking; the
  rest wait for the owner's yes. The owning agent can't see your edit, so commit it where it's
  visible, and edit the source rather than a generated copy.
- **Backups and the owner's media**: never touched by any agent, and never a target of a cleanup,
  sync or delete.
- **Scheduled jobs and services** change through the rollout script where one covers them; a job the
  script doesn't know waits for the owner.

Never read, quote or commit secrets (`.env`, auth files, keys, tokens): repos, transcripts and
handback notes get copied and published.

### Verification standard

- A change is done when you have seen the evidence yourself, in this turn: name the command that
  proves it, run it, and read its full output and exit code (tests: exact counts, failures named,
  pre-existing failures shown to exist on `main`; UI: a real browser render, or a plain statement that
  it wasn't rendered and why). "Should work" is not a status (adapted from obra/superpowers
  `verification-before-completion`).
- For a fix, show its test fails with the fix reverted and passes with it applied; otherwise nothing
  shows the test exercises the fix. Run the reverted side in a scratch worktree at the base commit
  with only the new test copied in, and leave your working copy as it is: a file swapped behind the
  edit tool makes its next write fail with "File has been modified since read".
- Don't relay another agent's or subagent's numbers. Re-run or read the evidence yourself: a relayed
  number can't be traced, and you are the one signing the handback.
- A repo's **verify recipe** is the end-to-end check its `AGENTS.md` names: the steps that run the
  real app or pipeline and inspect the result. Run it before you call a change done. When a repo has
  none and you worked out how to run it, put those steps in the handback as a proposed recipe.
- Three fix attempts on the same failing check is the limit, unless a narrower one applies (a
  review's round cap). An attempt is a change made as the fix; a diagnostic probe is not one. When the
  third still fails, the cause isn't understood: stop fixing and bring the owner a decision, with
  options and your pick, the failing output and what each attempt changed (the private contract says
  where; with none, a question in your reply).
- A flaky test is a defect to report. Re-run it to show the flake and report every run, green and
  red, on the base as well as on your change: a test that flakes only with your change is your
  change's failure. Then trace the cause. In the code under test, it is a defect to fix like any
  other; in the test itself, it is an instrument found wrong: say so and record it where it will be
  picked up. A failure shown flaky on the base doesn't block your change. A retry, sleep or skip added
  to the code or config hides the failure from every later run.

### Attribution and handback

- **Every commit names its agent** in a trailer, so audits and the owner's digest can tell which agent
  made each change, whatever app drove it: `Co-Authored-By: <Agent> <model> <email>`, e.g.
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. `<Agent>` is one word (`Claude`,
  `Codex`, `Hermes`, …); `<model>` is the model name without a provider prefix (e.g. `Opus 5.5`,
  `deepseek-v4.1-flash`). The email goes in angle brackets: Claude `noreply@anthropic.com`, Hermes
  `noreply@nousresearch.com` (as in existing commits), any other agent `<agent>@agents.invalid`.
  Audits match the key case-insensitively and the first word of the value.
- **Commit with the repo's configured identity.** Never set or override `user.name` or `user.email`,
  and never pass `--author`: on a public repo, author fields are published.
- **End every piece of work with a handback note.** It is the durable record; app session lists and
  an agent's memory are not, and both may be swapped. Use the repo's own path and branch convention
  if it has one; it wins, including whether notes merge. Otherwise use
  `handbacks/<YYYY-MM-DD>-<topic>.md`. On a repo whose `main` is published (a public repo, or one that
  deploys or builds a site from `main`), commit the note on its own branch, `handback/<your-branch>`:
  push it, and never merge or delete it, so the record survives the work branch's merge without
  landing on `main`. On a public repo every pushed branch is public too, so keep notes there free of
  private details. The frontmatter goes above the first line of any repo template:

  ```yaml
  ---
  project: <project name as on the owner's dashboard>
  agent: <the trailer's Agent, lowercase: claude, codex, hermes, …>
  branch: <branch>
  pr: <owner/repo#number, one per PR; or none>
  status: <one line>
  closes: []                      # dashboard To-Do ids (c + 16 hex) this work finishes
  noticed:                        # everything seen and not finished; [] when nothing was
    - "<item> -> done: <evidence>"
    - "<item> -> tracked: <where it will be picked up>"
    - "<item> -> decision: <the card>"          # `-> card:` means the same
    - "<item> -> blocked: <what blocks it>"
  outstanding:                    # only decisions and items blocked outside the session
    - "decision: <the choice, where the card is>"
    - "to-do [mac-local] <item>; blocked on: <what>"   # the words `blocked on:` literally; [mac-local] = the owner's hands or login
  ---
  ```

  **A finished To-Do closes with the work.** When your work finishes a To-Do on the owner's dashboard,
  name its id (`GET /api/capture` lists the open ones): a line `Closes To-Do: <id>` in the PR body, and
  the id in `closes:`. The landing script closes each one when the PR merges; with no PR to land, close
  it yourself (`POST /api/capture/<id>/close` with an `X-Requested-With` header). A To-Do the work only mentions stays open.

  Then cover what changed, the evidence, what's left, and any decision the brief didn't cover. A
  `noticed:` item without one of the four dispositions, or an `outstanding:` item that names no
  blocker, is the mistake the drift scan flags on every note that has no `merged:` line (the field
  this schema replaced).
<!-- END agent-contracts:family -->

<!-- BEGIN agent-contracts:aemo-facts -->
<!-- source: facts/AEMO-FACTS.md sha256:b1d367751e0f — edit in cutout-z/agent-contracts, not here -->
## AEMO shared facts — every agent, every repo

One canonical home for cross-repo AEMO domain facts, so a fact established in one repo is never
invisible to an agent working in another (the battery-MLF lesson, 2026-10-05: the TLF orientation
was established inside one repo's rollout doc while other agents recomputed with the wrong factor).

**Who reads this:** any agent (Hermes, Claude Code, Codex) working in an AEMO repo. It is stamped
into each AEMO repo's `AGENTS.md` between `agent-contracts:aemo-facts` markers, and the logic-pass procedure
points here instead of duplicating facts. A fact here overrides anything remembered or re-derived.

**Read beside it (2026-10-21; paths in the `cutout-z/agent-contracts` checkout on `main`):** for a logic pass,
`agent-contracts/facts/aemo-logic-pass.md`; to pull NEMWEB, MMSDM or nemosis data, `agent-contracts/facts/nem-market-data.md`;
for an ETL publish or health failure, `agent-contracts/docs/data-pipeline-safety.md`.

**Maintenance:** append with date + source; supersede in place (`~~SUPERSEDED~~ <date> <reason>`).
Location: `agent-contracts/facts/AEMO-FACTS.md` (git, `cutout-z/agent-contracts`). Edit here only; `scripts/stamp.py` copies it into each AEMO repo's AGENTS.md.

| Fact | Detail | Verified | Source |
|---|---|---|---|
| TLF orientation | `TRANSMISSIONLOSSFACTOR` = **Import** MLF; `SECONDARY_TLF` = **Export** MLF for BIDIRECTIONAL (battery) units. A battery's export MLF comes from `SECONDARY_TLF`, never `TRANSMISSIONLOSSFACTOR`. Confirmed 51/51 differing batteries against AEMO's 2026-27 workbook. The MLF Tracker used the import factor for FY24-25/FY25-26 battery export values until fix `dbaf6f7` (2026-10-05); downstream battery revenue was restated (~−$13.1M across 26 batteries' months) after the fix. | 2026-10-05 | AEMO 2026-27 MLF workbook; `cutout-z/aemo-generator-credit-dashboard`: `audits/Logic Pass Rollout 2026-10-05.md` |
| FCAS regime | FCAS causer-pays contribution factors are DEAD — replaced by the Frequency Performance Payment (FPP) on 8 June 2025 (5-minute contribution factors on NEMWEB). Never recommend or resurrect causer-pays factor tracking; FPP cost-allocation factors per DUID are the future extension. | 2026-09-01 | AEMO/NEMWEB; credit repo `docs/FUTURE_DATA_SOURCES.md` |
<!-- END agent-contracts:aemo-facts -->

## Hard rules

1. **`main` is the live site, and so is everything on it.** GitHub Pages builds `main` at `/` and
   serves the whole tracked tree (`gh api repos/cutout-z/aemo-renewable-generator-dashboard/pages`:
   `legacy` build, `main`, `/`). Anything committed to `main` is public, this file included. Never
   commit a secret, a private snapshot or pass evidence there; nothing reaches `main` without the owner's yes.
2. **Lane-owned paths are not hand-edited.** `outputs/**` and `data/*.feather` are written by the
   pipeline and committed by the NAS lane (`deploy/run-update.sh`: `git add outputs/ data/*.feather`).
   Change them only by running the pipeline, with the owner's yes. A design pass touches `index.html` and
   `assets/css/**` (plus `tailwind.config.js`) only.
3. **Hand-built reference files change only through their builders.** `rez_forecasts.feather`,
   `rez_membership.feather` (`python -m src.eli_appendix`), `isp_rez_curtailment.feather`
   (`python -m src.isp_rez_appendix`), `isp_rez_crosswalk.csv` (hand-maintained), and
   `rez_forecast_history.csv`, which is **append-only**: never rewrite or delete a row (README,
   "Edition history"). The lane never fetches these (deploy/README.md).
4. **Never invent data.** Every value on the page comes from `outputs/summary.csv` or
   `outputs/source_status.json` and carries its edition (`ELI_EDITION`, `ISP_EDITION`, `ISPA3_EDITION`).
   A missing value stays `N/A` with its stated reason; a REZ is `N` only when a source says so (README).
5. **Data contracts change only with the owner's yes** (next section), in the same commit as the page,
   the validator and the tests that read them.
6. **Keep the tests green.** Baseline below; a new failure is a regression until you say otherwise.

## Facts

| | |
|---|---|
| What it is | One static page, `index.html` (914 lines, inline `<style>` + `<script>`), reading `outputs/summary.csv` (241 rows x 52 cols) and `outputs/source_status.json` (`index.html`) |
| Served by | GitHub Pages, `main` at `/`, no deploy workflow, no build at deploy; live at `cutout-z.github.io/aemo-renewable-generator-dashboard` (`gh api .../pages`, README) |
| Stack | Python 3 pipeline (`src/`, pandas, pyarrow, openpyxl, requests: `requirements.txt`); page: vanilla JS, PapaParse 5.4.1 + SheetJS 0.18.5 from jsDelivr, compiled Tailwind `assets/css/app.css` (committed) from `assets/css/tailwind.src.css` (`index.html`) |
| Shared sidebar | `index.html` loads `https://cutout-z.github.io/aemo-dashboards/nav.js` (repo `cutout-z/aemo-dashboards`, added 2026-10-10): the sidebar and phone top bar every AEMO dashboard shares. It changes there, not here, and a change there reaches this page with no PR here. It pads `body` by 232px at 1024px and wider, so check layout changes at that width. Keep the tag plain (not `defer`) at the end of `<head>` |
| Data lane | NAS runner (QNAP `ai-wif-runner`), `nas-job aemo-renewable-generator-dashboard` → `deploy/run-update.sh --full-refresh`: fetch, `checkout main`, `pull --ff-only` else **`reset --hard origin/main`**, restore and clean `outputs/` + `data/*.feather` at `HEAD`, `src.main`, `tests/validate_outputs.py`, the lane data checks (offline `pytest` minus `tests/test_page_smoke.py` when `RUN_TESTS=1`, the default; always, `data/isp_rez_curtailment.feather` restored from `HEAD` if a run changed it), commit `outputs/` + `data/*.feather` as `aemo-nas-bot` **only if `summary.csv` changed**, push, then `src.post_publish_check` (deploy/README.md, run-update.sh). The lane venv's pytest and hypothesis are hand-installed dev dependencies (2026-11-18; never playwright) |
| Lane schedule | README says the lane fires "daily" (README.md:280, no time given; `deploy/README.md` gives no cadence). The time, `15 9 * * *` (09:15 AWST), is from the owner's host crontab, checked 2026-10-08 (unverified: not in this repo). The lane registry is not in this repo |
| Fallback runner | `.github/workflows/update.yml`, manual `workflow_dispatch` only; `full_refresh` defaults `true`; commits as `github-actions[bot]` |
| Upstream | `aemo-generator-credit-dashboard` (`curtailment_by_fy.csv`) and `aemo-mlf-tracker` (`outputs/summary.csv`), both read over Pages (`src/config.py`); AEMO Registration List, MMSDM DUDETAILSUMMARY, Generation Information, ELI chart data + appendices, 2026 ISP A3 |
| Lane goes red | when `data/source_status.json` records a confirmed newer ELI edition; the run's other updates still publish (decision 6(b), `src/post_publish_check.py`). Also when a lane data check fails (tests red, pytest missing, the ISP A3 reference changed): warn-only, the run still publishes its changes, if any. `LANE_TESTS_BLOCK_PUSH=1` holds the run back instead (red, nothing published, `outputs/` + `data/*.feather` back at `HEAD`); with it, a venv without pytest holds back every run until pytest is reinstalled (owner, 2026-11-18) |
| Design tooling | `scripts/build-css.sh` (Tailwind v3.4.17 standalone), `scripts/verify-design.py`, `scripts/verify-interactions.py`, `design/`, the design `AGENTS.md`/`BRIEF.md` live **only on `origin/design/2026-10`** (21 commits not on `main`); `main` got `index.html` + `assets/css/**` + `tailwind.config.js` by path (commits `48870ec`, `0bdf704`, `2e4b9b2`, `e25f6e2`) |

## Data contracts (the owner's yes before any change)

- **`outputs/summary.csv` columns** are read by name by `index.html`, the workbooks and
  `tests/validate_outputs.py`: identity (`DUID`, `PROJECT_NAME`, `REGIONID`, `FUEL_TYPE` non-null),
  `MLF_FY*`, `CURTAILMENT_ACTUAL_FY*` + `ACTUAL_MONTHS_FY*`, `ELI_CURTAILMENT_NEAR/MED` + `ELI_SOURCE`,
  `ISP_CURTAILMENT_*` / `ISP_OFFLOADING_*` (`FY1..3`, `_LABEL`, `AVG`), `ISPA3_*`, `*_EDITION`, `REZ*`.
- **Enumerations the validator enforces:** `REZ` in {`Y`,`N`,empty}, `Non-REZ` only with `N`, every
  `Y`/`N` has a `REZ_SOURCE`; `ELI_SOURCE` in {`location`,`location-name`,empty} (`per-DUID` fails);
  `FUEL_TYPE` Solar or Wind; MLF in [0.5, 1.5]; curtailment and `ISPA3_*` in [0, 1] (README, "Output Validation").
- **Published file names** the page links: `outputs/summary.csv`, `outputs/source_status.json`,
  `outputs/{NSW,QLD,VIC,SA,TAS}_curtailment.xlsx` (`EXCEL_FILES` in `index.html`).
- **Upstream columns** this repo depends on: credit rollup `duid`, `fy_start`, `months_covered`,
  `curtailment_pct`, `last_month` (`src/fetch_curtailment.py`); MLF tracker `DUID` + `FY*` columns
  (`src/download_mlf.py`). A rename upstream breaks this lane.

## Verify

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

## Pitfalls that have bitten

- **The lane hard-resets `main`** to `origin/main` when it cannot fast-forward (`1bfe02b`). Work left
  uncommitted or unpushed in a checkout the lane uses is gone.
- **A branch merge of `design/2026-10` would publish its evidence** (`design/`, `docs/`, `scripts/`),
  because Pages serves the whole tree; design work reaches `main` by path. The first by-path merge used
  an anchored filter that missed `assets/css/app.css` and published the new page on the old stylesheet
  (`0bdf704`, fixed in `2e4b9b2`; see that commit's message).
- **Tests pin wording** in `index.html`, `README.md` and `deploy/README.md` (`test_cadence_wording`,
  `test_eli_horizons`, `test_isp_labels`, `test_measure_definitions`, `test_isp_rez_appendix`). A copy
  edit can turn the suite red; change the test in the same commit and say why.
- **A seed with no edition went stale silently:** the hand-seeded `data/eli_per_duid.feather` would
  have kept 104 units on ELI 2025. It is retired (still committed, never read) and `per-DUID` now fails
  validation (README). Any new source must carry its edition.
- **`src.seed_from_workbook` overwrites caches only with `--force`** and never the ELI-appendix files
  (`a944616`). Don't reach for `--force` to fix a data question.
- **The ELI chart workbook is downloaded once per edition**; a corrected re-issue under the same URL is
  not picked up (README). A new edition needs `src/config.py` + `src.eli_appendix` + crosswalk rows.
- **AEMO pages sit behind Cloudflare**; cached-source fallback is the intended path, not a bug to
  route around (README.md:215, `src/download_generators.py`).
- **The GitHub Actions fallback with `full_refresh=false`** would republish feather caches the lane
  has since replaced (`update.yml` comment, `940b8a5`).
- **FY rollover is read in NEM time** (`config.NEM_TZ`, AEST), not the host clock (`827709f`).

## Working alongside other agents

- `aemo-nas-bot` commits to `main` whenever `summary.csv` changes; lane commits touch only `outputs/**`
  and `data/*.feather` (`deploy/run-update.sh`), so a branch that holds neither merges past them cleanly.
  The identity also authored docs/refactor commits on 2026-09-19 (`88b1c5b`, `cfd1680`).
- Any agent inspects or triggers the lane over the bridge (`nas-lane-ops` skill; the lane row is `agent-contracts/ARCHITECTURE.md` §8.5).
  `deploy/run-update.sh` and the Actions workflow both push to `main`: run them only with the owner's yes.
- `origin/design/2026-10` carries an older, design-pass-only `AGENTS.md`/`CLAUDE.md`; on `main` this file is the contract.

## Handback checklist

- [ ] `pytest -q tests` run (baseline 215 passed at 1aaf325, 2026-11-18); exact counts stated, every failure named and classed (yours / environmental).
- [ ] `git diff --stat origin/main` shows no `outputs/**` or `data/**` unless the owner approved a data change.
- [ ] No data-contract change (columns, enumerations, file names) without the owner's yes, stated in the report.
- [ ] Page changes verified in a real browser on 9370 (or the gates on 9381), dark and light, desktop and phone.
- [ ] After any class change, `assets/css/app.css` rebuilt (`build-css.sh` from `design/2026-10`) and committed.
- [ ] Nothing in the diff you would not publish: `main` serves every tracked file.
- [ ] A short report: what changed, what was verified and how, what is half-done, decisions taken.
