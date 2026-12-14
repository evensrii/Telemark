# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository purpose

This is the data and content repository behind "Kunnskap om Telemark", a statistics/knowledge website for Telemark county (Norway). It is primarily a **Python ETL pipeline** that fetches public statistics (SSB, FHI, Udir, NVE, Elhub, etc.), normalizes them into CSVs, and publishes them to this GitHub repo, plus supporting web content (interactive maps, dashboards) that consume that data. There is no application server and no test suite — correctness is judged by "does the data update, and does the diff make sense."

## Repository layout

- `Python/Queries/` — one script per dataset, organized in numbered topic folders (`01_Befolkning`, `08_Folkehelse_og_levekår`, ...) matching the site's taxonomy. This is where almost all work happens. **For writing, changing or debugging a query script, use the `queries` skill** (`.claude/skills/queries/`): standard script pattern, the GitHub compare/upload flow, naming rules and master-script registration.
- `Python/Helper_scripts/` — shared library code: `utility_functions.py` (`fetch_data`, temp-file cleanup), `github_functions.py` (`handle_output_data`, `compare_to_github`, GitHub REST API upload/download) and `datawrapper_functions.py` (map columns for the Datawrapper maps).
- `Python/Automatisering/Task scheduler/master_script.py` — orchestrator. Contains a hard-coded `SCRIPTS` list of `(script_path, task_name)` tuples, grouped by topic comments. Runs each script with its own interpreter (the `analyse` env), logs status per task, then triggers `email_when_run_completed.py`. This is the source of truth for which scripts are live (run via Windows Task Scheduler).
- `Data/` — the published output CSVs, in numbered topic folders similar to `Queries/` (folder names don't match exactly; often spaces instead of underscores). Scripts write here (via `handle_output_data`) by pushing straight to GitHub, not via local commits.
- `Datawrapper/Formateringsregler/` — house formatting rules for Datawrapper charts and maps. **For creating, changing, reading or publishing Datawrapper visuals, use the `datawrapper` skill** (`.claude/skills/datawrapper/`).
- `Kart/`, `Egne applikasjoner/`, `Nettsider/` — static/web front-ends (Leaflet/ArcGIS maps, embeddable apps, iframe pages) that visualize the data in `Data/`.
- `Annet/` — environments, credentials, misc scripts, archived rules (`Annet/Gamle regler`), logs, backups. Not part of the pipeline itself.
- No CI: there are no GitHub Actions workflows. Don't add one that triggers on every push to `main` — the query scripts commit data to `main` via the API many times per run, so such a workflow would run (and email on failure) constantly, and one that commits back to `main` puts collaborators behind after every push.
## Environment setup

Conda environment named `analyse` (defined in `Python/environment.yaml`):

```
conda env create --file Python/environment.yaml
conda activate analyse
conda update --file Python/environment.yaml --prune   # to sync after changes
```

The environment file also declares three env vars that must be set for scripts to run (adjust paths to your machine):
- `PYTHONPATH` → the `Python/` folder (so `from Helper_scripts...` imports resolve)
- `TEMP_FOLDER` → `Python/Temp`
- `LOG_FOLDER` → `Python/Log`

A `token.env` file (in `Python/`, alongside `PYTHONPATH`) must contain `GITHUB_TOKEN=...` — `github_functions.py` loads it via `python-dotenv` and fails hard at import time if missing. This is a personal-access token with write access to `evensrii/Telemark`, used for all GitHub read/write operations (scripts push data directly via the GitHub Contents API rather than local git commits).

Scripts are developed interactively: they're run cell-by-cell in a Jupyter/VS Code interactive window (not as standalone `python script.py` invocations during authoring), with a "manual refinement" section left in the middle of the script for inspecting `df.head()` etc. Keep that workflow in mind when editing query scripts — don't wrap the whole body in a function/`if __name__`, since that breaks interactive cell execution. Scripts are only invoked as standalone processes by `master_script.py` in production.

## Running things

- **Run a single dataset script**: `python "Python/Queries/<topic>/<script>.py"` from an activated `analyse` env, with the three env vars above set. Prints status ("New data detected..." / "No new data detected...") to stdout.
- **Run the full pipeline**: `python "Python/Automatisering/Task scheduler/master_script.py"` — iterates the entire `SCRIPTS` list, writes one log file per task into `Python/Automatisering/Task scheduler/logs/`, and a master log `00_master_run.log`, then sends a summary email.
- No linter, formatter, or test runner is configured for the Python code.

### Running Python from Claude Code (Windows)

In Claude Code's Bash/PowerShell tools, `python` usually resolves to the Windows Store stub ("Python ble ikke funnet") and `conda` is not on PATH (`conda init` only configures interactive terminals). Don't try `python` or `conda run`. Instead, call the `analyse` env's interpreter by full path from PowerShell, typically:

```
& "$env:LOCALAPPDATA\anaconda3\envs\analyse\python.exe" <script.py>
```

(If that path doesn't exist, look under `$env:USERPROFILE\anaconda3`, `miniconda3` or `miniforge3`.) Running a query script end-to-end calls `handle_output_data`, which **pushes to GitHub**, so for test runs execute only the fetch/transform part (e.g. a copy truncated before the upload step, placed in the scratchpad).
