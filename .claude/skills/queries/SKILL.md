---
name: queries
description: Write, modify, test or debug a dataset query script in Python/Queries/ for "Kunnskap om Telemark" — fetching public statistics (SSB, FHI, Udir, NVE, Elhub, NAV, etc.), cleaning them with pandas, and publishing the CSV to Data/ on GitHub via handle_output_data, then registering the script in master_script.py. Use whenever the user mentions a query or queries, "spørring"/"spørringer", a new or changed dataset ("nytt datasett", "hent data fra SSB", "SSB-tabell 12345", "add FHI indicator"), a script under Python/Queries/, fetch_data / handle_output_data / compare_to_github, why a dataset did or didn't update, or adding a script to the master script / Task Scheduler.
---

# Query scripts

Each dataset on the site is produced by one script in `Python/Queries/<topic>/...`. The script fetches data, reshapes it with pandas, and hands the result to `handle_output_data`. That function compares it with the CSV already on GitHub and uploads it only if something changed. `master_script.py` runs every registered script on a schedule.

A copy-ready skeleton is in [template.py](template.py). Good references in the repo:
- `Python/Queries/01_Befolkning/Husholdninger/aleneboende.py` — SSB v2 GET, JSON-stat2, landet/fylke/kommuner, plus the map columns for a Datawrapper map.
- `Python/Queries/05_Mobilitet_og_infrastruktur/Pendling/nettopendling_etter_naering.py` — SSB v2 GET as CSV with codes and texts, codelists for merged time series, explicit `value_columns`.

## Workflow for a new script

1. **Choose the folders.**
   - The script goes under the matching numbered topic in `Python/Queries/` (for example `05_Mobilitet_og_infrastruktur/Pendling/`). Don't invent new top-level categories; check the grouping comments in `master_script.py` first.
   - `github_folder` points into `Data/`. **Folder names in `Data/` don't exactly mirror `Queries/`.** `Data/` often uses spaces where `Queries/` uses underscores (`Data/05_Mobilitet og infrastruktur` vs `Queries/05_Mobilitet_og_infrastruktur`), and some names differ entirely (`04_Klima_og_energi` → `Data/04_Klima og ressursforvaltning`). Copy `github_folder` from a sibling script in the same `Queries/` folder, or list `Data/` to get the exact spelling.

2. **Write the script in the standard pattern** (see [template.py](template.py)):
   1. Import `fetch_data` from `Helper_scripts.utility_functions` and `handle_output_data` from `Helper_scripts.github_functions`.
   2. Fetch inside a `try/except` that raises `RuntimeError` on failure, using `fetch_data(url, payload, error_messages, query_name, response_type=...)`. `payload=None` sends a GET; a dict sends a POST.
      - **SSB:** prefer the v2 API with GET and query params in the URL (`https://data.ssb.no/api/pxwebapi/v2/tables/XXXXX/data?lang=no&...`). It returns JSON-stat2 by default (`response_type="json"`, parsed with `pyjstat`). Use `outputFormat=csv&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon` with `response_type="csv"` when you need region or NACE codes as well as labels. Use `valueCodes[Tid]=top(N)` for the latest N periods. For Telemark across the 2020/2024 region reforms, use `codelist[Region]=agg_KommFylker` (`F-40`) or `agg_KommSummer` (`K-40xx`) with `outputValues[Region]=aggregated`. Some older scripts use the legacy v0 POST API with a JSON payload. That still works, but don't use it for new scripts.
      - **Other sources:** `response_type="csv"`, with `delimiter`/`encoding` as needed. The defaults are `;` and `ISO-8859-1`.
   3. Do the clean/reshape step **at top level**, not inside a function body or `if __name__ == "__main__"`. The user runs these scripts cell by cell in a VS Code/Jupyter interactive window and inspects `df.head()` along the way. Small helper functions are fine; the main flow must stay top-level. Leave `print(...)` checks in, since they end up in the task log.
   4. Set `file_name`, `task_name`, `github_folder` and `temp_folder`, call `handle_output_data(df, file_name, github_folder, temp_folder, keepcsv=True, value_columns=[...])`, then write `new_data_status_<task>.log` to `LOG_FOLDER` exactly as the template does.

3. **Test without publishing.** Running the script end-to-end pushes to GitHub. To test, copy the script into the scratchpad, truncated just before the `handle_output_data` step, and run it with the `analyse` interpreter by full path (see CLAUDE.md, "Running Python from Claude Code"). Show the user the shape, columns and a sample of the final DataFrame. Let the user do the first real run (publish) themselves unless they explicitly ask you to.

4. **Register it in `Python/Automatisering/Task scheduler/master_script.py`.** Add a `(os.path.join(PYTHON_PATH, "Queries/<path>/<script>.py"), "<task_name>")` tuple to `SCRIPTS`, under the right `## <topic>` grouping comment. Use the same `task_name` as in the script. Without this step the script never runs in production.

5. **Commit the code** (the script and the `master_script.py` change) with the `sync-github` skill when the user asks. The CSV in `Data/` is not part of that commit, because `handle_output_data` publishes it through the GitHub API.

## Conventions master_script relies on

- **`task_name`** is used in the master script's `SCRIPTS` list, the per-task log file name and the comma-separated `new_data_status_*.log` line. It **must not contain commas**, and avoid periods. Write it as `"<Topic> - <Description>"`, ASCII-folded the way neighbouring entries are (for example `naering`, `Opplaering`). Some FHI entries keep æøå; follow the neighbours.
- **`github_folder` and `file_name` must be plain string literals** (`github_folder = "Data/..."`, `file_name = "x.csv"`). `master_script.py` extracts them with a regex to look up the last commit time. If a script writes several files, use `file_name2 = "..."` and so on, or `output_filename...`, which the regex also matches.
- Keep the script's status prints (`"New data detected and pushed to GitHub."` / `"No new data detected."`). The master script and the summary email depend on the status log.

## How `handle_output_data` decides what's "new" (`github_functions.py`)

`handle_output_data` → `compare_to_github` runs a strict, ordered diff so the summary email is meaningful:

1. **Header changes.** Column-name differences (case-insensitive), or a year change in a header such as `Andel 2023` → `Andel 2024`, are reported and uploaded immediately. No further checks run.
2. **Row count changes** are reported (old vs. new count, sample of added or removed rows) and uploaded immediately.
3. **Value changes** are only checked when headers and row count are identical. Diffs are compared as strings, to avoid float and dtype noise. For large datasets, only the **last 200 rows** are previewed. The file is still uploaded if earlier rows changed; those changes just aren't shown.

Key/identifier columns (`Kommune`, `Kommunenummer`, `Label`, `År`, date columns, NACE codes, etc.) are excluded from value comparison automatically by `identify_key_columns`. Pass `value_columns=[...]` explicitly when the dataset has many non-numeric metadata columns; that is recommended for most new scripts. Use `ignore_patterns=[...]` to exclude columns matching a pattern.

Practical consequences:
- Keep column names and dtypes stable between runs. Renaming a column, or switching between `int` and `float` (`5` vs `5.0`), shows up as a change and causes a spurious upload. Use `astype("Int64")` for integer columns that can contain missing values.
- Keep row order deterministic (`sort_values(...).reset_index(drop=True)`) so value diffs line up row by row.
- Some older non-map scripts put the year in a column header (`f"Andel ({year})"`), so a new year shows up as a header change. Map files never do (see the Datawrapper section).

Reuse `fetch_data` and `handle_output_data`. Don't write your own HTTP or GitHub logic in a query script: the diff, report and upload behaviour is centralised in `Helper_scripts` on purpose.

## Datawrapper map datasets

A Datawrapper map reads a CSV under `Data/` as live external data. **A map file has only three columns, in this order:**

| Column | Content |
|---|---|
| `Kommune` | Municipality name, matched against the map's basemap. Rows that aren't municipalities (`Telemark`, `Hele landet`) may be included; the map ignores them. |
| Value column | Fixed name **without the year**, most often `Andel` or `Antall`. One decimal (shown in the tooltips). |
| `Label+Value` | Map label, name and value on two lines, e.g. `Bamble<br>37%`. |

Build the columns with `add_map_label_columns`, then keep only the three:

```python
from Helper_scripts.datawrapper_functions import add_map_label_columns
df_map = add_map_label_columns(df, source_df, value_column=..., value_name="Andel", year=...)
df_map = df_map[["Kommune", "Andel", "Label+Value"]]
```

- `df` needs a `Label` column (the municipality name); rows are matched on it. `source_df` holds the unrounded values in `value_column`: often a separate frame (`df_dw` with an `andel_presis` column), or `df` itself if `df` isn't rounded.
- The value column is renamed to `value_name` (`Andel aleneboende (2026)` → `Andel`) and gets one-decimal values. `Label+Value` gets whole percent for shares (`Skien<br>41%`); other values get one decimal if the largest value is 10 or lower, otherwise a whole number.
- The function also adds `Label` and `Data_fra_aar`; they are dropped by the column selection above.
- If the dataset is also used elsewhere (tables, Power BI) and needs more columns, publish the map file as a second file (`file_name2 = "..."`) instead of adding columns to it.
- Pass `value_columns=["Andel", "Label+Value"]` (with the actual value column name).
- Reference: `Python/Queries/Rapporter og prosjekter/Boligbehovsanalyse/Tomme boliger/tomme_boliger.py` (map Tn98f).

The maps refer to the value column by name, so **never put the year in a map file's headers**. A new year shows up as value changes.

Maps made before 2026-12-15 (listed in `Sandkasse/Datawrapper/Migrering/kart_opprettet.csv`) read the scripts' own CSVs, which also have `Label`, `Data_fra_aar` and other columns. Leave those as they are unless the user asks to change them.

## Debugging "why didn't it update?"

- Check `Python/Automatisering/Task scheduler/logs/<task_name>.log` and `00_master_run.log`.
- If the source hasn't published a new period, "No new data detected" is correct.
- A spurious "new data" every run usually means nondeterministic row order or dtype drift (see above).
- A source that changed its API or table ID fails in `fetch_data`. The `RuntimeError` and the collected `error_messages` are in the task log.
