---
name: datawrapper
description: Create, change, read or publish Datawrapper visuals (graphs, charts, maps, tables) for "Kunnskap om Telemark" through the Datawrapper API, formatted after the house rules in Datawrapper/Formateringsregler. Use whenever the user asks for a graph, chart, map, figure or table in Datawrapper or DW (e.g. "lag en graf i Datawrapper", "linjediagram/søylediagram/stolpediagram/kakediagram av <dataset>", "kart over kommunene", "DW-kart for aleneboende.csv"), gives a Datawrapper chart id or link (app.datawrapper.de/chart/..., datawrapper.dwcdn.net/...), or wants to publish, export, move, copy, inspect or get the embed code of a Datawrapper chart.
---

# Datawrapper visuals for Kunnskap om Telemark

Charts and maps are made in the team "Team analyse" in Datawrapper, with data linked live to the CSVs this repo
publishes under `Data/` (raw GitHub URLs), so they update by themselves when the query scripts push new data.

## Fixed locations

| What | Where |
|---|---|
| Formatting rules (source of truth) | `Datawrapper/Formateringsregler/` — start with its `README.md` |
| API helper (library + CLI) | `.claude/skills/datawrapper/scripts/dw.py` |
| API reference | [api_reference.md](api_reference.md) |
| Token | `DATAWRAPPER_CREATE_TOKEN` in `Python/token.env` (never print it) |
| API call log | `Python/Log/datawrapper_api_calls.log` |
| Map columns for the CSV (value column, `Label+Value`) | `Python/Helper_scripts/datawrapper_functions.py` (`add_map_label_columns`) |
| Old migration scripts and lists of created charts | `Sandkasse/Datawrapper/Migrering/` (history only) |

Run the helper with the `analyse` interpreter from PowerShell (`python` and `conda` are not on PATH):

```
$py = "$env:LOCALAPPDATA\anaconda3\envs\analyse\python.exe"
& $py ".claude\skills\datawrapper\scripts\dw.py" <command> ...
```

Commands: `me`, `list [--search T] [--folder ID]`, `folders`, `get ID [--full] [--out file.json]`, `data ID`,
`create KIND --csv ... --title ... [options] [--dry-run]`, `patch ID file.json`, `refresh ID`, `publish ID`,
`export ID out.png [--width N] [--plain]`, `move ID FOLDER`, `copy ID [--title T] [--folder ID]`.
For anything the CLI doesn't cover, write a short driver in the scratchpad that does `import dw` (insert the scripts
folder in `sys.path`) and uses `dw.get_session()`, `dw.create_chart(...)`, `dw.patch_chart(...)` etc.

## Rules first

Before building or changing a visual, read `Datawrapper/Formateringsregler/README.md`, then
`formatering_generelt.txt` and the chart type's file (maps: only `formatering_map.txt`). `dw.py` implements the rules
as they stood on 2026-12-03. If a rule file says something the builder in `dw.py` doesn't do, the rule file wins: fix
`dw.py` (or patch the chart afterwards) and tell the user.

Picking the kind from the request:

| User says | kind |
|---|---|
| linjediagram, line chart, utvikling over tid | `line` |
| søylediagram / stolpediagram (vertical), one value column | `column` |
| … with several series side by side | `column_grouped` |
| … stacked / stablet, also "100 %" | `column_stacked` |
| liggende stolper, bar chart, one value column | `bar` |
| grouped / stacked bars | `bar_grouped` / `bar_stacked` |
| kakediagram, pie, donut, smultring | `donut` |
| kart, map of the municipalities | `map` |
| tabell, table | `table` (no house rules yet: ask the user how it should look, and offer to write `formatering_table.txt` once they have styled one) |

If the request doesn't say which type, pick the one that fits the CSV's shape (time series → line; categories with one
value → column or bar; parts of a whole → stacked or donut; one value per kommune → map) and say so.
Other Datawrapper types (scatter, area, …) have no house rules: use the general rules and Datawrapper defaults, and say
that the type-specific styling is unruled.

## Workflow: new visual

1. **Find the data.** The CSV under `Data/` and the query script under `Python/Queries/` that writes it (search for
   the CSV file name in the scripts). The script gives "Kilde" (`--query-script`, relative to `Python/`). Check the raw
   URL answers 200. Look at the header and a few rows: the first column is the categories/x-axis/regions, the rest are
   values.
   - Maps need a map file with **only three columns: `Kommune`, the value column (fixed name without the year, most
     often `Andel` or `Antall`, one decimal) and `Label+Value`** (e.g. `Bamble<br>37%`). This is the standard for
     every Datawrapper map. If the CSV isn't in that format, the query script must write it (`add_map_label_columns`,
     then select the three columns; use the `queries` skill) and run first. Running a query script pushes to GitHub,
     so ask before doing that. Maps made before 2026-12-15 read the scripts' own CSVs with extra columns (`Label`,
     `Data_fra_aar`, …); leave those as they are unless asked.
   - Series names become color keys. If headers contain a year (e.g. "Telemark (2025)"), the colors and line styles
     stop matching when the year changes. Point this out and suggest headers without the year.
   - If no CSV fits, the data has to be made by a query script first (`queries` skill).
2. **Title, description, folder.** Title from the request (the "Andel" in the title switches on % formatting, so keep
   the user's wording). Description (`intro`) only if asked. Folder: match the query script's topic number with the
   Datawrapper folders (`dw.py folders`); the tree follows `Python/Queries` by topic, but without source-type levels
   ("scripts", "FHI", "SSB", "Udir") and is regrouped by theme. If no folder clearly fits, ask. Never create new
   folders without asking.
3. **Dry run.** `create KIND ... --dry-run` prints the derived settings (source, colors, formats, axis range,
   stack percentages, …) without calling the API. Check them against the rules.
4. **Create.** Same command without `--dry-run`, with `--folder`. The chart is created **unpublished**. Options:
   - line: `--highlight "2020,2023,Vestfold og Telemark"` (grey band with text), `--area-fill` (fill below lines).
     Only when asked.
   - map: `--steps N` (default 5; 3 and 2 have fixed colors), `--quantiles` (equal-count steps).
   - Static data instead of a live link (e.g. survey results not in a CSV on GitHub): use `create_chart(..., data=df)`
     from a driver script.
5. **Look at it.** `export ID <scratchpad>\<id>.png` and read the PNG. Check labels, colors, number formats, the
   y-axis range and that "Kilde" is right. Fix with `patch` and export again.
6. **Report.** Chart id, edit link (`https://app.datawrapper.de/chart/<id>/visualize`), folder, source, the choices
   made from the rules, and that it is not published.

## Changing an existing visual

- The user styles charts by hand in Datawrapper. **Never re-run `create` on an existing chart** (it rewrites all the
  formatting) unless the user explicitly asks for the chart to be restyled from the rules.
- Read it first: `get ID --full --out <scratchpad>\<id>.json` (not `>`: PowerShell 5.1 writes UTF-16). Then send only the keys that must change, as a partial
  `patch` (e.g. `{"metadata": {"describe": {"intro": "..."}}}` or `{"title": "..."}`). Datawrapper merges `metadata`.
  Lists and maps inside it (e.g. `color-category.map`, `lines`) should be sent whole, built from what you read.
- A rule change in `Formateringsregler` applies to new charts only. Don't update existing charts because a rule
  changed unless asked.
- If the chart is published, changes are only visible to readers after a republish: say so, and republish only if
  the user wants it.

## Reading

`list --search "<words>"`, `get ID` (summary: type, folder, published, public URL, data source, "Kilde"),
`get ID --full` (all metadata), `data ID` (the data as Datawrapper has it), `folders` (folder tree with ids). Lists of
charts made during the migration, with their scripts: `Sandkasse/Datawrapper/Migrering/*_opprettet.csv`.

## Publishing

Publishing makes the chart public, so only publish when the user asks (or confirms). `publish ID` prints the public
URL and the responsive embed code. Live data is refreshed automatically only after the first publish. Copying,
moving and exporting are fine when asked. Deleting: only on an explicit request, after confirming the chart id and
title with the user (it goes to Datawrapper's trash).

## Gotchas

- Series/row names in color maps and `lines` must match the CSV header/first column exactly (Datawrapper strips
  spaces around headers).
- Grouped and stacked **column** charts set `transpose: true`; the bar versions don't. Stacked columns use
  `normalize`/`totalsLabels`, stacked bars use `stack-percentages`/`totals-labels`.
- Bold labels (Telemark, Hele landet, …) are stored as `metadata.data.changes` by row number. If the CSV's row order
  changes later, they land on the wrong row.
- Maps: the basemap TopoJSON must be uploaded to every map as an asset (`dw.py` does this), or the map is empty.
  In the older map files that have `Data_fra_aar`, it must be typed text, or "2026" shows as a date. Tooltip templates use Datawrapper's variable names
  (`column_name_to_variable`, e.g. "Andel flyktninger 2025" → `andel_flyktninger_2025`).
- Number formats use numeral.js syntax with the `nb-NO` locale: `0,0` = thousands separator (shown as a space),
  `0.0` = one decimal (shown with a comma), `0%` appends % without multiplying.
- Every API call is logged. Plans have monthly quotas for creates, publishes and exports, so don't loop exports or
  recreate charts needlessly.
