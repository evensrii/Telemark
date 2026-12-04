# Formateringsregler for Datawrapper

Formatting rules for Datawrapper visuals on "Kunnskap om Telemark". The `datawrapper` skill
(`.claude/skills/datawrapper/`) reads these files and applies them with `.claude/skills/datawrapper/scripts/dw.py`.

These files are the source of truth. They were copied on 2026-12-03 from `Sandkasse/Datawrapper/Migrering/Formatering`
(the migration from Everviz), which is kept for history together with the migration scripts, but is no longer updated.

## Which file applies

| Visual | Datawrapper type | `dw.py` kind | Rule files |
|---|---|---|---|
| Line chart (linjediagram) | `d3-lines` | `line` | generelt + `formatering_line.txt` |
| Column chart, one series (søylediagram) | `column-chart` | `column` | generelt + `formatering_column.txt` |
| Grouped column chart | `grouped-column-chart` | `column_grouped` | generelt + `formatering_column_grouped.txt` |
| Stacked column chart (also 100 %) | `stacked-column-chart` | `column_stacked` | generelt + `formatering_column_stacked.txt` |
| Bar chart, horizontal (liggende stolper) | `d3-bars` | `bar` | generelt + `formatering_bar.txt` |
| Grouped bar chart | `d3-bars-grouped` | `bar_grouped` | generelt + `formatering_bar_grouped.txt` |
| Stacked bar chart (also 100 %) | `d3-bars-stacked` | `bar_stacked` | generelt + `formatering_bar_stacked.txt` |
| Donut or pie chart (pies are made as donuts) | `d3-donuts` | `donut` | generelt + `formatering_donut.txt` |
| Map of the municipalities (choropleth) | `d3-maps-choropleth` | `map` | **only** `formatering_map.txt` (self-contained) |
| Table | `tables` | `table` | generelt only. No table-specific rules yet |

`formatering_generelt.txt` holds the shared rules: palette, data source ("Kilde"), number formats, footer, language
and live data. A chart type's file wins where it explicitly says something different (e.g. colors); everything else
comes from the general rules. Maps don't use the general file at all.

`sources.csv`: source names and general links for sources without a direct table link in the query script
(one `name,url` per line, no header).

## How the files are built

Each file has two parts:

- **Part 1: custom rules**, in plain language. These are the user's decisions.
- **Part 2: technical reference**, the API keys and values (set with `PATCH /v3/charts/{id}` and
  `{"metadata": {...}}`), taken from a reference chart made by hand in the editor. Where Part 2 and Part 1 disagree,
  Part 1 wins.

Some reference charts named in Part 2 (e.g. 3SHpp) have since been deleted in Datawrapper. The keys are still valid.

## Changing a rule

1. Change Part 1 (and Part 2 if a key or value changes) in the right file here.
2. Change the matching builder in `.claude/skills/datawrapper/scripts/dw.py`, so new charts follow the rule.
3. Rule changes apply to new charts only. Existing charts are not updated unless that is asked for explicitly,
   since they may have been styled by hand in Datawrapper.

## Gaps (no rule yet)

- Tables: no rules. Charts of type `tables` get only the general rules.
- Tooltip format key for column, grouped and stacked column charts: not checked (`tooltip-number-format` is borrowed
  from line charts).
- "Size" and "Other" sections are empty in most files.
