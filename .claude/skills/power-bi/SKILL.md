---
name: power-bi
description: Create a Power BI report (PBIP project, usually a single page) for "Kunnskap om Telemark" from the template "MAL Enkeltslide", using CSV data published to this repo's Data/ folder on GitHub. Use whenever the user mentions Power BI or PBI (e.g. "lag en PBI-rapport", "Power BI report for <dataset>", "make a PBI graph of this"), or asks to build, extend or fix one of these .pbip reports.
---

# Power BI reports for Kunnskap om Telemark

Builds a Power BI project (`.pbip` + `.Report` + `.SemanticModel` folders) from the team's template, with data read live from the CSVs this repo publishes to GitHub. The result is usually one page: a title, one or two dropdown slicers and one main visual.

## Relationship to the plugin skills

This skill is the Telemark-specific layer on top of the `powerbi-authoring` plugin. When both could apply, this skill decides what to build and where, and the plugin supplies the PBIR mechanics.

- **`powerbi-authoring:powerbi-report-cli`**: this skill **replaces its planning mode**. The short plan in step 2, confirmed by the user, is the approval. Still use that plugin's authoring references and its `powerbi-report-author` CLI for PBIR mechanics (roles, formatting property names, enum values, validation, preview). Never guess PBIR property names: look them up with `powerbi-report-author formatting search|describe-object <visualType> ...`. Publishing to Fabric/Power BI Service, downloading and rebinding are done with that skill, and only when the user asks.
- **`powerbi-authoring:semantic-model-authoring` and its `powerbi-modeling-mcp` server**: **don't use them to build or change the model** of these reports. Edit the TMDL files on disk (step 4) and reload. The MCP server writes to the model open in Desktop, and a Ctrl+S in Desktop rewrites the TMDL files, so using both would leave two writers overwriting each other. One exception: in step 7 the MCP server may be used **read-only** to run a DAX query against the open Desktop model to check numbers against the source data.

## Fixed locations

| What | Where |
|---|---|
| Template (always the starting point) | `Maler/Power BI/MAL Enkeltslide.pbip` in this repo (GitHub: `evensrii/Telemark/tree/main/Maler/Power BI`). Run `git pull --ff-only` first if the user says they changed it. |
| Finished reports | `C:\Users\eve1509\Telemark fylkeskommune\Analysenettverket i TFK - Generelt\PBIP\<NN_Tema>\<Report folder>\` (SharePoint-synced, one folder per report under a topic folder such as `08_Folkehelse`, **never inside the repo**). Example: `PBIP\08_Folkehelse\Lavinntekt_0-17\Lavinntekt_0-17.pbip`. Pass the report folder as `--dest`. |
| Data | CSVs under `Data/` in this repo, read in Power BI via `https://raw.githubusercontent.com/evensrii/Telemark/main/Data/<path>.csv` (encode spaces as `%20`) |
| Template copy script | `.claude/skills/power-bi/scripts/new_report_from_template.js` |

**Why the short `PBIP\` folder (path length).** Power BI Desktop can't open files whose full path is 260 characters or longer. The topic folders under `01_Tema- og faktasider\<NN_Tema>\<Underside>\` are already ~170 characters, and the files inside a PBIP project add ~95 characters plus the report name (longest: `<name>.Report\StaticResources\RegisteredResources\T_logo_02_Sidestilt_RGB_hvit_t2290713432723337.png`), so **no PBIP project can be opened from the topic folders**. The base `...\Analysenettverket i TFK - Generelt\PBIP\` is 79 characters, so the longest file is ~175 characters + topic folder + report folder + report name: keep topic folder, report folder and report name short (`08_Folkehelse\Lavinntekt_0-17\Lavinntekt_0-17` gave 218). Before handing over, check that the longest file path in the project is under 260 characters. The existing `.pbix` reports stay in the topic folders; a `.pbix` saved from the PBIP project can go there too, since a single file has a short path.

## Model conventions (from the template)

| Table | Use |
|---|---|
| `01_Måltabell` | **All general measures.** Keep `Dummy_tomt_kort_ikke_slett` and the hidden column `Skjul denne kolonnen`. |
| `02_Titteltabell` | **Only dynamic DAX titles** (text measures for visual titles/subtitles). The placeholder `Tittel = "Tittel_1"` may be replaced or kept. |
| `03_Kommuner i Telemark` | `Kommunenummer` (text) and `Kommune` for the 17 current (2024-) kommuner, Telemark (40) and Hele landet (00). |
| `04_Kommuner - korrespondanse over tid` | Kommunenummer/-navn before 2020 (`Kommunenummer --> 2019`, `Kommunenavn --> 2019`), 2020–2023 (`Kommunenummer 2020-2023`) and from 2024 (`Kommunenummer 2024 -->`, `Kommunenavn 2024 -->`). One row per pre-2020 kommune, so Bø and Sauherad both map to Midt-Telemark (4020). |
| `Kontaktpersoner` | Used by the template's contact/link elements. Leave it. |
| Data table(s) | One Import table per dataset CSV, named after the dataset (e.g. `Nettopendling`). Hide columns that are only summed by measures, and hide key/sort columns. |

Kommune handling:
- Data with current kommunenummer (40xx), with or without Telemark (`40`) and Hele landet (`00`) rows: relate `'03_Kommuner i Telemark'[Kommunenummer]` (one) → `<data>[Kommunenummer]` (many), single direction, both columns text; slicer on `'03_Kommuner i Telemark'[Kommune]`. Table 03 already has the Telemark and Hele landet rows (source: `Data/0_Annet/Korrespondansetabeller/kommuner_i_telemark.csv`), so they match data rows with those codes.
- The codes must match as text: `Kommunenummer` must be typed text in the data table's M (never via `Int64.Type` first, which turns `00` into `0`), and the dataset CSV should use `00` for Hele landet. If a source uses `0`, fix it in the Python query script.
- If the dataset lacks Telemark and/or Hele landet rows, keep those choices out of the slicer with a visual-level filter on `'03_Kommuner i Telemark'[Kommunenummer]` (exclude `40`/`00`).
- To sort the slicer, set `sortByColumn: Kommunenummer` on `'03_Kommuner i Telemark'[Kommune]`: text order gives Hele landet (`00`), Telemark (`40`), then kommunene in number order.
- Data with old codes (08xx/38xx): prefer fixing it in the Python query script (SSB's merged time series codelists `agg_KommSummer`/`agg_KommFylker`, or mapping and summing before upload). Otherwise map in Power Query with a merge against table 04 and sum merged kommuner after mapping.

TMDL rules: tabs for indentation; names with spaces/special characters in single quotes; descriptions as `///` above the object; `formatString` on every numeric measure (`#,##0`, `0.0 %`, `+#,##0;-#,##0;0`); no `lineageTag` on new objects (Desktop adds them); multi-line DAX inside triple backticks; `//` comments only inside M or DAX. Add `ref table '<name>'` to `model.tmdl` for every new table (and its name to the `PBI_QueryOrder` annotation). M partition pattern:

```
partition <Table> = m
	mode: import
	source =
			let
			    Kilde = Csv.Document(Web.Contents("https://raw.githubusercontent.com/evensrii/Telemark/main/Data/..."), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
			    #"Forfremmede overskrifter" = Table.PromoteHeaders(Kilde, [PromoteAllScalars = true]),
			    #"Endret type" = Table.TransformColumnTypes(#"Forfremmede overskrifter", {{"År", Int64.Type}, {"Kommunenummer", type text}, ...})
			in
			    #"Endret type"
```

CSVs written by `handle_output_data` are comma-separated UTF-8; check the actual header and delimiter with `curl -s <raw url> | head -3` before writing the types.

## Page and visual conventions (from the template)

- Page: 1110 × 624, `ActualSize`, background image `enkeltside-bg-2x-v2.png` and theme `Analyse_TFK`. Never change these.
- Kept template elements: the kicker textbox "OM TEMAET" (top left), the title textbox (x≈32, y≈38, w 770, `Segoe (Bold)` 20pt `#1d1d1b`), and two parked off-canvas elements (TFK logo image and a "Nullstill alle valg" button linked to the bookmark "Utgangspunkt"). Leave the parked elements where they are unless the user asks to use them.
- Slicer zone: top right, x≈817, y≈30, w≈269, h≈76. Two slicers: stack them or shorten the title textbox and put them side by side; keep them inside the page.
- Main visual zone: x≈27, y≈106, w≈1057, h≈490 (one visual), or split horizontally with a 16–24 px gap.
- **Copy styling from the template's original visuals** rather than inventing it. Read them from the template in the repo (they are removed from the new project by the copy script):
  - Slicer: `Maler/Power BI/MAL Enkeltslide.Report/definition/pages/36f81d8f0de10b355303/visuals/2ab5c26d1eb089cc28d0/visual.json`. Dropdown mode; header text in capitals (e.g. `'VELG KOMMUNE'`, `'VELG ÅR'`), Segoe UI Bold 10 `#6B6B6B`; items Segoe UI Semibold 12 `#222222`.
  - Chart: `.../visuals/30debd7773c7b6ff8ada/visual.json`. Title left-aligned Segoe UI Bold 18 `#222222`; subtitle Segoe UI 14 `#6B6B6B` (set explicitly, or hide it); padding 15/20/10/20; border `#E5E4E4`; custom drop shadow `#005260` at 92 % transparency; axis labels 14 `#6B6B6B`; gridlines `#E2E2E0` solid 1 px; data labels Segoe UI Semibold 10 `#3A3A3A`.
  - Main data colour `#005260`. Further series: theme colours `#337580`, `#B7AD61`, `#C54564`, `#7B5881`, `#009BC2`, `#4CAA81`.
- Slicers are dropdowns. Single select: `selection.strictSingleSelect = true`. Multi select: `strictSingleSelect = false`, `singleSelect = false`, `selectAllCheckboxEnabled = true`. Preselect a fixed default (e.g. Telemark) with `objects.general[].properties.filter` using an `In` condition, the same shape as the template slicer. Ask the user which slicers should be single select if it isn't obvious.
- **Year slicers always default to the latest year, and must follow new data automatically, showing the actual year (e.g. "2025", never a label like "Siste år").** A saved `filter` on a year value freezes it, so never preset a year. Instead, put the slicer on the year column (e.g. `<data>[År]`), make it single select (`strictSingleSelect = true`), sort it descending (`query.sortDefinition` on `År`, `"direction": "Descending"`), and write **no** `filter` in `objects.general`. A single-select slicer with no saved selection selects its first item when the report opens, which is the latest year. After every Ctrl+S in Desktop, open the year slicer's `visual.json` and remove any `filter` that Desktop wrote, then reload. Confirmed on "Nettopendling etter næring" (Dec 2026): with no saved filter the slicer opened on the latest year after a reload, and Ctrl+S in Desktop did write that year (`2025L`) into `objects.general`, so the clean-up after saving is needed.
- Dynamic titles: a text measure in `02_Titteltabell` (e.g. `"Nettopendling " & SELECTEDVALUE('03_Kommuner i Telemark'[Kommune]) & ", " & SELECTEDVALUE(<data>[År])`), bound to the visual title with `"text": { "expr": { "Measure": { "Expression": { "SourceRef": { "Entity": "02_Titteltabell" } }, "Property": "<measure>" } } }`.

## Workflow

1. **Find the data.** Identify the dataset CSV in `Data/` (and its query script in `Python/Queries/`). Check that the raw GitHub URL returns 200. If the CSV doesn't exist yet, the query script has to run first; running it pushes to GitHub, so confirm with the user.
2. **Short plan, then confirm.** In a few lines: report name, target folder, data table(s) and kommune handling, measures (in `01_Måltabell`) and dynamic titles (in `02_Titteltabell`), the visual(s) with sort order, and the slicers (field, single/multi select, default selection). Ask only about real gaps. Build after the user confirms.
3. **Create the project from the template:**
   ```
   node ".claude/skills/power-bi/scripts/new_report_from_template.js" --name "<Report name>" --dest "<target folder>"
   ```
   It copies the template, renames it, gives it new logical IDs, removes the template's example data (table `Befolkning_historisk_og_framskrevet`, its auto date table, relationship and measures, and the example slicer and line chart) and repoints the bookmark to the page. It refuses to overwrite an existing project. The target folder is outside the working directory, so expect a permission prompt.
4. **Model:** add the data table TMDL file, `ref table` line, relationships (`relationships.tmdl`), measures in `01_Måltabell.tmdl`, titles in `02_Titteltabell.tmdl`.
5. **Report:** set the title textbox text, then write the slicer(s) and main visual(s) as `visual.json` files in the page's `visuals/` folder (20-character hex names). For more than one or two visuals, write a small Node generator in the scratchpad rather than hand-editing JSON. Bind measures with `Measure` expressions and set `query.sortDefinition` for ranked charts.
6. **Validate:** `powerbi-report-author validate "<Report folder>"`. The template has a known baseline that Desktop accepts; ignore exactly these and fix everything else:
   - errors `PBIR_THEME_FILE_NAME_MISMATCH`, `PBIR_THEME_VISUAL_PROP_UNKNOWN` (3), `PBIR_FORMATTING_OBJECT_UNKNOWN` (`outspacePane`, 1)
   - warnings `PBIR_THEME_SCHEMA_UNREACHABLE`, `PBIR_SCHEMA_UNREACHABLE`, `PBIR_LAYOUT_OUT_OF_BOUNDS_WIDTH/HEIGHT` (2 each, the parked logo and button)
7. **Open, refresh, screenshot, review.** The user's Power BI Desktop is the Microsoft Store version, which the preview CLI cannot launch. Ask the user to open the `.pbip` in Desktop and click **Refresh** (choose **Anonymous** if asked for credentials for the GitHub URLs). Then:
   - `powerbi-report-author preview "<Report folder>" --host desktop --status`
   - If `hasUnsavedChanges` is true (it is right after a refresh), ask the user to press Ctrl+S before you reload anything. Saving rewrites the model files (adds `lineageTag`s, may drop quotes) and may write the slicer state the user clicked, so re-apply your intended defaults afterwards if needed.
   - After file edits: `--reload`, then separately `--screenshot "<dir>\<name>.png"` into a fresh folder under `%LOCALAPPDATA%\Power BI Report Authoring\Screenshots\`. Read the PNG, fix issues, repeat, and delete the screenshot folder at the end.
   - Check at least one number against the source data (the CSV or the SSB table) for a chosen kommune and year. Prefer a read-only DAX query against the open model (`powerbi-modeling-mcp`, connect to the Desktop instance, `dax_query_operations`) over reading values off a screenshot; never use the MCP to change the model.
8. **Finish:** tell the user where the project is, what's on the page, any defaults that won't move by themselves, and that the project is not in git. Remind the user that the year slicer only follows new data while no year is saved in it: if they pick a year and save in Desktop, that year becomes the fixed default until the saved filter is removed. Never publish to Fabric/Power BI Service unless asked.

## Gotchas learned so far

- Long category labels on column charts get truncated at the chart's left edge: set `categoryAxis.outerPadding` (e.g. `300L`) and `maxMarginFactor` (e.g. `45L`). Above ~250L more padding barely helps; if the first label is still cut, lower `categoryAxis.fontSize` (11D fitted 32-character labels with 17 categories on the full-width chart).
- Power BI adds an automatic subtitle listing the fields unless `subTitle.show` is set to false or given explicit text.
- For a table of a category plus measures, use `pivotTable` (Rows = category, Values = measures), not `tableEx`; the plugin's guidance warns `tableEx` can render headers without rows. Set `columnHeaders.columnAdjustment = 'growToFit'` and `autoSizeColumnWidth = true`.
- Single-series column/bar colour: `dataPoint.defaultColor` (no selector). `dataPoint.fill` needs a selector.
- Axis label colour is `labelColor`, not `color`.
- `sortDefinition` belongs under `visual.query`, next to `queryState`.
- Textbox `paragraphs` must be a native JSON array, not a string.
- A year slicer with a saved year filter stays on that year when new data arrives. See the year-slicer rule under "Page and visual conventions" for how to avoid it.
- Never sort a column by a DAX calculated column that reads that same column (e.g. `SortKommune = LOOKUPVALUE(..., '03_Kommuner i Telemark'[Kommune])` with `Kommune` sorted by `SortKommune`): Desktop refuses to load the project ("sirkulær avhengighet", PFE_XL_CALCCOLUMN_CIRCULAR_DEPENDENCIES) and opens an empty "Uten navn" report instead. Compute sort columns in the table's own M. Avoid merging with another query in M too, since a query that both calls `Web.Contents` and references another query can fail with Formula.Firewall.
- The template's `03_Kommuner i Telemark` M converts `Kommunenummer` via `Int64.Type` before text, so Hele landet becomes `0`, not `00`. Change it to `type text` directly in each new project.
- Desktop bumps `$schema` versions on save; a resulting `PBIR_SCHEMA_UNREACHABLE` warning is harmless.
