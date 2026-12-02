# Report Spec

## Report identity
- Report name: Nettopendling etter næring
- Semantic model: Nettopendling etter næring (new, Import, single table)
- Audience: Analysts and case officers in Telemark fylkeskommune / kommunene (planning documents, næringsanalyser)
- Primary purpose: Show, for a chosen kommune (or Telemark) and year, which næringer have net innpendling vs. net utpendling — the Power BI equivalent of "Figur 4.4. Nettopendling Nissedal fordelt på næring".
- Delivery target: Local PBIP in the repo first; publishing to a Fabric/Power BI workspace decided later.

## Semantic model binding
- Entry mode:          Local Model (created new as part of the build; currently "No Model")
- Model name:          Nettopendling etter næring
- connectionString:    byPath ../Nettopendling etter næring.SemanticModel

## Data source
- CSV produced by `Python/Queries/05_Mobilitet_og_infrastruktur/Pendling/nettopendling_etter_naering.py` (SSB tabell 13470).
- Published to: https://raw.githubusercontent.com/evensrii/Telemark/main/Data/05_Mobilitet%20og%20infrastruktur/Pendling/nettopendling_etter_naering.csv
  (not yet on GitHub — the script must run once before the model can refresh).
- Grain: one row per År × Kommune × Næring. 10 years (2016–2025) × 18 regions (Telemark + 17 kommuner, 2024-inndeling, sammenslåtte tidsserier) × 17 næringer = 3 060 rows.
- Columns: År (int), Kommunenummer (text), Kommune (text), NACE-kode (text), Næring (text), Næringsrekkefølge (int), Sysselsatte etter bosted (int), Sysselsatte etter arbeidssted (int), Nettopendling (int, = arbeidssted − bosted; positive = net innpendling).

## User decisions and constraints
- Scope: one page, one column chart as in the reference figure, filtered by year and kommune.
- Page count: 1
- Interactivity: navigation none (single page); slicers År (single select dropdown) and Kommune (single select dropdown); chart ↔ table cross-highlight.
- Design direction: close to the reference figure — single teal column colour, value labels on every column, columns sorted descending by Nettopendling.
- Publishing: not now.
- Tooling: Node + powerbi-report-author CLI available; Power BI Desktop (Microsoft Store) installed.
- Model edit permissions: new model, full control.
- Accessibility: alt text on chart and table; WCAG AA contrast.
- Data caveats: SSB replaces 1s and 2s with 0 or 3, so small kommuner/næringer are rounded; Telemark is fetched as its own aggregate, not summed from kommuner. Næring labels follow SSB's hovedgrupper (e.g. "Elektrisitet, vann og renovasjon"), which differ slightly from the labels in the reference figure.

## Narrative
- Core story: Which næringer does the kommune "import" workers to, and which does it "export" workers from?
- Audience promise: Pick a kommune and a year, read the net commuting per næring directly off the labelled columns.
- Key questions answered: Where is net innpendling largest? Where is net utpendling largest? What are the underlying bosted/arbeidssted numbers?

## Design identity
- Tone: Plain public-sector report figure (calm, neutral, print-friendly)
- Signature: single teal column series with a zero baseline and value labels, matching the reference figure

## Page plan
1. Nettopendling etter næring
   - Archetype: Analytical Canvas
   - Layout variant: A — hero chart left, supporting table right
   - Purpose: Net commuting by næring for the selected kommune/year
   - Visuals: column chart (Næring × Nettopendling, sorted descending, data labels); table (Næring, Sysselsatte etter bosted, Sysselsatte etter arbeidssted, Nettopendling)
   - Fields/measures: Nettopendling[Næring], [Nettopendling], [Sysselsatte etter bosted], [Sysselsatte etter arbeidssted]
   - Slicers/interactions: År (single select, saved at latest year 2025), Kommune (single select, saved at Telemark)

## Design system summary
- Theme name + base palette: base theme adapted; teal #3A9C94 as the only data colour, neutral greys for text/gridlines, white page.
- Color semantics: Nettopendling = teal in both chart and table header accent.
- Typography pairing: Segoe UI Semibold (title) + Segoe UI (body).
- Layout pattern: 12×12 grid on 1920×1080, 32 px margin, 24 px gutter.
- Accessibility commitments: alt text, data labels (no reliance on colour), AA contrast.

## Model requirements
- Table `Nettopendling`: Power Query `Csv.Document(Web.Contents(<raw GitHub URL>), [Delimiter=",", Encoding=65001])`, promoted headers, typed columns.
- Existing measures: none (new model).
- New measures: `Nettopendling`, `Sysselsatte etter bosted`, `Sysselsatte etter arbeidssted` (SUM of hidden columns named `... (antall)`), format #,##0; hidden `Diagramtittel` (dynamic chart title with selected kommune and year).
- New calculated columns: none.
- Relationship/sort requirements: Kommune sorted by Kommunenummer (Telemark "40" first); Næring sorted by Næringsrekkefølge (used in the table; the chart sorts by value). Hide Kommunenummer, NACE-kode, Næringsrekkefølge and raw numeric columns from report view.

## Canonical design contract

```yaml
Design Brief:
  generated_by: powerbi-report-cli
  contract_version: 1
  mode: greenfield
  design_identity:
    tone: "Plain public-sector report figure: calm, neutral, print-friendly"
    signature: "Single teal column series around a zero baseline with value labels on every column"
  archetype: Analytical
  navigation_model: none
  color_map:
    - measure: Nettopendling[Nettopendling]
      color: "#3A9C94"
      tint: "#DCEFED"
  pages:
    - name: Nettopendling etter næring
      role: landing
      archetype: Analytical
      layout_variant: A
      variant_rationale: "17 næringer with long names need a wide column chart; the supporting bosted/arbeidssted numbers fit a narrow 17-row table beside it."
      navigation: []
      page_background: "#FFFFFF"
      layout_summary: "Title left and two dropdown slicers right in the header row; column chart fills the left two thirds, detail table the right third."
      layout_contract:
        canvas:
          width: 1920
          height: 1080
          margin: 32
          gutter: 24
          snap: 8
        grid:
          columns: 12
          rows: 12
          regions:
            header:  [1, 1,  9,  2]
            filters: [9, 1, 13,  2]
            hero:    [1, 2,  9, 13]
            detail:  [9, 2, 13, 13]
        placements:
          - id: page_title
            region: header
            kind: textbox
            text: "Nettopendling fordelt på næring (sysselsatte etter arbeidssted minus etter bosted). Kilde: SSB tabell 13470"
            purpose: "Name the measure and source like the reference figure."
          - id: year_slicer
            region: filters
            kind: slicer
            field_bindings: Nettopendling[År]
            slicer_type: dropdown
            single_select: true
            default_selection: 2025
            slot: 1
            of: 2
          - id: kommune_slicer
            region: filters
            kind: slicer
            field_bindings: Nettopendling[Kommune]
            slicer_type: dropdown
            single_select: true
            default_selection: Telemark
            slot: 2
            of: 2
          - id: nettopendling_chart
            region: hero
            kind: columnChart
            purpose: "In which næringer does the selected kommune have net innpendling or net utpendling?"
            field_bindings: { Category: Nettopendling[Næring], Y: Nettopendling[Nettopendling] }
            sort_policy: value_desc
            color_strategy: measure_match
            data_labels: true
            x_axis_label_rotation: auto
            category_axis: { maxMarginFactor: 45, outerPadding: 300 }
            title: measure Nettopendling[Diagramtittel]
            alt_text: "Kolonnediagram som viser nettopendling per næring for valgt kommune og år, sortert fra størst innpendling til størst utpendling."
          - id: naering_table
            region: detail
            kind: pivotTable
            purpose: "What are the underlying numbers of sysselsatte etter bosted and arbeidssted per næring?"
            field_bindings: [Nettopendling[Næring], Nettopendling[Sysselsatte etter bosted], Nettopendling[Sysselsatte etter arbeidssted], Nettopendling[Nettopendling]]
            sort_policy: value_desc
            color_strategy: none
            alt_text: "Tabell med sysselsatte etter bosted, etter arbeidssted og nettopendling per næring."
        space_audit:
          content_cell_count: 132
          placed_cell_count: 132
          empty_cell_pct: 0
          unplaced_regions: []
          largest_region:
            name: hero
            pct_of_content: 67
          balance_rationale: "The column chart is the requested deliverable and needs width for 17 long category labels; the 4-column table still shows all 17 rows without scrolling."
  interaction_pattern:
    drill_targets: []
    cross_filter_rules: "chart -> table: Highlight; table -> chart: Highlight; slicers filter both"
  accessibility:
    alt_text_strategy: chart+structure
    contrast_notes: "Teal #3A9C94 on white is used for columns (non-text, 3:1+); labels and axis text use dark grey #252423."
  theme:
    base: references/design/assets/base.json adapted
    user_overrides: none
```

## Implementation notes
- Model changes: create the semantic model (single table, three measures, sort-by columns) via TMDL in `Nettopendling etter næring.SemanticModel`.
- PBIR/report authoring: `Nettopendling etter næring.Report` via powerbi-report-author CLI, one page.
- Validation: CLI validation, open in Power BI Desktop, refresh, screenshot; check Nissedal 2021 against the reference figure (Elektrisitet, vann og renovasjon +28, Industri −22).
- Desktop screenshot verification: required.
- Publishing boundary: no publishing.
- Risks: the CSV must be on GitHub before the model refreshes (run the Python script once). The År slicer is saved at 2025 and will not move to a new year automatically.
