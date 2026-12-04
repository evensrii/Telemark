"""Datawrapper helper for "Kunnskap om Telemark".

Creates, reads, changes and publishes Datawrapper visuals through the API (https://api.datawrapper.de/v3), with the
formatting rules in Datawrapper/Formateringsregler. Ported from the migration scripts in
Sandkasse/Datawrapper/Migrering (datawrapper_generelt.py, datawrapper_map.py, create_<type>.py, comment_extras.py).

Use it as a library (from a driver script in the scratchpad):
    sys.path.insert(0, r"<repo>/.claude/skills/datawrapper/scripts")
    import dw
    session = dw.get_session()
    chart_id = dw.create_chart(session, "line", "Data/01_Befolkning/....csv", "Andel ...",
                               query_script="Queries/01_Befolkning/....py")

or from the command line (python dw.py --help):
    python dw.py create line --csv "Data/..." --title "..." --query-script "Queries/..." --dry-run
    python dw.py get <id> | list --search ... | folders | data <id> | publish <id> | export <id> out.png ...

The token is DATAWRAPPER_CREATE_TOKEN in Python/token.env. Every API call is logged to
Python/Log/datawrapper_api_calls.log (LOG_FOLDER if set).
"""

import argparse
import json
import math
import os
import re
import sys
import uuid
from datetime import datetime
from urllib.parse import quote, unquote

import pandas as pd
import requests
from dotenv import load_dotenv

## Paths: this file is <repo>/.claude/skills/datawrapper/scripts/dw.py
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".."))
PYTHON_DIR = os.path.join(REPO, "Python")
RULES_DIR = os.path.join(REPO, "Datawrapper", "Formateringsregler")
SOURCES_CSV = os.path.join(RULES_DIR, "sources.csv")

API_BASE = "https://api.datawrapper.de/v3"
TEAM_NAME = "Team analyse"
RAW_BASE = "https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/"
ARIA_DESCRIPTION = "Graf utarbeidet av Telemark fylkeskommune"


####################################################################################################################
## Rules shared by all chart types (formatering_generelt.txt)
####################################################################################################################

## Palette: the 80 % shades from the county's color profile, OO3us colors first, then additional colors
## ordered for contrast
PALETTE = [
    "#337580",  # Vann
    "#c54564",  # Nype
    "#b7ad61",  # Korn
    "#676b9a",  # Blåveis
    "#c99251",  # Siv
    "#4caa81",  # Gress
    "#33afce",  # Himmel
    "#7b5881",  # Plomme
    "#a18965",  # Strand
    "#439ba3",  # Fjord
    "#ad8776",  # Bark
    "#599168",  # Gran
    "#498989",  # Hav
    "#8e8d81",  # Berg
    "#959595",  # Stein
]
## Grouped column/bar charts: Vann and Korn first, then the rest of the palette
GROUPED_PALETTE = ["#337580", "#b7ad61"] + [c for c in PALETTE if c not in ("#337580", "#b7ad61")]
## Stacked column/bar charts and donuts: five main colors first, then the rest of the palette
STACKED_MAIN_COLORS = ["#337580", "#b7ad61", "#c54564", "#c99251", "#676b9a"]
STACKED_PALETTE = STACKED_MAIN_COLORS + [c for c in PALETTE if c not in STACKED_MAIN_COLORS]

## Series/rows that represent the country or the county (styled differently per chart type)
COUNTRY_NAMES = ["Hele landet", "Norge", "Landet"]
COUNTY_NAMES = ["Telemark", "Fylket"]
## Column and stacked column charts: these x-axis labels are shown in bold
BOLD_LABEL_NAMES = ["Telemark", "Landet", "Hele landet", "Norge"]

## Data sources recognised in query scripts: URL domain -> name shown as "Kilde"
SOURCE_DOMAINS = {
    "ssb.no": "SSB",
    "nav.no": "NAV",
    "app-simapi-prod.azurewebsites.net": "IMDi",
    "imdi.no": "IMDi",
    "miljodirektoratet.no": "Miljødirektoratet",
    "norskeutslipp.no": "Miljødirektoratet",
    "nve.no": "NVE",
    "elhub.no": "Elhub",
    "fhi.no": "Helsedirektoratet",  # FHI data is credited to Helsedirektoratet (link: sources.csv)
    "udir.no": "Utdanningsdirektoratet",
    "barnehagefakta.no": "Utdanningsdirektoratet",
    "helsedirektoratet.no": "Helsedirektoratet",
    "nibio.no": "NIBIO",
    "brreg.no": "Brønnøysundregistrene",
    "vegvesen.no": "Statens vegvesen",
    "norges-bank.no": "Norges Bank",
    "entsoe.eu": "ENTSO-E",
    "vann-nett.no": "Vann-nett",
}


def is_share(text):
    return "andel" in str(text).lower()


def number_formats(values, title):
    """(value format, tooltip format). Shares ("Andel" in the title) get %; axis and value labels whole numbers
    (one decimal if all values are below 10), tooltips one decimal. Never two decimals. If all values are whole
    numbers (e.g. counts), whole numbers everywhere."""
    percent = "%" if is_share(title) else ""
    values = pd.to_numeric(values, errors="coerce").dropna().astype(float)
    if (values % 1 == 0).all():
        return "0,0" + percent, "0,0" + percent
    value_format = ("0.0" if values.abs().max() < 10 else "0,0") + percent
    return value_format, "0,0.0" + percent


def bold_label_changes(labels):
    """Bold x-axis labels, stored as Datawrapper stores an edit in "Check & Describe" (metadata.data.changes).
    labels: the first column of the CSV in CSV order; row 0 is the header, also when the chart transposes."""
    now = int(datetime.now().timestamp() * 1000)
    return [{"id": uuid.uuid4().hex[:10], "row": i + 1, "column": 0, "value": f"<b>{label}</b>",
             "previous": label, "time": now, "ignored": False}
            for i, label in enumerate(labels) if label in BOLD_LABEL_NAMES]


def sources_csv_links():
    links = {}
    with open(SOURCES_CSV, encoding="utf-8-sig") as f:
        for line in f:
            if "," in line:
                name, url = line.strip().split(",", 1)
                links[name.strip()] = url.strip()
    return links


def _source_from_text(text):
    for url in re.findall(r"https?://[^\s\"']+", text):
        domain = re.match(r"https?://([^/]+)", url).group(1)
        name = next((n for d, n in SOURCE_DOMAINS.items() if domain == d or domain.endswith("." + d)), None)
        if name is None:
            continue
        if name != "SSB":
            return name, ""
        table = re.search(r"/tables?/(\d{5})", url)
        if table:
            return name, f"https://www.ssb.no/statbank/table/{table.group(1)}"
        if "/table" in url:  # SSB table endpoint, but the number is set at runtime
            print(f"Note: SSB table number in {url} is set at runtime, using the general SSB link from sources.csv")
            return name, ""
    return None


def find_data_source(query_script):
    """(name, url) for "Kilde", deduced from the query script (path relative to Python/, e.g.
    "Queries/01_Befolkning/....py"). SSB links to the first table in the script. Without a direct link, the general
    link from sources.csv is used. If the script has no known URL, query files (.txt) it names are searched for in
    its topic folder (FHI scripts)."""
    if not query_script:
        print("Warning: no query script given, source left empty")
        return "", ""
    script_path = os.path.join(PYTHON_DIR, query_script)
    with open(script_path, encoding="utf-8") as f:
        code = f.read()
    source = _source_from_text(code)
    if source is None:
        queries_root = os.path.join(PYTHON_DIR, "Queries")
        relative = os.path.relpath(os.path.abspath(script_path), queries_root)
        search_root = os.path.join(queries_root, relative.split(os.sep)[0])
        for query_name in re.findall(r"[\"']([^\"']+\.txt)[\"']", code):
            query_name = os.path.basename(query_name)
            for root, _, files in os.walk(search_root):
                if query_name in files:
                    with open(os.path.join(root, query_name), encoding="utf-8") as f:
                        source = _source_from_text(f.read())
                    break
            if source is not None:
                break
    if source is None:
        print("Warning: no known data source found in the query script")
        return "", ""
    name, url = source
    if not url:
        url = sources_csv_links().get(name, "")
        if not url:
            print(f"Warning: no link for source '{name}' in sources.csv, source link left empty")
    return name, url


def general_metadata(csv_url, source_name, source_url):
    """Live data, source, alt text and footer (formatering_generelt.txt; the map rules use the same values)."""
    return {
        "data": {
            "upload-method": "external-data",
            "external-data": csv_url,
            "use-datawrapper-cdn": True,
        },
        "describe": {
            "source-name": source_name,
            "source-url": source_url,
            "aria-description": ARIA_DESCRIPTION,
        },
        "publish": {
            "blocks": {
                "get-the-data": True,
                "embed": True,
                "download-image": True,
                "download-pdf": False,
                "download-svg": False,
                "logo": {"enabled": False},
            },
            "autoDarkMode": True,
        },
    }


####################################################################################################################
## Data
####################################################################################################################

def csv_url(value):
    """Raw GitHub URL for a CSV given as a repo path ("Data/01_Befolkning/x.csv"), a GitHub URL or a raw URL."""
    value = str(value).strip().replace("\\", "/")
    if value.startswith("http"):
        if "/main/" not in value:
            return value
        path = value.split("/main/", 1)[1]
    else:
        path = os.path.relpath(os.path.abspath(os.path.join(REPO, value)), REPO).replace("\\", "/") \
            if os.path.isabs(value) else value.lstrip("./")
    return RAW_BASE + quote(unquote(path))


def read_csv(url):
    """Read the CSV as Datawrapper will (header names stripped). Columns stored as text with a decimal comma
    ("57,1") are read as numbers."""
    df = pd.read_csv(url)
    df.columns = [str(c).strip() for c in df.columns]
    for c in df.columns[1:]:
        if not pd.api.types.is_numeric_dtype(df[c]) and \
                df[c].dropna().astype(str).str.fullmatch(r"-?\d+(,\d+)?").all():
            df[c] = df[c].astype(str).str.replace(",", ".").astype(float)
    return df


####################################################################################################################
## Chart types. Each builder returns (Datawrapper type, metadata without the general part, info dict)
####################################################################################################################

## ---- Line charts (formatering_line.txt) ----
REFERENCE_COLOR = "#7b7b7a"  # Stein, grey reference lines
REFERENCE_LINES = {name: "style1" for name in COUNTRY_NAMES}  # dotted
REFERENCE_LINES.update({name: "style3" for name in COUNTY_NAMES})  # long dashes


def nice_step(data_range):
    """A round number (1, 2 or 5 x 10^n) close to a fifth of the data range."""
    raw = data_range / 5
    magnitude = 10 ** math.floor(math.log10(raw))
    return min((m * magnitude for m in (1, 2, 5, 10)), key=lambda c: abs(math.log10(c / raw)))


def y_axis_range(values, share):
    """Line chart y-axis: 10 % padding, rounded to the step, min span 20 % of the largest value, never below 0
    (unless negative data), never above 100 for shares."""
    values = pd.to_numeric(values, errors="coerce").dropna()
    low, high = values.min(), values.max()
    min_span = 0.2 * max(abs(low), abs(high)) or 1
    if high - low < min_span:
        middle = (low + high) / 2
        low, high = middle - min_span / 2, middle + min_span / 2
    data_range = high - low
    step = nice_step(data_range)
    y_min = math.floor((low - data_range * 0.1) / step) * step
    y_max = math.ceil((high + data_range * 0.1) / step) * step
    if values.min() >= 0:
        y_min = max(0, y_min)
    if share and values.max() <= 100:  # not for indices (e.g. 2012 = 100) that go above 100
        y_max = min(100, y_max)
    return round(y_min, 10), round(y_max, 10)


def build_line(df, title, highlight=None, area_fill=False, **_):
    series = list(df.columns[1:])
    reference = [s for s in series if s in REFERENCE_LINES]
    ordinary = [s for s in series if s not in REFERENCE_LINES]
    if len(ordinary) > len(PALETTE):
        print(f"Warning: more than {len(PALETTE)} ordinary series, colors are reused")
    values = df[series].stack()
    y_format, tooltip_format = number_formats(values, title)
    y_min, y_max = y_axis_range(values, is_share(title))

    color_map = {name: PALETTE[i % len(PALETTE)] for i, name in enumerate(ordinary)}
    color_map.update({name: REFERENCE_COLOR for name in reference})

    use_symbols = len(ordinary) <= 4  # no symbols with 5 ordinary series or more
    use_legend = len(series) > 6  # legend instead of series labels with more than 6 series in total
    reference_in_legend = len(ordinary) >= 3
    lines = {}
    for name in series:
        is_ref = name in REFERENCE_LINES
        in_legend = use_legend or (is_ref and reference_in_legend)
        lines[name] = {
            "symbols": {"enabled": use_symbols and not is_ref, "on": "both", "size": 4.5},
            "valueLabels": {"enabled": True},
            "colorKey": in_legend,
            "directLabel": not in_legend,
        }
        if is_ref:
            lines[name]["dash"] = REFERENCE_LINES[name]

    visualize = {
        "color-category": {"map": color_map},
        "variate-colors": False,
        "label-colors": True,
        "value-label-colors": True,
        "lines": lines,
        "x-grid": "off",
        "y-grid": "on",
        "x-grid-format": "YYYY",
        "y-grid-format": y_format,
        "tooltip-number-format": tooltip_format,
        "y-grid-labels": "auto",
        "y-grid-label-align": "left",
        "y-grid-subdivide": True,
        "scale-y": "linear",
        "custom-range-y": [y_min, y_max],
        "interpolation": "linear",
        "show-tooltips": True,
        "connector-lines": True,
        "label-margin": 0,
        "plotHeightMode": "ratio",
        "plotHeightRatio": 0.6,
    }

    ## Optional: highlighted period (grey band with a text), e.g. highlight=(2020, 2023, "Vestfold og Telemark")
    if highlight:
        start, end, label = highlight
        visualize["range-annotations"] = [{
            "id": uuid.uuid4().hex[:10], "type": "x", "display": "range", "color": "#888", "opacity": 10,
            "strokeType": "solid", "strokeWidth": 1, "pattern": {"gap": 3, "type": "solid", "width": 3},
            "position": {"x0": f"{start}/01/01 00:00", "x1": f"{end}/01/01 00:00", "y0": "0", "y1": "0",
                         "yAxis": "y"},
            "showMobile": True, "showDesktop": True,
        }]
        visualize["text-annotations"] = [{
            "id": uuid.uuid4().hex[:10], "text": label, "align": "tl", "size": 14, "bold": False, "italic": False,
            "underline": False, "bg": False, "dx": 0, "dy": 0,
            "position": {"x": f"{start}/01/01 14:00", "y": str(y_max)},
            "connectorLine": {"enabled": False}, "showMobile": True, "showDesktop": True, "mobileFallback": True,
        }]

    ## Optional: area fill below each line (no symbols/value labels, legend); series with only scattered single
    ## values are drawn as dots in the color of the line they belong to (a shared word in the name)
    if area_fill:
        point_series = [s for s in series
                        if not (df[s].notna() & df[s].shift(1).notna()).any() and df[s].notna().any()]
        line_series = [s for s in series if s not in point_series]
        for p in point_series:
            words = set(re.findall(r"\w+", p))
            owner = next((s for s in line_series if words & set(re.findall(r"\w+", s))), None)
            if owner:
                color_map[p] = color_map[owner]
        visualize["color-category"] = {"map": color_map}
        visualize["custom-area-fills"] = [{
            "id": uuid.uuid4().hex[:10], "from": name, "to": "--zero-baseline--", "color": color_map[name],
            "opacity": 0.3, "colorNegative": "#F76454", "interpolation": "linear", "useMixedColors": False,
        } for name in line_series]
        visualize["lines"] = {
            name: {"symbols": {"enabled": name in point_series, "on": "every", "size": 6},
                   "valueLabels": {"enabled": False}, "colorKey": name in line_series, "directLabel": False}
            for name in series
        }

    info = {"series": ordinary, "reference lines": reference, "y-axis": [y_min, y_max], "format": y_format,
            "tooltip": tooltip_format, "symbols": use_symbols, "legend": use_legend}
    return "d3-lines", {"visualize": visualize}, info


## ---- Column charts (formatering_column.txt) ----
def build_column(df, title, **_):
    label_col, value_col = df.columns[0], df.columns[1]
    if len(df.columns) > 2:
        print(f"Warning: {len(df.columns) - 1} value columns, only '{value_col}' is shown "
              "(use column_grouped or column_stacked)")
    labels = df[label_col].astype(str).str.strip()
    value_format, tooltip_format = number_formats(df[value_col], title)
    color_map = {label: "#b7ad61" for label in labels if label in COUNTRY_NAMES}  # Korn
    color_map.update({label: "#c54564" for label in labels if label in COUNTY_NAMES})  # Nype
    changes = bold_label_changes(labels)
    color_map.update({c["value"]: color_map[c["previous"]] for c in changes if c["previous"] in color_map})
    metadata = {
        "data": {"changes": changes},
        "axes": {"column": value_col},
        "visualize": {
            "base-color": "#337580",
            "color-by-column": True,
            "color-category": {"map": color_map, "excludeFromKey": list(color_map)},
            "show-color-key": True,
            "label-colors": False,
            "value-label-colors": True,
            "negativeColor": {"enabled": False},
            "valueLabels": {"enabled": True, "show": "always", "placement": "outside", "format": value_format,
                            "preventOverlap": True},
            "y-grid": "on",
            "grid-lines": "show",
            "x-grid": "off",
            "y-grid-format": value_format,
            "tooltip-number-format": tooltip_format,
            "y-grid-labels": "auto",
            "y-grid-label-align": "left",
            "scale-y": "linear",
            "custom-range": ["", ""],
            "custom-ticks": "",
            "rotate-labels": "auto",
            "bar-padding": 60,
            "sort-values": False,
            "reverse-order": False,
            "show-tooltips": True,
            "plotHeightMode": "ratio",
            "plotHeightRatio": 0.5,
        },
    }
    info = {"value column": value_col, "colored": color_map, "bold": [c["previous"] for c in changes],
            "format": value_format, "tooltip": tooltip_format}
    return "column-chart", metadata, info


## ---- Grouped column charts (formatering_column_grouped.txt) ----
def build_column_grouped(df, title, **_):
    series = list(df.columns[1:])
    value_format, tooltip_format = number_formats(df[series].stack(), title)
    color_map = {name: GROUPED_PALETTE[i % len(GROUPED_PALETTE)] for i, name in enumerate(series)}
    metadata = {
        "data": {"transpose": True},
        "visualize": {
            "color-by-column": True,
            "color-category": {"map": color_map},
            "color-key": True,
            "label-colors": False,
            "value-label-colors": True,
            "negativeColor": {"enabled": False},
            "valueLabels": {"enabled": True, "show": "always", "placement": "outside", "format": value_format,
                            "preventOverlap": True},
            "y-grid": "on",
            "grid-lines": "show",
            "x-grid": "off",
            "y-grid-format": value_format,
            "tooltip-number-format": tooltip_format,
            "y-grid-labels": "auto",
            "y-grid-label-align": "left",
            "scale-y": "linear",
            "custom-range": ["", ""],
            "custom-ticks": "",
            "rotate-labels": "auto",
            "bar-padding": 60,
            "series-padding": 60,
            "sort-values": False,
            "reverse-order": False,
            "show-tooltips": True,
            "plotHeightMode": "ratio",
            "plotHeightRatio": 0.5,
        },
    }
    return "grouped-column-chart", metadata, {"colors": color_map, "format": value_format, "tooltip": tooltip_format}


def _stack_percentages(df, segments):
    row_sums = df[segments].sum(axis=1)
    return bool(row_sums.between(98, 102).all()), list(row_sums.round(1))


## ---- Stacked column charts (formatering_column_stacked.txt) ----
HOVER_NOTE = "Hold musepekeren over for å se andelen."


def build_column_stacked(df, title, **_):
    category_col = df.columns[0]
    segments = list(df.columns[1:])
    stack_pct, row_sums = _stack_percentages(df, segments)
    value_format, tooltip_format = number_formats(df[segments].stack(), title)
    color_map = {name: STACKED_PALETTE[i % len(STACKED_PALETTE)] for i, name in enumerate(segments)}
    hover = len(df) > 6
    changes = bold_label_changes(df[category_col].astype(str).str.strip())
    metadata = {
        "data": {"transpose": True, "changes": changes},
        "visualize": {
            "color-by-column": True,
            "color-category": {"map": color_map},
            "label-colors": True,
            "value-label-colors": True,
            "negativeColor": {"enabled": False},
            "normalize": stack_pct,
            "totalsLabels": not stack_pct,
            "connect-bars": False,
            "category": "direct",
            "categoryLabels": {"enabled": True, "position": "direct"},
            "show-color-key": False,
            "label-space": 30,
            "connector-lines": True,
            "valueLabels": {"enabled": True, "show": "hover" if hover else "always", "placement": "outside",
                            "format": value_format, "preventOverlap": True},
            "y-grid": "on",
            "grid-lines": "show",
            "x-grid": "off",
            "y-grid-format": "0",
            "tooltip-number-format": tooltip_format,
            "y-grid-labels": "off",
            "yAxisLabels": {"enabled": False, "alignment": "left", "placement": "outside"},
            "y-grid-label-align": "left",
            "scale-y": "linear",
            "custom-range": ["", ""],
            "custom-ticks": "",
            "rotate-labels": "auto",
            "bar-padding": 60,
            "sort-values": False,
            "reverse-order": False,
            "show-tooltips": True,
            "plotHeightMode": "ratio",
            "plotHeightRatio": 0.7,
        },
    }
    info = {"colors": color_map, "row sums": row_sums, "stack percentages": stack_pct,
            "value labels": "hover" if hover else "always", "bold": [c["previous"] for c in changes],
            "format": value_format, "description_note": HOVER_NOTE if hover else ""}
    return "stacked-column-chart", metadata, info


## ---- Bar charts (formatering_bar.txt) ----
def build_bar(df, title, **_):
    value_col = df.columns[1]
    if len(df.columns) > 2:
        print(f"Warning: {len(df.columns) - 1} value columns, only '{value_col}' is shown "
              "(use bar_grouped or bar_stacked)")
    value_format, _ = number_formats(df[value_col], title)
    metadata = {
        "data": {"transpose": False},
        "visualize": {
            "base-color": "#337580",
            "color-by-column": False,
            "label-colors": False,
            "value-label-colors": True,
            "negativeColor": {"enabled": False},
            "show-group-labels": True,
            "show-category-labels": True,
            "label-alignment": "right",
            "show-value-labels": True,
            "value-label-alignment": "right",
            "value-label-format": value_format,
            "force-grid": False,
            "custom-range": ["", ""],
            "thick": True,
            "background": False,
            "rules": False,
            "sort-bars": False,
            "reverse-order": False,
        },
    }
    return "d3-bars", metadata, {"value column": value_col, "bars": len(df), "format": value_format}


## ---- Grouped bar charts (formatering_bar_grouped.txt) ----
def build_bar_grouped(df, title, **_):
    series = list(df.columns[1:])
    value_format, _ = number_formats(df[series].stack(), title)
    color_map = {name: GROUPED_PALETTE[i % len(GROUPED_PALETTE)] for i, name in enumerate(series)}
    metadata = {
        "data": {"transpose": False},
        "visualize": {
            "color-by-column": True,
            "color-category": {"map": color_map},
            "show-color-key": True,
            "show-group-labels": True,
            "label-alignment": "right",
            "show-value-labels": True,
            "value-label-visibility": "always",
            "value-label-alignment": "right",
            "value-label-format": value_format,
            "force-grid": True,
            "tick-position": "bottom",
            "custom-range": ["", ""],
            "custom-grid-lines": "",
            "thick": False,
            "rules": False,
            "background": False,
            "block-labels": False,
            "sort-bars": False,
            "reverse-order": False,
            "group-by-column": False,
            "negativeColor": {"enabled": False},
        },
    }
    return "d3-bars-grouped", metadata, {"colors": color_map, "format": value_format}


## ---- Stacked bar charts (formatering_bar_stacked.txt) ----
def build_bar_stacked(df, title, **_):
    segments = list(df.columns[1:])
    stack_pct, row_sums = _stack_percentages(df, segments)
    value_format, _ = number_formats(df[segments].stack(), title)
    color_map = {name: STACKED_PALETTE[i % len(STACKED_PALETTE)] for i, name in enumerate(segments)}
    metadata = {
        "data": {"transpose": False},
        "visualize": {
            "color-by-column": True,
            "color-category": {"map": color_map},
            "label-colors": False,
            "value-label-colors": True,
            "negativeColor": {"enabled": False},
            "stack-percentages": stack_pct,
            "totals-labels": not stack_pct,
            "totals-labels-position": "after",
            "show-color-key": True,
            "show-group-labels": True,
            "label-alignment": "right",
            "show-value-labels": True,
            "value-label-visibility": "always",
            "value-label-mode": "left",
            "value-label-alignment": "left",
            "value-label-format": value_format,
            "force-grid": False,
            "custom-range": ["", ""],
            "thick": True,
            "background": True,
            "rules": False,
            "space-between-cols": 10,
            "sort-bars": False,
            "reverse-order": False,
            "group-by-column": False,
            "plotHeightMode": "fixed",
            "plotHeightFixed": 300,
        },
    }
    info = {"colors": color_map, "row sums": row_sums, "stack percentages": stack_pct, "format": value_format}
    return "d3-bars-stacked", metadata, info


## ---- Donut charts (formatering_donut.txt) ----
def build_donut(df, title, **_):
    label_col, value_col = df.columns[0], df.columns[1]
    slices = list(df[label_col])
    _, tooltip_format = number_formats(df[value_col], title)
    color_map = {name: STACKED_PALETTE[i % len(STACKED_PALETTE)] for i, name in enumerate(slices)}
    metadata = {
        "data": {"transpose": False},
        "axes": {"labels": label_col},
        "visualize": {
            "color-category": {"map": color_map},
            "donut_hole_size": 50,
            "pie_size": {"inside_labels": 75, "outside_labels": 50},
            "inside_labels": {"enabled": True},
            "outside_labels": {"enabled": False, "edge": False, "color": False},
            "label_text_slices": True,
            "label_values_slices": True,
            "show_percent": True,
            "value-label-format": "0%",
            "donut_center_label": {"type": "total", "enabled": False},
            "color_key": {"enabled": True, "position": "top", "stack": False, "label_values": False},
            "slice_order": "original",
            "group": {"num_slices": len(slices)},
            "connector-lines": True,
            "show-tooltips": True,
            "tooltip-number-format": tooltip_format,
            "dark-mode-invert": True,
        },
    }
    return "d3-donuts", metadata, {"colors": color_map, "tooltip": tooltip_format}


## ---- Tables: no table rules yet; only the general rules (source, footer, language, live data) ----
def build_table(df, title, **_):
    print("Note: no formatting rules for tables yet (Datawrapper/Formateringsregler); only the general rules apply")
    return "tables", {}, {"columns": list(df.columns)}


## ---- Maps (formatering_map.txt; formatering_generelt.txt does not apply, but its footer/source values match) ----
MAP_STEP_COLORS = {
    5: ["#f6efd5", "#f0e1bd", "#e0c58e", "#d4b67c", "#c7a869"],
    3: ["#f0e1bd", "#e0c58e", "#c7a869"],
    2: ["#f0e1bd", "#d4b67c"],
}
BASEMAP_URL = RAW_BASE + "Kart/Kartfiler/Datawrapper_kommuner_Telemark.json"
MAP_LABEL_COLUMN = "Label+Value"
MAP_YEAR_COLUMN = "Data_fra_aar"


def column_name_to_variable(name):
    """Datawrapper's variable name for a column (for tooltip templates), e.g. "Forsørgerevne (2026)" ->
    "forsrgerevne_2026"."""
    name = re.sub(r"\s+", "_", str(name).lower())
    name = re.sub(r"[^\w-]+", "", name, flags=re.ASCII)
    name = re.sub(r"__+", "_", name.replace("-", "_")).strip("_")
    name = re.sub(r"^(\d)", r"_\1", name)
    return re.sub(r"^(and|or|in|true|false)$", r"\1_", name)


def map_step_colors(num_steps):
    """Fixed colors for 5, 3 and 2 steps; other numbers evenly spread along the 5-color scale."""
    if num_steps in MAP_STEP_COLORS:
        return MAP_STEP_COLORS[num_steps]
    scale = MAP_STEP_COLORS[5]
    rgb = [tuple(int(c[i:i + 2], 16) for i in (1, 3, 5)) for c in scale]
    result = []
    for k in range(num_steps):
        t = k / (num_steps - 1) * (len(rgb) - 1)
        i = min(int(t), len(rgb) - 2)
        f = t - i
        result.append("#" + "".join(f"{round(a + (b - a) * f):02x}" for a, b in zip(rgb[i], rgb[i + 1])))
    return result


def build_map(df, title, num_steps=5, share=None, decimals=None, stops="equidistant", colors=None, **_):
    key_col = df.columns[0]
    if MAP_LABEL_COLUMN not in df.columns:
        raise ValueError(f"The map CSV has no '{MAP_LABEL_COLUMN}' column. Add the map columns in the query script "
                         "with Helper_scripts/datawrapper_functions.py (add_map_label_columns) first.")
    value_col = next(c for c in df.columns[1:] if c not in ("Label", MAP_LABEL_COLUMN, MAP_YEAR_COLUMN))
    has_year = MAP_YEAR_COLUMN in df.columns
    if share is None:
        share = is_share(value_col) or is_share(title)
    value_var = column_name_to_variable(value_col)
    max_value = pd.to_numeric(df[value_col], errors="coerce").max()
    if decimals is None:
        legend_format = "0%" if share else ("0,0.[0]" if max_value <= 10 else "0,0")
        tooltip_number = "0.0" if share else "0.[0]"
    else:
        legend_format = (("0" if decimals == 0 else "0.0") + "%") if share else ("0,0" if decimals == 0 else "0,0.0")
        tooltip_number = "0" if decimals == 0 else "0.0"
    tooltip_body = f'{{{{ FORMAT({value_var}, "{tooltip_number}") }}}}' + (" %" if share else "")
    if has_year:
        tooltip_title = f"{{{{ {column_name_to_variable(key_col)} }}}} ({{{{ {column_name_to_variable(MAP_YEAR_COLUMN)} }}}})"
    else:
        tooltip_title = "%REGION_NAME%"
    colors = colors or map_step_colors(num_steps)
    color_stops = [{"color": c, "position": round(i / (len(colors) - 1), 4)} for i, c in enumerate(colors)]

    metadata = {
        "data": {"transpose": False},
        "axes": {"keys": key_col, "values": value_col, "labels": MAP_LABEL_COLUMN},
        "visualize": {
            "basemap": "custom_upload",
            "basemapFilename": "Kommuner_Telemark-S_topo.json",
            "basemapRegions": "Kommuner-S",
            "basemapProjection": "geoAzimuthalEqualArea",
            "basemapShowExtraOptions": True,
            "map-key-attr": "name",
            "map-type-set": True,
            "chart-type-set": True,
            "mapView": "full",
            "mapViewCropPadding": 10,
            "map-padding": 0,
            "map-align": "center",
            "max-map-height": 650,
            "hide-empty-regions": False,
            "hide-region-borders": False,
            "zoomable": True,
            "zoom-button-pos": "br",
            "miniMap": {"enabled": True, "type": "region", "position": "bottom-left", "size": 120,
                        "offsetX": 1, "offsetY": 1, "innerBorders": True},
            "colorscale": {"mode": "discrete", "stops": stops, "interpolation": "equidistant",
                           "stopCount": num_steps, "colors": color_stops, "palette": 1, "rangeMin": "",
                           "rangeMax": "", "rangeCenter": "", "map": {}},
            "labels": {"enabled": True, "type": "column", "max": 34},
            "min-label-zoom": 1,
            "avoid-label-overlap": False,
            "legends": {"color": {"enabled": True, "position": "inside-right-top", "orientation": "vertical",
                                  "labels": "ranges", "labelFormat": legend_format, "titleEnabled": False,
                                  "title": value_col, "size": 300, "reverse": False, "interactive": True,
                                  "offsetX": 0, "offsetY": 0}},
            "tooltip": {"enabled": True, "sticky": True, "title": tooltip_title, "body": tooltip_body},
            "patterns": {"enabled": False},
            "dark-mode-invert": True,
        },
    }
    if has_year:
        metadata["data"]["column-format"] = {MAP_YEAR_COLUMN: {"type": "text"}}
    info = {"regions": f"{len(df)} rows from '{key_col}'", "value column": value_col, "share": share,
            "steps": num_steps, "colors": colors, "legend format": legend_format,
            "tooltip": [tooltip_title, tooltip_body]}
    return "d3-maps-choropleth", metadata, info


BUILDERS = {
    "line": build_line,
    "column": build_column,
    "column_grouped": build_column_grouped,
    "column_stacked": build_column_stacked,
    "bar": build_bar,
    "bar_grouped": build_bar_grouped,
    "bar_stacked": build_bar_stacked,
    "donut": build_donut,  # pies are made as donuts
    "table": build_table,
    "map": build_map,
}


def _deep_merge(base, extra):
    for key, value in extra.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value
    return base


####################################################################################################################
## API
####################################################################################################################

def _log_path():
    log_folder = os.environ.get("LOG_FOLDER") or os.path.join(PYTHON_DIR, "Log")
    return os.path.join(log_folder, "datawrapper_api_calls.log")


def _log_api_call(response, *args, **kwargs):
    if not response.request.url.startswith(API_BASE):
        return
    path = _log_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"{datetime.now().isoformat(timespec='seconds')}\t{response.request.method}\t"
                f"{response.request.url[len(API_BASE):]}\t{response.status_code}\n")


def _raise_for_status(response, *args, **kwargs):
    if response.request.url.startswith(API_BASE) and response.status_code >= 400:
        raise requests.HTTPError(f"{response.status_code} {response.request.method} "
                                 f"{response.request.url[len(API_BASE):]}: {response.text[:500]}", response=response)


def get_session():
    env_file = os.path.join(PYTHON_DIR, "token.env")
    if not os.path.exists(env_file):
        raise ValueError(f"token.env not found: {env_file}")
    load_dotenv(env_file)
    token = os.getenv("DATAWRAPPER_CREATE_TOKEN")
    if not token:
        raise ValueError("DATAWRAPPER_CREATE_TOKEN not found in token.env")
    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {token}"})
    session.hooks["response"].extend([_log_api_call, _raise_for_status])
    return session


def get_team_id(session):
    teams = session.get(f"{API_BASE}/teams").json().get("list", [])
    team_id = next((t["id"] for t in teams if t["name"] == TEAM_NAME), None)
    if team_id is None:
        raise ValueError(f"Team '{TEAM_NAME}' not found.")
    return team_id


def get_chart(session, chart_id):
    return session.get(f"{API_BASE}/charts/{chart_id}").json()


def get_chart_data(session, chart_id):
    return session.get(f"{API_BASE}/charts/{chart_id}/data").content.decode("utf-8")


def list_charts(session, search=None, folder_id=None, limit=None):
    """All charts in the team (paginated), newest change first."""
    params = {"teamId": get_team_id(session), "orderBy": "lastModifiedAt", "order": "DESC", "limit": 100}
    if search:
        params["search"] = search
    if folder_id is not None:
        params["folderId"] = folder_id
    charts, offset = [], 0
    while True:
        result = session.get(f"{API_BASE}/charts", params={**params, "offset": offset}).json()
        page = result.get("list", [])
        charts.extend(page)
        offset += len(page)
        if not page or offset >= result.get("total", 0) or (limit and len(charts) >= limit):
            return charts[:limit] if limit else charts


def get_folders(session):
    return session.get(f"{API_BASE}/folders").json()


def patch_chart(session, chart_id, body):
    """Partial update: only the keys in body change (metadata is merged by Datawrapper)."""
    return session.patch(f"{API_BASE}/charts/{chart_id}", json=body).json()


def refresh_data(session, chart_id):
    session.post(f"{API_BASE}/charts/{chart_id}/data/refresh")


def move_chart(session, chart_id, folder_id):
    patch_chart(session, chart_id, {"folderId": int(folder_id)})


def copy_chart(session, chart_id, title=None, folder_id=None):
    new = session.post(f"{API_BASE}/charts/{chart_id}/copy").json()
    body = {}
    if title:
        body["title"] = title
    if folder_id is not None:
        body["folderId"] = int(folder_id)
    if body:
        patch_chart(session, new["id"], body)
    return new["id"]


def publish_chart(session, chart_id):
    """Publish (or republish). Returns (public url, responsive embed code)."""
    session.post(f"{API_BASE}/charts/{chart_id}/publish")
    chart = get_chart(session, chart_id)
    embed = chart.get("metadata", {}).get("publish", {}).get("embed-codes", {})
    return chart.get("publicUrl"), embed.get("embed-method-responsive") or embed.get("embed-method-iframe")


def export_png(session, chart_id, out_path, width=None, plain=False, zoom=2):
    """PNG of the chart (also works for unpublished charts; height=auto avoids empty space)."""
    params = {"unit": "px", "mode": "rgb", "plain": str(plain).lower(), "zoom": zoom, "height": "auto"}
    if width:
        params["width"] = width
    response = session.get(f"{API_BASE}/charts/{chart_id}/export/png", params=params, headers={"Accept": "*/*"})
    with open(out_path, "wb") as f:
        f.write(response.content)
    return out_path


def edit_url(chart_id):
    return f"https://app.datawrapper.de/chart/{chart_id}/visualize"


def create_chart(session, kind, csv, title, chart_id=None, query_script=None, source=None, description="",
                 folder_id=None, publish=False, data=None, dry_run=False, **options):
    """Create (chart_id=None) or update a chart/map formatted after Datawrapper/Formateringsregler.

    kind:          line, column, column_grouped, column_stacked, bar, bar_grouped, bar_stacked, donut, table, map
    csv:           repo path ("Data/...csv") or URL of the CSV; linked live (external data)
    query_script:  query script relative to Python/ (for "Kilde"), or None
    source:        (name, url) instead of deducing it from query_script
    description:   subtitle below the title (metadata.describe.intro)
    folder_id:     Datawrapper folder (on create, or to move an existing chart)
    publish:       publish afterwards (live data only refreshes automatically after the first publish)
    data:          DataFrame to upload into the chart instead of linking the CSV live (static data)
    dry_run:       build and print the settings, no API calls
    options:       line: highlight=(start, end, label), area_fill=True
                   map:  num_steps=5, share=None, decimals=None, stops="equidistant"|"quantiles", colors=None,
                         download_data=True
    Returns the chart id (None on dry run).
    """
    if kind not in BUILDERS:
        raise ValueError(f"Unknown kind '{kind}'. Use one of: {', '.join(BUILDERS)}")
    url = csv_url(csv)
    source_name, source_url = source or find_data_source(query_script)
    df = data.copy() if data is not None else read_csv(url)
    df.columns = [str(c).strip() for c in df.columns]
    dw_type, type_metadata, info = BUILDERS[kind](df, title, **options)

    metadata = _deep_merge(general_metadata(url, source_name, source_url), type_metadata)
    if data is not None:
        metadata["data"]["upload-method"] = "copy"
        metadata["data"].pop("external-data", None)
    if kind == "map" and options.get("download_data") is False:
        metadata["publish"]["blocks"]["get-the-data"] = False
    intro = " ".join(t for t in [description.strip(), info.pop("description_note", "")] if t)
    metadata["describe"]["intro"] = intro

    print(f"Type: {dw_type} ({kind}), title: {title}")
    print(f"CSV: {url}")
    print(f"Source: {source_name or '(none)'} {source_url}")
    for key, value in info.items():
        print(f"  {key}: {value}")
    if dry_run:
        print(json.dumps({"type": dw_type, "metadata": metadata}, ensure_ascii=False, indent=2))
        return None

    if chart_id is None:
        body = {"title": title, "type": dw_type, "organizationId": get_team_id(session)}
        if folder_id is not None:
            body["folderId"] = int(folder_id)
        chart_id = session.post(f"{API_BASE}/charts", json=body).json()["id"]
        print(f"Created {chart_id}")
    else:
        print(f"Updating {chart_id}")
        if folder_id is not None:
            move_chart(session, chart_id, folder_id)

    if kind == "map":  # the custom basemap must be uploaded to every map, or the map is empty
        basemap = requests.get(BASEMAP_URL)
        basemap.raise_for_status()
        session.put(f"{API_BASE}/charts/{chart_id}/assets/{chart_id}.map.json", data=basemap.content,
                    headers={"Content-Type": "application/json"})
        print("Uploaded basemap")

    patch_chart(session, chart_id, {"title": title, "type": dw_type, "language": "nb-NO", "theme": "datawrapper",
                                    "metadata": metadata})
    print("Applied formatting")
    if data is not None:
        session.put(f"{API_BASE}/charts/{chart_id}/data", data=df.to_csv(index=False).encode("utf-8"),
                    headers={"Content-Type": "text/csv"})
        print("Uploaded data into the chart (static)")
    else:
        refresh_data(session, chart_id)
        print("Fetched the data from the CSV")

    if publish:
        public_url, embed = publish_chart(session, chart_id)
        print(f"Published: {public_url}")
    print(f"Edit: {edit_url(chart_id)}")
    return chart_id


####################################################################################################################
## Command line
####################################################################################################################

def _summary(chart):
    md = chart.get("metadata", {})
    return {
        "id": chart.get("id"),
        "title": chart.get("title"),
        "type": chart.get("type"),
        "folderId": chart.get("folderId"),
        "published": bool(chart.get("publishedAt")),
        "publicUrl": chart.get("publicUrl"),
        "lastModifiedAt": chart.get("lastModifiedAt"),
        "data": {k: md.get("data", {}).get(k) for k in ("upload-method", "external-data", "transpose")},
        "source": [md.get("describe", {}).get("source-name"), md.get("describe", {}).get("source-url")],
        "intro": md.get("describe", {}).get("intro"),
        "edit": edit_url(chart.get("id")),
    }


def _print_folders(node, indent=0):
    if isinstance(node, list):
        for item in node:
            _print_folders(item, indent)
        return
    if not isinstance(node, dict):
        return
    label = node.get("name") or node.get("type") or ""
    charts = node.get("charts")
    n = len(charts) if isinstance(charts, list) else ""
    print(f"{'  ' * indent}{node.get('id', '')}\t{label}\t{n}")
    for child in node.get("folders", []) or []:
        _print_folders(child, indent + 1)


def main(argv=None):
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    p = argparse.ArgumentParser(description="Datawrapper helper for Kunnskap om Telemark")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("me", help="check the token")
    s = sub.add_parser("list", help="list the team's charts")
    s.add_argument("--search")
    s.add_argument("--folder", type=int)
    s.add_argument("--limit", type=int, default=50)
    sub.add_parser("folders", help="folder tree (id, name, number of charts)")
    s = sub.add_parser("get", help="summary of a chart (--full: all metadata as JSON)")
    s.add_argument("id")
    s.add_argument("--full", action="store_true")
    s.add_argument("--out", help="write the JSON to this file (UTF-8) instead of printing it")
    s = sub.add_parser("data", help="the chart's data as CSV")
    s.add_argument("id")

    s = sub.add_parser("create", help="create (or with --chart-id update) a formatted chart/map")
    s.add_argument("kind", choices=list(BUILDERS))
    s.add_argument("--csv", required=True, help="repo path (Data/...csv) or URL")
    s.add_argument("--title", required=True)
    s.add_argument("--query-script", help="relative to Python/, e.g. Queries/01_Befolkning/x.py")
    s.add_argument("--source-name")
    s.add_argument("--source-url", default="")
    s.add_argument("--description", default="")
    s.add_argument("--chart-id")
    s.add_argument("--folder", type=int)
    s.add_argument("--steps", type=int, default=5, help="map: number of color steps")
    s.add_argument("--quantiles", action="store_true", help="map: quantile steps instead of equal width")
    s.add_argument("--highlight", help='line: "2020,2023,Vestfold og Telemark"')
    s.add_argument("--area-fill", action="store_true", help="line: fill below each line")
    s.add_argument("--publish", action="store_true")
    s.add_argument("--dry-run", action="store_true")

    s = sub.add_parser("patch", help="partial update from a JSON file, e.g. {\"metadata\": {\"describe\": {...}}}")
    s.add_argument("id")
    s.add_argument("json_file")
    s = sub.add_parser("refresh", help="fetch the external data now")
    s.add_argument("id")
    s = sub.add_parser("publish", help="publish/republish; prints the public URL and embed code")
    s.add_argument("id")
    s = sub.add_parser("export", help="PNG export")
    s.add_argument("id")
    s.add_argument("out")
    s.add_argument("--width", type=int)
    s.add_argument("--plain", action="store_true", help="without header and footer")
    s = sub.add_parser("move", help="move a chart to a folder")
    s.add_argument("id")
    s.add_argument("folder", type=int)
    s = sub.add_parser("copy", help="duplicate a chart")
    s.add_argument("id")
    s.add_argument("--title")
    s.add_argument("--folder", type=int)

    a = p.parse_args(argv)
    session = None if (a.cmd == "create" and a.dry_run) else get_session()

    if a.cmd == "me":
        me = session.get(f"{API_BASE}/me").json()
        print(f"Logged in as {me.get('name') or me.get('email')} (id {me.get('id')}); team id {get_team_id(session)}")
    elif a.cmd == "list":
        for c in list_charts(session, a.search, a.folder, a.limit):
            print(f"{c['id']:<7} {c.get('type', ''):<22} {(c.get('lastModifiedAt') or '')[:10]}  "
                  f"{'pub' if c.get('publishedAt') else '---'}  folder {c.get('folderId')}  {c.get('title', '')}")
    elif a.cmd == "folders":
        _print_folders(get_folders(session).get("list", []))
    elif a.cmd == "get":
        chart = get_chart(session, a.id)
        text = json.dumps(chart if a.full else _summary(chart), ensure_ascii=False, indent=2)
        if a.out:
            with open(a.out, "w", encoding="utf-8") as f:
                f.write(text)
            print(f"Saved {a.out}")
        else:
            print(text)
    elif a.cmd == "data":
        print(get_chart_data(session, a.id))
    elif a.cmd == "create":
        options = {}
        if a.kind == "map":
            options = {"num_steps": a.steps, "stops": "quantiles" if a.quantiles else "equidistant"}
        if a.kind == "line":
            if a.highlight:
                start, end, label = [x.strip() for x in a.highlight.split(",", 2)]
                options["highlight"] = (start, end, label)
            options["area_fill"] = a.area_fill
        source = (a.source_name, a.source_url) if a.source_name else None
        create_chart(session, a.kind, a.csv, a.title, chart_id=a.chart_id, query_script=a.query_script,
                     source=source, description=a.description, folder_id=a.folder, publish=a.publish,
                     dry_run=a.dry_run, **options)
    elif a.cmd == "patch":
        with open(a.json_file, encoding="utf-8") as f:
            patch_chart(session, a.id, json.load(f))
        print(f"Patched {a.id}: {edit_url(a.id)}")
    elif a.cmd == "refresh":
        refresh_data(session, a.id)
        print(f"Refreshed {a.id}")
    elif a.cmd == "publish":
        public_url, embed = publish_chart(session, a.id)
        print(f"Published: {public_url}\nEmbed: {embed}")
    elif a.cmd == "export":
        print(f"Saved {export_png(session, a.id, a.out, a.width, a.plain)}")
    elif a.cmd == "move":
        move_chart(session, a.id, a.folder)
        print(f"Moved {a.id} to folder {a.folder}")
    elif a.cmd == "copy":
        print(f"Copied {a.id} to {copy_chart(session, a.id, a.title, a.folder)}")


if __name__ == "__main__":
    main()
