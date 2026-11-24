import io
import json
import os
import shutil
import subprocess
import sys
import tempfile

import pandas as pd
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from datawrapper_generelt import API_BASE, SOURCES_CSV_LINKS, get_session  # noqa: E402
from datawrapper_map import STEP_COLORS, create_map  # noqa: E402

## Migrering: create the Folkehelseundersøkelsen maps (rows "Kart – ikke laget" in the figure overview with a CSV
## under Data/Folkehelseundersøkelsen), formatted according to Formatering/formatering_map.txt, with these exceptions:
## - Data: static CSVs on GitHub ("Kommune", "Andel", "Label"). "Label+Value" ("Skien<br>41%") is made here and the
##   data is uploaded into the chart (not linked live).
## - All values are shares in whole percentages; labels, legend and tooltips show whole numbers ("41 %").
## - 3 steps, "Quantile (equal count)", colors picked from the full 5-color scale (as set by hand in jNUBO).
## - No "Last ned data".
## - Title: "Tittel (forslag)" + " - <year>" from "Fane i layout" ("2025 (layout nhSRzsU_7)" -> " - 2025").
## - Source: "Folkehelseundersøkelsen <year>", link to the 2025 report (sources.csv).
## - Folder: 00_Rapporter og prosjekter / Folkehelseundersøkelsen / 2025 / 01_Utkast - Kart. Not published.
## Created maps are recorded in fhus_kart_opprettet.csv. A rerun skips them, so manual styling is kept.

OVERVIEW = os.path.join(HERE, "Figuroversikt Kunnskap om Telemark (utkast).xlsx")
RESULTS = os.path.join(HERE, "fhus_kart_opprettet.csv")
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
STATUS = "Kart – ikke laget"
PARENT_FOLDER_ID = 459896  # 00_Rapporter og prosjekter / Folkehelseundersøkelsen / 2025
DW_FOLDER_NAME = "01_Utkast - Kart"
SKIP_PAGES = ["Levekår"]
EVERVIZ_DATA_PAGES = ["Om undersøkelsen"]  # no CSV: data read from the Everviz chart (Svarprosent)  # same data as "Økonomiske vansker"; only that version is made
NUM_STEPS = 3
STOPS = "quantiles"  # "Quantile (equal count)"
COLORS = STEP_COLORS[5]  # full 5-color scale; Datawrapper picks the 3 step colors from it (as in jNUBO)
PUBLISH = False
ONLY = None  # CSV file names to run, None for all

REPORT_URL = SOURCES_CSV_LINKS()["Folkehelseundersøkelsen 2025"]


def everviz_data(everviz_id):
    """The data typed into an Everviz map ("Kommune" = municipality number, "Andel", "Label" = name)."""
    js = requests.get(f"https://app.everviz.com/inject/{everviz_id}/?v=6", timeout=30).content.decode("utf-8")
    text, _ = json.JSONDecoder().raw_decode(js[js.index('"csv":') + 6:])
    df = pd.read_csv(io.StringIO(text), sep=";", decimal=",")
    return pd.DataFrame({"Kommune": df["Label"].str.strip(), "Andel": df["Andel"]})


def find_child_folder(session, parent_id, name):
    def search(folders):
        for f in folders:
            if f["id"] == parent_id:
                return next((c["id"] for c in f.get("folders", []) if c["name"] == name), None)
            found = search(f.get("folders", []))
            if found:
                return found
        return None

    for entry in session.get(f"{API_BASE}/folders").json()["list"]:
        found = search(entry.get("folders", []))
        if found:
            return found
    raise ValueError(f"Datawrapper folder '{name}' not found under {parent_id}")


## Read the overview (copied first, as Excel locks the file while it is open)
with tempfile.TemporaryDirectory() as tmp:
    copy = os.path.join(tmp, "overview.xlsx")
    try:
        shutil.copy(OVERVIEW, copy)
    except PermissionError:  # Python can't open it while Excel has it open, PowerShell's copy can
        subprocess.run(["powershell", "-NoProfile", "-Command", f"Copy-Item -LiteralPath '{OVERVIEW}' '{copy}'"],
                       check=True)
    overview = pd.read_excel(copy, sheet_name="Figurer", dtype=str).fillna("")
rows = overview[(overview["Status"].str.replace("-", "–").str.strip() == STATUS)
                & (overview["CSV"].str.startswith("Data/Folkehelseundersøkelsen")
                   | overview["Side"].str.strip().isin(EVERVIZ_DATA_PAGES))
                & ~overview["Side"].str.strip().isin(SKIP_PAGES)]
if ONLY:
    rows = rows[rows["CSV"].map(os.path.basename).isin(ONLY) | rows["Everviz-id"].isin(ONLY)]
print(f"{len(rows)} maps to create")

done = pd.read_csv(RESULTS, dtype=str).fillna("") if os.path.exists(RESULTS) else pd.DataFrame(
    columns=["everviz_id", "title", "chart_id", "csv", "published"])

session = get_session()
folder_id = find_child_folder(session, PARENT_FOLDER_ID, DW_FOLDER_NAME)
print(f"Datawrapper folder '{DW_FOLDER_NAME}': {folder_id}")

for _, row in rows.iterrows():
    everviz_id = row["Everviz-id"].strip()
    if everviz_id in done["everviz_id"].values:
        print(f"\nSkipping {everviz_id} (already created)")
        continue
    layout_year = row["Fane i layout"].strip()[:4]  # empty for maps not in a layout (no " - <year>")
    year = layout_year or "2025"
    title = " ".join(row["Tittel (forslag)"].split()) + (f" - {layout_year}" if layout_year else "")
    csv_path = row["CSV"].strip()

    if csv_path:
        df = pd.read_csv(os.path.join(REPO, *csv_path.split("/")))
        df.columns = [c.strip() for c in df.columns]
        df = df[["Kommune", "Andel"]]
    else:
        df = everviz_data(everviz_id)
        csv_path = f"(Everviz {everviz_id})"
    df["Label+Value"] = [f"{k}<br>{round(v)}%" if pd.notna(v) else k for k, v in zip(df["Kommune"], df["Andel"])]

    print(f"\n=== {title}\n    {csv_path} ({everviz_id})")
    try:
        chart_id = create_map(
            session,
            csv_url="",
            title=title,
            num_steps=NUM_STEPS,
            folder_id=folder_id,
            publish=PUBLISH,
            data=df,
            share=True,
            decimals=0,
            source=(f"Folkehelseundersøkelsen {year}", REPORT_URL),
            stops=STOPS,
            colors=COLORS,
            download_data=False,
        )
    except Exception as e:
        print(f"ERROR: {e}")
        continue
    done = pd.concat([done, pd.DataFrame([{
        "everviz_id": everviz_id, "title": title, "chart_id": chart_id, "csv": csv_path, "published": PUBLISH}])])
    done.to_csv(RESULTS, index=False, encoding="utf-8")

print(f"\n{len(done)} maps recorded in {RESULTS}")
