import io
import json
import os
import sys

import pandas as pd
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from datawrapper_generelt import get_session  # noqa: E402
from datawrapper_map import create_map  # noqa: E402

## Migrering: the remaining "Kart – ikke laget" maps in the figure overview that are not Folkehelseundersøkelsen
## (Boligbehov, Demens, Bibliotek, Kulturell og kreativ næring, Innvandrere utenfor), formatted according to
## Formatering/formatering_map.txt (5 steps, Linear, "Last ned data" on), with per-map number formats.
## - Data: static CSVs in the repo, or the data typed into the Everviz chart (no CSV); uploaded into the chart.
##   "Label+Value" is made here.
## - Source: none known (empty in the overview and in Everviz) - fill in by hand.
## - Not published. Created maps are recorded in andre_kart_opprettet.csv; a rerun skips them.

RESULTS = os.path.join(HERE, "andre_kart_opprettet.csv")
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
PUBLISH = False

FOLDERS = {
    "Boligbehov": 463826,  # 00_Rapporter og prosjekter / Boligbehov
    "Utkast kart": 463824,  # 00_Rapporter og prosjekter / Folkehelseundersøkelsen / 2025 / 01_Utkast - Kart
    "Kultur statiske": 462147,  # 06_Kultur og kulturarv / Utkast - Statiske data
    "Utenforskap": 459778,  # 02_Opplæring og kompetanse / Utenforskap
}
BOLIG = "Data/Boligbehovsanalyse_2026/Evervizkart/"

## title, data (repo CSV or "everviz:<id>"), folder, share (%), decimals in labels/legend/tooltip
MAPS = [
    ("Boligbehov 2027 - 2050", BOLIG + "Boligbehov/Boligbehov_2026_2050.csv", "Boligbehov", False, 0),
    ("Ubebodde boliger", BOLIG + "Tomme boliger/Tomme_boliger.csv", "Boligbehov", True, 0),
    ("Tilgang til dagligvare", BOLIG + "Lokalisering/Avstand_dagligvare.csv", "Boligbehov", True, 0),
    ("Tilgang til barnehage og skole - 1 km", BOLIG + "Lokalisering/Avstand_barnehage.csv", "Boligbehov", True, 0),
    ("Tilgang til barnehage og skole - 2 km", BOLIG + "Lokalisering/Avstand_barneskole.csv", "Boligbehov", True, 0),
    ("Demens - 2025", "Data/08_Folkehelse og levekår/Helsetilstand/Demens/demens 2025.csv", "Utkast kart", True, 1),
    ("Demens - 2050", "Data/08_Folkehelse og levekår/Helsetilstand/Demens/demens 2050.csv", "Utkast kart", True, 1),
    ("Utlån per innbygger", "everviz:AMQrNEfOP", "Kultur statiske", False, 1),
    ("Arbeidsplasser i kulturell og kreativ næring", "everviz:4LeioaVrM", "Kultur statiske", False, 0),
    ("Svakere tilknytning til arbeidsmarkedet blant innvandrere", "everviz:eC0zeuVmR", "Utenforskap", True, 0),
]


def read_data(source):
    """Region column ("Kommune") and value column (as named in the source)."""
    if source.startswith("everviz:"):
        js = requests.get(f"https://app.everviz.com/inject/{source[8:]}/?v=6", timeout=30).content.decode("utf-8")
        text, _ = json.JSONDecoder().raw_decode(js[js.index('"csv":') + 6:])
        df = pd.read_csv(io.StringIO(text), sep=";", decimal=",")
        df["Kommune"] = df["Label"].str.strip()  # "Kommune" holds municipality numbers in some Everviz maps
    else:
        df = pd.read_csv(os.path.join(REPO, *source.split("/")))
    df.columns = [c.strip() for c in df.columns]
    value_column = next(c for c in df.columns if c not in ("Kommune", "Label"))
    return df[["Kommune", value_column]]


def label(name, value, share, decimals):
    if pd.isna(value):
        return name
    text = f"{value:,.{decimals}f}".replace(",", " ").replace(".", ",")  # nb-NO: "3 225", "2,3"
    return f"{name}<br>{text}{'%' if share else ''}"


done = pd.read_csv(RESULTS, dtype=str).fillna("") if os.path.exists(RESULTS) else pd.DataFrame(
    columns=["title", "chart_id", "data", "folder", "published"])

session = get_session()
for title, source, folder, share, decimals in MAPS:
    if title in done["title"].values:
        print(f"\nSkipping {title} (already created)")
        continue
    df = read_data(source)
    value_column = df.columns[1]
    df["Label+Value"] = [label(k, v, share, decimals) for k, v in zip(df["Kommune"], df[value_column])]
    print(f"\n=== {title}\n    {source} -> {folder}")
    try:
        chart_id = create_map(
            session,
            csv_url="",
            title=title,
            folder_id=FOLDERS[folder],
            publish=PUBLISH,
            data=df,
            share=share,
            decimals=decimals,
            source=("", ""),
        )
    except Exception as e:
        print(f"ERROR: {e}")
        continue
    done = pd.concat([done, pd.DataFrame([{
        "title": title, "chart_id": chart_id, "data": source, "folder": folder, "published": PUBLISH}])])
    done.to_csv(RESULTS, index=False, encoding="utf-8")

print(f"\n{len(done)} maps recorded in {RESULTS}")
