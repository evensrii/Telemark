import html
import io
import math
import os
import re
import sys
import time

import pandas as pd

## Ungdata pluss 2026: Datawrapper-kart (ett per indikator per tidspunkt) og fane-mockups (én per indikator med
## to tidspunkter). Kjøres etter ungdata_pluss_2026_data.py, som laster kart-CSVene opp til GitHub.
##
##   - Kartene leser CSVene live fra GitHub, formateres etter Datawrapper/Formateringsregler/formatering_map.txt
##     (via .claude/skills/datawrapper/scripts/dw.py), med 4 like store intervaller (færre når verdiene ligger tett).
##   - Kart for samme indikator på to tidspunkter får de samme intervallene (felles min/maks), så de kan sammenlignes.
##   - Kartene legges i Datawrapper-mappen "Ungdata pluss" og publiseres.
##   - Kart som allerede er laget (kart_oversikt.csv i Kart_mockups) lages ikke på nytt.
##   - Mockups (HTML med faner, som Egne applikasjoner/Datawrapper faner/trivsel_naermiljoet.html) skrives til
##     Data/00_Rapporter og prosjekter/Ungdata Pluss/Kart_mockups/<indikator>.html.

REPO = os.path.abspath(os.path.join(os.environ["PYTHONPATH"], ".."))
sys.path.insert(0, os.path.join(REPO, ".claude", "skills", "datawrapper", "scripts"))
import dw  # noqa: E402

################# Innstillinger #################

DATA_FOLDER = "Data/00_Rapporter og prosjekter/Ungdata Pluss"
# Rå inndata ligger her bare mens filene lages. Ellers ligger de utenfor repoet (Teams: Analysenettverket i
# TFK - Generelt\Prosjekter\Ungdata pluss\Nettsider\Kommuneresultater)
INPUT_FILE = os.path.join(REPO, DATA_FOLDER, "Inndata", "kommunetall_telemark.txt")
MOCKUP_FOLDER = os.path.join(REPO, DATA_FOLDER, "Kart_mockups")
REGISTER_FILE = os.path.join(MOCKUP_FOLDER, "kart_oversikt.csv")
TEMPLATE_HTML = os.path.join(REPO, "Egne applikasjoner", "Datawrapper faner", "trivsel_naermiljoet.html")

SOURCE = ("Ungdata pluss", "https://telemarkfylke.no/ungdatapluss")
DW_FOLDER_NAME = "Ungdata pluss"
MAX_STEPS = 4  # 4 like store intervaller, færre (3 eller 2) når verdiene ligger tett
MIN_STEP_WIDTH = 3  # minste bredde på et intervall (prosentpoeng) før antall intervaller reduseres
NOTES = "Kragerø deltok ikke i undersøkelsen"
# Kart der minst én kommune har skjult verdi ("Kommune<br>*" i Label+Value)
NOTES_HIDDEN = "Kragerø deltok ikke i undersøkelsen. * Tallet vises ikke av personvernhensyn."
DEFAULT_HEIGHT = 597

# Lag bare disse kartene (filnavn), f.eks. for å teste. None = alle.
ONLY_FILES = None

# Kart som allerede er laget: oppdater tittel, beskrivelse, intervaller, tooltip og notat (ikke resten av
# formateringen), hent data på nytt og republiser. False = la dem være.
UPDATE_EXISTING = False

################# Kartene som skal lages #################

df_input = pd.read_csv(INPUT_FILE, sep=";", encoding="utf-8-sig", decimal=",", dtype={"kommunenr": str})
df_maps = (
    df_input[["indikator", "trinn", "aar", "beskrivelse"]]
    .drop_duplicates()
    .sort_values(["indikator", "aar"])
    .reset_index(drop=True)
)
if df_maps.duplicated(["indikator", "trinn"]).any():
    raise ValueError("Flere beskrivelser eller år for samme indikator og trinn")

antall_tidspunkter = df_maps.groupby("indikator")["trinn"].transform("nunique")
df_maps["mappe"] = antall_tidspunkter.map(lambda n: "multiple_time_points" if n > 1 else "single_time_points")
df_maps["trinn_kode"] = (
    df_maps["trinn"].str.replace(" trinn", "", regex=False).str.replace(".", "", regex=False).str.replace("–", "-")
)
df_maps["fil"] = df_maps["indikator"] + "_" + df_maps["trinn_kode"] + ".csv"
df_maps["csv"] = DATA_FOLDER + "/" + df_maps["mappe"] + "/" + df_maps["fil"]


def tittel_og_beskrivelse(tekst):
    """Teksten i parentes flyttes fra tittelen til beskrivelsen:
    "Ensom siste 7 dager (6–10 på skalaen 0–10)" -> ("Ensom siste 7 dager", "Svarte mellom 6–10 på skalaen 0–10")
    "Får hjelp på skolen (alltid eller som oftest)" -> ("Får hjelp på skolen", "Svarte alltid eller som oftest")
    "Vil bo i kommunen som voksen (ja, svært gjerne / ja, det tror jeg)" ->
        ("Vil bo i kommunen som voksen", 'Svarte "ja, svært gjerne / ja, det tror jeg"')
    Tallintervall -> "Svarte mellom ..."; flere svaralternativer (med "/") -> i anførselstegn."""
    m = re.match(r"^(.*?)\s*\((.*)\)\s*$", tekst)
    if not m:
        return tekst.strip(), ""
    tittel, inni = m.group(1).strip(), m.group(2).strip()
    if re.search(r"\d+\s*[–-]\s*\d+", inni):
        return tittel, f"Svarte mellom {inni}"
    if "/" in inni:
        return tittel, f'Svarte "{inni}"'
    return tittel, f"Svarte {inni}"


df_maps[["tittel_kort", "beskrivelse_kart"]] = df_maps["beskrivelse"].apply(
    lambda t: pd.Series(tittel_og_beskrivelse(t))
)
df_maps["tittel"] = df_maps["tittel_kort"] + " (" + df_maps["trinn"] + ", " + df_maps["aar"].astype(str) + ")"
# Fanetekst i mockupene: "5. - 7. trinn (2023)"
df_maps["fane"] = df_maps["trinn"].str.replace("–", " - ") + " (" + df_maps["aar"].astype(str) + ")"

## Telemark samlet (radene for Telemark i inndata), rundet til hele prosent. Hele prosent også av
## personvernhensyn: med én desimal kunne Telemark-tallet sammen med kommunetallene avsløre skjulte verdier.
telemark = df_input[df_input["kommune"] == "Telemark"].set_index(["indikator", "trinn"])["andel_prosent"]


def lag_intro(row):
    andel = telemark.get((row.indikator, row.trinn))
    if andel is None or pd.isna(andel):
        print(f"Advarsel: ingen Telemark-verdi for {row.indikator}, {row.trinn}")
        return row.beskrivelse_kart
    linje = f"Telemark samlet: {int(math.floor(andel + 0.5))} %"
    if row.beskrivelse_kart:
        return f"{row.beskrivelse_kart}.<br><b>{linje}</b>"
    return linje


df_maps["intro"] = [lag_intro(row) for row in df_maps.itertuples()]

pd.set_option("display.width", 250)
pd.set_option("display.max_colwidth", 80)
print(df_maps[["mappe", "fil", "tittel", "intro"]])

################# Felles intervaller #################

## Like store intervaller med hele prosent som grenser. Samme grenser for begge tidspunktene av en indikator.
## Flest mulig intervaller (maks 4) som er minst MIN_STEP_WIDTH prosentpoeng brede; minst 2 intervaller.


def lag_grenser(verdier):
    verdier = pd.Series(verdier).dropna()
    lo, hi = math.floor(verdier.min()), math.ceil(verdier.max())
    for steg in range(MAX_STEPS, 1, -1):
        bredde = max(1, math.ceil((hi - lo) / steg))
        if bredde >= MIN_STEP_WIDTH:
            break
    start = lo if lo + bredde * steg <= 100 else max(0, 100 - bredde * steg)
    return [start + i * bredde for i in range(steg + 1)]


data = {row.csv: dw.read_csv(dw.csv_url(row.csv)) for row in df_maps.itertuples()}

grenser = {}
for indikator, d in df_maps.groupby("indikator"):
    verdier = pd.concat([data[c]["Andel"] for c in d["csv"]])
    grenser[indikator] = lag_grenser(verdier)
df_maps["grenser"] = df_maps["indikator"].map(grenser)

# Notat: med forklaring av "*" bare i kart der minst én kommune har skjult verdi
df_maps["notat"] = [
    NOTES_HIDDEN if data[c]["Label+Value"].astype(str).str.endswith("<br>*").any() else NOTES
    for c in df_maps["csv"]
]

print(df_maps[["fil", "grenser", "notat"]])

################# Datawrapper-innstillinger utover husreglene #################

v = dw.column_name_to_variable
# Kommuner uten verdi (skjult eller ikke med) får ingen tooltip i Datawrapper, så ingen spesialtilfeller her
TOOLTIP_BODY = f'{{{{ FORMAT({v("Andel")}, "0.0") }}}} % ({{{{ {v("Antall svar")} }}}} svar)'


def ekstra_metadata(row):
    stops = row.grenser
    num_steps = len(stops) - 1
    colors = dw.map_step_colors(num_steps)  # husfargene for 4, 3 og 2 intervaller
    return {
        "title": row.tittel,
        "metadata": {
            "describe": {"intro": row.intro},
            "annotate": {"notes": row.notat},
            "visualize": {
                "colorscale": {
                    "mode": "discrete",
                    "stops": "custom",
                    "customStops": stops,
                    "interpolation": "equidistant",
                    "stopCount": num_steps,
                    "colors": [
                        {"color": c, "position": round(i / (len(colors) - 1), 4)} for i, c in enumerate(colors)
                    ],
                    "palette": 1,
                    "rangeMin": stops[0],
                    "rangeMax": stops[-1],
                    "rangeCenter": "",
                    "map": {},
                },
                "tooltip": {"enabled": True, "sticky": True, "title": "%REGION_NAME%", "body": TOOLTIP_BODY},
            }
        }
    }


################# Datawrapper-mappe #################

session = dw.get_session()


def finn_mapper(node, navn):
    funnet = []
    if isinstance(node, list):
        for item in node:
            funnet += finn_mapper(item, navn)
    elif isinstance(node, dict):
        if str(node.get("name", "")).strip().lower() == navn.lower() and "id" in node:
            funnet.append(node["id"])
        for key in ("list", "folders"):
            funnet += finn_mapper(node.get(key) or [], navn)
    return funnet


folder_ids = finn_mapper(dw.get_folders(session), DW_FOLDER_NAME)
if len(folder_ids) != 1:
    raise ValueError(f"Fant {len(folder_ids)} Datawrapper-mapper med navnet '{DW_FOLDER_NAME}': {folder_ids}")
folder_id = folder_ids[0]
print(f"Datawrapper-mappe '{DW_FOLDER_NAME}': {folder_id}")

################# Lag og publiser kartene #################

os.makedirs(MOCKUP_FOLDER, exist_ok=True)
REGISTER_COLUMNS = ["fil", "indikator", "trinn", "aar", "tittel", "chart_id", "public_url", "embed_height"]
if os.path.exists(REGISTER_FILE):
    register = pd.read_csv(REGISTER_FILE, sep=";", encoding="utf-8-sig", dtype=str)
else:
    register = pd.DataFrame(columns=REGISTER_COLUMNS)

def vent_paa_data(chart_id, csv, maks_sekunder=300):
    """Hent data på nytt til Datawrapper har samme Label+Value som CSVen på GitHub. raw.githubusercontent.com
    mellomlagrer filene i opptil 5 minutter, så rett etter at dataskriptet har lastet opp nye tall kan
    Datawrapper få den gamle versjonen."""
    forventet = data[csv]["Label+Value"].astype(str).tolist()
    start = time.time()
    while True:
        dw.refresh_data(session, chart_id)
        dw_data = pd.read_csv(io.StringIO(dw.get_chart_data(session, chart_id)))
        if dw_data["Label+Value"].astype(str).tolist() == forventet:
            return True
        if time.time() - start > maks_sekunder:
            print(f"Advarsel: {chart_id} har ikke fått de nyeste dataene fra {csv}. Kjør skriptet på nytt senere.")
            return False
        time.sleep(30)


for row in df_maps.itertuples():
    if ONLY_FILES is not None and row.fil not in ONLY_FILES:
        continue
    if row.fil in set(register["fil"]):
        chart_id = register.loc[register["fil"] == row.fil, "chart_id"].iloc[0]
        if UPDATE_EXISTING:
            dw.patch_chart(session, chart_id, ekstra_metadata(row))
            vent_paa_data(chart_id, row.csv)
            public_url, _ = dw.publish_chart(session, chart_id)
            register.loc[register["fil"] == row.fil, ["tittel", "public_url"]] = [row.tittel, public_url]
            register.to_csv(REGISTER_FILE, sep=";", index=False, encoding="utf-8-sig")
            print(f"{row.fil}: {chart_id} oppdatert og republisert (grenser {row.grenser})")
        else:
            print(f"{row.fil}: finnes allerede ({chart_id}), hopper over")
        continue

    chart_id = dw.create_chart(
        session,
        "map",
        row.csv,
        row.tittel,
        source=SOURCE,
        description=row.intro,
        folder_id=folder_id,
        num_steps=len(row.grenser) - 1,
    )
    dw.patch_chart(session, chart_id, ekstra_metadata(row))
    vent_paa_data(chart_id, row.csv)
    public_url, _ = dw.publish_chart(session, chart_id)
    chart = dw.get_chart(session, chart_id)
    height = chart.get("metadata", {}).get("publish", {}).get("embed-height") or DEFAULT_HEIGHT
    print(f"{row.fil}: {chart_id} publisert ({public_url})")

    # Lagres etter hvert kart, så et avbrudd ikke gir duplikater ved ny kjøring
    register = pd.concat(
        [register, pd.DataFrame([{
            "fil": row.fil, "indikator": row.indikator, "trinn": row.trinn, "aar": row.aar, "tittel": row.tittel,
            "chart_id": chart_id, "public_url": public_url, "embed_height": height,
        }])],
        ignore_index=True,
    )
    register.to_csv(REGISTER_FILE, sep=";", index=False, encoding="utf-8-sig")

print(register[["fil", "chart_id", "public_url"]])

################# Mockups med faner (indikatorer med to tidspunkter) #################

with open(TEMPLATE_HTML, encoding="utf-8") as f:
    template = f.read()
style_and_script = template[template.index("<style>"):]

register_by_file = register.set_index("fil")

for indikator, d in df_maps[df_maps["mappe"] == "multiple_time_points"].groupby("indikator"):
    d = d.sort_values("aar")
    if not d["fil"].isin(register_by_file.index).all():
        print(f"{indikator}: mangler kart, ingen mockup")
        continue
    paneler = []
    siste_aar = d["aar"].max()
    for row in d.itertuples():
        chart = register_by_file.loc[row.fil]
        src = chart["public_url"].rstrip("/") + "/?dark=false"
        # Det nyeste tidspunktet (8.–10. trinn) vises først (data-start i malens skript)
        start = " data-start" if row.aar == siste_aar else ""
        paneler.append(
            f'  <div data-fane="{html.escape(row.fane)}"{start}>\n'
            f'    <iframe title="{html.escape(row.tittel)}" aria-label="Kart" src="{src}" scrolling="no" '
            # Starthøyde; skriptet i malen justerer høyden etter det Datawrapper sender (embed-height er 400 rett
            # etter første publisering, som er for lavt)
            f'height="{DEFAULT_HEIGHT}"></iframe>\n'
            f"  </div>"
        )
    innhold = (
        '<div class="tfk-faner" data-navn="Velg trinn">\n' + "\n".join(paneler) + "\n</div>\n\n" + style_and_script
    )
    path = os.path.join(MOCKUP_FOLDER, f"{indikator}.html")
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(innhold)
    print(f"Mockup: {path}")
