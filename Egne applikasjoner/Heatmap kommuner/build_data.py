# %%
# Bygger datagrunnlaget for heatmap-tabellen (kommuner x indikatorer).
#
# Leser ferdige CSV-er fra Data/-mappen, henter siste verdi per kommune for hver
# indikator i INDIKATORER, og skriver data.js (window.HEATMAP_DATA = {...}) ved siden
# av index.html. data.js gjør at siden virker både fra GitHub Pages og ved å åpne
# index.html direkte fra disk (file://), der fetch() av JSON er blokkert.
#
# Ny indikator: legg til et oppslag i INDIKATORER (og evt. en ny lesefunksjon).

import json
import re
from datetime import date
from pathlib import Path

import pandas as pd
import requests

APP_DIR = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
REPO_DIR = APP_DIR.parents[1]
DATA_DIR = REPO_DIR / "Data"

# Kommuner i kommunenummer-rekkefølge, deretter referansekolonner
KOMMUNER = [
    ("4001", "Porsgrunn"), ("4003", "Skien"), ("4005", "Notodden"), ("4010", "Siljan"),
    ("4012", "Bamble"), ("4014", "Kragerø"), ("4016", "Drangedal"), ("4018", "Nome"),
    ("4020", "Midt-Telemark"), ("4022", "Seljord"), ("4024", "Hjartdal"), ("4026", "Tinn"),
    ("4028", "Kviteseid"), ("4030", "Nissedal"), ("4032", "Fyresdal"), ("4034", "Tokke"),
    ("4036", "Vinje"),
]
REFERANSER = ["Telemark", "Norge"]
REGION_ALIAS = {"Hele landet": "Norge", "Landet": "Norge"}

# Sentralitetsklasse (SSB Standard for sentralitet 2020, KLASS-korrespondanse mot kommuneinndeling 2024).
# Kolonnene sorteres etter klasse (1 = mest sentral), deretter kommunenummer.
SENTRALITET_URL = "https://data.ssb.no/api/klass/v1/correspondencetables/1417"
SENTRALITET_NAVN = {1: "Mest sentrale", 2: "Nest mest sentrale", 3: "Sentrale", 4: "Middels sentrale",
                    5: "Mindre sentrale", 6: "Minst sentrale"}

resp = requests.get(SENTRALITET_URL, headers={"Accept": "application/json"}, timeout=30)
resp.raise_for_status()
sentralitet = {m["targetCode"]: int(m["sourceCode"]) for m in resp.json()["correspondenceMaps"]}
mangler = [navn for nr, navn in KOMMUNER if nr not in sentralitet]
if mangler:
    raise ValueError(f"Mangler sentralitetsklasse for {mangler} - ny kommuneinndeling? Oppdater SENTRALITET_URL.")
KOMMUNER = sorted(KOMMUNER, key=lambda k: (sentralitet[k[0]], k[0]))

# Temaene følger mappestrukturen i Data/ (01-10)
TEMAER = {
    "01": "Befolkning",
    "02": "Opplæring og kompetanse",
    "03": "Arbeid og næringsliv",
    "04": "Klima og ressursforvaltning",
    "05": "Mobilitet og infrastruktur",
    "06": "Kultur og kulturarv",
    "07": "Idrett, friluftsliv og frivillighet",
    "08": "Folkehelse og levekår",
    "09": "Innvandrere og inkludering",
    "10": "Areal- og stedsutvikling",
}


# %%
################## Lesefunksjoner (én per filformat)


def les_bred(fil, region_kol, verdi_kol, faktor=1):
    """Én rad per region, verdien i én kolonne. verdi_kol kan være regex (kolonnenavn med år)."""
    df = pd.read_csv(DATA_DIR / fil)
    kol = next(c for c in df.columns if re.fullmatch(verdi_kol, c))
    s = pd.to_numeric(df[kol], errors="coerce") * faktor
    s.index = df[region_kol].replace(REGION_ALIAS)
    periode = re.search(r"\(?(\d{4}(?:\s*-\s*\d{4})?)\)?", kol)
    return s, (periode.group(1).replace(" ", "") if periode else None)


def les_nav(fil, filtre, verdi_kol, faktor=1):
    """NAV-filer i langt format (Nivå, Geografisk enhet, ..., Dato). Siste dato."""
    df = pd.read_csv(DATA_DIR / fil)
    for k, v in filtre.items():
        df = df[df[k] == v]
    df = df[df["Nivå"].isin(["Telemark kommuner", "Landet"]) |
            ((df["Nivå"] == "Fylker") & (df["Geografisk enhet"] == "Telemark"))]
    siste = df["Dato"].max()
    df = df[df["Dato"] == siste]
    s = pd.to_numeric(df[verdi_kol], errors="coerce") * faktor
    s.index = df["Geografisk enhet"].replace(REGION_ALIAS)
    mnd = pd.Timestamp(siste)
    return s, f"{['jan','feb','mar','apr','mai','jun','jul','aug','sep','okt','nov','des'][mnd.month-1]}. {mnd.year}"


def les_fhi_lavinntekt(fil):
    df = pd.read_csv(DATA_DIR / fil)
    df = df[df["Innvandringskategori"] == "Innvandrere"]
    siste = sorted(df["År"].unique())[-1]
    df = df[df["År"] == siste]
    s = pd.to_numeric(df["Andel"], errors="coerce")  # ":" (skjermet) -> NaN
    s.index = df["Geografi"].replace(REGION_ALIAS)
    return s, siste


# %%
################## Indikatorer
#
# retning: 1 = høyere er bedre, -1 = lavere er bedre (påkrevd for alle indikatorer)

INDIKATORER = [
    # 01 Befolkning
    dict(tema="01", id="befolkningsvekst", navn="Befolkningsvekst", enhet="%", desimaler=0,
         beskrivelse="Prosentvis endring i folketallet i perioden.", kilde="SSB", retning=1,
         les=lambda: les_bred("01_Befolkning/Befolkningsutvikling/befolkningsvekst.csv", "Region", r"Andel.*")),
    dict(tema="01", id="forsorgerevne", navn="Forsørgerevne", enhet="", desimaler=1,
         beskrivelse="Antall personer 20–66 år per person 67 år og eldre.", kilde="SSB", retning=1,
         les=lambda: les_bred("01_Befolkning/Alderssammensetning/forsørgerevne.csv", "Region", r"Forsørgerevne.*")),
    dict(tema="01", id="andel_67", navn="Andel 67 år+ i 2050", enhet="%", desimaler=0,
         beskrivelse="Framskrevet andel av befolkningen som er 67 år og eldre i 2050 (hovedalternativet).",
         kilde="SSB befolkningsframskrivinger", retning=-1, periode="2050",
         les=lambda: les_bred("01_Befolkning/Befolkningsframskrivinger/andel_67_pluss.csv", "Kommune", r"Andel")),
    dict(tema="01", id="aleneboende", navn="Andel aleneboende", enhet="%", desimaler=0,
         beskrivelse="Andel personer i privathusholdninger som bor alene.", kilde="SSB", retning=-1,
         les=lambda: les_bred("01_Befolkning/Husholdninger/aleneboende.csv", "Region", r"Andel aleneboende.*")),

    # 03 Arbeid og næringsliv
    dict(tema="03", id="sysselsatte", navn="Sysselsatte", enhet="%", desimaler=1,
         beskrivelse="Andel av befolkningen 15–74 år som er sysselsatt (registerbasert arbeidsmarkedsstatus).",
         kilde="SSB tabell 13563", retning=1,
         les=lambda: les_bred("03_Arbeid og næringsliv/01_Arbeidsliv/Sysselsetting/arbeidsmarkedstilknytning_per_kommune.csv", "Region", r"Sysselsatte")),
    dict(tema="03", id="helt_ledige", navn="Helt ledige", enhet="%", desimaler=1,
         beskrivelse="Helt ledige som andel av arbeidsstyrken, begge kjønn.", kilde="NAV", retning=-1,
         les=lambda: les_nav("03_Arbeid og næringsliv/01_Arbeidsliv/NAV/Arbeidsledighet/arbeidsledighet.csv",
                             {"Arbeidsmarkedsstatus": "Helt ledige", "Kjønn": "Begge kjønn"}, "Andel av arbeidsstyrken", 100)),
    dict(tema="03", id="nedsatt_arbeidsevne", navn="Nedsatt arbeidsevne", enhet="%", desimaler=1,
         beskrivelse="Personer med nedsatt arbeidsevne som andel av befolkningen 18–66 år.", kilde="NAV", retning=-1,
         les=lambda: les_nav("03_Arbeid og næringsliv/01_Arbeidsliv/NAV/Nedsatt arbeidsevne/nedsatt_arbeidsevne.csv",
                             {"Kjønn": "Begge kjønn", "Alder": "18 - 66 år"}, "Andel av befolkningen")),
    dict(tema="03", id="aap_ufore", navn="Mottakere av AAP/uføretrygd", enhet="%", desimaler=1,
         beskrivelse="Andel av befolkningen 15–74 år med AAP eller uføretrygd som hovedstatus.",
         kilde="SSB tabell 13563", retning=-1,
         les=lambda: les_bred("03_Arbeid og næringsliv/01_Arbeidsliv/Sysselsetting/arbeidsmarkedstilknytning_per_kommune.csv", "Region", r"AAP/Uføretrygd")),

    # 09 Innvandrere og inkludering
    dict(tema="09", id="andel_innvandrere", navn="Andel innvandrere", enhet="%", desimaler=0,
         beskrivelse="Innvandrere som andel av befolkningen.", kilde="SSB", retning=1,
         les=lambda: les_bred("09_Innvandrere og inkludering/Innvandrerbefolkningen/andel_innvandrere_bosatt.csv", "Region", r"Andel bosatt.*")),
    dict(tema="09", id="arbeidsinnvandrere", navn="Andel arbeidsinnvandrere", enhet="%", desimaler=0,
         beskrivelse="Andel av innvandrerne som har arbeid som innvandringsgrunn.", kilde="SSB", retning=1,
         les=lambda: les_bred("09_Innvandrere og inkludering/Innvandrerbefolkningen/andel_arbeidsinnvandrere.csv", "Region", r"Andel arbeidsinnvandrere.*")),
    dict(tema="09", id="flyktninger", navn="Andel flyktninger", enhet="%", desimaler=0,
         beskrivelse="Andel av innvandrerne som har flukt som innvandringsgrunn.", kilde="SSB", retning=-1,
         les=lambda: les_bred("09_Innvandrere og inkludering/Innvandrerbefolkningen/andel_flyktninger.csv", "Region", r"Andel flyktninger.*")),
    dict(tema="09", id="lavinntekt_innv", navn="Innvandrere i lavinntekt", enhet="%", desimaler=1,
         beskrivelse="Andel innvandrere 25 år+ i husholdninger med vedvarende lavinntekt (EU60, 3-årsperiode). "
                     "Manglende verdier er skjermet på grunn av få personer.",
         kilde="FHI Kommunehelsa", retning=-1,
         les=lambda: les_fhi_lavinntekt("09_Innvandrere og inkludering/Arbeid og inntekt/andel_innvandrere_i_lavinntekt_fhi.csv")),
]


# %%
################## Bygg datasett

def til_verdi(x, desimaler):
    return None if pd.isna(x) else round(float(x), desimaler)


indikatorer = []
for ind in INDIKATORER:
    if ind["retning"] not in (1, -1):
        raise ValueError(f"{ind['id']}: retning må være 1 (høyere er bedre) eller -1 (lavere er bedre)")
    serie, periode = ind["les"]()
    serie = serie[~serie.index.duplicated()]
    verdier = {navn: til_verdi(serie.get(navn), ind["desimaler"]) for _, navn in KOMMUNER}
    referanser = {r: til_verdi(serie.get(r), ind["desimaler"]) for r in REFERANSER}
    if referanser["Telemark"] is None:
        raise ValueError(f"{ind['id']}: mangler Telemark-verdi (trengs som midtpunkt i fargeskalaen)")
    indikatorer.append({
        "id": ind["id"], "tema": ind["tema"], "navn": ind["navn"], "enhet": ind["enhet"],
        "desimaler": ind["desimaler"], "beskrivelse": ind["beskrivelse"], "kilde": ind["kilde"],
        "retning": ind["retning"], "periode": ind.get("periode") or periode or "siste år",
        "verdier": verdier, "referanser": referanser,
    })
    print(f"{ind['tema']} {ind['navn']:<30} {indikatorer[-1]['periode']:<12} Telemark={referanser['Telemark']}")

brukte = sorted({i["tema"] for i in indikatorer})
data = {
    "oppdatert": date.today().isoformat(),
    "kommuner": [{"nr": nr, "navn": navn, "sentralitet": sentralitet[nr]} for nr, navn in KOMMUNER],
    "sentralitetsklasser": {str(k): v for k, v in SENTRALITET_NAVN.items()},
    "referanser": REFERANSER,
    "temaer": [{"nr": nr, "navn": TEMAER[nr]} for nr in brukte],
    "indikatorer": indikatorer,
}

# %%
(APP_DIR / "data.js").write_text(
    "// Generert av build_data.py - ikke rediger manuelt\nwindow.HEATMAP_DATA = "
    + json.dumps(data, ensure_ascii=False, indent=1) + ";\n",
    encoding="utf-8",
)
print(f"Skrev {len(indikatorer)} indikatorer til {APP_DIR / 'data.js'}")
