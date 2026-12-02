# %%
# Bygger datagrunnlaget for oversikten over virksomheter i Telemark.
#
# Leser geodata_bedrifter_api.csv (Geodata AS / Brønnøysundregistrene) fra GitHub, beholder
# laveste nivå (virksomheter som ikke er overordnet enhet for en annen enhet i datasettet,
# samme regel som i geodata_bedrifter.py), og kobler på næringsstruktur fra SSB Klass.
# Skriver data.js (window.VIRKSOMHETER_DATA = {...}) ved siden av index.html, slik at siden
# virker både fra GitHub Pages og ved å åpne index.html direkte fra disk (file://).
#
# Næringskodene i datasettet er SN2025. standard_for_naeringsgruppering.csv i Data/ blander
# SN2007-koder med SN2025-navn på næringshovedområdene, så her hentes SN2025 direkte fra
# Klass (klassifikasjon 6, gyldig i dag).

import io
import json
from datetime import date
from pathlib import Path

import pandas as pd
import requests

APP_DIR = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()

GEODATA_URL = (
    "https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/Data/"
    "03_Arbeid%20og%20n%C3%A6ringsliv/02_N%C3%A6ringsliv/Virksomheter/geodata_bedrifter_api.csv"
)
KLASS_URL = "https://data.ssb.no/api/klass/v1/classifications/6/codesAt.json"

KOMMUNER = [
    ("4001", "Porsgrunn"), ("4003", "Skien"), ("4005", "Notodden"), ("4010", "Siljan"),
    ("4012", "Bamble"), ("4014", "Kragerø"), ("4016", "Drangedal"), ("4018", "Nome"),
    ("4020", "Midt-Telemark"), ("4022", "Seljord"), ("4024", "Hjartdal"), ("4026", "Tinn"),
    ("4028", "Kviteseid"), ("4030", "Nissedal"), ("4032", "Fyresdal"), ("4034", "Tokke"),
    ("4036", "Vinje"),
]

# Underenheter har ikke egen organisasjonsform; de får organisasjonsformen til enheten de hører til.
UNDERENHET = "Underenhet til næringsdrivende og offentlig forvaltning"
UKJENT_ORGFORM = "Ukjent (hovedenhet utenfor Telemark)"

# %%
################## Hent data

resp = requests.get(GEODATA_URL, timeout=120)
resp.raise_for_status()
df = pd.read_csv(io.BytesIO(resp.content), dtype=str, encoding="utf-8")
print(f"Lest {len(df):,} enheter fra Geodata")

resp = requests.get(KLASS_URL, params={"date": date.today().isoformat(), "language": "nb"},
                    headers={"Accept": "application/json"}, timeout=60)
resp.raise_for_status()
klass = {c["code"]: c for c in json.loads(resp.content.decode("utf-8"))["codes"]}
print(f"Lest {len(klass):,} koder fra SSB Klass (SN2025)")

# %%
################## Laveste nivå og ansatte

df["ansatte"] = pd.to_numeric(df["Antall ansatte"], errors="coerce")
df["lat"] = pd.to_numeric(df["Lat"].str.replace(",", "."), errors="coerce")
df["lon"] = pd.to_numeric(df["Lon"].str.replace(",", "."), errors="coerce")

overordnede = set(df["firorgnrknytning"].dropna())
enheter = df.set_index("firorgnr")

lav = df[~df["firorgnr"].isin(overordnede)].copy()
print(f"Laveste nivå: {len(lav):,} enheter, {lav['ansatte'].sum():,.0f} ansatte")

# Kun virksomheter med registrerte ansatte og koordinater kan vises i kartet
uten_koord = lav[(lav["ansatte"] >= 1) & lav["lat"].isna()]
if len(uten_koord):
    print(f"Utelatt {len(uten_koord)} virksomheter med ansatte men uten koordinater:",
          ", ".join(uten_koord["Bedriftsnavn"].head(5)))
lav = lav[(lav["ansatte"] >= 1) & lav["lat"].notna()].copy()
print(f"Med ansatte og koordinater: {len(lav):,} virksomheter, {lav['ansatte'].sum():,.0f} ansatte")

# %%
################## Overordnet enhet og organisasjonsform

def overordnet(orgnr, felt):
    if pd.isna(orgnr) or orgnr not in enheter.index:
        return None
    return enheter.at[orgnr, felt]

lav["overordnet"] = lav["firorgnrknytning"].map(lambda o: overordnet(o, "Bedriftsnavn"))
lav["orgform"] = lav["Organisasjonsform"]
er_underenhet = lav["orgform"].eq(UNDERENHET) | lav["orgform"].isna()
lav["underenhet"] = er_underenhet
lav.loc[er_underenhet, "orgform"] = lav.loc[er_underenhet, "firorgnrknytning"].map(
    lambda o: overordnet(o, "Organisasjonsform"))
lav["orgform"] = lav["orgform"].fillna(UKJENT_ORGFORM).replace(UNDERENHET, UKJENT_ORGFORM)

# %%
################## Næring (SN2025)

def klass_kode(kode):
    """Finn nærmeste kode i Klass (gamle SN2007-koder som 43.220 faller tilbake til 43.22 / 43)."""
    for k in (kode, kode[:5], kode[:4], kode[:2]):
        if k in klass:
            return k
    return None

def hierarki(kode):
    k = klass_kode(kode)
    if k is None:
        return None, None
    nivaaer = {}
    while k:
        nivaaer[klass[k]["level"]] = k
        k = klass[k]["parentCode"]
    return nivaaer.get("1"), nivaaer.get("2")

nace = lav["NACE-kode (numerisk)"].fillna("00.000")
h = nace.map(hierarki)
lav["seksjon"] = h.str[0].fillna("?")
lav["naering"] = h.str[1].fillna("00")
lav["nacekode"] = nace.where(lav["seksjon"] != "?", "")
lav["nacetittel"] = lav["Nacetittel1"].fillna("Uoppgitt næring")
print("Uten næringskode:", (lav["seksjon"] == "?").sum())

# %%
################## Kommune

kommunenr = {nr for nr, _ in KOMMUNER}
ukjent_kommune = set(lav["Kommunenummer"]) - kommunenr
if ukjent_kommune:
    raise ValueError(f"Ukjente kommunenummer {ukjent_kommune} - ny kommuneinndeling? Oppdater KOMMUNER.")

# %%
################## Skriv data.js (kolonnevis, med oppslagslister for gjentatte tekster)

lav = lav.sort_values("ansatte", ascending=False).reset_index(drop=True)

def oppslag(serie):
    verdier = sorted(serie.dropna().unique())
    idx = {v: i for i, v in enumerate(verdier)}
    return verdier, [idx[v] if pd.notna(v) else -1 for v in serie]

seksjoner = sorted(set(lav["seksjon"]))
naeringer = sorted(set(lav["naering"]))
titler, titler_idx = oppslag(lav["nacetittel"])
orgformer, orgform_idx = oppslag(lav["orgform"])
overordnet_navn, overordnet_idx = oppslag(lav["overordnet"])
kommune_idx = {nr: i for i, (nr, _) in enumerate(KOMMUNER)}

def navn(k, standard):
    return klass[k]["name"] if k in klass else standard

def kortnavn(k, standard):
    return (klass[k].get("shortName") or klass[k]["name"]) if k in klass else standard

load_date = df["load_date"].dropna().max()
data = {
    "bygget": date.today().isoformat(),
    "hentet": load_date[:10] if isinstance(load_date, str) else None,
    "kommuner": [{"nr": nr, "navn": n} for nr, n in KOMMUNER],
    "seksjoner": [{"kode": s, "navn": navn(s, "Uoppgitt næring"), "kort": kortnavn(s, "Uoppgitt næring")}
                  for s in seksjoner],
    "naeringer": [{"kode": n, "navn": navn(n, "Uoppgitt næring"), "kort": kortnavn(n, "Uoppgitt næring"),
                   "seksjon": klass[n]["parentCode"] if n in klass else "?"} for n in naeringer],
    "titler": titler,
    "orgformer": orgformer,
    "overordnet": overordnet_navn,
    "kolonner": {
        "navn": lav["Bedriftsnavn"].tolist(),
        "orgnr": lav["firorgnr"].tolist(),
        "kommune": [kommune_idx[k] for k in lav["Kommunenummer"]],
        "lat": lav["lat"].round(5).tolist(),
        "lon": lav["lon"].round(5).tolist(),
        "ansatte": lav["ansatte"].astype(int).tolist(),
        "seksjon": [seksjoner.index(s) for s in lav["seksjon"]],
        "naering": [naeringer.index(n) for n in lav["naering"]],
        "nacekode": lav["nacekode"].tolist(),
        "tittel": titler_idx,
        "orgform": orgform_idx,
        "overordnet": overordnet_idx,
        "underenhet": lav["underenhet"].astype(int).tolist(),
        "etablert": lav["Dato for etablering"].fillna("").str[:10].tolist(),
    },
}

(APP_DIR / "data.js").write_text(
    "// Generert av build_data.py - ikke rediger manuelt\nwindow.VIRKSOMHETER_DATA = "
    + json.dumps(data, ensure_ascii=False, separators=(",", ":")) + ";\n",
    encoding="utf-8",
)
print(f"Skrev {len(lav):,} virksomheter til {APP_DIR / 'data.js'} "
      f"({(APP_DIR / 'data.js').stat().st_size / 1e6:.1f} MB)")
