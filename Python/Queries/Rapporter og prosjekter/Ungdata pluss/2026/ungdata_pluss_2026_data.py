import math
import os

import pandas as pd

# Import the utility functions from the Helper_scripts folder
from Helper_scripts.github_functions import handle_output_data

## Ungdata pluss 2026: kart-CSVer til Datawrapper, én fil per indikator per tidspunkt.
##   - Indikatorer med to tidspunkter (T1: 5.–7. trinn 2023, T2: 8.–10. trinn 2026) -> multiple_time_points
##   - Indikatorer med ett tidspunkt -> single_time_points
##   - Filnavn: <indikator>_<trinn>.csv, f.eks. skoleveien_5-7.csv
##   - Kolonner: Kommune, Andel, Antall svar, Label, Label+Value
##
## Personvern:
##   - Raden for Telemark tas ikke med (sammen med kommunetallene kunne den avsløre skjulte verdier).
##   - Andel blankes der kildedata er prikket, og der antall_ja eller antall_nei er nøyaktig 1
##     (sensitive_rader.csv), og etiketten får "*" (f.eks. "Notodden<br>*"). Disse radene logges lokalt i
##     sensitive_resultater.csv.
##   - Inndata (utenfor repoet) og sensitive_resultater.csv inneholder uprikkede tall: skal IKKE lastes opp til GitHub.
##
## Ikke registrert i master_script.py (engangsdata). Kartene lages med ungdata_pluss_2026_datawrapper.py.

################# Inndata #################

data_folder = os.path.join(
    os.environ["PYTHONPATH"], "..", "Data", "00_Rapporter og prosjekter", "Ungdata Pluss"
)
# Rå inndata ligger her bare mens filene lages. Ellers ligger de utenfor repoet (Teams: Analysenettverket i
# TFK - Generelt\Prosjekter\Ungdata pluss\Nettsider\Kommuneresultater)
input_folder = os.path.join(data_folder, "Inndata")
input_file = os.path.join(input_folder, "kommunetall_telemark.txt")
sensitive_file = os.path.join(input_folder, "sensitive_rader.csv")
log_file = os.path.join(data_folder, "sensitive_resultater.csv")

df_raw = pd.read_csv(
    input_file, sep=";", encoding="utf-8-sig", decimal=",", dtype={"kommunenr": str}
)
df_sensitive = pd.read_csv(sensitive_file, sep=";", encoding="utf-8-sig")

print(f"Kommunetall: {len(df_raw)} rader")
print(df_raw.head())
print(f"Sensitive rader: {len(df_sensitive)} rader")
print(df_sensitive.head())

## Alle kommunene i kartet (basemap). Kommuner uten tall (Kragerø er ikke med i dataene) får en tom rad,
## slik at navnet vises i kartet.
KOMMUNER = [
    "Bamble", "Drangedal", "Fyresdal", "Hjartdal", "Kragerø", "Kviteseid", "Midt-Telemark", "Nissedal",
    "Nome", "Notodden", "Porsgrunn", "Seljord", "Siljan", "Skien", "Tinn", "Tokke", "Vinje",
]

################# Sensitive verdier #################

keys = ["kommune", "trinn", "indikator"]

# Telemark-raden tas ikke med
df = df_raw[df_raw["kommune"] != "Telemark"].copy()

ukjente = sorted(set(df["kommune"]) - set(KOMMUNER))
if ukjente:
    raise ValueError(f"Kommuner som ikke finnes i kartet: {ukjente}")

df = df.merge(
    df_sensitive[keys + ["andel_prosent", "antall_ja", "antall_nei"]].rename(
        columns={"andel_prosent": "andel_sensitiv"}
    ),
    on=keys,
    how="left",
    validate="one_to_one",
)

# Kontroll: alle radene i sensitive_rader.csv skal finnes i kommunetallene, med samme andel
ikke_funnet = df_sensitive[
    ~df_sensitive.set_index(keys).index.isin(df_raw.set_index(keys).index)
]
if len(ikke_funnet):
    print("Advarsel: rader i sensitive_rader.csv som ikke finnes i kommunetallene:")
    print(ikke_funnet)
avvik = df[df["andel_sensitiv"].notna() & ((df["andel_sensitiv"] - df["andel_prosent"]).abs() > 0.05)]
if len(avvik):
    print("Advarsel: andelen i sensitive_rader.csv er ulik andelen i kommunetallene:")
    print(avvik[keys + ["andel_prosent", "andel_sensitiv"]])


def arsak(rad):
    if rad["prikket"]:
        return "prikket i kildedata"
    if rad["antall_ja"] == 1:
        return "antall_ja = 1"
    if rad["antall_nei"] == 1:
        return "antall_nei = 1"
    return None


df["arsak"] = df.apply(arsak, axis=1)
df["skjult"] = df["arsak"].notna()

print(f"Skjulte verdier: {df['skjult'].sum()}")
print(df.loc[df["skjult"], keys + ["andel_prosent", "n_svar", "antall_ja", "antall_nei", "arsak"]])

################# Filer per indikator og tidspunkt #################

# "5.–7. trinn" -> "5-7"
df["trinn_kode"] = (
    df["trinn"].str.replace(" trinn", "", regex=False).str.replace(".", "", regex=False).str.replace("–", "-")
)

antall_tidspunkter = df.groupby("indikator")["trinn"].nunique()
df["mappe"] = df["indikator"].map(
    lambda i: "multiple_time_points" if antall_tidspunkter[i] > 1 else "single_time_points"
)
df["fil"] = df["indikator"] + "_" + df["trinn_kode"] + ".csv"

print(antall_tidspunkter.sort_values())


def round_half_up(value):
    return int(math.floor(value + 0.5))


def lag_kartfil(d):
    """Kart-CSV for én indikator og ett tidspunkt: én rad per kommune i kartet."""
    d = d.set_index("kommune").reindex(KOMMUNER)
    skjult = d["skjult"].fillna(False).astype(bool)
    andel = d["andel_prosent"].where(~skjult).round(1)
    out = pd.DataFrame(
        {
            "Kommune": KOMMUNER,
            "Andel": andel.values,
            "Antall svar": d["n_svar"].astype("Int64").values,
            "Label": KOMMUNER,
        }
    )
    # Etiketten rundes til hele prosent fra den uavrundede verdien. Skjulte verdier får "*" (forklart i kartets
    # notat); kommuner uten tall (Kragerø) viser bare navnet.
    out["Label+Value"] = [
        f"{label}<br>*" if skjul else (label if pd.isna(verdi) else f"{label}<br>{round_half_up(verdi)}%")
        for label, verdi, skjul in zip(out["Label"], d["andel_prosent"].values, skjult.values)
    ]
    return out


kartfiler = {}
for (mappe, fil), d in df.groupby(["mappe", "fil"], sort=True):
    kartfiler[(mappe, fil)] = lag_kartfil(d)

print(f"{len(kartfiler)} kartfiler:")
for (mappe, fil), out in kartfiler.items():
    print(f"  {mappe}/{fil}: {out['Andel'].notna().sum()} kommuner med verdi")

# Eksempel til kontroll
print(kartfiler[("multiple_time_points", "ensomhet_5-7.csv")])

################# Logg over skjulte verdier (kun lokalt) #################

df_log = df.loc[
    df["skjult"],
    ["kommune", "kommunenr", "bolge", "aar", "trinn", "indikator", "beskrivelse", "andel_prosent", "n_svar",
     "n_elever", "antall_ja", "antall_nei", "arsak", "mappe", "fil"],
].sort_values(["mappe", "fil", "kommune"]).reset_index(drop=True)
df_log["antall_ja"] = df_log["antall_ja"].astype("Int64")
df_log["antall_nei"] = df_log["antall_nei"].astype("Int64")
df_log["n_svar"] = df_log["n_svar"].astype("Int64")

df_log.to_csv(log_file, sep=";", index=False, encoding="utf-8-sig")
print(f"Logg over {len(df_log)} skjulte verdier skrevet til {log_file}")

################# Lagre og last opp til GitHub #################

temp_folder = os.environ.get("TEMP_FOLDER")
value_columns = ["Andel", "Antall svar", "Label+Value"]

for (mappe, fil), out in kartfiler.items():
    github_folder = f"Data/00_Rapporter og prosjekter/Ungdata Pluss/{mappe}"
    is_new_data = handle_output_data(
        out, fil, github_folder, temp_folder, keepcsv=True, value_columns=value_columns
    )
    if is_new_data:
        print(f"{fil}: New data detected and pushed to GitHub.")
    else:
        print(f"{fil}: No new data detected.")
