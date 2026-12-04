import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente listen over alle tellepunkter i Telemark

# Erstatter Power BI-tabellene "Bil og sykkel - data MDT" (månedsdøgntrafikk) og
# "Bil og sykkel - data ÅDT" (årsdøgntrafikk) i Grenlandsbarometeret, med alle hjelpespørringene
# ("getData ...", "getData medpunkter ...", "data MDT/ÅDT totalt/lengdeklasser").
#
# Power Query sendte to-tre spørringer per tellepunkt og år, og stoppet etter 250 tellepunkter for
# MDT. Her sender vi én spørring per tellepunkt som henter både MDT for alle årene (som aliaser
# y2019, y2020, ...) og ÅDT, for alle tellepunktene i fylket (bil og sykkel). Spørringene kjøres
# noen få om gangen i parallell; hele skriptet tar noen minutter.
API_URL = "https://trafikkdata-api.atlas.vegvesen.no"
FOERSTE_AAR_MDT = 2019
ANTALL_PARALLELLE = 5

try:
    punkt_data = fetch_data(
        API_URL,
        payload={
            "query": "{ trafficRegistrationPoints(searchQuery: {countyNumbers: [40]}) "
            "{ id name trafficRegistrationType location { municipality { name } } } }"
        },
        error_messages=error_messages,
        query_name="Tellepunkter Telemark",
        response_type="json",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

punkter = punkt_data["data"]["trafficRegistrationPoints"]
print(f"Antall tellepunkter: {len(punkter)}")

# %% Hente MDT og ÅDT for hvert tellepunkt

VOLUM = "total { volume { average } coverage { percentage } } " \
        "byLengthRange { lengthRange { lowerBound upperBound } total { volume { average } coverage { percentage } } }"
MDT_AAR = list(range(FOERSTE_AAR_MDT, date.today().year + 1))
PUNKT_QUERY = (
    '{ trafficData(trafficRegistrationPointId: "%s") { volume { average { daily { '
    + " ".join(f"y{aar}: byMonth(year: {aar}) {{ year month {VOLUM} }}" for aar in MDT_AAR)
    + f" byYear {{ year {VOLUM} }} }} }} }} }} }}"
)


def hent_punkt(punkt_id, forsok=3):
    """Henter volumdata for ett tellepunkt. Prøver på nytt ved nettverks- eller GraphQL-feil."""
    for nr in range(1, forsok + 1):
        try:
            svar = fetch_data(API_URL, payload={"query": PUNKT_QUERY % punkt_id}, error_messages=[],
                              query_name=f"Tellepunkt {punkt_id}", response_type="json")
            if not svar.get("errors"):
                return svar["data"]["trafficData"]["volume"]["average"]["daily"]
            feil = svar["errors"]
        except Exception as e:
            feil = str(e)
        if nr < forsok:
            time.sleep(5 * nr)
    error_messages.append(f"Tellepunkt {punkt_id}: {feil}")
    return None


start = time.time()
with ThreadPoolExecutor(max_workers=ANTALL_PARALLELLE) as pool:
    volumdata = dict(zip([p["id"] for p in punkter], pool.map(hent_punkt, [p["id"] for p in punkter])))
print(f"Hentet volumdata for {len(volumdata)} tellepunkter på {time.time() - start:.0f} sekunder")

# Vi publiserer ikke en ufullstendig tabell: da ville tellepunkter forsvinne fra Power BI til neste kjøring
mangler = [pid for pid, v in volumdata.items() if v is None]
if mangler:
    print(f"Klarte ikke å hente {len(mangler)} tellepunkter: {error_messages}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Flate ut til tabeller (samme kolonner som Power BI-tabellene)


def lengde_tekst(lengthRange):
    """Som i Power Query: tom nedre grense = 1, tom øvre grense = 27, desimalkomma ("1-5,6", "5,6-27")."""
    nedre = lengthRange["lowerBound"] if lengthRange["lowerBound"] is not None else 1
    ovre = lengthRange["upperBound"] if lengthRange["upperBound"] is not None else 27
    return f"{nedre:g}-{ovre:g}".replace(".", ",")


def volumrader(periode, felles):
    """Én rad for alle kjøretøylengder og én per lengdeklasse (bare under/over 5,6 m beholdes senere)."""
    rader = [dict(felles, Kjøretøylengde="Alle lengder",
                  Volum=((periode.get("total") or {}).get("volume") or {}).get("average"),
                  Dekning=((periode.get("total") or {}).get("coverage") or {}).get("percentage"))]
    for klasse in periode.get("byLengthRange") or []:
        rader.append(dict(felles, Kjøretøylengde=lengde_tekst(klasse["lengthRange"]),
                          Volum=((klasse.get("total") or {}).get("volume") or {}).get("average"),
                          Dekning=((klasse.get("total") or {}).get("coverage") or {}).get("percentage")))
    return rader


mdt_rader, adt_rader = [], []
for p in punkter:
    daglig = volumdata[p["id"]]
    felles = {
        # Power Query fylte Type med navnet på GraphQL-feltet ("trafficData"); vi bruker heller
        # trafikktypen (VEHICLE/BICYCLE). Kolonnen brukes ikke i rapporten.
        "Type": p["trafficRegistrationType"],
        "Tellepunkt ID": p["id"],
        "Tellepunkt navn": p["name"],
        "Kommune": ((p.get("location") or {}).get("municipality") or {}).get("name"),
    }
    for aar in MDT_AAR:
        for maaned in daglig.get(f"y{aar}") or []:
            mdt_rader += volumrader(maaned, dict(felles, År=maaned["year"], Måned=maaned["month"]))
    for aar in daglig.get("byYear") or []:
        adt_rader += volumrader(aar, dict(felles, År=aar["year"]))

LENGDER = ["Alle lengder", "1-5,6", "5,6-27"]

df_mdt = pd.DataFrame(mdt_rader)
df_mdt = df_mdt[df_mdt["Kjøretøylengde"].isin(LENGDER)].rename(columns={"Volum": "Månedsdøgntrafikk"})
df_mdt["Månedsdøgntrafikk"] = df_mdt["Månedsdøgntrafikk"].astype("Int64")
df_mdt["Dato"] = pd.to_datetime(dict(year=df_mdt["År"], month=df_mdt["Måned"], day=1)).dt.strftime("%Y-%m-%d")
df_mdt["Korrigert"] = None  # Tom kolonne, som i Power Query
df_mdt = df_mdt[["Type", "Tellepunkt ID", "Tellepunkt navn", "Kommune", "År", "Måned", "Månedsdøgntrafikk",
                 "Dekning", "Kjøretøylengde", "Dato", "Korrigert"]]
df_mdt["Kjøretøylengde"] = pd.Categorical(df_mdt["Kjøretøylengde"], LENGDER)
df_mdt = df_mdt.sort_values(["Tellepunkt ID", "År", "Måned", "Kjøretøylengde"]).reset_index(drop=True)
df_mdt["Kjøretøylengde"] = df_mdt["Kjøretøylengde"].astype(str)

df_adt = pd.DataFrame(adt_rader)
df_adt = df_adt[df_adt["Kjøretøylengde"].isin(LENGDER)].rename(columns={"Volum": "Årsdøgntrafikk"})
df_adt["Årsdøgntrafikk"] = df_adt["Årsdøgntrafikk"].astype("Int64")
df_adt["Dato"] = df_adt["År"].astype(str) + "-01-01"
df_adt = df_adt[["Type", "Tellepunkt ID", "Tellepunkt navn", "Kommune", "År", "Årsdøgntrafikk", "Dekning",
                 "Kjøretøylengde", "Dato"]]
df_adt["Kjøretøylengde"] = pd.Categorical(df_adt["Kjøretøylengde"], LENGDER)
df_adt = df_adt.sort_values(["Tellepunkt ID", "År", "Kjøretøylengde"]).reset_index(drop=True)
df_adt["Kjøretøylengde"] = df_adt["Kjøretøylengde"].astype(str)

print(f"MDT: {len(df_mdt)} rader fra {df_mdt['Tellepunkt ID'].nunique()} tellepunkter, "
      f"{df_mdt['Dato'].min()} til {df_mdt['Dato'].max()}")
print(df_mdt.head(10))
print(f"ÅDT: {len(df_adt)} rader fra {df_adt['Tellepunkt ID'].nunique()} tellepunkter, "
      f"{df_adt['År'].min()} til {df_adt['År'].max()}")
print(df_adt.head(10))

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name1 = "manedsdogntrafikk.csv"
file_name2 = "arsdogntrafikk.csv"
task_name = "Bystrategi Grenland - Dogntrafikk tellepunkter"
github_folder = "Data/Bystrategi_Grenland/Trafikk"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data1 = handle_output_data(
    df_mdt, file_name1, github_folder, temp_folder, keepcsv=True,
    value_columns=["Månedsdøgntrafikk", "Dekning"],
)
is_new_data2 = handle_output_data(
    df_adt, file_name2, github_folder, temp_folder, keepcsv=True,
    value_columns=["Årsdøgntrafikk", "Dekning"],
)

# Write the "New Data" status to a unique log file
log_dir = os.environ.get("LOG_FOLDER", os.getcwd())
task_name_safe = task_name.replace(".", "_").replace(" ", "_")
new_data_status_file = os.path.join(log_dir, f"new_data_status_{task_name_safe}.log")

with open(new_data_status_file, "w", encoding="utf-8") as log_file:
    log_file.write(f"{task_name_safe},multiple_files,{'Yes' if (is_new_data1 or is_new_data2) else 'No'}\n")

if is_new_data1:
    print(f"New data detected in {file_name1} and pushed to GitHub.")
else:
    print(f"No new data detected in {file_name1}.")

if is_new_data2:
    print(f"New data detected in {file_name2} and pushed to GitHub.")
else:
    print(f"No new data detected in {file_name2}.")

print(f"New data status log written to {new_data_status_file}")
