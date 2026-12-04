import os
from datetime import date

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente vegtrafikkindeks for Grenland fra Trafikkdata sitt GraphQL-API

# Erstatter Power BI-tabellen "Bil - Vegtrafikkindeks by siste 8 år" i Grenlandsbarometeret
# (og de åtte hjelpespørringene "Vegtrafikkindeks by År-1" ... "År-8").
#
# API-et til Trafikkdataportalen (https://trafikkdata.atlas.vegvesen.no/om-api) er et åpent
# GraphQL-API uten autentisering. INDEX_ID 955 er Statens vegvesen sin egendefinerte ("CUSTOM")
# vegtrafikkindeks for Grenland. Indeksen for et helt år publiseres med beregningsmåned desember
# (rullerende 12 måneder), vanligvis i januar/februar året etter.
#
# I stedet for å hente "fjoråret og 7 år bakover" som Power Query gjorde, går vi bakover fra
# inneværende år og tar med de ANTALL_AAR siste årene som faktisk er publisert. Da kommer et nytt
# år med automatisk så snart det er publisert, og vi mister ikke et år i januar før publisering.
API_URL = "https://trafikkdata-api.atlas.vegvesen.no"
INDEX_ID = 955
ANTALL_AAR = 8

GRAPHQL_QUERY = """
{{ publishedAreaTrafficVolumeIndex(id: {index_id}, year: {year}, month: 12) {{
    name
    period {{ calculationMonth {{ year }} }}
    aggregatedTrafficVolumeIndex(areaTypes: [CUSTOM]) {{
      area {{ name }}
      byRoadCategoryCombination {{
        roadCategoryCombination
        last12MonthsIndicesByDayType {{
          dayType
          byLengthRange {{
            lengthRange {{ representation }}
            volumeIndexNumber {{ percentageChange }}
          }}
        }}
      }}
    }}
  }}
}}
"""

responses = {}
query_year = date.today().year

# Maks 4 år ekstra forsøk, i tilfelle enkelte år mangler
while len(responses) < ANTALL_AAR and query_year >= date.today().year - ANTALL_AAR - 4:
    try:
        data = fetch_data(
            API_URL,
            payload={"query": GRAPHQL_QUERY.format(index_id=INDEX_ID, year=query_year)},
            error_messages=error_messages,
            query_name=f"Vegtrafikkindeks {query_year}",
            response_type="json",
        )
    except Exception as e:
        print(f"Error occurred: {e}")
        raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

    errors = data.get("errors") or []
    if (data.get("data") or {}).get("publishedAreaTrafficVolumeIndex"):
        responses[query_year] = data
    elif errors and all((e.get("extensions") or {}).get("ErrorType") != "NO_DATA" for e in errors):
        error_messages.append(f"GraphQL-feil for {query_year}: {errors}")
    else:
        # API-et svarer med ErrorType NO_DATA når året ikke er publisert ennå
        print(f"Ingen publisert indeks for {query_year} (ennå), hopper over.")
    query_year -= 1

print(f"Hentet indeks for årene: {sorted(responses)}")

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Flate ut svaret til én rad per kombinasjon (vegkategori x døgntype x kjøretøylengde)

DOEGN = {"ALL": "Alle", "WEEKDAY": "Ukedøgn", "WEEKEND": "Helgedøgn"}
LENGDE = {"[..,..)": "Alle", "[..,5.6)": "< 5,6m", "[5.6,..)": "> 5,6m"}

rows = []
for data in responses.values():
    for index_entry in data["data"]["publishedAreaTrafficVolumeIndex"]:
        for area_entry in index_entry["aggregatedTrafficVolumeIndex"] or []:
            for kombinasjon in area_entry["byRoadCategoryCombination"]:
                for per_doegn in kombinasjon["last12MonthsIndicesByDayType"]:
                    for per_lengde in per_doegn["byLengthRange"]:
                        rows.append(
                            {
                                "Indeksnavn": index_entry["name"],
                                "År": index_entry["period"]["calculationMonth"]["year"],
                                "Område": area_entry["area"]["name"],
                                # Samme som Text.Proper i Power Query:
                                # EUROPAVEG_RIKSVEG_... -> Europaveg_Riksveg_...
                                "Vegkategori": kombinasjon["roadCategoryCombination"].title(),
                                "Døgn": DOEGN.get(per_doegn["dayType"]),
                                "Kjøretøylengde": LENGDE.get(per_lengde["lengthRange"]["representation"]),
                                "Indeks": (per_lengde["volumeIndexNumber"] or {}).get("percentageChange"),
                            }
                        )

df_long = pd.DataFrame(rows)
print(f"Alle kombinasjoner: {len(df_long)} rader")
print(df_long.head(10))

# %% Filtrere og legge til beregnede kolonner (samme som Power Query-tabellen)

df = df_long[
    (df_long["Vegkategori"] == "Europaveg_Riksveg_Fylkesveg_Kommunalveg")
    & (df_long["Døgn"] == "Alle")
    & (df_long["Kjøretøylengde"] == "< 5,6m")
].copy()

df["Indeks"] = pd.to_numeric(df["Indeks"]).round(2)
df["År"] = df["År"].astype("Int64")

# Skala for målervisualet: +/-5 når endringen er liten, ellers +/-10
df["Maksverdi"] = df["Indeks"].abs().gt(5.0).map({True: 10, False: 5}).astype("Int64")
df["Minverdi"] = -df["Maksverdi"]
df["Målverdi"] = pd.array([0] * len(df), dtype="Int64")
df["Dato"] = pd.to_datetime(df["År"].astype(str) + "-12-31").dt.strftime("%Y-%m-%d")

df = df.sort_values("År", ascending=False).reset_index(drop=True)

print(f"Antall rader: {len(df)}")
print(df)

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "vegtrafikkindeks.csv"
task_name = "Bystrategi Grenland - Vegtrafikkindeks"
github_folder = "Data/Bystrategi_Grenland/Trafikk"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Indeks", "Maksverdi", "Minverdi"],
)

# Write the "New Data" status to a unique log file
log_dir = os.environ.get("LOG_FOLDER", os.getcwd())
task_name_safe = task_name.replace(".", "_").replace(" ", "_")
new_data_status_file = os.path.join(log_dir, f"new_data_status_{task_name_safe}.log")

with open(new_data_status_file, "w", encoding="utf-8") as log_file:
    log_file.write(f"{task_name_safe},{file_name},{'Yes' if is_new_data else 'No'}\n")

if is_new_data:
    print("New data detected and pushed to GitHub.")
else:
    print("No new data detected.")

print(f"New data status log written to {new_data_status_file}")
