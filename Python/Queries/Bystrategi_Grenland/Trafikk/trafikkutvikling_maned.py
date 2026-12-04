import os
from datetime import date

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente månedlig vegtrafikkindeks for Grenland fra Trafikkdata sitt GraphQL-API

# Erstatter Power BI-tabellen "Bil - Trafikkutvikling måned siste 5 år" i Grenlandsbarometeret
# (og de seks hjelpespørringene "Trafikkutvikling måned by" ... "(år-5)").
#
# Samme indeks som vegtrafikkindeks.py (INDEX_ID 955, Grenland), men her henter vi indeksen for hver
# enkelt måned (endring fra samme måned året før) i stedet for for hele året. Når vi spør uten måned,
# svarer API-et med alle publiserte måneder i året. Inneværende år og de fem foregående hentes.
API_URL = "https://trafikkdata-api.atlas.vegvesen.no"
INDEX_ID = 955
ANTALL_AAR_BAKOVER = 5

GRAPHQL_QUERY = """
{{ publishedAreaTrafficVolumeIndex(id: {index_id}, year: {year}) {{
    name
    period {{ calculationMonth {{ year month }} }}
    aggregatedTrafficVolumeIndex(areaTypes: [CUSTOM]) {{
      area {{ name }}
      byRoadCategoryCombination {{
        roadCategoryCombination
        monthIndicesByDayType {{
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
for query_year in range(date.today().year, date.today().year - ANTALL_AAR_BAKOVER - 1, -1):
    try:
        data = fetch_data(
            API_URL,
            payload={"query": GRAPHQL_QUERY.format(index_id=INDEX_ID, year=query_year)},
            error_messages=error_messages,
            query_name=f"Trafikkutvikling måned {query_year}",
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
        # I januar er det ofte ingen publiserte måneder for inneværende år ennå
        print(f"Ingen publisert indeks for {query_year} (ennå), hopper over.")

print(f"Hentet indeks for årene: {sorted(responses)}")

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Flate ut svaret til én rad per måned og kombinasjon (vegkategori x døgntype x kjøretøylengde)

DOEGN = {"ALL": "Alle", "WEEKDAY": "Ukedøgn", "WEEKEND": "Helgedøgn"}
LENGDE = {"[..,..)": "Alle", "[..,5.6)": "< 5,6m", "[5.6,..)": "> 5,6m"}

rows = []
for data in responses.values():
    for index_entry in data["data"]["publishedAreaTrafficVolumeIndex"]:
        maaned = index_entry["period"]["calculationMonth"]
        for area_entry in index_entry["aggregatedTrafficVolumeIndex"] or []:
            for kombinasjon in area_entry["byRoadCategoryCombination"]:
                for per_doegn in kombinasjon["monthIndicesByDayType"] or []:
                    for per_lengde in per_doegn["byLengthRange"]:
                        rows.append(
                            {
                                "Indeksnavn": index_entry["name"],
                                "År": maaned["year"],
                                "Måned": maaned["month"],
                                "Område": area_entry["area"]["name"],
                                # Samme som Text.Proper i Power Query
                                "Vegkategori": kombinasjon["roadCategoryCombination"].title(),
                                "Døgn": DOEGN.get(per_doegn["dayType"]),
                                "Kjøretøylengde": LENGDE.get(per_lengde["lengthRange"]["representation"]),
                                "Indeks": (per_lengde["volumeIndexNumber"] or {}).get("percentageChange"),
                            }
                        )

df_long = pd.DataFrame(rows)
print(f"Alle kombinasjoner: {len(df_long)} rader")
print(df_long.head(10))

# %% Filtrere og legge til dato (samme som Power Query-tabellen)

# Power BI-tabellen har alle døgntyper og kjøretøylengder (de velges med slicere i rapporten),
# men bare vegkategorien "alle veger".
df = df_long[df_long["Vegkategori"] == "Europaveg_Riksveg_Fylkesveg_Kommunalveg"].copy()

df["Indeks"] = pd.to_numeric(df["Indeks"]).round(2)
df["Dato"] = pd.to_datetime(dict(year=df["År"], month=df["Måned"], day=1)).dt.strftime("%Y-%m-%d")

df = df[["Indeksnavn", "Dato", "År", "Måned", "Område", "Vegkategori", "Døgn", "Kjøretøylengde", "Indeks"]]
df = df.sort_values(["Dato", "Døgn", "Kjøretøylengde"]).reset_index(drop=True)

print(f"Antall rader: {len(df)}, måneder {df['Dato'].min()} til {df['Dato'].max()}")
print(df.head(10))

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "trafikkutvikling_maned.csv"
task_name = "Bystrategi Grenland - Trafikkutvikling maned"
github_folder = "Data/Bystrategi_Grenland/Trafikk"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Indeks"],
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
