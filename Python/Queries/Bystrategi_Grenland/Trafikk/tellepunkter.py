import os

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente alle trafikkregistreringspunkter (tellepunkter) i Telemark fra Trafikkdata sitt API

# Erstatter Power BI-tabellene "Bil - Tellepunkt" og "Sykkel - Tellepunkt" i Grenlandsbarometeret.
#
# Csv-filen har alle tellepunktene i fylket (bil og sykkel, også punkter som er ute av drift).
# Power BI filtrerer selv: bil = VEHICLE + OPERATIONAL + CONTINUOUS, sykkel = BICYCLE + OPERATIONAL.
API_URL = "https://trafikkdata-api.atlas.vegvesen.no"

GRAPHQL_QUERY = """
{ trafficRegistrationPoints(searchQuery: {countyNumbers: [40]}) {
    id name trafficRegistrationType operationalStatus registrationFrequency
    location {
      municipality { name number }
      coordinates { latLon { lat lon } }
      roadReference { shortForm roadCategory { id } }
    }
  }
}
"""

try:
    data = fetch_data(
        API_URL,
        payload={"query": GRAPHQL_QUERY},
        error_messages=error_messages,
        query_name="Tellepunkter Telemark",
        response_type="json",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

if data.get("errors"):
    raise RuntimeError(f"GraphQL-feil: {data['errors']}")

punkter = data["data"]["trafficRegistrationPoints"]
print(f"Antall tellepunkter: {len(punkter)}")

# %% Flate ut til én rad per tellepunkt (samme kolonner som Power BI-tabellene)

rows = []
for p in punkter:
    loc = p.get("location") or {}
    kommune = loc.get("municipality") or {}
    latlon = (loc.get("coordinates") or {}).get("latLon") or {}
    vegref = loc.get("roadReference") or {}
    rows.append(
        {
            "Tellepunkt ID": p["id"],
            "Vegreferanse": vegref.get("shortForm"),
            "Vegkategori": (vegref.get("roadCategory") or {}).get("id"),
            "Tellepunkt navn": p["name"],
            "Trafikktype": p["trafficRegistrationType"],
            "Status": p["operationalStatus"],
            "Type": p["registrationFrequency"],
            "Kommune": kommune.get("name"),
            "Kommunenummer": kommune.get("number"),
            "Koordinat - bredde": latlon.get("lat"),
            "Koordinat - lengde": latlon.get("lon"),
        }
    )

df = pd.DataFrame(rows)

# Sykkelpunktene heter f.eks. "Kjørbekk sykkeltellepunkt" eller "Menstad bru sykkel, Porsgrunn".
# Power Query kortet ned navnene på sykkelpunktene; vi gjør det samme, bare for sykkelpunktene.
er_sykkel = df["Trafikktype"] == "BICYCLE"
for tekst in [" sykkeltellepunkt", " sykkel", ", Porsgrunn"]:
    df.loc[er_sykkel, "Tellepunkt navn"] = df.loc[er_sykkel, "Tellepunkt navn"].str.replace(tekst, "", regex=False)

KATEGORI = {"E": ("Europaveg", 1), "R": ("Riksveg", 2), "F": ("Fylkesveg", 3), "K": ("Kommunal veg", 4)}
df["Kategoritekst"] = df["Vegkategori"].map(lambda k: KATEGORI.get(k, (None, None))[0])
df["Kategorisortering"] = df["Vegkategori"].map(lambda k: KATEGORI.get(k, (None, None))[1]).astype("Int64")
df["Kommunenummer"] = df["Kommunenummer"].astype("Int64")

df = df.sort_values("Tellepunkt ID").reset_index(drop=True)

print(df.groupby(["Trafikktype", "Status", "Type"]).size())
print(df.head(10))

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "tellepunkter.csv"
task_name = "Bystrategi Grenland - Tellepunkter"
github_folder = "Data/Bystrategi_Grenland/Trafikk"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Tellepunkt navn", "Status", "Type", "Vegreferanse", "Koordinat - bredde", "Koordinat - lengde"],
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
