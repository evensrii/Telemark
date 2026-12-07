import io
import os
import zipfile

import pandas as pd
import requests

from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente jernbanestasjoner fra rutedataene (GTFS) til Vy og Go-Ahead hos Entur

# Erstatter Power BI-tabellen "Jernbane_Stops" i Grenlandsbarometeret (og hjelpespørringene
# "Jernbane_Stops_VyRail", "Jernbane_Stops_GoAhead", "PakkutFil (3)" og "Transformer csv (3)").
# Tabellen brukes til kartet over stasjoner og til relasjonene mot togreisene.
#
# Entur publiserer GTFS-filene som zip uten nøkkel eller ET-Client-Name. Vi leser bare stops.txt
# og beholder stasjonene (NSR:StopPlace med vehicle_type 100 = jernbane), som Power Query gjorde.
# Vy-fila er rundt 75 MB, så nedlastingen tar litt tid.
ZIP_URLER = {
    "Vy": "https://storage.googleapis.com/marduk-production/outbound/gtfs/rb_vyg-aggregated-gtfs.zip",
    "Go-Ahead": "https://storage.googleapis.com/marduk-production/outbound/gtfs/rb_goa-aggregated-gtfs.zip",
}

frames = []
for operator, url in ZIP_URLER.items():
    try:
        respons = requests.get(url, timeout=300)
        respons.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(respons.content)) as z, z.open("stops.txt") as f:
            df_stops = pd.read_csv(f, dtype=str, keep_default_na=False)
    except Exception as e:
        error_messages.append(f"Klarte ikke å hente stops.txt for {operator}: {e}")
        print(f"Error occurred: {e}")
        raise RuntimeError("A critical error occurred during data fetching, stopping execution.")
    print(f"{operator}: {len(df_stops)} stopp i stops.txt")
    frames.append(df_stops)

# %% Filtrere til jernbanestasjoner (samme som Power Query)

df = pd.concat(frames, ignore_index=True)
df["stop_type"] = df["stop_id"].str.rsplit(":", n=1).str[0]       # "NSR:StopPlace"
df["stop_nr"] = df["stop_id"].str.split(":").str[2]                # "NSR:StopPlace:337" -> "337"
df["parent_nr"] = df["parent_station"].str.split(":").str[2].fillna("")
df = df[(df["stop_type"] == "NSR:StopPlace") & (df["vehicle_type"] == "100")]
df = df.drop_duplicates(subset="stop_id").copy()

df["stop_lat"] = pd.to_numeric(df["stop_lat"])
df["stop_lon"] = pd.to_numeric(df["stop_lon"])

df = df[["stop_id", "stop_type", "stop_nr", "stop_name", "stop_lat", "stop_lon", "stop_desc", "location_type",
         "parent_station", "parent_nr", "wheelchair_boarding", "vehicle_type", "platform_code"]]
df = df.sort_values("stop_id").reset_index(drop=True)

# stop_name brukes som nøkkel i relasjonen fra togreisene og må være unik
dupl = df["stop_name"].duplicated(keep=False)
if dupl.any():
    error_messages.append(f"Stasjonsnavn som finnes flere ganger: {sorted(df.loc[dupl, 'stop_name'].unique())}")
    print(f"ADVARSEL: {error_messages[-1]}")

print(f"Antall jernbanestasjoner: {len(df)}")
print(df[df["stop_name"].isin(["Porsgrunn stasjon", "Skien stasjon", "Notodden stasjon"])])

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "jernbane_stasjoner.csv"
task_name = "Bystrategi Grenland - Jernbane stasjoner"
github_folder = "Data/Bystrategi_Grenland/Kollektivtransport"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["stop_name", "stop_lat", "stop_lon"],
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
