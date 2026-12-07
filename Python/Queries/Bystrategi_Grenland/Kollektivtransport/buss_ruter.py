import os

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente bussrutene (routes.txt fra rutedataene til Farte/Entur) og utgåtte ruter

# Erstatter Power BI-tabellen "Bus_Routes_lokal" i Grenlandsbarometeret (og hjelpespørringene
# "Bus_gtfs_tel" og "Utgåtte_bussruter").
#
# Kilder i Data/Mobilitet_i_Telemark/Rutetibud_kollektivtransport (lastes opp manuelt):
#  - rb_tel-aggregated-gtfs/routes.txt: dagens linjer i Telemark (GTFS fra Entur)
#  - Utgåtte_bussruter.csv: linjer som ikke lenger finnes i ruteplanen, men som har passasjertall
RAW = "https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/Data/Mobilitet_i_Telemark/Rutetibud_kollektivtransport/"

try:
    df_routes = fetch_data(RAW + "rb_tel-aggregated-gtfs/routes.txt", payload=None, error_messages=error_messages,
                           query_name="GTFS routes.txt", response_type="csv", delimiter=",", encoding="utf-8")
    df_utgatte = fetch_data(RAW + "Utg%C3%A5tte_bussruter.csv", payload=None, error_messages=error_messages,
                            query_name="Utgåtte_bussruter.csv", response_type="csv", delimiter=";",
                            encoding="utf-8-sig")
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

df_routes = df_routes.astype(str)
df_utgatte = df_utgatte.astype(str)
print(f"routes.txt: {len(df_routes)} linjer, utgåtte: {len(df_utgatte)} linjer")

# %% Bearbeiding (samme som Power Query)

df = df_routes.copy()
df["Linje"] = df["route_id"].str.split(":").str[2]  # "TEL:Line:8291" -> "8291"

# Sorteringsnavn som skiller to linjer med samme kortnavn
SORT_NAVN = {("R 1", "88182"): "R1", ("R 1", "8320"): "R1(2)", ("S1", "8463"): "S1", ("S1", "8801"): "S1(2)"}
df["route_short_name_sort"] = [SORT_NAVN.get((n, l), n) for n, l in zip(df["route_short_name"], df["Linje"])]
df["Sortering"] = df["Linje"].replace({"8320": "8183", "8801": "8464"})

df["route_short_name"] = df["route_short_name"].replace({"M1N": "M1 Natt", "M2N": "M2 Natt", "M3N": "M3 Natt"})
df["Rute - nr og navn"] = df["route_short_name"] + " - " + df["route_long_name"]
# route_type 704, 712 osv. -> 700 (buss), 1015 -> 1000 (ferge)
df["Transport type"] = (pd.to_numeric(df["route_type"]) // 100 * 100).astype(int).astype(str)

kolonner = ["agency_id", "route_id", "Linje", "route_short_name", "route_long_name", "route_type",
            "route_short_name_sort", "Sortering", "Rute - nr og navn", "Transport type"]
df = pd.concat([df[kolonner], df_utgatte[kolonner]], ignore_index=True)

# route_id er nøkkelen i relasjonene i Power BI og må være unik
dupl = df["route_id"].duplicated(keep="first")
if dupl.any():
    print(f"Utgåtte linjer som finnes i ruteplanen igjen (beholder ruteplanens versjon): "
          f"{df.loc[dupl, 'route_id'].tolist()}")
    df = df[~dupl]

df = df.sort_values("route_id").reset_index(drop=True)
print(f"Ferdig tabell: {len(df)} linjer")
print(df.head(10))

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "buss_ruter.csv"
task_name = "Bystrategi Grenland - Buss ruter"
github_folder = "Data/Bystrategi_Grenland/Kollektivtransport"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["route_short_name", "route_long_name", "Rute - nr og navn", "Transport type"],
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
