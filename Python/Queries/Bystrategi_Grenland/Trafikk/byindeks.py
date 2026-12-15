import os
from io import BytesIO

import pandas as pd
import requests

from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente byindeks for Grenland (glidende indeks) fra Excel-fila på GitHub

# Erstatter Power BI-tabellen "Byindeks - tre års glidende" i Grenlandsbarometeret. Den listet hele
# mappa via GitHub-API-et (maks 60 kall i timen uten innlogging) for å finne Excel-fila.
#
# Kilde: byindeks_tallmateriale_955.xlsx, Statens vegvesen sitt tallmateriale for byindeksen for
# Grenland (indeks-ID 955). Fila lastes opp manuelt til Data/Bystrategi_Grenland/Trafikk når det
# kommer nye tall. Skriptet ligger i master_script, så ny fil blir plukket opp automatisk.
#
# Trafikkdata-API-et har bare månedsindeks, siste 12 måneder og hittil i år, ikke den glidende
# 12/24/36-måneders byindeksen mot basisåret 2016. Derfor leser vi Excel-fila.
#
# Arket by_glid_indeks har én rad per beregningsmåned og vindu (12_months, 24_months, 36_months).
URL = ("https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/"
       "Data/Bystrategi_Grenland/Trafikk/byindeks_tallmateriale_955.xlsx")
ARK = "by_glid_indeks"

try:
    respons = requests.get(URL, timeout=60)
    respons.raise_for_status()
    df_raw = pd.read_excel(BytesIO(respons.content), sheet_name=ARK)
except Exception as e:
    error_messages.append(f"Kunne ikke lese {ARK} fra {URL}: {e}")
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

print(f"{len(df_raw)} rader, kolonner: {list(df_raw.columns)}")

# %% Rydde og sortere

KOLONNER = ["year", "month_n", "month_object", "window", "index_period", "index_i", "index_p",
            "ci_lower", "ci_upper", "n_trp", "n_eff", "sd_sample_p", "standard_error_p"]
mangler = [k for k in KOLONNER if k not in df_raw.columns]
if mangler:
    raise RuntimeError(f"Mangler kolonner i arket {ARK}: {mangler}")

df = df_raw[KOLONNER].dropna(subset=["year", "month_n", "window", "index_p"]).copy()
df["year"] = df["year"].astype("Int64")
df["month_n"] = df["month_n"].astype("Int64")
df["n_trp"] = df["n_trp"].astype("Int64")
df["month_object"] = pd.to_datetime(df["month_object"]).dt.strftime("%Y-%m-%d")

duplikater = df.duplicated(subset=["month_object", "window"], keep=False)
if duplikater.any():
    error_messages.append(f"Samme måned og vindu flere ganger: {df.loc[duplikater, ['month_object', 'window']].values.tolist()}")
    print(f"ADVARSEL: {error_messages[-1]}")

df = df.sort_values(["window", "month_object"]).reset_index(drop=True)

print(f"Antall rader: {len(df)}")
print(df.groupby("window")["month_object"].agg(["min", "max", "count"]))
print(df.tail(6))

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "byindeks_glidende.csv"
task_name = "Bystrategi Grenland - Byindeks"
github_folder = "Data/Bystrategi_Grenland/Trafikk"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["index_i", "index_p", "ci_lower", "ci_upper", "n_trp"],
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
