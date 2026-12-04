import os
import warnings

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# Excel-filene mangler standardstil; openpyxl advarer om det for hver fil
warnings.filterwarnings("ignore", message="Workbook contains no default style")

# %% Finne alle månedsfiler med busspunktlighet på GitHub

# Erstatter Power BI-tabellen "Buss - Punktlighet" i Grenlandsbarometeret.
#
# Kilde: én Excel-fil per måned (RTI_HIST_DETAIL_REGION_LINJE_RAW..._MMYYYY.xlsx) i
# Data/Mobilitet_i_Telemark/Buss_og_ferge/Punktlighet. Filene lastes opp manuelt. Nye filer
# kommer med automatisk, og vi slår sammen alle til én csv, slik at Power BI bare leser én fil.
# Undermappen "arkiv" tas ikke med.
SOURCE_FOLDER = "Data/Mobilitet_i_Telemark/Buss_og_ferge/Punktlighet"

try:
    folder_listing = fetch_data(
        f"https://api.github.com/repos/evensrii/Telemark/contents/{SOURCE_FOLDER}?ref=main",
        payload=None,
        error_messages=error_messages,
        query_name="Busspunktlighet (filoversikt)",
        response_type="json",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

excel_files = sorted(
    (f for f in folder_listing if f["type"] == "file" and f["name"].lower().endswith(".xlsx")),
    key=lambda f: f["name"],
)
print(f"Fant {len(excel_files)} Excel-filer")

# %% Lese og slå sammen filene

# Hver fil har ett ark med kolonnene LineNumber, Year, Month, Totals, Late, ONTIME, en rad med
# "Count" under overskriftene og en "Totals"-rad for alle linjer. Bare linjeradene beholdes.
frames = []
for f in excel_files:
    try:
        df_file = pd.read_excel(f["download_url"], sheet_name=0, dtype=str)
    except Exception as e:
        error_messages.append(f"Klarte ikke å lese {f['name']}: {e}")
        continue
    df_file["Kildefil"] = f["name"]
    frames.append(df_file)

df_raw = pd.concat(frames, ignore_index=True)
print(f"Rå data: {len(df_raw)} rader fra {len(frames)} filer")
print(df_raw.head(10))

# %% Datavask (samme logikk som Power Query-tabellen)

df = df_raw[df_raw["LineNumber"].notna() & ~df_raw["LineNumber"].isin(["LineNumber", "Totals"])].copy()

for col in ["Totals", "Late", "ONTIME"]:
    df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

# Tom celle i Late/ONTIME betyr 0 avganger (f.eks. linjer der alle avganger gikk i rute).
# Power Query lot disse være tomme, slik at Punktlig ble tom i stedet for 0 for linjer uten
# avganger i rute.
df[["Late", "ONTIME"]] = df[["Late", "ONTIME"]].fillna(0)
df["Year"] = pd.to_numeric(df["Year"]).astype("Int64")
df["Month"] = pd.to_numeric(df["Month"]).astype("Int64")

# Linjenummeret i filene er f.eks. "808001": de fire siste sifrene er linjen ("8001")
df["LineNumber"] = df["LineNumber"].astype(str).str.strip().str[-4:]

df["Periode"] = pd.to_datetime(dict(year=df["Year"], month=df["Month"], day=1)).dt.strftime("%Y-%m-%d")
df["Punktlig"] = (df["ONTIME"] / df["Totals"]).astype("Float64").round(6)

df = df.rename(
    columns={
        "Totals": "Totalt antall avganger",
        "ONTIME": "Avganger i rute",
        "Late": "Avganger etter rute",
    }
)
df = df[
    ["LineNumber", "Periode", "Year", "Month", "Totalt antall avganger", "Avganger i rute",
     "Avganger etter rute", "Punktlig", "Kildefil"]
]

# Samme linje og måned i to filer (f.eks. om en måned er lastet opp på nytt) ville gitt dobbelttelling
duplikater = df.duplicated(subset=["LineNumber", "Periode"], keep=False)
if duplikater.any():
    error_messages.append(
        f"{duplikater.sum()} rader har samme linje og måned i flere filer: "
        f"{sorted(df.loc[duplikater, 'Kildefil'].unique())}"
    )
    print(f"ADVARSEL: {error_messages[-1]}")

df = df.sort_values(["Periode", "LineNumber"]).reset_index(drop=True)

print(f"Ferdig tabell: {len(df)} rader, perioder {df['Periode'].min()} til {df['Periode'].max()}")
print(df.head(10))

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "buss_punktlighet.csv"
task_name = "Bystrategi Grenland - Buss punktlighet"
github_folder = "Data/Bystrategi_Grenland/Kollektivtransport"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Totalt antall avganger", "Avganger i rute", "Avganger etter rute", "Punktlig"],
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
