import os
import pandas as pd
from pyjstat import pyjstat

# Import the utility functions from the Helper_scripts folder
from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Capture the name of the current script
script_name = os.path.basename(__file__)

# List to collect errors during execution
error_messages = []

# ============================================================
# Innvandring (immigration from abroad), utvandring (emigration) and nettoinnvandring
# for Telemark per year, SSB table 01223
# "Endringar hittil i år for befolkninga" (quarterly, cumulative year-to-date).
# The value for the 4th quarter (K4) is the total for the whole year, so only K4 is fetched.
#
# Telemark's region code has changed:
#   08         Telemark (-2019)
#   3806-3825  the Telemark municipalities in Vestfold og Telemark (2020-2023), summed to Telemark
#   40         Telemark (2024-)
# 1997 is left out: the table starts in 1997K4, and that value is not comparable with the other years.
# ============================================================

KOMMUNER_2020_2023 = "3806,3807,3808,3812,3813,3814,3815,3816,3817,3818,3819,3820,3821,3822,3823,3824,3825"

GET_URL = (
    "https://data.ssb.no/api/pxwebapi/v2/tables/01223/data?lang=no"
    "&outputFormat=json-stat2"
    "&valueCodes[ContentsCode]=Innvandring5,Utvandring6"
    "&valueCodes[Tid]=*K4"
    f"&valueCodes[Region]=08,40,{KOMMUNER_2020_2023}"
)

FIRST_YEAR = 1998

try:
    df_raw = fetch_data(
        url=GET_URL,
        payload=None,
        error_messages=error_messages,
        query_name="Innvandring Telemark",
        response_type="json",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

## Datasjekk
# df_raw.head()
# df_raw.info()

df = df_raw.copy()
df["value"] = pd.to_numeric(df["value"], errors="coerce")
df = df.dropna(subset=["value"])
df = df[df["value"] != 0]  # regions that don't exist in a given year have the value 0

# Year from the quarter code, e.g. "2025K4" -> 2025
df["År"] = df["kvartal"].str[:4].astype(int)
df = df[df["År"] >= FIRST_YEAR]

# Sum per year and variable (2020-2023: the sum of the Telemark municipalities; other years: one region),
# one column per variable ("Innvandring", "Utvandring")
df = df.pivot_table(index="År", columns="statistikkvariabel", values="value", aggfunc="sum").reset_index()
df.columns.name = None
df = df[["År", "Innvandring", "Utvandring"]]

# Nettoinnvandring = innvandring - utvandring
df["Nettoinnvandring"] = df["Innvandring"] - df["Utvandring"]

# Utvandring as negative values (shown below zero in the chart)
df["Utvandring"] = -df["Utvandring"]

df[["Innvandring", "Utvandring", "Nettoinnvandring"]] = df[["Innvandring", "Utvandring", "Nettoinnvandring"]].astype(int)
df = df.sort_values("År").reset_index(drop=True)

# Check that no year is missing
missing_years = sorted(set(range(FIRST_YEAR, df["År"].max() + 1)) - set(df["År"]))
if missing_years:
    print(f"Warning: years missing in the data: {missing_years}")

print(df.tail(10))

##################### Lagre til csv, sammenlikne og eventuell opplasting til Github #####################

file_name = "inn-ut-og-nettoinnvandring_per_aar.csv"
task_name = "Innvandrere - Inn- ut- og nettoinnvandring per aar"
github_folder = "Data/09_Innvandrere og inkludering/Innvandrerbefolkningen"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(df, file_name, github_folder, temp_folder, keepcsv=True, value_columns=["Innvandring", "Utvandring", "Nettoinnvandring"])

# Write the "New data" status to a log file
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
