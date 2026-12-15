import os
import pandas as pd

# Import the utility functions from the Helper_scripts folder
from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data
from Helper_scripts.datawrapper_functions import add_map_label_columns

# Capture the name of the current script
script_name = os.path.basename(__file__)

# List to collect errors during execution
error_messages = []

# ============================================================
# Step 1: Read the repo's own data sets (latest year is used):
#         - boliger_etter_boligtype.csv (SSB 06265, "Boliger (bebodde og ubebodde)" per building type)
#         - husholdninger_etter_boligtype.csv (SSB 06070, private households per household type)
#         Both are made by the scripts in Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/
#         Dagens boligmasse, which run earlier in master_script.py.
#         Every private household lives in one dwelling, so dwellings minus households
#         gives an estimate of the number of uninhabited dwellings ("ubebodde boliger"),
#         as in the Power BI measure "Andel ubebodde boliger".
#         Datawrapper map Tn98f ("Ubebodde boliger").
# ============================================================

BOLIGER_URL = "https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/Data/10_Areal-%20og%20stedsutvikling/Bolig/Dagens%20boligmasse/boliger_etter_boligtype.csv"
HUSHOLDNINGER_URL = "https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/Data/10_Areal-%20og%20stedsutvikling/Bolig/Dagens%20boligmasse/husholdninger_etter_boligtype.csv"

try:
    df_boliger_raw = fetch_data(
        url=BOLIGER_URL,
        payload=None,
        error_messages=error_messages,
        query_name="Boliger etter boligtype (GitHub)",
        response_type="csv",
        delimiter=",",
        encoding="utf-8",
    )
    df_husholdninger_raw = fetch_data(
        url=HUSHOLDNINGER_URL,
        payload=None,
        error_messages=error_messages,
        query_name="Husholdninger etter boligtype (GitHub)",
        response_type="csv",
        delimiter=",",
        encoding="utf-8",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

print(f"Boliger: {len(df_boliger_raw)} rows")
print(df_boliger_raw.head())
print(f"Husholdninger: {len(df_husholdninger_raw)} rows")
print(df_husholdninger_raw.head())

# ============================================================
# Step 2: Sum all building types / household types per region for the latest
#         year in both files, and calculate the share of uninhabited dwellings
# ============================================================


def sum_per_region(df, value_name):
    """Sum "Antall" over all types per region and year ("År" is "01.01.YYYY")."""
    df = df.copy()
    df["Antall"] = pd.to_numeric(df["Antall"], errors="coerce")
    df["Aar"] = df["År"].astype(str).str[-4:]
    return (
        df.groupby(["Kommunenummer", "Kommune", "Aar"], as_index=False)["Antall"]
        .sum()
        .rename(columns={"Antall": value_name})
    )


df_boliger = sum_per_region(df_boliger_raw, "Boliger")
df_husholdninger = sum_per_region(df_husholdninger_raw, "Husholdninger")

# Latest year found in both files (the two SSB tables are not always updated at the same time)
year = max(set(df_boliger["Aar"]) & set(df_husholdninger["Aar"]))
if year != df_boliger["Aar"].max() or year != df_husholdninger["Aar"].max():
    print(
        f"Note: latest year differs (boliger: {df_boliger['Aar'].max()}, "
        f"husholdninger: {df_husholdninger['Aar'].max()}); using {year}"
    )

# Inner join: "Hele landet" is only in the boliger file and is left out
df = df_boliger[df_boliger["Aar"] == year].merge(
    df_husholdninger[df_husholdninger["Aar"] == year][["Kommunenummer", "Husholdninger"]],
    on="Kommunenummer",
    how="inner",
)

df["Ubebodde boliger"] = df["Boliger"] - df["Husholdninger"]

# More households than dwellings (several households sharing a dwelling) would give a negative share; set to 0
negative = df["Ubebodde boliger"] < 0
if negative.any():
    print(f"Note: more households than dwellings in {df.loc[negative, 'Kommune'].tolist()}; setting ubebodde boliger to 0")
    df.loc[negative, "Ubebodde boliger"] = 0

# Unrounded share; add_map_label_columns rounds it to one decimal for the map (and whole percent in the labels)
df["Andel"] = df["Ubebodde boliger"] / df["Boliger"] * 100
df["Label"] = df["Kommune"]

# Municipalities with the highest share first, then Telemark (Kommunenummer 40)
df["is_telemark"] = df["Kommunenummer"].astype(str) == "40"
df = df.sort_values(["is_telemark", "Andel", "Kommune"], ascending=[True, False, True]).reset_index(drop=True)

df = df[["Kommune", "Andel", "Label", "Boliger", "Husholdninger", "Ubebodde boliger"]]
for col in ["Boliger", "Husholdninger", "Ubebodde boliger"]:
    df[col] = df[col].astype("Int64")

print(f"Andel ubebodde boliger, {year}")
print(df.to_string())

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

file_name = "tomme_boliger.csv"
task_name = "Boligbehovsanalyse - Tomme boliger"
github_folder = "Data/Boligbehovsanalyse_2026/Tomme boliger"
temp_folder = os.environ.get("TEMP_FOLDER")

# Datawrapper map file: only "Kommune", the value column "Andel" (one decimal, for the tooltips) and
# "Label+Value" (whole percent, e.g. "Tokke<br>27%"), as all Datawrapper map files (map Tn98f)
df_final = add_map_label_columns(
    df,
    df,
    value_column="Andel",
    value_name="Andel",
    year=year,
)
df_final = df_final[["Kommune", "Andel", "Label+Value"]]

print(df_final.to_string())

value_columns = ["Andel", "Label+Value"]

# Call the function and get the "New Data" status
is_new_data = handle_output_data(
    df_final, file_name, github_folder, temp_folder, keepcsv=True, value_columns=value_columns
)

# Write the "New Data" status to a unique log file
log_dir = os.environ.get("LOG_FOLDER", os.getcwd())
task_name_safe = task_name.replace(".", "_").replace(" ", "_")
new_data_status_file = os.path.join(log_dir, f"new_data_status_{task_name_safe}.log")

# Write the result in a detailed format
with open(new_data_status_file, "w", encoding="utf-8") as log_file:
    log_file.write(f"{task_name_safe},{file_name},{'Yes' if is_new_data else 'No'}\n")

# Output results for debugging/testing
if is_new_data:
    print("New data detected and pushed to GitHub.")
else:
    print("No new data detected.")

print(f"New data status log written to {new_data_status_file}")
