import os
import pandas as pd

# Import the utility functions from the Helper_scripts folder
from Helper_scripts.github_functions import handle_output_data
from Helper_scripts.udir_functions import (
    fetch_udir_data,
    fetch_udir_filter_values,
    udir_to_number,
)

# Capture the name of the current script
script_name = os.path.basename(__file__)

# List to collect errors during execution
error_messages = []

# ============================================================
# Step 1: Query "Elevundersøkelsen revidert for videregående - Indikator"
#         (Udir Statistikkbanken, EksportID 152).
#         Latest school year, Telemark, all utdanningsprogram,
#         all trinn/eierform/kjønn, all questions.
# ============================================================

EKSPORT_ID = 152
QUERY_NAME = "Udir Elevundersøkelsen VGO - Indikator"

# Udir's EnhetID for Telemark fylke (Fylkekode 40). Vestfold og Telemark
# (2020-2023) is -40, Hele landet is -12. Checked against Fylkekode below.
TELEMARK_ENHET_ID = -46

try:
    # Latest school year with data (TidID 202512 = 2025-26, ...)
    tid_ids = fetch_udir_filter_values(
        EKSPORT_ID, "TidID", {"TidID": []}, error_messages, QUERY_NAME
    )
    siste_tid_id = max(tid_ids)
    print(f"Siste TidID: {siste_tid_id}")

    df_raw = fetch_udir_data(
        EKSPORT_ID,
        {
            "TidID": [siste_tid_id],
            "EnhetID": [TELEMARK_ENHET_ID],
            "ProgramomraadeID": [],  # Alle nivåer og utdanningsprogram
            "TrinnID": [10],  # Alle trinn
            "EierformID": [-10],  # Alle eierformer
            "KjoennID": [-10],  # Begge kjønn
        },
        error_messages,
        QUERY_NAME,
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

print(f"Raw data: {len(df_raw)} rows")
print(df_raw.head(15))

if not (df_raw["Fylkekode"] == "40").all():
    raise RuntimeError(
        f"EnhetID {TELEMARK_ENHET_ID} is no longer Telemark (Fylkekode 40) in Udir's API."
    )

# ============================================================
# Step 2: Clean and reshape (top level, run cell by cell)
#
# "Trives godt eller svært godt" = share answering "Trives godt" (4)
# or "Trives svært godt" (5) to "Trives du på skolen?".
# Only utdanningsprogram with at least MIN_ANTALL_BESVART respondents
# (and no suppressed shares) are included.
# ============================================================

SPORSMAAL_KODE = "EUSpoersmaal_Q6832"  # "Trives du på skolen?"
MIN_ANTALL_BESVART = 100

df = df_raw[
    (df_raw["Spoersmaalkode"] == SPORSMAAL_KODE)
    & (df_raw["ProgramomraadeNivaa"] == 2)  # single utdanningsprogram
].copy()

if df.empty:
    raise RuntimeError(f"No rows for {SPORSMAAL_KODE} in Udir's data.")

print(f"Skoleår: {df['Skoleaarnavn'].unique()}")

df["AntallBesvart"] = udir_to_number(df["AntallBesvart"])
df["AndelSvaralternativ4"] = udir_to_number(df["AndelSvaralternativ4"])
df["AndelSvaralternativ5"] = udir_to_number(df["AndelSvaralternativ5"])

df["Trives godt"] = (df["AndelSvaralternativ4"] + df["AndelSvaralternativ5"]).round(1)

print(
    df[["UtdanningsprogramNavn", "AntallBesvart", "Trives godt"]]
    .sort_values("AntallBesvart", ascending=False)
    .to_string()
)

df = df[(df["AntallBesvart"] >= MIN_ANTALL_BESVART) & df["Trives godt"].notna()]

df = (
    df.rename(columns={"UtdanningsprogramNavn": "Utdanningsprogram"})[
        ["Utdanningsprogram", "Trives godt"]
    ]
    .sort_values(["Trives godt", "Utdanningsprogram"], ascending=[False, True])
    .reset_index(drop=True)
)

print(f"Cleaned data: {len(df)} rows")
print(df)

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

# Plain string literals: master_script.py reads these with a regex
file_name = "trivsel_utdanningsprogram_vgo.csv"
task_name = "Opplaering og kompetanse - Trivsel per utdanningsprogram VGO"  # no commas, avoid periods
github_folder = "Data/02_Opplæring og kompetanse/Læringsmiljø"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["Trives godt"]

# Call the function and get the "New Data" status
is_new_data = handle_output_data(
    df, file_name, github_folder, temp_folder, keepcsv=True, value_columns=value_columns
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
