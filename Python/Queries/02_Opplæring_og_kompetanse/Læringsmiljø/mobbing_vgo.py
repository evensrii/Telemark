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
# Step 1: Query "Elevundersøkelsen revidert for videregående - Mobbing"
#         (Udir Statistikkbanken, EksportID 154).
#         All school years, Hele landet + all fylker, all
#         utdanningsprogram/trinn/eierform/kjønn.
#         Returns the indicator "Mobbing på skolen" (EUIndeks_1398,
#         "Alle spørsmål") and the three underlying questions.
# ============================================================

EKSPORT_ID = 154
QUERY_NAME = "Udir Elevundersøkelsen VGO - Mobbing"

try:
    # All school years with data (TidID 202112 = 2021-22, ...)
    tid_ids = fetch_udir_filter_values(
        EKSPORT_ID, "TidID", {"TidID": []}, error_messages, QUERY_NAME
    )

    # All units with data. Negative IDs are Hele landet and the fylker,
    # positive IDs are individual schools.
    enhet_ids = fetch_udir_filter_values(
        EKSPORT_ID, "EnhetID", {"TidID": tid_ids}, error_messages, QUERY_NAME
    )
    enhet_ids = [e for e in enhet_ids if e < 0]

    df_raw = fetch_udir_data(
        EKSPORT_ID,
        {
            "TidID": tid_ids,
            "EnhetID": enhet_ids,
            "ProgramomraadeID": [-10],  # Alle utdanningsprogram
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

# ============================================================
# Step 2: Clean and reshape (top level, run cell by cell)
# ============================================================

df = df_raw[
    [
        "Spoersmaalkode",
        "Spoersmaalnavn",
        "Skoleaarnavn",
        "EnhetNivaa",
        "Fylkekode",
        "Fylke",
        "Organisasjonsnummer",
        "AndelMobbet",
    ]
].copy()
df["AndelMobbet"] = udir_to_number(df["AndelMobbet"])

# Hele landet = "Alle fylker" with Organisasjonsnummer "I" (skoler i Norge).
# ("U" is schools abroad.)
is_landet = (df["EnhetNivaa"] == 1) & (df["Organisasjonsnummer"] == "I")
is_fylke = df["EnhetNivaa"] == 2
df = df[is_landet | is_fylke].copy()
df.loc[is_landet, "Fylke"] = "Alle fylker"

# Short fylke names: "Nordland - Nordlánnda" -> "Nordland"
df["Fylke"] = df["Fylke"].str.split(" - ").str[0].str.strip()

print(df["Fylke"].value_counts())

# ------------------------------------------------------------
# 2a: Andel mobbet på skolen over tid, Telemark vs landet
#     (indicator "Mobbing på skolen", all questions).
#     Telemark (40) from 2024; before that Vestfold og Telemark (38).
# ------------------------------------------------------------

df_indeks = df[df["Spoersmaalkode"] == "EUIndeks_1398"]

landet = (
    df_indeks[df_indeks["Fylke"] == "Alle fylker"]
    .set_index("Skoleaarnavn")["AndelMobbet"]
    .rename("Landet")
)

telemark = df_indeks[df_indeks["Fylkekode"] == "40"].set_index("Skoleaarnavn")[
    "AndelMobbet"
]
vtfk = df_indeks[df_indeks["Fylkekode"] == "38"].set_index("Skoleaarnavn")[
    "AndelMobbet"
]
fylket = telemark.combine_first(vtfk).rename("Fylket")

df_over_tid = (
    pd.concat([fylket, landet], axis=1)
    .rename_axis("År")
    .reset_index()
    .sort_values("År")
    .reset_index(drop=True)
)
df_over_tid = df_over_tid.dropna(subset=["Fylket", "Landet"], how="all")

print(df_over_tid)

# ------------------------------------------------------------
# 2b: Andel mobbet av andre elever / voksne / digitalt, siste skoleår,
#     per fylke. "Alle fylker" first, then the fylker alphabetically
#     (the row order is used for bold labels in Datawrapper).
# ------------------------------------------------------------

siste_aar = df_indeks.dropna(subset=["AndelMobbet"])["Skoleaarnavn"].max()
print(f"Siste skoleår: {siste_aar}")

df_spm = df[
    (df["Skoleaarnavn"] == siste_aar)
    & (df["Spoersmaalkode"] != "EUIndeks_1398")
    & (df["Fylke"] != "Utlandet")
]

df_fylker = df_spm.pivot_table(
    index="Fylke", columns="Spoersmaalnavn", values="AndelMobbet", aggfunc="first"
)

# Drop fylker without data in the latest year (old fylker before 2024)
df_fylker = df_fylker.dropna(how="all")

sporsmaal = [
    "Er du blitt mobbet av andre elever på skolen de siste månedene?",
    "Er du blitt mobbet av voksne på skolen de siste månedene?",
    "Er du blitt mobbet digitalt (mobil, iPad, PC) de siste månedene?",
]
df_fylker = df_fylker[sporsmaal]

rekkefolge = ["Alle fylker"] + sorted(f for f in df_fylker.index if f != "Alle fylker")
df_fylker = df_fylker.loc[rekkefolge].reset_index()
df_fylker.columns.name = None

print(df_fylker)

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

# Plain string literals: master_script.py reads these with a regex
file_name1 = "mobbing_vgo_over_tid.csv"
file_name2 = "mobbing_vgo_fylker.csv"
task_name = "Opplaering og kompetanse - Mobbing VGO"  # no commas, avoid periods
github_folder = "Data/02_Opplæring og kompetanse/Læringsmiljø"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data1 = handle_output_data(
    df_over_tid,
    file_name1,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Fylket", "Landet"],
)
is_new_data2 = handle_output_data(
    df_fylker,
    file_name2,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=sporsmaal,
)

# Write the "New Data" status to a unique log file
log_dir = os.environ.get("LOG_FOLDER", os.getcwd())
task_name_safe = task_name.replace(".", "_").replace(" ", "_")
new_data_status_file = os.path.join(log_dir, f"new_data_status_{task_name_safe}.log")

# Write the result in a detailed format
with open(new_data_status_file, "w", encoding="utf-8") as log_file:
    log_file.write(
        f"{task_name_safe},multiple_files,{'Yes' if (is_new_data1 or is_new_data2) else 'No'}\n"
    )

# Output results for debugging/testing
if is_new_data1:
    print(f"New data detected in {file_name1} and pushed to GitHub.")
else:
    print(f"No new data detected in {file_name1}.")

if is_new_data2:
    print(f"New data detected in {file_name2} and pushed to GitHub.")
else:
    print(f"No new data detected in {file_name2}.")

print(f"New data status log written to {new_data_status_file}")
