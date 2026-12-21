import os
import pandas as pd

# Import the utility functions from the Helper_scripts folder
from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Capture the name of the current script
script_name = os.path.basename(__file__)

# List to collect errors during execution
error_messages = []

# ============================================================
# Step 1: Query eksisterende bygningsmasse for fjellkommunene
#         in Telemark, SSB tabell 03158 (alle bygg, etter
#         bygningstype) and 03174 (fritidsbygg), all years.
#
#         Regions are fetched via SSB's codelist for merged time
#         series (agg_KommSummer -> K-40xx), so the series run
#         unbroken across the 2020 and 2024 region reforms.
#         Kommune-level data start in 2006 (earlier years are
#         empty, "..", and are dropped).
#
#         Bygningstyper in the output:
#           Boligbygg   = 03158 "01-05 Boligbygg" (same as the
#                         total of 03175)
#           Fritidsbygg = 03174 total (hytter, sommerhus o.l. +
#                         helårsboliger/våningshus benyttet som
#                         fritidsbolig)
#           Andre bygg  = 03158 "06-14 Andre bygg enn boligbygg"
#                         + "99 Uoppgitt" - Fritidsbygg
#                         (fritidsbygg are part of 06-14)
# ============================================================

KOMMUNER = {
    "4022": "Seljord",
    "4024": "Hjartdal",
    "4026": "Tinn",
    "4032": "Fyresdal",
    "4034": "Tokke",
    "4036": "Vinje",
}

REGIONS = ",".join(f"K-{k}" for k in KOMMUNER)


def build_url(table_id):
    return (
        f"https://data.ssb.no/api/pxwebapi/v2/tables/{table_id}/data?lang=no"
        "&valueCodes[ContentsCode]=*"
        "&valueCodes[Tid]=*"
        f"&valueCodes[Region]={REGIONS}"
        "&codelist[Region]=agg_KommSummer"
        "&outputValues[Region]=aggregated"
        "&valueCodes[BygnType]=*"
        "&outputFormat=csv"
        "&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon"
    )


QUERIES = {
    "03158": "Bygningsmasse alle bygg (fjellkommuner)",
    "03174": "Bygningsmasse fritidsbygg (fjellkommuner)",
}

raw_data = {}
try:
    for table_id, query_name in QUERIES.items():
        raw_data[table_id] = fetch_data(
            url=build_url(table_id),
            payload=None,
            error_messages=error_messages,
            query_name=query_name,
            response_type="csv",
        )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

for table_id, df_raw in raw_data.items():
    print(f"Raw data, {table_id}: {len(df_raw)} rows")
    print(df_raw.head(10))

# ============================================================
# Step 2: Reshape to long format and build the three
#         bygningstyper per kommune and year.
# ============================================================


def to_long(df_raw):
    """Wide SSB CSV (one column per year) -> Kommunenummer, BygnType, År, Antall."""
    df = df_raw.copy()
    # Value columns look like "Bygninger - Eksisterende bygninger 2026 - 2026"
    df.columns = ["Region", "BygnType"] + [col.split(" - ")[-1] for col in df.columns[2:]]
    df = df.melt(id_vars=["Region", "BygnType"], var_name="År", value_name="Antall")
    # Region cells look like "K-4036 - K-4036 Vinje", BygnType cells like "01-05 - Boligbygg"
    df["Kommunenummer"] = df["Region"].str.extract(r"^K-(\d{4}) - ")[0]
    df["BygnType"] = df["BygnType"].str.extract(r"^(\S+) - ")[0]
    if df[["Kommunenummer", "BygnType"]].isna().any().any():
        raise ValueError("Could not parse region/bygningstype codes from SSB labels")
    df["År"] = df["År"].astype(int)
    df["Antall"] = pd.to_numeric(df["Antall"], errors="coerce")  # ".." -> NaN
    return df[["Kommunenummer", "BygnType", "År", "Antall"]]


df_alle = to_long(raw_data["03158"])
df_fritid = to_long(raw_data["03174"])

# Pivot 03158 to one column per bygningstype group
df_alle = df_alle.pivot_table(
    index=["Kommunenummer", "År"], columns="BygnType", values="Antall", aggfunc="sum", dropna=False
)
df_alle.columns.name = None

# Sum fritidsbygg over its two bygningstyper. min_count=1 keeps empty years empty.
df_fritid = (
    df_fritid.groupby(["Kommunenummer", "År"])["Antall"].sum(min_count=1).rename("Fritidsbygg")
)

df_wide = df_alle.join(df_fritid, how="inner").reset_index()

# Keep only years with data for both tables (kommune-level data start in 2006)
df_wide = df_wide.dropna(subset=["01-05", "06-14", "Fritidsbygg"]).copy()

df_wide["Boligbygg"] = df_wide["01-05"]
df_wide["Andre bygg"] = df_wide["06-14"] + df_wide["99"].fillna(0) - df_wide["Fritidsbygg"]

if (df_wide["Andre bygg"] < 0).any():
    raise ValueError("Negative 'Andre bygg': fritidsbygg are larger than 06-14 + 99")

BYGNINGSTYPER = ["Boligbygg", "Fritidsbygg", "Andre bygg"]

df = df_wide.melt(
    id_vars=["Kommunenummer", "År"],
    value_vars=BYGNINGSTYPER,
    var_name="Bygningstype",
    value_name="Antall",
)
df["Kommune"] = df["Kommunenummer"].map(KOMMUNER)
df["Antall"] = df["Antall"].astype("Int64")

# Fixed order of bygningstyper (Boligbygg, Fritidsbygg, Andre bygg)
df["Bygningstype_sortering"] = df["Bygningstype"].map(
    {b: i + 1 for i, b in enumerate(BYGNINGSTYPER)}
)

df = (
    df[["År", "Kommunenummer", "Kommune", "Bygningstype", "Bygningstype_sortering", "Antall"]]
    .sort_values(["År", "Kommunenummer", "Bygningstype_sortering"])
    .reset_index(drop=True)
)

print(f"Cleaned data: {len(df)} rows, years {df['År'].min()}-{df['År'].max()}")
print(df.head(20))

# Check: totals per year and bygningstype for all fjellkommuner
print(df.pivot_table(index="År", columns="Bygningstype", values="Antall", aggfunc="sum"))

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

# Plain string literals: master_script.py reads these with a regex
file_name = "bygging_fjellkommuner.csv"
task_name = "Areal - Bygging fjellkommuner"
github_folder = "Data/10_Areal- og stedsutvikling/Arealbruk"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["Antall"]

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
