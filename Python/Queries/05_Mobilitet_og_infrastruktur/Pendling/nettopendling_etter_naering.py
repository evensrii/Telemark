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
# Step 1: Query sysselsatte etter bosted og arbeidssted, fordelt
#         på næring (hovedgrupper), SSB tabell 13470.
#
#         The 2024 region codes (40, 40xx) only have data from
#         2024, so the regions are fetched via SSB's codelists for
#         merged time series ("sammenslåtte tidsserier"), which map
#         Telemark (08xx/38xx/40xx) and its kommuner back in time:
#           agg_KommFylker -> F-40 Telemark
#           agg_KommSummer -> K-40xx kommuner
#         Fetched as CSV with codes and texts, since the JSON-stat
#         labels don't include the region/NACE codes.
# ============================================================

TELEMARK_KOMMUNER = "4001,4003,4005,4010,4012,4014,4016,4018,4020,4022,4024,4026,4028,4030,4032,4034,4036"

NACE_GROUPS = "01-03,05-09,10-33,35-39,41-43,45-47,49-53,55-56,58-63,64-66,68-75,77-82,84,85,86-88,90-99,00"


def build_url(regions, region_codelist):
    return (
        "https://data.ssb.no/api/pxwebapi/v2/tables/13470/data?lang=no"
        "&valueCodes[ContentsCode]=Sysselsatte,SysselsatteArb"
        "&valueCodes[Tid]=top(10)"
        f"&valueCodes[Region]={regions}"
        f"&codelist[Region]={region_codelist}"
        "&outputValues[Region]=aggregated"
        f"&valueCodes[NACE2007]={NACE_GROUPS}"
        "&codelist[NACE2007]=agg_NACE2007arb11"
        "&outputValues[NACE2007]=aggregated"
        "&outputFormat=csv"
        "&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon"
    )


QUERIES = {
    "Fylke": build_url("F-40", "agg_KommFylker"),
    "Kommuner": build_url(",".join(f"K-{k}" for k in TELEMARK_KOMMUNER.split(",")), "agg_KommSummer"),
}

raw_data = {}
try:
    for level, url in QUERIES.items():
        raw_data[level] = fetch_data(
            url=url,
            payload=None,
            error_messages=error_messages,
            query_name=f"Nettopendling etter næring ({level.lower()})",
            response_type="csv",
        )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

for level, df_raw in raw_data.items():
    print(f"Raw data, {level}: {len(df_raw)} rows")
    print(df_raw.head(10))

# ============================================================
# Step 2: Reshape to long format and calculate nettopendling
#         = sysselsatte etter arbeidssted - sysselsatte etter
#         bosted. Positive values mean net innpendling to the
#         kommune within the næring, negative net utpendling.
# ============================================================

df = pd.concat(raw_data.values(), ignore_index=True)

# Value columns look like "SysselsatteArb - Sysselsatte personer etter arbeidssted 2024 - 2024"
df.columns = ["Region", "Næring"] + [
    f"{col.split(' - ')[0]}|{col.split(' - ')[-1]}" for col in df.columns[2:]
]
df = df.melt(id_vars=["Region", "Næring"], var_name="Variabel", value_name="Verdi")
df[["Variabel", "År"]] = df["Variabel"].str.split("|", expand=True)

# Region cells look like "K-4030 - K-4030 Nissedal", NACE cells like "35-39 - 35-39 Elektrisitet, vann og renovasjon"
region_parts = df["Region"].str.extract(r"^[KF]-(?P<kode>\d+) - \S+ (?P<navn>.+)$")
nace_parts = df["Næring"].str.extract(r"^(?P<kode>\S+) - \S+ (?P<navn>.+)$")
df["Kommunenummer"] = region_parts["kode"]
df["Kommune"] = region_parts["navn"]
df["NACE-kode"] = nace_parts["kode"]
df["Næring"] = nace_parts["navn"]

if df[["Kommunenummer", "Kommune", "NACE-kode", "Næring"]].isna().any().any():
    raise ValueError("Could not parse region/næring codes from SSB labels")

df["År"] = df["År"].astype(int)
df["Verdi"] = pd.to_numeric(df["Verdi"], errors="coerce")

df = (
    df.pivot_table(
        index=["År", "Kommunenummer", "Kommune", "NACE-kode", "Næring"],
        columns="Variabel",
        values="Verdi",
        aggfunc="sum",
    )
    .reset_index()
    .rename(
        columns={
            "Sysselsatte": "Sysselsatte etter bosted",
            "SysselsatteArb": "Sysselsatte etter arbeidssted",
        }
    )
)
df.columns.name = None

df["Nettopendling"] = df["Sysselsatte etter arbeidssted"] - df["Sysselsatte etter bosted"]

# Keep SSB's NACE order, so the næring can be sorted in the same order as in the table
nace_order = {code: i + 1 for i, code in enumerate(NACE_GROUPS.split(","))}
df["Næringsrekkefølge"] = df["NACE-kode"].map(nace_order)

# Telemark ("40") sorts first, then kommuner by kommunenummer
df = df[
    [
        "År",
        "Kommunenummer",
        "Kommune",
        "NACE-kode",
        "Næring",
        "Næringsrekkefølge",
        "Sysselsatte etter bosted",
        "Sysselsatte etter arbeidssted",
        "Nettopendling",
    ]
].sort_values(["År", "Kommunenummer", "Næringsrekkefølge"]).reset_index(drop=True)

df[["Sysselsatte etter bosted", "Sysselsatte etter arbeidssted", "Nettopendling"]] = df[
    ["Sysselsatte etter bosted", "Sysselsatte etter arbeidssted", "Nettopendling"]
].astype("Int64")

print(f"Cleaned data: {len(df)} rows")
print(df.head(20))

# Manual check: Nissedal, latest year, sorted like the bar chart
print(
    df[(df["Kommune"] == "Nissedal") & (df["År"] == df["År"].max())]
    .sort_values("Nettopendling", ascending=False)[["Næring", "Nettopendling"]]
)

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

file_name = "nettopendling_etter_naering.csv"
task_name = "Mobilitet og infrastruktur - Nettopendling etter naering"
github_folder = "Data/05_Mobilitet og infrastruktur/Pendling"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["Sysselsatte etter bosted", "Sysselsatte etter arbeidssted", "Nettopendling"]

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
