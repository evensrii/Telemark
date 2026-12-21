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
# Step 1: Query antall nye bygninger etter avstand til
#         eksisterende tettsted, bygningstype (hovedgrupper) og
#         arealklasse, SSB tabell 11441, all years.
#
#         The table has no codelist for merged time series, and
#         each kommune only has data under the codes valid in that
#         year (0 in the other years). So all three generations of
#         Telemark kommune codes are fetched, and mapped to today's
#         kommuner with the correspondence table below:
#           -2019:     08xx (Telemark)
#           2020-2023: 38xx (Vestfold og Telemark, Telemark part)
#           2024-:     40xx (Telemark)
#         Bø (0821) and Sauherad (0822) are summed into
#         Midt-Telemark (4020).
#         Fetched as CSV with codes and texts, since the JSON-stat
#         labels don't include the region codes.
# ============================================================

# Correspondence table: old kommunenummer -> current kommunenummer (2024-)
KOMMUNE_KORRESPONDANSE = {
    # -2019
    "0805": "4001",  # Porsgrunn
    "0806": "4003",  # Skien
    "0807": "4005",  # Notodden
    "0811": "4010",  # Siljan
    "0814": "4012",  # Bamble
    "0815": "4014",  # Kragerø
    "0817": "4016",  # Drangedal
    "0819": "4018",  # Nome
    "0821": "4020",  # Bø -> Midt-Telemark
    "0822": "4020",  # Sauherad -> Midt-Telemark
    "0826": "4026",  # Tinn
    "0827": "4024",  # Hjartdal
    "0828": "4022",  # Seljord
    "0829": "4028",  # Kviteseid
    "0830": "4030",  # Nissedal
    "0831": "4032",  # Fyresdal
    "0833": "4034",  # Tokke
    "0834": "4036",  # Vinje
    # 2020-2023
    "3806": "4001",  # Porsgrunn
    "3807": "4003",  # Skien
    "3808": "4005",  # Notodden
    "3812": "4010",  # Siljan
    "3813": "4012",  # Bamble
    "3814": "4014",  # Kragerø
    "3815": "4016",  # Drangedal
    "3816": "4018",  # Nome
    "3817": "4020",  # Midt-Telemark
    "3818": "4026",  # Tinn
    "3819": "4024",  # Hjartdal
    "3820": "4022",  # Seljord
    "3821": "4028",  # Kviteseid
    "3822": "4030",  # Nissedal
    "3823": "4032",  # Fyresdal
    "3824": "4034",  # Tokke
    "3825": "4036",  # Vinje
}

# Current kommuner (2024-)
KOMMUNENAVN = {
    "4001": "Porsgrunn",
    "4003": "Skien",
    "4005": "Notodden",
    "4010": "Siljan",
    "4012": "Bamble",
    "4014": "Kragerø",
    "4016": "Drangedal",
    "4018": "Nome",
    "4020": "Midt-Telemark",
    "4022": "Seljord",
    "4024": "Hjartdal",
    "4026": "Tinn",
    "4028": "Kviteseid",
    "4030": "Nissedal",
    "4032": "Fyresdal",
    "4034": "Tokke",
    "4036": "Vinje",
}

# Short labels for avstand til eksisterende tettsted (SSB code -> label)
AVSTAND_KORTNAVN = {
    "01": "Innenfor tettsted",  # Innenfor fjorårets tettstedsgrenser
    "02": "I utvidelsen av tettsted",  # I utvidelsen mellom fjorårets og eksisterende tettstedsgrenser
    "03": "Innen 1 km fra tettsted",
    "05": "1-3 km fra tettsted",
    "06": "Mer enn 3 km fra tettsted",
}

df_korrespondanse = pd.DataFrame(
    list(KOMMUNE_KORRESPONDANSE.items()) + [(k, k) for k in KOMMUNENAVN],
    columns=["Kode", "Kommunenummer"],
)

REGIONS = ",".join(df_korrespondanse["Kode"])

GET_URL = (
    "https://data.ssb.no/api/pxwebapi/v2/tables/11441/data?lang=no"
    "&valueCodes[ContentsCode]=NyeBygninger"
    "&valueCodes[Tid]=*"
    f"&valueCodes[Region]={REGIONS}"
    "&codelist[Region]=vs_Kommune"
    "&valueCodes[AvstandTettsted]=01,02,03,05,06"
    "&valueCodes[BygnType]=1,2,3,4,5,6,7,8"
    "&codelist[BygnType]=vs_BygnTypeArealbruk2"
    "&valueCodes[ArealKlasse]=*"
    "&outputFormat=csv"
    "&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon"
)

try:
    df_raw = fetch_data(
        url=GET_URL,
        payload=None,
        error_messages=error_messages,
        query_name="Nye bygninger",
        response_type="csv",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

print(f"Raw data: {len(df_raw)} rows")
print(df_raw.head(10))

# ============================================================
# Step 2: Reshape to long format and map old kommunenummer to
#         current kommuner. Avstand til tettsted gets short labels.
# ============================================================

df = df_raw.copy()

# Value columns look like "NyeBygninger - Antall nye bygninger 2014 - 2014"
df.columns = ["Region", "Avstand", "Bygningstype", "Arealklasse"] + [
    col.split(" - ")[-1] for col in df.columns[4:]
]
df = df.melt(
    id_vars=["Region", "Avstand", "Bygningstype", "Arealklasse"],
    var_name="År",
    value_name="Antall nye bygninger",
)

# Region cells look like "0821 - 0821 Bø (Telemark) (-2019)",
# AvstandTettsted cells like "01 - Innenfor fjorårets tettstedsgrenser",
# BygnType cells like "1 - 1 Bolig", ArealKlasse cells like "17 - Skog"
df["Kode"] = df["Region"].str.extract(r"^(\d{4}) - ")[0]
df["Avstandskode"] = df["Avstand"].str.extract(r"^(\d{2}) - ")[0]
df["Avstand til eksisterende tettsted"] = df["Avstandskode"].map(AVSTAND_KORTNAVN)
bygn_parts = df["Bygningstype"].str.extract(r"^(?P<kode>\d+) - \d+ (?P<navn>.+)$")
areal_parts = df["Arealklasse"].str.extract(r"^(?P<kode>\S+) - (?P<navn>.+)$")
df["Bygningstypekode"] = bygn_parts["kode"].astype(int)
df["Bygningstype"] = bygn_parts["navn"].str.replace(r"\s+", " ", regex=True)  # SSB: "Hotell-  og ..."
df["Arealklassekode"] = areal_parts["kode"]
df["Arealklasse"] = areal_parts["navn"]

if df[["Kode", "Avstand til eksisterende tettsted", "Bygningstype", "Arealklassekode", "Arealklasse"]].isna().any().any():
    raise ValueError("Could not parse region/avstand/bygningstype/arealklasse from SSB labels")

df = df.merge(df_korrespondanse, on="Kode", how="left", validate="many_to_one")
if df["Kommunenummer"].isna().any():
    raise ValueError(
        f"Kommune codes missing from correspondence table: {df.loc[df['Kommunenummer'].isna(), 'Kode'].unique()}"
    )
df["Kommune"] = df["Kommunenummer"].map(KOMMUNENAVN)

df["År"] = df["År"].astype(int)
df["Antall nye bygninger"] = pd.to_numeric(df["Antall nye bygninger"], errors="coerce")

# Sum old kommuner (Bø + Sauherad) and the three code generations.
# Each kommune code only has data in the years it was valid, so
# summing doesn't double count.
df = (
    df.groupby(
        [
            "År", "Kommunenummer", "Kommune",
            "Avstandskode", "Avstand til eksisterende tettsted",
            "Bygningstypekode", "Bygningstype",
            "Arealklassekode", "Arealklasse",
        ],
        as_index=False,
    )["Antall nye bygninger"]
    .sum(min_count=1)
)
df["Antall nye bygninger"] = df["Antall nye bygninger"].astype("Int64")

df = df.sort_values(
    ["År", "Kommunenummer", "Avstandskode", "Bygningstypekode", "Arealklassekode"]
).reset_index(drop=True)

print(f"Cleaned data: {len(df)} rows")
print(df.head(20))

# Check: total per year (should be ~1000-2000 per year for Telemark)
print(df.groupby("År")["Antall nye bygninger"].sum())

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

# Plain string literals: master_script.py reads these with a regex
file_name = "nye_bygninger.csv"
task_name = "Areal - Nye bygninger"
github_folder = "Data/10_Areal- og stedsutvikling/Arealbruk"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["Antall nye bygninger"]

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
