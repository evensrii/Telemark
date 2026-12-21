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
# Step 1: Query arealbruk og arealressurser (km²) etter
#         arealklasse (hovedklasser), SSB tabell 09594, all years.
#
#         The kommuner are fetched via SSB's codelist for merged
#         time series (agg_KommSummer, K-40xx), which maps the
#         older kommune codes (08xx/38xx) to today's kommuner, so
#         Bø and Sauherad are included in Midt-Telemark.
#         Fetched as CSV with codes and texts, since the JSON-stat
#         labels don't include the region/arealklasse codes.
# ============================================================

TELEMARK_KOMMUNER = [
    "4001", "4003", "4005", "4010", "4012", "4014", "4016", "4018", "4020",
    "4022", "4024", "4026", "4028", "4030", "4032", "4034", "4036",
]

GET_URL = (
    "https://data.ssb.no/api/pxwebapi/v2/tables/09594/data?lang=no"
    "&valueCodes[ContentsCode]=Areal"
    "&valueCodes[Tid]=*"
    f"&valueCodes[Region]={','.join(f'K-{k}' for k in TELEMARK_KOMMUNER)}"
    "&codelist[Region]=agg_KommSummer"
    "&outputValues[Region]=aggregated"
    "&valueCodes[ArealKlasse]=*"
    "&codelist[ArealKlasse]=vs_ArealHovedklasser2"
    "&outputFormat=csv"
    "&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon"
)

try:
    df_raw = fetch_data(
        url=GET_URL,
        payload=None,
        error_messages=error_messages,
        query_name="Arealfordeling Telemark",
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
# Step 2: Reshape to long format and group the arealklasser into
#         the eight arealtyper used in the Power BI report.
# ============================================================

# SSB arealhovedklasse -> arealtype in the report
AREALTYPER = {
    "17": "Skog",
    "15-16": "Jordbruk",
    "01": "Bebygd område",  # Boligbebyggelse
    "02": "Bebygd område",  # Fritidsbebyggelse
    "03": "Bebygd område",  # Bebygd område for landbruk og fiske
    "04": "Bebygd område",  # Næring, offentlig og privat tjenesteyting
    "05": "Bebygd område",  # Undervisning og barnehage
    "06": "Bebygd område",  # Helse- og sosialinstitusjoner
    "07": "Bebygd område",  # Kultur og religiøse aktiviteter
    "10-11": "Bebygd område",  # Beredskapstjenester og Forsvaret
    "14": "Bebygd område",  # Uklassifisert bebyggelse og anlegg
    "08-09": "Samferdsel",  # Transport, telekommunikasjon og teknisk infrastruktur
    "12-13": "Grønne områder",  # Grønne områder, idretts- og sportsområder
    "22": "Ferskvann",
    "19": "Våtmark",  # Åpen myr
    "18": "Annet ubebygd område",  # Åpen fastmark
    "20": "Annet ubebygd område",  # Bart fjell, grus- og blokkmark
    "21": "Annet ubebygd område",  # Varig snø, is og bre
    "24": "Annet ubebygd område",  # Uklassifisert ubebygd område
}

AREALTYPE_REKKEFOLGE = [
    "Skog", "Jordbruk", "Bebygd område", "Samferdsel",
    "Grønne områder", "Ferskvann", "Våtmark", "Annet ubebygd område",
]

df = df_raw.copy()

# Value columns look like "Areal - Areal 2024 - 2024"
df.columns = ["Region", "Arealklasse"] + [col.split(" - ")[-1] for col in df.columns[2:]]
df = df.melt(id_vars=["Region", "Arealklasse"], var_name="År", value_name="Verdi")

# Region cells look like "K-4020 - K-4020 Midt-Telemark",
# ArealKlasse cells like "15-16 - Jordbruksareal"
region_parts = df["Region"].str.extract(r"^K-(?P<kode>\d{4}) - \S+ (?P<navn>.+)$")
df["Kommunenr"] = region_parts["kode"]
df["Kommune"] = region_parts["navn"]
df["Arealklassekode"] = df["Arealklasse"].str.extract(r"^(\S+) - ")[0]
df["Arealtype"] = df["Arealklassekode"].map(AREALTYPER)

if df[["Kommunenr", "Kommune", "Arealtype"]].isna().any().any():
    raise ValueError(
        f"Could not parse/map region or arealklasse: {df.loc[df['Arealtype'].isna(), 'Arealklasse'].unique()}"
    )

df["År"] = df["År"].astype(int)
df["Verdi"] = pd.to_numeric(df["Verdi"], errors="coerce")

# Sum the arealklasser within each arealtype (km²)
df = (
    df.groupby(["År", "Kommunenr", "Kommune", "Arealtype"], as_index=False)["Verdi"]
    .sum(min_count=1)
)
df["Verdi"] = df["Verdi"].round(2)

# Årstall as a date (1 January), for date axes in Power BI
df["Årstall"] = pd.to_datetime(df["År"].astype(str) + "-01-01").dt.strftime("%Y-%m-%d")

df["Arealtype"] = pd.Categorical(df["Arealtype"], categories=AREALTYPE_REKKEFOLGE, ordered=True)
df = df.sort_values(["Kommunenr", "Arealtype", "År"]).reset_index(drop=True)
df["Arealtype"] = df["Arealtype"].astype(str)

df = df[["År", "Kommunenr", "Arealtype", "Verdi", "Kommune", "Årstall"]]

print(f"Cleaned data: {len(df)} rows")
print(df.head(20))

# Check: total area per year for Telemark (should be stable, ~15 300 km²)
print(df.groupby("År")["Verdi"].sum().round(1))

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

# Plain string literals: master_script.py reads these with a regex
file_name = "arealfordeling_telemark.csv"
task_name = "Areal - Arealfordeling Telemark"
github_folder = "Data/10_Areal- og stedsutvikling/Arealbruk"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["Verdi"]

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
