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
# Step 1: Query sysselsatte etter bostedskommune og
#         arbeidsstedskommune, SSB tabell 03321, in two directions:
#           Utpendling: bosted in Telemark, arbeidssted anywhere
#           Innpendling: arbeidssted in Telemark, bosted anywhere
#         Fetched as CSV with codes and texts, since the JSON-stat
#         labels don't include kommunenummer.
# ============================================================

TELEMARK_KOMMUNER = "4001,4003,4005,4010,4012,4014,4016,4018,4020,4022,4024,4026,4028,4030,4032,4034,4036"


def build_url(bosted, arbeidssted):
    return (
        "https://data.ssb.no/api/pxwebapi/v2/tables/03321/data?lang=no"
        "&valueCodes[ContentsCode]=Sysselsatte"
        "&valueCodes[Tid]=from(2024)"
        f"&valueCodes[ArbstedKomm]={arbeidssted}"
        f"&valueCodes[Bokommuen]={bosted}"
        "&outputFormat=csv"
        "&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon"
    )


QUERIES = {
    "Utpendling": build_url(bosted=TELEMARK_KOMMUNER, arbeidssted="*"),
    "Innpendling": build_url(bosted="*", arbeidssted=TELEMARK_KOMMUNER),
}

raw_data = {}
try:
    for retning, url in QUERIES.items():
        raw_data[retning] = fetch_data(
            url=url,
            payload=None,
            error_messages=error_messages,
            query_name=f"Pendling per kommune ({retning.lower()})",
            response_type="csv",
        )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

for retning, df_raw in raw_data.items():
    print(f"Raw data, {retning}: {len(df_raw)} rows")
    print(df_raw.head(10))

# ============================================================
# Step 2: Clean and reshape to long format, one row per
#         retning, bostedskommune, arbeidsstedskommune and år
# ============================================================

frames = []
for retning, df_raw in raw_data.items():
    # Region cells look like "3101 - 3101 Halden"; year columns end with " - 2024"
    df_part = df_raw.copy()
    df_part.columns = ["Arbeidssted", "Bosted"] + [col.split(" - ")[-1] for col in df_part.columns[2:]]
    df_part = df_part.melt(id_vars=["Arbeidssted", "Bosted"], var_name="År", value_name="Sysselsatte")
    df_part["Retning"] = retning
    frames.append(df_part)

df = pd.concat(frames, ignore_index=True)

for col, prefix in [("Bosted", "Bostedskommune"), ("Arbeidssted", "Arbeidsstedskommune")]:
    parts = df[col].str.extract(r"^(?P<kode>[^ ]+) - [^ ]+ (?P<navn>.+)$")
    df[f"{prefix}nummer"] = parts["kode"]
    df[prefix] = parts["navn"]

df["År"] = df["År"].astype(int)
df["Sysselsatte"] = pd.to_numeric(df["Sysselsatte"], errors="coerce")

if df[["Bostedskommunenummer", "Arbeidsstedskommunenummer"]].isna().any().any():
    raise ValueError("Could not parse kommunenummer/kommune from SSB labels")

# "*" includes historical municipalities, e.g. "Halden (-2019)", which are always 0
historical = df["Bostedskommune"].str.contains(r"\(.*\d{4}\)$", regex=True) | df[
    "Arbeidsstedskommune"
].str.contains(r"\(.*\d{4}\)$", regex=True)
if df.loc[historical, "Sysselsatte"].sum() > 0:
    print("Warning: historical municipalities have non-zero values and are dropped")
df = df[~historical]

# Living and working in the same kommune is not commuting
df = df[df["Bostedskommunenummer"] != df["Arbeidsstedskommunenummer"]]

# ============================================================
# Step 3: Add fylke, using the correspondence between SSB Klass
#         kommuneinndeling (131) and fylkesinndeling (104)
# ============================================================

KLASS_URL = (
    "https://data.ssb.no/api/klass/v1/classifications/131/correspondsAt"
    "?targetClassificationId=104&date={year}-01-01"
)

fylke_frames = []
for year in sorted(df["År"].unique()):
    try:
        klass_data = fetch_data(
            url=KLASS_URL.format(year=year),
            payload=None,
            error_messages=error_messages,
            query_name=f"Kommune-fylke {year} (SSB Klass)",
        )
    except Exception as e:
        print(f"Error occurred: {e}")
        raise RuntimeError(
            "A critical error occurred during data fetching, stopping execution."
        )
    df_year = pd.DataFrame(klass_data["correspondenceItems"])
    df_year["År"] = year
    fylke_frames.append(df_year[["År", "sourceCode", "targetCode", "targetName"]])

df_fylke = pd.concat(fylke_frames, ignore_index=True)

# Region codes in table 03321 that are not part of the fylkesinndeling
OUTSIDE_FYLKE = {
    "2111-2211": ("21", "Svalbard"),
    "2311": ("23", "Kontinentalsokkelen"),
    "2321": ("23", "Kontinentalsokkelen"),
    "9999": ("99", "Uoppgitt"),
}

for prefix, fylke_prefix in [("Bostedskommune", "Bostedsfylke"), ("Arbeidsstedskommune", "Arbeidsstedsfylke")]:
    kode = f"{prefix}nummer"
    df = df.merge(
        df_fylke.rename(
            columns={"sourceCode": kode, "targetCode": f"{fylke_prefix}nummer", "targetName": fylke_prefix}
        ),
        on=["År", kode],
        how="left",
        validate="many_to_one",
    )
    for code, (fylkenummer, fylke) in OUTSIDE_FYLKE.items():
        df.loc[df[kode] == code, [f"{fylke_prefix}nummer", fylke_prefix]] = [fylkenummer, fylke]

    missing = df.loc[df[fylke_prefix].isna(), kode].unique()
    if len(missing) > 0:
        raise ValueError(f"No fylke found for kommunenummer: {', '.join(missing)}")

df = df[
    [
        "Retning",
        "Bostedsfylkenummer",
        "Bostedsfylke",
        "Bostedskommunenummer",
        "Bostedskommune",
        "Arbeidsstedsfylkenummer",
        "Arbeidsstedsfylke",
        "Arbeidsstedskommunenummer",
        "Arbeidsstedskommune",
        "År",
        "Sysselsatte",
    ]
].sort_values(
    ["Retning", "Bostedskommunenummer", "Arbeidsstedskommunenummer", "År"],
    ascending=[False, True, True, True],
).reset_index(drop=True)

print(f"Cleaned data: {len(df)} rows")
print(df.head(20))

# ============================================================
# Step 4: Save to CSV, compare and upload to GitHub
# ============================================================

file_name = "pendling_per_kommune.csv"
task_name = "Mobilitet og infrastruktur - Pendling per kommune"
github_folder = "Data/05_Mobilitet og infrastruktur/Pendling"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["Sysselsatte"]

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
