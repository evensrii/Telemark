import os

import pandas as pd

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente trafikkulykker for kommunene i Telemark fra SSB (per år og per måned)

# Erstatter Power BI-tabellene "Trafikksikkerhet - SSB - Trafikkulykker per år" (SSB-tabell 12044,
# siste 10 år) og "Trafikksikkerhet - SSB - Trafikkulykker per måned" (SSB-tabell 10209, siste
# 180 måneder) i Grenlandsbarometeret. Power Query brukte det gamle v0-API-et; her bruker vi v2.
#
# Kommunene hentes med kodelisten agg_KommSummer, slik at tall fra før kommunereformen 2024 summeres
# til dagens kommuner.
KOMMUNER = [4001, 4003, 4005, 4010, 4012, 4014, 4016, 4018, 4020, 4022, 4024, 4026, 4028, 4030, 4032, 4034, 4036]
REGION = ",".join(f"K-{k}" for k in KOMMUNER)


def ssb_url(tabell, antall_perioder):
    return (
        f"https://data.ssb.no/api/pxwebapi/v2/tables/{tabell}/data?lang=no"
        f"&valueCodes[Tid]=top({antall_perioder})"
        "&valueCodes[ContentsCode]=*"
        f"&codelist[Region]=agg_KommSummer&valueCodes[Region]={REGION}&outputValues[Region]=aggregated"
        "&outputFormat=csv&outputFormatParams=UseCodesAndTexts,SeparatorSemicolon"
        "&stub=Region,Tid,ContentsCode"
    )


try:
    df_aar_raw = fetch_data(
        ssb_url("12044", 10),
        payload=None,
        error_messages=error_messages,
        query_name="SSB 12044 (trafikkulykker per år)",
        response_type="csv",
        delimiter=";",
        encoding="ISO-8859-1",
    )
    df_maned_raw = fetch_data(
        ssb_url("10209", 180),
        payload=None,
        error_messages=error_messages,
        query_name="SSB 10209 (trafikkulykker per måned)",
        response_type="csv",
        delimiter=";",
        encoding="ISO-8859-1",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

print(df_aar_raw.head())
print(df_maned_raw.head())

# %% Datavask


def rydd(df_raw):
    """Felles for begge tabellene: kolonnene er "Region", "Tid", "ContentsCode" og verdien, med
    "kode - tekst" i hver celle (f.eks. "K-4001 - K-4001 Porsgrunn")."""
    df = df_raw.copy()
    df.columns = ["Region", "Tid", "Statistikkvariabel", "Antall"]
    region_tekst = df["Region"].str.split(" - ", n=1).str[1]  # "K-4001 Porsgrunn"
    df["Kommunenummer"] = region_tekst.str.extract(r"K-(\d{4})")[0]
    df["Kommunenavn"] = region_tekst.str.split(" ", n=1).str[1]
    df["Tid"] = df["Tid"].str.split(" - ", n=1).str[0]
    df["Statistikkvariabel"] = df["Statistikkvariabel"].str.split(" - ", n=1).str[1]
    # ".." betyr at tallet ikke er publisert ennå (de siste månedene). Disse radene tas ikke med.
    df["Antall"] = pd.to_numeric(df["Antall"], errors="coerce").astype("Int64")
    return df[df["Antall"].notna()]


df_aar = rydd(df_aar_raw)
df_aar["År"] = df_aar["Tid"].astype(int)
# Power Query lagde "Datokobling" som tekst ("1.1.2016") til relasjonen mot datotabellen.
# Vi skriver den som dato; Power BI leser den som dato.
df_aar["Datokobling"] = df_aar["Tid"] + "-01-01"
df_aar = df_aar[["Kommunenummer", "Kommunenavn", "År", "Statistikkvariabel", "Antall", "Datokobling"]]
df_aar = df_aar.sort_values(["Kommunenummer", "År", "Statistikkvariabel"]).reset_index(drop=True)

df_maned = rydd(df_maned_raw)
df_maned["År"] = df_maned["Tid"].str[:4]
df_maned["Måned"] = df_maned["Tid"].str[5:].astype(int)
df_maned["Dato"] = df_maned["År"] + "-" + df_maned["Tid"].str[5:] + "-01"
df_maned = df_maned[["Dato", "År", "Måned", "Kommunenummer", "Kommunenavn", "Statistikkvariabel", "Antall"]]
df_maned = df_maned.sort_values(["Kommunenummer", "Dato", "Statistikkvariabel"]).reset_index(drop=True)

print(f"Per år: {len(df_aar)} rader, {df_aar['År'].min()}-{df_aar['År'].max()}")
print(df_aar.head(10))
print(f"Per måned: {len(df_maned)} rader, {df_maned['Dato'].min()} til {df_maned['Dato'].max()}")
print(df_maned.head(10))

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name1 = "trafikkulykker_ssb_ar.csv"
file_name2 = "trafikkulykker_ssb_maned.csv"
task_name = "Bystrategi Grenland - Trafikkulykker SSB"
github_folder = "Data/Bystrategi_Grenland/Trafikksikkerhet"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data1 = handle_output_data(df_aar, file_name1, github_folder, temp_folder, keepcsv=True, value_columns=["Antall"])
is_new_data2 = handle_output_data(df_maned, file_name2, github_folder, temp_folder, keepcsv=True, value_columns=["Antall"])

# Write the "New Data" status to a unique log file
log_dir = os.environ.get("LOG_FOLDER", os.getcwd())
task_name_safe = task_name.replace(".", "_").replace(" ", "_")
new_data_status_file = os.path.join(log_dir, f"new_data_status_{task_name_safe}.log")

with open(new_data_status_file, "w", encoding="utf-8") as log_file:
    log_file.write(f"{task_name_safe},multiple_files,{'Yes' if (is_new_data1 or is_new_data2) else 'No'}\n")

if is_new_data1:
    print(f"New data detected in {file_name1} and pushed to GitHub.")
else:
    print(f"No new data detected in {file_name1}.")

if is_new_data2:
    print(f"New data detected in {file_name2} and pushed to GitHub.")
else:
    print(f"No new data detected in {file_name2}.")

print(f"New data status log written to {new_data_status_file}")
