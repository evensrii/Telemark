import os
import warnings
from io import BytesIO
from urllib.parse import quote

import pandas as pd
import requests

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

warnings.filterwarnings("ignore", message="Workbook contains no default style")

# %% Finne Excel-filene med punktlighet på GitHub

# Erstatter Power BI-tabellen "Jernbane - punktlighet" i Grenlandsbarometeret, med hjelpespørringen
# "Punktlighet_jernbane_2019_2024".
#
# Kilder (lastes opp manuelt til Data/Mobilitet_i_Telemark/Jernbane/Punktlighet):
#  - Måned/: én fil per år (eller del av år) med punktlighet og antall avganger per stasjon,
#    retning, linje og måned. Nye filer kommer med automatisk.
#  - Historikk/250812 Uttrekk Vestfold.xlsx: samme tall fra 2019. Bare årene som ikke finnes i
#    Måned-filene brukes (Power Query tok ut 2025 med et fast filter).
BASE = "Data/Mobilitet_i_Telemark/Jernbane/Punktlighet"
HISTORIKK = "250812 Uttrekk Vestfold.xlsx"
MANEDER = ["jan", "feb", "mar", "apr", "mai", "jun", "jul", "aug", "sep", "okt", "nov", "des"]


def list_excel(folder):
    listing = fetch_data(
        f"https://api.github.com/repos/evensrii/Telemark/contents/{quote(folder)}?ref=main",
        payload=None,
        error_messages=error_messages,
        query_name=f"Filoversikt {folder}",
        response_type="json",
    )
    return sorted((f for f in listing if f["type"] == "file" and f["name"].lower().endswith(".xlsx")),
                  key=lambda f: f["name"])


def les_excel(fil):
    """Laster ned en fil fra GitHub (requests håndterer æøå i adressen, det gjør ikke pandas)."""
    respons = requests.get(fil["download_url"])
    respons.raise_for_status()
    df = pd.read_excel(BytesIO(respons.content), sheet_name=0, dtype=str)
    df.columns = [str(c).strip() for c in df.columns]
    df["Kildefil"] = fil["name"]
    return df


try:
    filer_maned = list_excel(f"{BASE}/Måned")
    historikk = {f["name"]: f for f in list_excel(f"{BASE}/Historikk")}[HISTORIKK]
    df_nye = pd.concat([les_excel(f) for f in filer_maned], ignore_index=True)
    df_hist = les_excel(historikk)
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

print(f"Månedsfiler: {[f['name'] for f in filer_maned]}")

# %% Datavask

df_raw = pd.concat([df_nye, df_hist], ignore_index=True)

# Bare rader der år, punktlighet og antall avganger er tall (fjerner Total-rader og filterteksten)
for col in ["År", "Punktlighet", "Antall avganger"]:
    df_raw[col] = pd.to_numeric(df_raw[col], errors="coerce")
df = df_raw.dropna(subset=["År", "Punktlighet", "Antall avganger", "Linje", "Retning"]).copy()
df = df[df["Retning"].ne("Total")]
df["År"] = df["År"].astype(int)

# Historikkfila brukes bare for år som ikke finnes i Måned-filene
aar_i_nye = set(df.loc[df["Kildefil"] != HISTORIKK, "År"])
df = df[(df["Kildefil"] != HISTORIKK) | ~df["År"].isin(aar_i_nye)]

df["Måned"] = df["Måned"].str.strip().str.lower()
df["Måned_tall"] = df["Måned"].map({m: i for i, m in enumerate(MANEDER, start=1)}).astype("Int64")
ukjent = df["Måned_tall"].isna()
if ukjent.any():
    error_messages.append(f"Ukjente månedsnavn: {sorted(df.loc[ukjent, 'Måned'].unique())}")
    df = df[~ukjent]

df["Periode"] = pd.to_datetime(dict(year=df["År"], month=df["Måned_tall"], day=1)).dt.strftime("%Y-%m-%d")
df["Punktlighet"] = (df["Punktlighet"] / 100).round(6)  # Andel (0-1), som i Power Query
df["Antall avganger"] = df["Antall avganger"].astype("Int64")

# Samme måned i flere filer ville gitt dobbelttelling. (Innenfor én fil kan en stasjon stå to ganger
# for samme retning og måned; slik er kildefilene, og Power Query beholdt begge radene.)
filer_per_nokkel = df.groupby(["Periode", "Linje", "Retning", "Stasjon"])["Kildefil"].transform("nunique")
duplikater = filer_per_nokkel > 1
if duplikater.any():
    error_messages.append(f"{duplikater.sum()} rader har samme måned, linje, retning og stasjon i flere filer: "
                          f"{sorted(df.loc[duplikater, 'Kildefil'].unique())}")
    print(f"ADVARSEL: {error_messages[-1]}")

df = df[["Linje", "Periode", "År", "Måned_tall", "Måned", "Retning", "Stasjon", "Punktlighet",
         "Antall avganger", "Kildefil"]]
df = df.sort_values(["Periode", "Linje", "Retning", "Stasjon"]).reset_index(drop=True)

print(f"Ferdig tabell: {len(df)} rader, {df['Periode'].min()} til {df['Periode'].max()}")
print(df.groupby("År").size())

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "jernbane_punktlighet.csv"
task_name = "Bystrategi Grenland - Jernbane punktlighet"
github_folder = "Data/Bystrategi_Grenland/Kollektivtransport"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Punktlighet", "Antall avganger"],
)

# Write the "New Data" status to a unique log file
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
