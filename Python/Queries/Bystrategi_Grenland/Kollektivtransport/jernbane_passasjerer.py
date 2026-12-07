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

# %% Finne Excel-filene med togreiser på GitHub

# Erstatter Power BI-tabellene "Jernbane - reiser per måned" og "Jernbane - reiser per år" i
# Grenlandsbarometeret, med hjelpespørringene "Passasjerer - jernbane RE11",
# "Passasjertall_jernbane_012023-082025" og "Jernbane - passasjerer måned til år".
#
# Kilder (lastes opp manuelt til Data/Mobilitet_i_Telemark/Jernbane/Passasjerer):
#  - Måned/: én fil per måned (eller to måneder) fra september 2025, på- og avstigninger på
#    Porsgrunn og Skien stasjon. Nye filer kommer med automatisk.
#  - Historikk/Jan 23 - Aug 25 - Telemark fylkeskommune.xlsx: samme tall januar 2023 - august 2025.
#  - Historikk/Jernbanestatistikk_2012_2024.xlsx: reiser per år og stasjon 2012-2022 (RE11).
BASE = "Data/Mobilitet_i_Telemark/Jernbane/Passasjerer"
HISTORIKK_MANED = "Jan 23 - Aug 25 - Telemark fylkeskommune.xlsx"
HISTORIKK_AR = "Jernbanestatistikk_2012_2024.xlsx"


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


try:
    filer_maned = list_excel(f"{BASE}/Måned")
    filer_historikk = {f["name"]: f for f in list_excel(f"{BASE}/Historikk")}
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

print(f"Månedsfiler: {[f['name'] for f in filer_maned]}")

# %% Reiser per måned


def last_ned(fil):
    """Laster ned en fil fra GitHub (requests håndterer æøå i adressen, det gjør ikke pandas)."""
    respons = requests.get(fil["download_url"])
    respons.raise_for_status()
    return BytesIO(respons.content)


def les_maned(fil, sheet_name=0):
    df = pd.read_excel(last_ned(fil), sheet_name=sheet_name, dtype=str)
    df.columns = [str(c).strip() for c in df.columns]  # "Måned - nummerert " har mellomrom til slutt
    df["Kildefil"] = fil["name"]
    return df


frames = []
try:
    # Historikkfila har tallene i det andre arket ("Export"); det første er en pivottabell
    frames.append(les_maned(filer_historikk[HISTORIKK_MANED], sheet_name=1))
    for f in filer_maned:
        frames.append(les_maned(f))
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

df_raw = pd.concat(frames, ignore_index=True)

# Bare rader der år og antall er tall (fjerner Total-rader og filterteksten nederst i filene)
for col in ["År", "Måned - nummerert", "Antall påstigninger", "Antall avstigninger"]:
    df_raw[col] = pd.to_numeric(df_raw[col], errors="coerce")
df_maned = df_raw.dropna(subset=["År", "Måned - nummerert", "Antall påstigninger", "Antall avstigninger"]).copy()

for col in ["LineName", "ChildLine", "ParentLine"]:
    if col not in df_maned:
        df_maned[col] = None

# Linje: de eldste filene har ingen linje (= RE11), filene fra høsten 2025 har LineName (RE11/RX11),
# og filene fra 2026 har ChildLine (RE11/RX11) og ParentLine (RE11). Power Query satte RE11 der
# LineName manglet, slik at RX11 forsvant fra 2026. Her bruker vi ChildLine når LineName mangler.
df_maned["LineName"] = df_maned["LineName"].fillna(df_maned["ChildLine"]).fillna("RE11")

# Stasjon: fra 2026 heter stasjonene "Porsgrunn" i stedet for "Porsgrunn stasjon". Relasjonen mot
# Jernbane_Stops i Power BI går på "... stasjon", så vi legger det til der det mangler.
df_maned["Stasjon"] = df_maned["Stasjon"].str.strip()
uten = ~df_maned["Stasjon"].str.endswith(" stasjon")
df_maned.loc[uten, "Stasjon"] = df_maned.loc[uten, "Stasjon"] + " stasjon"

df_maned["År"] = df_maned["År"].astype(int)
df_maned["Måned - nummerert"] = df_maned["Måned - nummerert"].astype(int)
for col in ["Antall påstigninger", "Antall avstigninger"]:
    df_maned[col] = df_maned[col].round().astype("Int64")
df_maned["Periode"] = pd.to_datetime(
    dict(year=df_maned["År"], month=df_maned["Måned - nummerert"], day=1)).dt.strftime("%Y-%m-%d")

duplikater = df_maned.duplicated(subset=["Periode", "LineName", "Stasjon"], keep=False)
if duplikater.any():
    error_messages.append(f"Samme måned, linje og stasjon i flere filer: "
                          f"{sorted(df_maned.loc[duplikater, 'Kildefil'].unique())}")
    print(f"ADVARSEL: {error_messages[-1]}")

df_maned = df_maned.rename(columns={"Måned - nummerert": "Måned - nummerert "})
df_maned = df_maned[["Periode", "År", "Måned - nummerert ", "Måned - navn", "LineName", "Stasjon",
                     "Antall påstigninger", "Antall avstigninger", "Kildefil", "ChildLine", "ParentLine"]]
df_maned = df_maned.sort_values(["Periode", "Stasjon", "LineName"]).reset_index(drop=True)

print(f"Per måned: {len(df_maned)} rader, {df_maned['Periode'].min()} til {df_maned['Periode'].max()}")
print(df_maned.tail(8))

# %% Reiser per år

try:
    fil = filer_historikk[HISTORIKK_AR]
    df_hist = pd.read_excel(last_ned(fil), sheet_name=0, dtype=str)
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

df_hist["År"] = pd.to_numeric(df_hist["År"], errors="coerce")
df_hist["Antall_av_på"] = pd.to_numeric(df_hist["Antall_av_på"], errors="coerce")
df_hist = df_hist.dropna(subset=["År", "Antall_av_på"])
# 2023 og senere regnes ut fra månedstallene
df_hist = df_hist[df_hist["År"] < 2023]
df_hist = pd.DataFrame({
    "LineName": df_hist["Togprodukt"].replace({"Eidsvoll - Skien": "RE11"}),
    "År": df_hist["År"].astype(int),
    "Stasjon": df_hist["Stasjonsnavn"].str.strip() + " stasjon",
    "Antall_av_på": df_hist["Antall_av_på"].round().astype("Int64"),
    "Kildefil": fil["name"],
})

# Fra månedstallene: på- og avstigninger summert per år (RX11 regnes som RE11)
df_fra_maned = df_maned.assign(LineName=df_maned["LineName"].replace({"RX11": "RE11"}))
df_fra_maned["Antall_av_på"] = df_fra_maned["Antall påstigninger"] + df_fra_maned["Antall avstigninger"]
df_fra_maned = df_fra_maned.groupby(["LineName", "År", "Stasjon", "Kildefil"], as_index=False)["Antall_av_på"].sum()

df_ar = pd.concat([df_hist, df_fra_maned], ignore_index=True)
df_ar = df_ar.sort_values(["År", "Stasjon", "Kildefil"]).reset_index(drop=True)

print(f"Per år: {len(df_ar)} rader")
print(df_ar.groupby(["År"])["Antall_av_på"].sum().tail(6))

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name1 = "jernbane_reiser_maned.csv"
file_name2 = "jernbane_reiser_ar.csv"
task_name = "Bystrategi Grenland - Jernbane passasjerer"
github_folder = "Data/Bystrategi_Grenland/Kollektivtransport"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data1 = handle_output_data(df_maned, file_name1, github_folder, temp_folder, keepcsv=True,
                                  value_columns=["Antall påstigninger", "Antall avstigninger"])
is_new_data2 = handle_output_data(df_ar, file_name2, github_folder, temp_folder, keepcsv=True,
                                  value_columns=["Antall_av_på"])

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
