import glob
import json
import os
import re
from pathlib import Path

import pandas as pd

from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# ENGANGSSKRIPT: API-et til Farte bysykkel (Sharebike) er stengt, så det kommer ikke nye data.
# Skriptet kjøres én gang for å lage CSV-ene Grenlandsbarometeret leser, og står derfor IKKE i
# master_script.py.
#
# Erstatter Power BI-tabellene Sharebike_Journeys (med hjelpespørringen Sharebike_Journeys_Alldata),
# Sharebike_StartStations og Sharebike_EndStations. De leste over 1 GB JSON fra GitHub ved hver
# oppdatering.
#
# Kilde: JSON-filene i Data/Mobilitet_i_Telemark/Sharebike, lest fra den lokale kopien av repoet
# (PYTHONPATH peker på Python-mappa i repoet):
#  - journeys/ og journeys_all/: øyeblikksbilder av turene (de siste 10-20 000 per fil, og en
#    full nedlasting fordelt på flere sider). bcp040526/ er en sikkerhetskopi av eldre filer.
#  - sharebike_data_stations.json: stasjonene.
REPO = Path(os.environ["PYTHONPATH"].split(os.pathsep)[0]).parent
KILDE = REPO / "Data" / "Mobilitet_i_Telemark" / "Sharebike"


def tidsstempel(fil):
    """Tidspunktet øyeblikksbildet ble tatt, fra filnavnet (..._2026-05-04_10-43-40[_page_3].json)."""
    m = re.search(r"(\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2})", os.path.basename(fil))
    return m.group(1)


def les_content(fil):
    with open(fil, encoding="utf-8") as f:
        return pd.DataFrame(json.load(f)["content"])


# %% Turer

TUR_KOLONNER = ["id", "cityId", "userId", "vehicleCode", "vehicleName", "startTime", "endTime", "duration",
                "distance", "startStationCode", "startStationName", "endStationCode", "endStationName",
                "status", "canBeFinished"]

turfiler = []
for mappe in ["journeys", "journeys_all", "bcp040526/journeys", "bcp040526/journeys_all"]:
    turfiler += glob.glob(str(KILDE / mappe / "*.json"))

if not turfiler:
    raise RuntimeError(f"Fant ingen turfiler i {KILDE}")

frames = []
try:
    for fil in turfiler:
        df_fil = les_content(fil)[TUR_KOLONNER]
        df_fil["Øyeblikksbilde"] = tidsstempel(fil)
        df_fil["Mappe"] = os.path.relpath(os.path.dirname(fil), KILDE)
        frames.append(df_fil)
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

df_raw = pd.concat(frames, ignore_index=True)
print(f"{len(turfiler)} filer, {len(df_raw)} turer (med duplikater)")

# Pågående turer tas ut før duplikatene fjernes. Samme tur finnes i flere øyeblikksbilder; vi beholder
# den nyeste versjonen, siden status kan ha endret seg (Power Query beholdt den første den fant).
df = df_raw[df_raw["status"] != "ACTIVE"]
df = df.sort_values("Øyeblikksbilde", ascending=False).drop_duplicates(subset="id", keep="first")
print(f"Unike turer: {len(df)}")
print(df.groupby("Mappe")["id"].count())

df = df.rename(columns={
    "id": "Id", "cityId": "CityId", "userId": "UserId", "vehicleCode": "VehicleCode",
    "vehicleName": "VehicleName", "startTime": "StartTime", "endTime": "EndTime", "duration": "Duration",
    "distance": "Distance", "startStationCode": "StartStationCode", "startStationName": "StartStationName",
    "endStationCode": "EndStationCode", "endStationName": "EndStationName", "status": "Status",
    "canBeFinished": "CanBeFinished"})

df["StartTime"] = pd.to_datetime(df["StartTime"], format="ISO8601")
df["EndTime"] = pd.to_datetime(df["EndTime"], format="ISO8601")
for col in ["StartStationCode", "EndStationCode"]:
    df[col] = pd.to_numeric(df[col]).astype("Int64")
df["Duration"] = df["Duration"].astype("Int64")
df["VarighetTur_min"] = (df["Duration"] // 60).astype("Int64")

# Samme filter som i Power BI: fullførte (eller ubetalte) turer med start og slutt, minst ett minutt,
# og ikke turer under to minutter som starter og slutter på samme stasjon
df = df[df["Status"].isin(["FINISHED", "UNPAID"])
        & df["StartTime"].notna() & df["EndTime"].notna()
        & (df["VarighetTur_min"] > 0)
        & ~((df["StartStationCode"] == df["EndStationCode"]) & (df["VarighetTur_min"] < 2))]

df["StartDato"] = df["StartTime"].dt.strftime("%Y-%m-%d")
df["AvsluttDato"] = df["EndTime"].dt.strftime("%Y-%m-%d")
df["StartTid"] = df["StartTime"].dt.strftime("%H:%M:%S")
df["AvsluttetTid"] = df["EndTime"].dt.strftime("%H:%M:%S")
df["StartKlokketime"] = df["StartTime"].dt.hour
df["StartTime"] = df["StartTime"].dt.strftime("%Y-%m-%d %H:%M:%S")
df["EndTime"] = df["EndTime"].dt.strftime("%Y-%m-%d %H:%M:%S")
df["Distance"] = df["Distance"].round(1)
df["CanBeFinished"] = df["CanBeFinished"].map({True: "true", False: "false"})

# RouteImageUrl (kartbilde av ruta) er ikke med: den er ikke brukt i rapporten og er over 1 kB per tur
df_turer = df[["Id", "CityId", "UserId", "VehicleCode", "VehicleName", "StartTime", "EndTime", "Duration",
               "Distance", "StartStationCode", "StartStationName", "EndStationCode", "EndStationName",
               "Status", "CanBeFinished", "StartDato", "AvsluttDato", "StartTid", "AvsluttetTid",
               "StartKlokketime", "VarighetTur_min"]]
df_turer = df_turer.sort_values("Id").reset_index(drop=True)

print(f"Turer etter filter: {len(df_turer)}, {df_turer['StartDato'].min()} til {df_turer['StartDato'].max()}")
print(df_turer.groupby(df_turer["StartDato"].str[:7])["Id"].count())

# %% Stasjoner

# sharebike_data_stations.json (bildet fra juni 2025) har alle 64 stasjonene. Flere stasjoner har fått
# nye navn senere (stations/), men navnereglene under er laget for navnene i denne fila, og gir samme
# hovedstasjoner som rapporten har vist hele tiden.
try:
    df_st = les_content(KILDE / "sharebike_data_stations.json")
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

df_st = df_st.rename(columns={
    "id": "Id", "code": "Code", "name": "Name", "latitude": "Latitude", "longitude": "Longitude",
    "type": "Type", "virtualStationType": "VirtualStationType", "dockCount": "DockCount",
    "vehicleCount": "VehicleCount", "status": "Status", "lastSeenOnline": "LastSeenOnline", "cityId": "CityId"})

# Hovedstasjon: noen stasjoner er slått sammen eller har fått nytt navn (samme regler som i Power BI,
# der navnene byttes som tekst i rekkefølge)
df_st["Id_Hoved"] = df_st["Id"].replace({510: 509, 527: 513})
df_st["Name_Hoved"] = df_st["Name"]
for gammelt, nytt in [("Stasjonen S", "Skien stasjon"), ("Kongens gate", "Landmannstorget"),
                      ("Stasjonen skur", "Skien stasjon"), ("Sykehuset P", "Sykehuset Porsgrunn"),
                      ("Universitetet", "USN Porsgrunn"), ("Storgata", "Meieritorget"),
                      ("Kinoen", "Skien kino"), ("Delta", "Kjølnes Deltabygget"),
                      ("Hovenga / Augestadvegen", "Augestadvegen"), ("MENY Borgestad", "SPAR Borgestad"),
                      ("Gulset / Einaren", "Einaren")]:
    df_st["Name_Hoved"] = df_st["Name_Hoved"].str.replace(gammelt, nytt, regex=False)

# Test- og demostasjoner tas ut
df_st = df_st[~df_st["Name"].isin(["Fylkeshuset Skien", "Grenland site A test", "Lysaker", "Test",
                                    "Tønsberg Demo", "WORKSHOP Grenland"])]
df_st["LastSeenOnline"] = pd.to_datetime(df_st["LastSeenOnline"], format="ISO8601").dt.strftime("%Y-%m-%d %H:%M:%S")

df_stasjoner = df_st[["Id", "Id_Hoved", "Name", "Name_Hoved", "Latitude", "Longitude", "Type", "CityId", "Code",
                      "VirtualStationType", "DockCount", "VehicleCount", "Status", "LastSeenOnline"]]
df_stasjoner = df_stasjoner.sort_values("Id").reset_index(drop=True)
print(f"Stasjoner: {len(df_stasjoner)}")
print(df_stasjoner[["Id", "Id_Hoved", "Name", "Name_Hoved", "Code"]].to_string())

# Turer som starter eller slutter på en stasjon som ikke er i stasjonstabellen
for col in ["StartStationCode", "EndStationCode"]:
    mangler = df_turer[df_turer[col].notna() & ~df_turer[col].isin(df_stasjoner["Code"])]
    print(f"{col} uten stasjon: {len(mangler)} turer, {mangler[col.replace('Code', 'Name')].value_counts().head(10).to_dict()}")

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name1 = "farte_bysykkel_turer.csv"
file_name2 = "farte_bysykkel_stasjoner.csv"
task_name = "Bystrategi Grenland - Farte bysykkel"
github_folder = "Data/Bystrategi_Grenland/Trafikk"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data1 = handle_output_data(df_turer, file_name1, github_folder, temp_folder, keepcsv=True,
                                  value_columns=["Duration", "Distance", "Status"])
is_new_data2 = handle_output_data(df_stasjoner, file_name2, github_folder, temp_folder, keepcsv=True,
                                  value_columns=["Name_Hoved", "Latitude", "Longitude"])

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
