import os
import warnings
from io import BytesIO

import pandas as pd
import requests

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# Excel-filene mangler standardstil; openpyxl advarer om det for hver fil
warnings.filterwarnings("ignore", message="Workbook contains no default style")

# %% Kilder

# Erstatter Power BI-tabellen "Buss_Passasjerstatistikk_per_måned" i Grenlandsbarometeret, med
# hjelpespørringene "Buss_Passasjertall_dag", "Passasjertall_dag_til_måned",
# "Fergepassasjerer Kragerø" og "Fergepassasjerer Porsgrunn".
#
# Tabellen settes sammen av tre kilder:
#  1. Påstigninger per holdeplass, dag og linje fra 2023 (én Excel-fil per måned, lastes opp manuelt
#     til Data/Mobilitet_i_Telemark/Buss_og_ferge/Passasjerer). Nye filer kommer med automatisk.
#  2. Passasjerer per kommune og måned 2015-2022 (passasjerstatistikk_buss_samlet.csv, fast fil).
#  3. Fergepassasjerer Kragerø og Porsgrunn per måned 2016-2023 (Antall pass ferjer.xlsx, fast fil).
#
# Power Query la dagstallene rett inn i tabellen (over to millioner rader). Her summeres de til
# måned, kommune og linje. Det gir samme månedstall, og alle tidspunkter i datoen er den 1. i måneden.
RAW = "https://raw.githubusercontent.com/evensrii/Telemark/refs/heads/main/"
DAG_MAPPE = "Data/Mobilitet_i_Telemark/Buss_og_ferge/Passasjerer"
SAMLET_CSV = "Data/05_Mobilitet og infrastruktur/passasjerstatistikk_buss_samlet.csv"
FERGE_XLSX = "Data/Mobilitet_i_Telemark/Buss_og_ferge/Ferge2016_22/Antall pass ferjer.xlsx"

# Linjer som er ferger (TypeTransport 1000); alle andre linjer er buss (700)
FERGELINJER = ["8291", "8149", "8281", "8282", "8710", "8711", "8712"]
# Fergetallene for 2023 kommer fra fergefila, så de tas ut av dagstallene for 2023
FERGER_UT_2023 = ["8710", "8711", "8712", "8281", "8282"]
# Gamle linjenummer i dagsfilene som har fått nye nummer i ruteplanen (8001 -> 8041 osv.)
NYE_LINJENUMMER = {str(8000 + i): str(8040 + i) for i in range(1, 11)}

try:
    folder_listing = fetch_data(
        f"https://api.github.com/repos/evensrii/Telemark/contents/{DAG_MAPPE}?ref=main",
        payload=None,
        error_messages=error_messages,
        query_name="Busspassasjerer (filoversikt)",
        response_type="json",
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

excel_files = sorted(
    (f for f in folder_listing if f["type"] == "file" and f["name"].lower().endswith(".xlsx")),
    key=lambda f: f["name"],
)
print(f"Fant {len(excel_files)} Excel-filer med dagstall")

# %% 1. Dagstall per holdeplass og linje (2023 ->)

frames = []
for f in excel_files:
    try:
        df_file = pd.read_excel(f["download_url"], sheet_name=0, dtype=str)
    except Exception as e:
        error_messages.append(f"Klarte ikke å lese {f['name']}: {e}")
        continue
    df_file["Kildefil"] = f["name"]
    frames.append(df_file)
    print(f"  {f['name']}: {len(df_file)} rader")

if error_messages:
    # En manglende måned ville gitt et hull i tallene; da publiserer vi heller ikke
    print(f"Feil ved lesing av dagsfiler: {error_messages}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

df_dag = pd.concat(frames, ignore_index=True)
df_dag = df_dag[df_dag["StopName"].ne("Totals") | df_dag["StopName"].isna()]
df_dag = df_dag[df_dag["Stop"].ne("Totals")]
df_dag = df_dag[~df_dag["Kommunenavn"].isin(["Agder", "Bykle"])]

df_dag["Dato"] = pd.to_datetime(df_dag["Dat"])
df_dag["År"] = df_dag["Dato"].dt.year
df_dag["Reisende"] = pd.to_numeric(df_dag["Reisende"]).astype("Int64")
df_dag["RouteNumber"] = df_dag["RouteNumber"].astype(str).str.strip().str.replace(r"\.0$", "", regex=True)

df_dag = df_dag[~((df_dag["År"] == 2023) & df_dag["RouteNumber"].isin(FERGER_UT_2023))]
# Som i Power Query: samme holdeplass, dato og linje i flere filer telles bare én gang
df_dag = df_dag.drop_duplicates(subset=["Stop", "Dato", "RouteNumber"], keep="first")
df_dag["RouteNumber"] = df_dag["RouteNumber"].replace(NYE_LINJENUMMER)

df_dag["RouteId"] = "TEL:Line:" + df_dag["RouteNumber"]
df_dag["TypeTransport"] = df_dag["RouteNumber"].isin(FERGELINJER).map({True: "1000", False: "700"})
df_dag["Dato"] = df_dag["Dato"].dt.to_period("M").dt.to_timestamp()

df_fra_dag = (
    df_dag.groupby(["Kommunenavn", "Dato", "TypeTransport", "RouteId"], dropna=False)["Reisende"]
    .sum()
    .reset_index()
    .rename(columns={"Reisende": "Passasjerer"})
)
print(f"Dagstall: {len(df_dag)} rader -> {len(df_fra_dag)} rader per måned, "
      f"{df_fra_dag['Dato'].min():%Y-%m} til {df_fra_dag['Dato'].max():%Y-%m}")

# %% 2. Månedstall per kommune 2015-2022 (fast fil)

try:
    df_samlet = fetch_data(RAW + SAMLET_CSV.replace(" ", "%20"), payload=None, error_messages=error_messages,
                           query_name="passasjerstatistikk_buss_samlet.csv", response_type="csv",
                           delimiter=";", encoding="utf-8-sig")
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

VESTFOLD = ["Færder", "Holmestrand", "Horten", "Larvik", "Sandefjord", "Tønsberg"]
df_samlet = df_samlet.rename(columns={"Kommune": "Kommunenavn"})
df_samlet["Passasjerer"] = pd.to_numeric(
    df_samlet["Passasjerer"].astype(str).str.replace(r"\s", "", regex=True)).astype("Int64")
df_samlet["Dato"] = pd.to_datetime(df_samlet["Periode"], format="%Y/%m")
# 2023 og senere kommer fra dagstallene
df_samlet = df_samlet[(df_samlet["Dato"].dt.year < 2023) & ~df_samlet["Kommunenavn"].isin(VESTFOLD)]
df_samlet["TypeTransport"] = "700"
df_samlet["RouteId"] = None
df_samlet = df_samlet[["Kommunenavn", "Dato", "TypeTransport", "RouteId", "Passasjerer"]]
print(f"Samlet-fila: {len(df_samlet)} rader")

# %% 3. Fergepassasjerer Kragerø og Porsgrunn 2016-2023 (fast fil)

try:
    respons = requests.get(RAW + FERGE_XLSX.replace(" ", "%20"))
    respons.raise_for_status()
    df_ferge_raw = pd.read_excel(BytesIO(respons.content), sheet_name=0, header=None, dtype=str)
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

# Arket har én blokk per ferjeselskap: en tittelrad ("... - Kragerø"), en overskriftsrad
# ("Month", 2016, 2017, ...) og 12 månedsrader. Vi finner blokkene via overskriftsradene.
ferge_frames = []
for header_row in df_ferge_raw.index[df_ferge_raw[0].eq("Month")]:
    tittel = " ".join(df_ferge_raw.loc[max(0, header_row - 3):header_row - 1, 0].dropna())
    kommune = "Kragerø" if "Kragerø" in tittel else "Porsgrunn" if "Porsgrunn" in tittel else None
    if "Fergene i Telemark" in tittel:
        continue  # Summen av de to over, brukes ikke
    if kommune is None:
        error_messages.append(f"Ukjent fergeblokk i rad {header_row}: {tittel}")
        continue
    aar = df_ferge_raw.loc[header_row, 1:].dropna()
    blokk = df_ferge_raw.loc[header_row + 1:header_row + 12, [0] + list(aar.index)]
    blokk.columns = ["Måned"] + [str(int(float(a))) for a in aar]
    blokk = blokk.melt(id_vars="Måned", var_name="År", value_name="Passasjerer")
    blokk["Kommunenavn"] = kommune
    ferge_frames.append(blokk)

df_ferge = pd.concat(ferge_frames, ignore_index=True)
df_ferge["Dato"] = pd.to_datetime(dict(year=df_ferge["År"].astype(int), month=df_ferge["Måned"].astype(int), day=1))
df_ferge["Passasjerer"] = pd.to_numeric(df_ferge["Passasjerer"]).astype("Int64")
# 2024 og senere kommer fra dagstallene
df_ferge = df_ferge[df_ferge["Dato"].dt.year < 2024]
df_ferge["TypeTransport"] = "1000"
df_ferge["RouteId"] = None
df_ferge = df_ferge[["Kommunenavn", "Dato", "TypeTransport", "RouteId", "Passasjerer"]]
print(f"Fergefila: {len(df_ferge)} rader, kommuner {sorted(df_ferge['Kommunenavn'].unique())}")

# %% Slå sammen

df = pd.concat([df_samlet, df_fra_dag, df_ferge], ignore_index=True)
df = df[df["Kommunenavn"].ne("Agder") | df["Kommunenavn"].isna()]
df["År"] = df["Dato"].dt.year
df["Måned"] = df["Dato"].dt.month
df["Dato"] = df["Dato"].dt.strftime("%Y-%m-%d")
df = df[["Kommunenavn", "Dato", "År", "Måned", "Passasjerer", "TypeTransport", "RouteId"]]
df = df.sort_values(["Dato", "TypeTransport", "Kommunenavn", "RouteId"], na_position="first").reset_index(drop=True)

print(f"Ferdig tabell: {len(df)} rader, {df['Dato'].min()} til {df['Dato'].max()}")
print(df.groupby("År")["Passasjerer"].sum())

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "buss_passasjerer_maned.csv"
task_name = "Bystrategi Grenland - Buss passasjerer"
github_folder = "Data/Bystrategi_Grenland/Kollektivtransport"
temp_folder = os.environ.get("TEMP_FOLDER")

is_new_data = handle_output_data(
    df,
    file_name,
    github_folder,
    temp_folder,
    keepcsv=True,
    value_columns=["Passasjerer"],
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
