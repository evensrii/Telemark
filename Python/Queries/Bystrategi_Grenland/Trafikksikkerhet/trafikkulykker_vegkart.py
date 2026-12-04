import os

import pandas as pd
from pyproj import Transformer

from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Script metadata
script_name = os.path.basename(__file__)
error_messages = []

# %% Hente trafikkulykker i Telemark fra NVDB (samme eksport som Vegkart)

# Erstatter Power BI-tabellen "Trafikksikkerhet - Vegkart - Trafikkulykker" i Grenlandsbarometeret.
#
# Vegobjekttype 570 = "Trafikkulykke" i NVDB. URL-en er den samme som Power Query brukte (eksporten
# fra Vegkart): egenskapsfilter FYLKENAVN = Telemark (egenskap 11900) + et kartutsnitt rundt fylket,
# koordinater i EUREF89 UTM33 med høyde (srid 5973), og alle kolonnegrupper (inkluder=alle).
# Åpent API, ingen nøkkel.
URL = (
    "https://nvdb-eksport.atlas.vegvesen.no/vegobjekter/570.csv"
    "?segmentering=true"
    "&egenskap=%2811900%3D%27Telemark%27%29"
    "&kartutsnitt=-309450.001%2C6433779.149%2C656429.264%2C6937038.822"
    "&srid=5973"
    "&inkluder=alle"
    "&api=https%3A%2F%2Fnvdbapiles.atlas.vegvesen.no"
    "&opprettet_dato=false"
)

try:
    df_raw = fetch_data(
        URL,
        payload=None,
        error_messages=error_messages,
        query_name="Trafikkulykker (NVDB/Vegkart)",
        response_type="csv",
        delimiter=";",
        encoding="utf-8-sig",  # Eksporten er UTF-8 med BOM
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

print(f"Rå eksport: {len(df_raw)} rader, {len(df_raw.columns)} kolonner")
print(df_raw.head())

# %% Velge og gi nytt navn til kolonnene (samme navn som i Power BI-tabellen)

# Vi velger kolonnene vi trenger i stedet for å fjerne de vi ikke trenger. Da gjør det ikke noe
# om NVDB legger til eller endrer navn på andre kolonner (det var det som stoppet oppdateringen
# i Power BI da "MET.OPPRETTET DATO" ble endret til "MET.STARTDATO_VEGOBJEKT").
RENAME_MAP = {
    "OBJ.VEGOBJEKT-ID": "VEGOBJEKT_ID",
    "EGS.ALVORLIGHETSGRAD.5074": "ALVORLIGHETSGRAD",
    "EGS.ULYKKESDATO.5055": "ULYKKESDATO",
    "EGS.ULYKKESKLOKKESLETT.5056": "ULYKKESKLOKKESLETT",
    "EGS.UKEDAG.5054": "UKEDAG",
    "EGS.MÅNED (NY).11898": "MÅNED",
    "EGS.ULYKKESKODE.5066": "ULYKKESKODE",
    "EGS.ANTALL ENHETER (STK).5069": "ANTALL ENHETER",
    "EGS.ANTALL DREPTE I ULYKKEN (STK).5070": "ANTALL DREPTE",
    "EGS.ANTALL MEGET ALVORLIG SKADET (STK).5071": "ANTALL MEGET ALVORLIG SKADET",
    "EGS.ANTALL ALVORLIG SKADET (STK).5072": "ANTALL ALVORLIG SKADET",
    "EGS.ANTALL LETTERE SKADET (STK).5073": "ANTALL LETTERE SKADET",
    "EGS.VEGTYPE.5075": "VEGTYPE",
    "EGS.STEDSFORHOLD.5076": "STEDSFORHOLD",
    "EGS.DEKKETYPE.5077": "DEKKETYPE",
    "EGS.FØREFORHOLD.5078": "FØREFORHOLD",
    "EGS.VÆRFORHOLD.5079": "VÆRFORHOLD",
    "EGS.LYSFORHOLD.5080": "LYSFORHOLD",
    "EGS.KJØREFELTTYPE.5081": "KJØREFELTTYPE",
    "EGS.ANTALL KJØREFELT (STK).5082": "ANTALL KJØREFELT",
    "EGS.TETTSTED.5083": "TETTSTED",
    "EGS.FARTSGRENSE (KM/H).5085": "FARTSGRENSE",
    "EGS.HISTORISK VEGKATEGORI.5115": "HISTORISK VEGKATEGORI",
    "EGS.HISTORISK VEGNUMMER.5116": "HISTORISK VEGNUMMER",
    "EGS.UID (NY).11906": "UID",
    "EGS.UKEDAGSTYPE (NY).11907": "UKEDAGSTYPE",
    "EGS.ULYKKESTYPE (NY).11908": "ULYKKESTYPE",
    "EGS.ULYKKESTYPE UNDERKATEGORI (NY).11909": "ULYKKESTYPE UNDERKATEGORI",
    "EGS.ÅR (NY).11910": "ÅR",
    "EGS.ANTALL ANDRE ENHETER (NY) (STK).11911": "ANTALL ANDRE ENHETER",
    "EGS.ANTALL BUSS (NY) (STK).11912": "ANTALL BUSS",
    "EGS.ANTALL FOTGJENGERE (NY) (STK).11913": "ANTALL FOTGJENGERE",
    "EGS.ANTALL LASTEBIL (NY) (STK).11914": "ANTALL LASTEBIL",
    "EGS.ANTALL LETT MC (NY) (STK).11915": "ANTALL LETT MC",
    "EGS.ANTALL MC (NY) (STK).11916": "ANTALL MC",
    "EGS.ANTALL MOPED (NY) (STK).11917": "ANTALL MOPED",
    "EGS.ANTALL PERSONBIL (NY) (STK).11918": "ANTALL PERSONBIL",
    "EGS.ANTALL SKINNEGÅENDE MATERIELL (NY) (STK).11919": "ANTALL SKINNEGÅENDE MATERIELL",
    "EGS.ANTALL LITEN ELEKTRISK MOTORVOGN (STK).12625": "ANTALL LITEN ELEKTRISK MOTORVOGN",
    "EGS.ANTALL SYKKEL (NY) (STK).11920": "ANTALL SYKKEL",
    "EGS.ANTALL TRAKTOR (NY) (STK).11921": "ANTALL TRAKTOR",
    "EGS.ANTALL UKJENTE ENHETER (NY) (STK).11922": "ANTALL UKJENTE ENHETER",
    "EGS.ANTALL VAREBIL (NY) (STK).11923": "ANTALL VAREBIL",
    "EGS.ÅDT (NY).11924": "ÅRSDØGNTRAFIKK",
    "EGS.VEGBELYSNING (NY).11928": "VEGBELYSNING",
    "EGS.FYLKENAVN (NY).11900": "FYLKENAVN",
    "EGS.FYLKENUMMER (NY).11901": "FYLKENUMMER",
    "EGS.KOMMUNENAVN (NY).11902": "KOMMUNENAVN",
    "EGS.KOMMUNENUMMER (NY).11903": "KOMMUNENUMMER",
    "VSR.VEGSYSTEMREFERANSE": "VEGSYSTEMREFERANSE",
    "VSR.VEGKATEGORI": "VEGKATEGORI",
    "VSR.VEGNUMMER": "VEGNUMMER",
    "GEO.GEOMETRI": "GEOMETRI",
}

mangler = [c for c in RENAME_MAP if c not in df_raw.columns]
if mangler:
    # Manglende kolonner blir tomme i stedet for at hele skriptet stopper
    error_messages.append(f"Kolonner som mangler i NVDB-eksporten: {mangler}")
    print(f"ADVARSEL: {error_messages[-1]}")

df = df_raw.reindex(columns=list(RENAME_MAP)).rename(columns=RENAME_MAP)

# %% Koordinater: UTM33 -> breddegrad/lengdegrad

# GEO.GEOMETRI er WKT, f.eks. "POINT Z(192335.1 6575820.4 12.3)". Vi bruker de to første tallene.
# pyproj gir en eksakt transformasjon (Power Query brukte en egen tilnærmet formel, så de siste
# desimalene kan avvike litt fra før). Ulykker uten geometri beholdes, med tomme koordinater.
coords = df["GEOMETRI"].astype(str).str.extract(r"\(\s*([\-\d.]+)\s+([\-\d.]+)")
ost = pd.to_numeric(coords[0], errors="coerce")
nord = pd.to_numeric(coords[1], errors="coerce")

transformer = Transformer.from_crs("EPSG:25833", "EPSG:4326", always_xy=True)
lon, lat = transformer.transform(ost.to_numpy(), nord.to_numpy())
df["Latitude"] = pd.Series(lat, index=df.index).where(ost.notna()).round(6)
df["Longitude"] = pd.Series(lon, index=df.index).where(ost.notna()).round(6)
df = df.drop(columns=["GEOMETRI"])

print(f"Ulykker uten koordinater: {df['Latitude'].isna().sum()}")

# %% Datatyper og avledede kolonner (samme som Power Query-tabellen)

# Heltall som Int64, så tall med tomme verdier ikke blir skrevet som "3.0"
for col in [c for c in df.columns if c.startswith("ANTALL ")]:
    df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

# Øvrige kolonner som pandas har tolket som desimaltall, men som egentlig er heltall/koder
for col in ["VEGOBJEKT_ID", "ÅR", "FARTSGRENSE", "ÅRSDØGNTRAFIKK", "FYLKENUMMER", "KOMMUNENUMMER",
            "HISTORISK VEGNUMMER", "VEGNUMMER", "UID", "ULYKKESKODE"]:
    numeric = pd.to_numeric(df[col], errors="coerce")
    if numeric.notna().sum() == df[col].notna().sum() and (numeric.dropna() % 1 == 0).all():
        df[col] = numeric.astype("Int64")

df["ULYKKESDATO"] = pd.to_datetime(df["ULYKKESDATO"], errors="coerce").dt.strftime("%Y-%m-%d")

# "Ja" når minst én fotgjenger/syklist er involvert.
# (Power Query sjekket "= 1", slik at ulykker med 2 eller flere ble utelatt.)
df["Fotgjenger involvert"] = df["ANTALL FOTGJENGERE"].ge(1).map({True: "Ja", False: None})
df["Syklist involvert"] = df["ANTALL SYKKEL"].ge(1).map({True: "Ja", False: None})

df["ULYKKESTYPE"] = df["ULYKKESTYPE"].str.replace("Fotgjenger/akende", "Fotgjenger involvert", regex=False)

df = df.sort_values("VEGOBJEKT_ID").reset_index(drop=True)

print(f"Ferdig tabell: {len(df)} rader, {len(df.columns)} kolonner")
print(df.head())
print(df.dtypes)

if error_messages:
    print(f"Completed with {len(error_messages)} error(s): {error_messages}")
else:
    print("All tasks completed successfully.")

# %% Lagre til csv, sammenlikne og eventuell opplasting til Github

file_name = "trafikkulykker_vegkart.csv"
task_name = "Bystrategi Grenland - Trafikkulykker Vegkart"
github_folder = "Data/Bystrategi_Grenland/Trafikksikkerhet"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = [c for c in df.columns if c.startswith("ANTALL ")] + ["ALVORLIGHETSGRAD", "ULYKKESTYPE"]

is_new_data = handle_output_data(
    df, file_name, github_folder, temp_folder, keepcsv=True, value_columns=value_columns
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
