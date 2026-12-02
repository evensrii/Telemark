import os

import pandas as pd

from Helper_scripts.utility_functions import fetch_data

## Antall felte elg og hjort i Telemark per jaktår (SSB tabell 03432 og 03434).
## Jaktåret ("2025-2026") vises som startåret (2025), slik at x-aksen viser enkeltår,
## som i Queries/04_Klima_og_energi/Ressursforvaltning/antall_felt.py.
## Resultatet skrives til CSV i denne mappen (brukes som live-data i Datawrapper).

URLS = {
    "Elg": "https://data.ssb.no/api/pxwebapi/v2/tables/03432/data?lang=no&valueCodes[ContentsCode]=Feltedyr&valueCodes[Tid]=*&valueCodes[Region]=F-40&valueCodes[Dyr]=00a&valueCodes[Kjonn]=0&codelist[Region]=agg_KommFylker&outputValues[Region]=aggregated",
    "Hjort": "https://data.ssb.no/api/pxwebapi/v2/tables/03434/data?lang=no&valueCodes[ContentsCode]=Feltedyr&valueCodes[Tid]=*&valueCodes[Region]=F-40&valueCodes[Dyr]=00a&valueCodes[Kjonn]=0&codelist[Region]=agg_KommFylker&outputValues[Region]=aggregated",
}

OUTPUT_FOLDER = os.path.join(os.environ["PYTHONPATH"], "Opplæring", "PANDA", "2026 Oslo", "Datawrapper")
FILE_NAME = "felt_elg_og_hjort_telemark.csv"

error_messages = []
frames = {}

for animal, url in URLS.items():
    try:
        frames[animal] = fetch_data(
            url=url,
            payload=None,  # GET-spørring (SSB API v2)
            error_messages=error_messages,
            query_name=f"Felte {animal.lower()}",
            response_type="json",
        )
    except Exception as e:
        print(f"Error occurred: {e}")
        raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

frames["Elg"].head()


######### Manuell bearbeiding #########

## Én kolonne per dyreart, jaktår "2025-2026" -> "2025"
series = []
for animal, df in frames.items():
    s = df[["intervall (år)", "value"]].copy()
    s["År"] = s["intervall (år)"].str.split("-").str[0]
    series.append(s.set_index("År")["value"].rename(animal))

result = pd.concat(series, axis=1).reset_index()
result[["Elg", "Hjort"]] = result[["Elg", "Hjort"]].astype("Int64")

## SSB oppgir 0 felte hjort i jaktåret 2008-2009 (350 året før, 485 året etter), uten statusflagg.
## Tolkes som manglende data og settes tomt, så linjen får et brudd i stedet for et fall til 0.
result.loc[(result["År"] == "2008") & (result["Hjort"] == 0), "Hjort"] = pd.NA

print(result)


######### Lagre CSV #########

result.to_csv(os.path.join(OUTPUT_FOLDER, FILE_NAME), index=False, encoding="utf-8")
print(f"Skrevet til {os.path.join(OUTPUT_FOLDER, FILE_NAME)}")
