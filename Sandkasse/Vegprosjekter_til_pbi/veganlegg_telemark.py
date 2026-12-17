import json
import os

import pandas as pd
import requests
import shapely
from shapely.geometry.polygon import orient

# %% Hente veganlegg i Telemark fra NVDB

# Vegobjekttype 30 = "Veganlegg" i NVDB API Les v4. Åpent API, ingen nøkkel.
# srid=4326 gir koordinatene i "geometri" som grader (WGS84). Egenskapen "Geometri, flate" er
# derimot alltid i UTM33, så den brukes ikke.
API = "https://nvdbapiles.atlas.vegvesen.no"
FYLKE = 40  # Telemark
BASE_URL = (
    f"{API}/vegobjekter/api/v4/vegobjekter/30"
    f"?fylke={FYLKE}&segmentering=true&srid=4326&inkluder=alle&antall=1000"
)


def hent_json(url):
    """Henter JSON fra NVDB. API-et krever headeren X-Client, som fetch_data ikke kan sende."""
    svar = requests.get(url, headers={"X-Client": "python-requests"}, timeout=120)
    svar.raise_for_status()
    return svar.json()


try:
    kommuner = hent_json(f"{API}/omrader/api/v4/kommuner")

    # API-et deler svaret i sider. "neste.start" peker til neste side, og siste side er tom.
    objekter = {}
    start = None
    while True:
        side = hent_json(BASE_URL + (f"&start={start}" if start else ""))
        if not side["objekter"]:
            break
        objekter.update({obj["id"]: obj for obj in side["objekter"]})
        neste = side["metadata"].get("neste", {}).get("start")
        if not neste or neste == start:
            break
        start = neste
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError("A critical error occurred during data fetching, stopping execution.")

if not objekter:
    raise RuntimeError("NVDB returnerte ingen veganlegg for Telemark, stopping execution.")

# Fast rekkefølge, slik at sammenligningen mot GitHub blir riktig
objekter = [objekter[i] for i in sorted(objekter)]
kommunenavn = {k["nummer"]: k["navn"] for k in kommuner}
print(f"Hentet {len(objekter)} veganlegg")

# %% Geometri: WKT -> forenklet shapely-geometri med lengdegrad først

TOLERANSE = 0.00001  # Grader, ca. 1 meter. Øk for mindre fil, senk for flere detaljer.


def les_geometri(wkt):
    """Leser WKT fra NVDB (breddegrad først) og gir geometri klar for GeoJSON (lengdegrad først)."""
    geom = shapely.force_2d(shapely.from_wkt(wkt))
    geom = shapely.transform(geom, lambda xy: xy[:, ::-1])
    geom = geom.simplify(TOLERANSE, preserve_topology=True)
    # GeoJSON-standarden vil ha ytre ring mot klokka
    if geom.geom_type == "Polygon":
        geom = orient(geom)
    elif geom.geom_type == "MultiPolygon":
        geom = shapely.MultiPolygon([orient(p) for p in geom.geoms])
    return geom


def avrund(koordinater):
    """Runder av nestede koordinatlister til 6 desimaler (ca. 10 cm)."""
    if isinstance(koordinater, (list, tuple)):
        return [avrund(k) for k in koordinater]
    return round(koordinater, 6)


geometrier = {
    obj["id"]: les_geometri(obj["geometri"]["wkt"])
    for obj in objekter
    if obj.get("geometri", {}).get("wkt")
}
print(f"Veganlegg med geometri: {len(geometrier)} av {len(objekter)}")
print(pd.Series([g.geom_type for g in geometrier.values()]).value_counts())

# %% Tabell: én rad per veganlegg

# Egenskaper i NVDB (id -> kolonnenavn). Vi bruker id, siden navnene kan bli endret.
EGENSKAPER = {
    1071: "Navn",
    8752: "Beskrivelse",
    1111: "Type prosjekt",
    12021: "Status",
    11869: "Eier",
    11870: "Prosjektreferanse",
    11882: "Arkivreferanse",
    2031: "Dato byggestart",
    12702: "Dato trafikkåpning",
    2032: "Dato ferdigstilt",
    11871: "Medfører vegnettsendring",
    12450: "Relevant for Ekomportalen",
    12591: "Gjennomføringsavtale",
    12606: "Gjennomføringsavtale med",
    11876: "Kategori 1 dato grunnlag levert",
    12147: "Kategori 1 dato OK i NVDB",
    11877: "Kategori 2 dato OK",
    11880: "Kategori 3 leveranse",
    12056: "FKB data levert dato",
    12686: "Digitalt navigerbart vegnett dato OK",
    12155: "Tilleggsinformasjon",
    11881: "Link til prosjektinformasjon",
}


def lag_rad(obj):
    """Gjør ett vegobjekt om til én tabellrad."""
    verdier = {e["id"]: e.get("verdi") for e in obj.get("egenskaper", [])}
    lokasjon = obj.get("lokasjon", {})
    nummer = sorted(lokasjon.get("kommuner", []))
    veger = {
        v["kortform"].split(" ")[0]
        for v in lokasjon.get("vegsystemreferanser", [])
        if v.get("kortform")
    }
    rad = {
        "NVDB_ID": obj["id"],
        "Kommunenummer": ", ".join(str(n) for n in nummer),
        "Kommune": ", ".join(kommunenavn.get(n, str(n)) for n in nummer),
        "Veg": ", ".join(sorted(veger)),
    }
    for egenskap_id, kolonne in EGENSKAPER.items():
        verdi = verdier.get(egenskap_id)
        # Linjeskift i fritekst gjør CSV-filen vanskeligere å lese inn
        rad[kolonne] = " ".join(verdi.split()) if isinstance(verdi, str) else verdi

    # Ett punkt inne i (eller på) anlegget, til posisjon i kartvisualen
    geom = geometrier.get(obj["id"])
    punkt = geom.representative_point() if geom is not None else None
    rad["Breddegrad"] = round(punkt.y, 6) if punkt is not None else None
    rad["Lengdegrad"] = round(punkt.x, 6) if punkt is not None else None
    rad["Geometritype"] = geom.geom_type if geom is not None else None
    rad["Sist modifisert"] = obj["metadata"]["sist_modifisert"][:10]
    rad["Versjon"] = obj["metadata"]["versjon"]
    return rad


df = pd.DataFrame([lag_rad(obj) for obj in objekter])

print(f"Tabell: {len(df)} rader, {len(df.columns)} kolonner")
print(df.head())
print(df["Status"].value_counts(dropna=False))
print(df["Kommune"].value_counts())

# %% GeoJSON: referanselag til Azure Maps

# NVDB_ID er den samme som i tabellen
GEOJSON_KOLONNER = [
    "NVDB_ID", "Navn", "Type prosjekt", "Status", "Eier", "Kommune", "Veg",
    "Dato byggestart", "Dato ferdigstilt",
]
egenskaper = df[GEOJSON_KOLONNER].astype(object).where(df[GEOJSON_KOLONNER].notna(), None)

features = []
for rad in egenskaper.to_dict("records"):
    geom = geometrier.get(rad["NVDB_ID"])
    if geom is None:
        continue
    g = shapely.geometry.mapping(geom)
    features.append(
        {
            "type": "Feature",
            "id": rad["NVDB_ID"],
            "geometry": {"type": g["type"], "coordinates": avrund(g["coordinates"])},
            "properties": rad,
        }
    )

geojson_tekst = json.dumps(
    {"type": "FeatureCollection", "features": features},
    ensure_ascii=False,
    separators=(",", ":"),
)
print(f"GeoJSON: {len(features)} objekter, {len(geojson_tekst.encode('utf-8')) / 1024:.0f} kB")

# %% Lagre filene

# Filene skrives rett til mappen i det lokale repoet. De kommer på GitHub først når de blir
# committet og pushet med git.
file_name = "veganlegg_telemark.csv"
file_name2 = "veganlegg_telemark.geojson"

repo = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
output_folder = os.path.join(repo, "Data", "Vegutbygging_Veganlegg_NVDB")
os.makedirs(output_folder, exist_ok=True)

df.to_csv(os.path.join(output_folder, file_name), index=False, encoding="utf-8")
with open(os.path.join(output_folder, file_name2), "w", encoding="utf-8", newline="\n") as f:
    f.write(geojson_tekst)

print(f"Lagret {file_name} og {file_name2} i {output_folder}")
