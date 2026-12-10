"""Lager figurer (png) til rapporten om sosialhjelpsmottakere i Skien.

Tallene er skrevet av fra resultatene i microdata.no (skien_sosialhjelp.txt, analyseår 2025,
befolkning bosatt i Skien 1.1.2026). Kodene foran kategoriene ("1 - ", "404 - ") er fjernet,
og «maks_botid» er erstattet med 10 år. Kjør scriptet for å lage alle figurene i Graphs/.

Prosentene er hentet direkte fra tabellene (ikke regnet ut på nytt) og avrundet til hele tall.
Tallene har støy fra microdata.no, så de summerer ikke alltid til 100.
"""

import csv
import math
import textwrap
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, MaxNLocator

MAPPE = Path(__file__).resolve().parent
UT_MAPPE = MAPPE / "Graphs"
DATA_MAPPE = UT_MAPPE / "Data"
UTEN_TITTEL_MAPPE = UT_MAPPE / "Uten tittel"

# Hovedfarge som i figurene for flytting, pluss en kontrastfarge og en nøytral grå
# for sammenligningsgruppen (ikke-mottakere / øvrig befolkning).
TEAL = "#1C6C6C"
ORANSJE = "#C4661A"
GRA = "#9AA5AE"
TEKST = "#333333"
KILDE = "Kilde: microdata.no (SSB), egne beregninger."

plt.rcParams.update({
    "font.size": 10,
    "axes.edgecolor": "#888888",
    "axes.labelcolor": TEKST,
    "xtick.color": TEKST,
    "ytick.color": TEKST,
    "text.color": TEKST,
})


# ---------------------------------------------------------------------------
# Hjelpefunksjoner
# ---------------------------------------------------------------------------

def avrund(x):
    return int(math.floor(x + 0.5))


def pst(x):
    return f"{avrund(x)} %"


def desimal(x, d=1):
    return f"{x:.{d}f}".replace(".", ",")


def heltall(x):
    return f"{int(round(x)):,}".replace(",", " ")


def pst_akse(ax, akse="x"):
    a = ax.xaxis if akse == "x" else ax.yaxis
    a.set_major_locator(MaxNLocator(integer=True, steps=[1, 2, 5, 10]))
    a.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f} %"))


def tall_akse(ax, akse="x"):
    fmt = FuncFormatter(lambda v, _: heltall(v))
    (ax.xaxis if akse == "x" else ax.yaxis).set_major_formatter(fmt)


def ferdig(fig, ax, tittel, filnavn, note=None):
    """Tittel øverst til venstre i figuren, note og kilde nederst til venstre."""
    if ax is not None:
        ax.spines[["top", "right"]].set_visible(False)
    hoyde = fig.get_size_inches()[1]
    tittel = textwrap.fill(tittel, 92)
    overskrift = fig.suptitle(tittel, x=0.01, y=0.99, ha="left", va="top", fontsize=13)
    tekst = KILDE if not note else f"{textwrap.fill(note, 130)}\n{KILDE}"
    fig.text(0.01, 0.01, tekst, fontsize=8, color="#666666", ha="left", va="bottom")
    # Plass til note og kilde nederst (tight_layout tar selv hensyn til tittelen)
    bunn = (0.12 + 0.16 * (tekst.count("\n") + 1)) / hoyde
    fig.tight_layout(rect=(0, bunn, 1, 1))
    UT_MAPPE.mkdir(exist_ok=True)
    fig.savefig(UT_MAPPE / filnavn, dpi=150, bbox_inches="tight", pad_inches=0.15)
    # Samme figur uten tittel (tittelen står i rapportteksten). bbox_inches="tight"
    # beskjærer den tomme plassen der tittelen sto.
    overskrift.remove()
    UTEN_TITTEL_MAPPE.mkdir(exist_ok=True)
    fig.savefig(UTEN_TITTEL_MAPPE / filnavn, dpi=150, bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)
    print(f"Lagret {filnavn}")


def lagre_data(filnavn, kolonner):
    """Lagrer tallene bak en figur i Graphs/Data, med samme navn som figuren (.csv).

    kolonner = {kolonnenavn: [verdier]}, alle like lange. Semikolon som skilletegn og
    desimalkomma, slik at filen åpnes riktig i norsk Excel. Tallene er uavrundet, slik de
    står i tabellene fra microdata.no."""
    DATA_MAPPE.mkdir(parents=True, exist_ok=True)

    def celle(v):
        if isinstance(v, float):
            return repr(v).replace(".", ",")
        return str(v)

    navn = list(kolonner)
    rader = zip(*kolonner.values())
    sti = DATA_MAPPE / (Path(filnavn).stem + ".csv")
    with open(sti, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(navn)
        for rad in rader:
            w.writerow([celle(v) for v in rad])
    print(f"Lagret Data/{sti.name}")


def liggende(filnavn, tittel, kategorier, verdier, etiketter, xlabel, note=None,
             farger=None, referanse=None, bredde=30):
    """Liggende søyler, første kategori øverst."""
    n = len(kategorier)
    fig, ax = plt.subplots(figsize=(9, 0.5 * n + 1.8))
    y = range(n)
    soyler = ax.barh(y, verdier, color=farger or TEAL, height=0.7)
    ax.set_yticks(list(y), [textwrap.fill(k, bredde) for k in kategorier])
    ax.invert_yaxis()
    ax.bar_label(soyler, labels=etiketter, padding=3, fontsize=9)
    ax.set_xlim(0, max(verdier) * 1.15)
    ax.set_xlabel(xlabel)
    if referanse:
        verdi, tekst = referanse
        ax.axvline(verdi, color="#555555", linestyle="--", linewidth=1, label=tekst)
        ax.legend(frameon=False, loc="lower right", fontsize=9)
    return fig, ax


def staende(filnavn, tittel, kategorier, verdier, etiketter, ylabel, note=None, bredde=12,
            hoyde=5):
    fig, ax = plt.subplots(figsize=(9, hoyde))
    soyler = ax.bar([textwrap.fill(k, bredde) for k in kategorier], verdier, color=TEAL, width=0.7)
    ax.bar_label(soyler, labels=etiketter, padding=3, fontsize=9)
    ax.set_ylim(0, max(verdier) * 1.15)
    ax.set_ylabel(ylabel)
    return fig, ax


def smultring(kategorier, verdier, farger, bredde=26, min_avstand=0.2):
    """Smultringdiagram med etikett (kategori og prosent) utenfor hver bit, med strek inn.

    Etikettene på hver side skyves fra hverandre så små biter ved siden av hverandre
    ikke får overlappende tekst."""
    fig, ax = plt.subplots(figsize=(9, 6))
    kiler, _ = ax.pie(verdier, colors=farger, startangle=90, counterclock=False,
                      wedgeprops={"width": 0.38, "edgecolor": "white", "linewidth": 2})
    ax.set_aspect("equal")
    punkter = []
    for kile, kat, v in zip(kiler, kategorier, verdier):
        vinkel = math.radians((kile.theta1 + kile.theta2) / 2)
        x, y = math.cos(vinkel), math.sin(vinkel)
        punkter.append({"x": x, "y": y, "ty": 1.2 * y, "side": 1 if x >= 0 else -1,
                        "tekst": f"{textwrap.fill(kat, bredde)}: {pst(v)}"})
    for side in (1, -1):
        p = sorted((q for q in punkter if q["side"] == side), key=lambda q: q["ty"])
        for a, b in zip(p, p[1:]):
            # Plass etter antall linjer i etiketten under
            gap = min_avstand + 0.09 * a["tekst"].count("\n") + 0.09 * b["tekst"].count("\n")
            if b["ty"] - a["ty"] < gap:
                b["ty"] = a["ty"] + gap
    for q in punkter:
        tx = 1.3 * q["side"]
        ax.annotate(q["tekst"], xy=(q["x"], q["y"]), xytext=(tx, q["ty"]),
                    ha="left" if q["side"] > 0 else "right", va="center", fontsize=9.5,
                    arrowprops={"arrowstyle": "-", "color": "#888888", "linewidth": 0.8,
                                "connectionstyle": "angle,angleA=0,angleB=90,rad=0",
                                "shrinkA": 2, "shrinkB": 0})
    ax.set_xlim(-1.4, 1.4)
    return fig, ax


def gruppert(kategorier, serier, farger, liggende_soyler=False, fmt=pst, bredde=14,
             figsize=None, fontsize=9):
    """Grupperte søyler. serier = {navn: [verdier]}, i samme rekkefølge som kategoriene."""
    k = len(serier)
    n = len(kategorier)
    b = 0.8 / k
    if figsize is None:
        figsize = (9, 0.45 * n * k + 2) if liggende_soyler else (9, 5)
    fig, ax = plt.subplots(figsize=figsize)
    maks = max(max(v) for v in serier.values())
    for i, ((navn, verdier), farge) in enumerate(zip(serier.items(), farger)):
        pos = [j - 0.4 + b * (i + 0.5) for j in range(n)]
        if liggende_soyler:
            s = ax.barh(pos, verdier, height=b, color=farge, label=navn,
                        edgecolor="white", linewidth=1)
        else:
            s = ax.bar(pos, verdier, width=b, color=farge, label=navn,
                       edgecolor="white", linewidth=1)
        ax.bar_label(s, labels=[fmt(v) for v in verdier], padding=2, fontsize=fontsize)
    if liggende_soyler:
        ax.set_yticks(range(n), [textwrap.fill(c, bredde) for c in kategorier])
        ax.invert_yaxis()
        ax.set_xlim(0, maks * 1.15)
    else:
        ax.set_xticks(range(n), [textwrap.fill(c, bredde) for c in kategorier])
        ax.set_ylim(0, maks * 1.15)
    # Tegnforklaring over figuren, så den ikke dekker søylene
    ax.legend(frameon=False, loc="lower left", bbox_to_anchor=(0, 1.01), ncol=k, borderaxespad=0)
    return fig, ax


# ---------------------------------------------------------------------------
# Samletabeller (avsnitt 7, 20-66 år)
# ---------------------------------------------------------------------------

GRUPPER = [
    "Øvrig befolkning",
    "Norskfødte med innvandrerforeldre",
    "Andre innvandrere",
    "Familieinnvandrede til flyktninger, botid 10 år eller mindre",
    "Flyktninger, botid 10 år eller mindre",
    "Flyktninger, botid over 10 år",
]
# Fremhever de to gruppene som sammenlignes direkte (4 og 5)
GRUPPEFARGER = [GRA, GRA, GRA, ORANSJE, TEAL, TEAL]

MOTTAKER = [3.16, 6.46, 5.06, 16.22, 30.69, 13.84]        # 7.1 tabell 2, kolonne Ja
LANGTID = [0.87, 1.86, 1.97, 10.06, 17.04, 7.58]          # 7.1 tabell 3, kolonne Ja
I_FAM = [4.13, 11.39, 8.12, 28.89, 43.41, 18.43]          # 7.1 tabell 4, kolonne Ja


def samletabeller():
    fig, ax = liggende(
        None, None, GRUPPER, MOTTAKER, [pst(v) for v in MOTTAKER], "Andel av innbyggerne i gruppen",
        farger=GRUPPEFARGER, referanse=(4.82, "Alle 20–66 år: 5 %"))
    pst_akse(ax)
    ferdig(fig, ax, "Andel som mottok økonomisk sosialhjelp i 2025, etter gruppe (20–66 år)",
           "01_andel_mottakere_etter_gruppe.png",
           note="Mottok sosialhjelp (bidrag eller lån) i minst én måned i 2025. Bosatt i Skien 1.1.2026.")
    lagre_data("01_andel_mottakere_etter_gruppe", {
        "Gruppe": GRUPPER + ["Alle 20–66 år"],
        "Andel mottakere (%)": MOTTAKER + [4.82],
    })

    fig, ax = liggende(
        None, None, GRUPPER, LANGTID, [pst(v) for v in LANGTID], "Andel av innbyggerne i gruppen",
        farger=GRUPPEFARGER, referanse=(1.84, "Alle 20–66 år: 2 %"))
    pst_akse(ax)
    ferdig(fig, ax, "Andel langtidsmottakere av sosialhjelp i 2025, etter gruppe (20–66 år)",
           "02_andel_langtidsmottakere_etter_gruppe.png",
           note="Langtidsmottakere: sosialhjelp i seks måneder eller mer i 2025 (ikke nødvendigvis sammenhengende).")
    lagre_data("02_andel_langtidsmottakere_etter_gruppe", {
        "Gruppe": GRUPPER + ["Alle 20–66 år"],
        "Andel langtidsmottakere (%)": LANGTID + [1.84],
    })

    fig, ax = gruppert(GRUPPER, {
        "Mottar selv": MOTTAKER,
        "Mottar selv eller bor i familie med mottaker": I_FAM,
    }, [TEAL, ORANSJE], liggende_soyler=True, bredde=30)
    ax.set_xlabel("Andel av innbyggerne i gruppen")
    pst_akse(ax)
    ferdig(fig, ax, "Mottar selv, eller bor i familie med mottaker av sosialhjelp (20–66 år)",
           "03_mottar_selv_eller_i_familie_etter_gruppe.png",
           note="Sosialhjelp gis til husholdningen, men registreres på én person. Familie per 1.1.2025.")
    lagre_data("03_mottar_selv_eller_i_familie_etter_gruppe", {
        "Gruppe": GRUPPER,
        "Mottar selv (%)": MOTTAKER,
        "Mottar selv eller bor i familie med mottaker (%)": I_FAM,
    })

    # Poissonregresjon (7.3, modell 2): relativ risiko med 95 % konfidensintervall
    navn = ["Øvrig befolkning (referanse)"] + GRUPPER[1:]
    rr = [1.0, 1.694661, 1.566179, 4.740067, 8.364927, 4.266346]
    lav = [1.0, 1.255181, 1.357113, 3.41677, 7.318068, 3.726767]
    hoy = [1.0, 2.288015, 1.807451, 6.57587, 9.561541, 4.884046]
    fig, ax = plt.subplots(figsize=(9, 0.55 * len(navn) + 1.8))
    y = list(range(len(navn)))
    ax.barh(y, rr, color=GRUPPEFARGER, height=0.65)
    feil = [[r - l for r, l in zip(rr, lav)], [h - r for r, h in zip(rr, hoy)]]
    ax.errorbar(rr[1:], y[1:], xerr=[feil[0][1:], feil[1][1:]], fmt="none", ecolor="#333333",
                elinewidth=1, capsize=3)
    for yi, r, h in zip(y, rr, hoy):
        ax.text(h + 0.15, yi, desimal(r), va="center", fontsize=9)
    ax.axvline(1, color="#555555", linestyle="--", linewidth=1)
    ax.set_yticks(y, [textwrap.fill(k, 30) for k in navn])
    ax.invert_yaxis()
    ax.set_xlim(0, max(hoy) * 1.12)
    ax.set_xlabel("Ganger så høy sannsynlighet som øvrig befolkning")
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: desimal(v, 0)))
    ferdig(fig, ax, "Hvor mange ganger så høy sannsynlighet for å motta sosialhjelp? (20–66 år)",
           "04_ganger_sa_hoy_sannsynlighet_etter_gruppe.png",
           note="Relativ risiko fra poissonregresjon, justert for alder og kjønn. Strekene viser 95 % konfidensintervall.")
    lagre_data("04_ganger_sa_hoy_sannsynlighet_etter_gruppe", {
        "Gruppe": navn,
        "Relativ risiko (IRR)": rr,
        "95 % KI nedre": lav,
        "95 % KI øvre": hoy,
    })


# ---------------------------------------------------------------------------
# Kjennetegn ved sosialhjelpsmottakerne (avsnitt 2-4, 20-66 år)
# ---------------------------------------------------------------------------

INNV3 = ["Innvandrere", "Norskfødte med innvandrerforeldre", "Øvrig befolkning"]
ALDER = ["20–24 år", "25–29 år", "30–39 år", "40–49 år", "50–66 år"]


def kjennetegn():
    # Innvandrere i Skien etter innvandringsgrunn (1.1, alle aldre)
    kat = ["Flukt", "Familie", "Arbeid", "Utdanning, annet, ukjent eller mangler"]
    antall = [3255, 3029, 1396, 1521]
    prosent = [35.35, 32.9, 15.16, 16.52]
    fig, ax = liggende(None, None, kat, antall, [pst(p) for p in prosent], "Antall personer")
    tall_akse(ax)
    ferdig(fig, ax, "Innvandrere bosatt i Skien 1.1.2026, etter innvandringsgrunn (alle aldre)",
           "05_innvandrere_etter_innvandringsgrunn.png")
    lagre_data("05_innvandrere_etter_innvandringsgrunn", {
        "Innvandringsgrunn": kat, "Antall": antall, "Andel (%)": prosent})

    # Antall måneder med sosialhjelp (2.2, histogram)
    mnd = [str(m) for m in range(1, 13)]
    antall = [376, 244, 153, 126, 99, 68, 68, 61, 56, 76, 71, 218]
    prosent = [23.28, 15.11, 9.47, 7.8, 6.13, 4.21, 4.21, 3.78, 3.47, 4.71, 4.4, 13.5]
    fig, ax = plt.subplots(figsize=(9, 5))
    farger = [GRA] * 5 + [TEAL] * 7
    s = ax.bar(mnd, antall, color=farger, width=0.8)
    ax.bar_label(s, labels=[pst(p) for p in prosent], padding=3, fontsize=9)
    ax.set_ylim(0, max(antall) * 1.15)
    ax.set_xlabel("Antall måneder med sosialhjelp i 2025")
    ax.set_ylabel("Antall mottakere")
    ax.text(8.5, max(antall) * 0.75, "Langtidsmottakere\n(6 måneder eller mer): 38 %",
            ha="center", fontsize=9, color=TEAL)
    ferdig(fig, ax, "Sosialhjelpsmottakere etter antall måneder med stønad i 2025 (20–66 år)",
           "06_antall_maneder_med_sosialhjelp.png",
           note="Månedene trenger ikke være sammenhengende.")
    lagre_data("06_antall_maneder_med_sosialhjelp", {
        "Antall måneder": [int(m) for m in mnd], "Antall mottakere": antall,
        "Andel av mottakerne (%)": prosent})

    # Stønadslengde etter innvandrerbakgrunn (2.2 tabell 3, radprosent)
    varighet = ["1 måned", "2–3 måneder", "4–5 måneder", "6–9 måneder", "10–11 måneder", "12 måneder"]
    serier = {
        "Innvandrere": [15.6, 20.58, 13.76, 18.35, 12.06, 18.87],
        "Norskfødte med innvandrerforeldre": [24.44, 22.22, 26.67, 15.56, 15.56, 0],
        "Øvrig befolkning": [29.84, 28.85, 13.07, 13.56, 5.92, 8.75],
    }
    lagre_data("07_stonadslengde_etter_innvandrerbakgrunn", {
        "Stønadslengde": varighet, **{f"{k} (%)": v for k, v in serier.items()}})
    fig, ax = gruppert(varighet, serier, [TEAL, ORANSJE, GRA], fontsize=8)
    ax.set_ylabel("Andel av mottakerne i gruppen")
    pst_akse(ax, "y")
    ferdig(fig, ax, "Stønadslengde i 2025, etter innvandrerbakgrunn (20–66 år)",
           "07_stonadslengde_etter_innvandrerbakgrunn.png",
           note="Norskfødte med innvandrerforeldre er en liten gruppe (om lag 40 mottakere), så tallene er usikre. "
                "0 % kan bety 0–4 personer.")

    # Gjennomsnittlig antall måneder (3, varighet)
    snitt = [6.17, 4.78, 4.23]
    fig, ax = staende(None, None, INNV3, snitt, [desimal(v) for v in snitt], "Antall måneder",
                      bredde=18)
    ferdig(fig, ax, "Gjennomsnittlig antall måneder med sosialhjelp i 2025 (20–66 år)",
           "08_gjennomsnittlig_antall_maneder_etter_innvandrerbakgrunn.png")
    lagre_data("08_gjennomsnittlig_antall_maneder_etter_innvandrerbakgrunn", {
        "Gruppe": INNV3, "Gjennomsnittlig antall måneder": snitt,
        "Antall mottakere": [761, 40, 808]})

    # Langtid blant mottakerne etter innvandrerbakgrunn (3, radprosent)
    serier = {
        "Under 6 måneder": [49.8, 76.74, 72.72],
        "6 måneder eller mer (langtid)": [49.8, 25.58, 28.02],
    }
    lagre_data("09_langtidsmottakere_etter_innvandrerbakgrunn", {
        "Gruppe": INNV3, **{f"{k} (%)": v for k, v in serier.items()}})
    fig, ax = gruppert(INNV3, serier, [GRA, TEAL], bredde=18)
    ax.set_ylabel("Andel av mottakerne i gruppen")
    pst_akse(ax, "y")
    ferdig(fig, ax, "Langtidsmottakere blant sosialhjelpsmottakerne, etter innvandrerbakgrunn (20–66 år)",
           "09_langtidsmottakere_etter_innvandrerbakgrunn.png")

    # Kjønn (3, kolonneprosent)
    serier = {
        "Sosialhjelpsmottakere": [52.78, 46.91],
        "Ikke mottakere": [50.37, 49.65],
    }
    lagre_data("10_kjonn_mottakere", {
        "Kjønn": ["Menn", "Kvinner"], **{f"{k} (%)": v for k, v in serier.items()}})
    fig, ax = gruppert(["Menn", "Kvinner"], serier, [TEAL, GRA], figsize=(7, 4.5))
    ax.set_ylabel("Andel")
    pst_akse(ax, "y")
    ferdig(fig, ax, "Sosialhjelpsmottakere og andre etter kjønn (20–66 år)",
           "10_kjonn_mottakere.png")

    # Aldersfordeling (3, kolonneprosent)
    serier = {
        "Sosialhjelpsmottakere": [14.99, 12.95, 27.76, 21.53, 22.58],
        "Ikke mottakere": [8.88, 9.03, 21.98, 20.83, 39.24],
    }
    lagre_data("11_aldersfordeling_mottakere", {
        "Aldersgruppe": ALDER, **{f"{k} (%)": v for k, v in serier.items()}})
    fig, ax = gruppert(ALDER, serier, [TEAL, GRA])
    ax.set_ylabel("Andel")
    pst_akse(ax, "y")
    ferdig(fig, ax, "Aldersfordeling blant sosialhjelpsmottakere og andre (20–66 år)",
           "11_aldersfordeling_mottakere.png",
           note="Aldersgruppene er ulikt store (5, 10 og 17 årskull).")

    # Andel mottakere etter alder (3, radprosent)
    andel = [7.86, 6.77, 6.01, 4.98, 2.83]
    fig, ax = staende(None, None, ALDER, andel, [pst(v) for v in andel],
                      "Andel av innbyggerne i aldersgruppen")
    pst_akse(ax, "y")
    ferdig(fig, ax, "Andel som mottok sosialhjelp i 2025, etter alder (20–66 år)",
           "12_andel_mottakere_etter_alder.png")
    lagre_data("12_andel_mottakere_etter_alder", {
        "Aldersgruppe": ALDER, "Andel mottakere (%)": andel})

    # Andel mottakere etter alder og innvandrerbakgrunn (4.3)
    serier = {
        "Innvandrere": [13.74, 12.46, 10.5, 10.44, 8.71],
        "Øvrig befolkning": [6.55, 4.92, 4.5, 2.75, 1.58],
    }
    lagre_data("13_andel_mottakere_etter_alder_og_innvandrerbakgrunn", {
        "Aldersgruppe": ALDER, **{f"{k} (%)": v for k, v in serier.items()}})
    fig, ax = gruppert(ALDER, serier, [TEAL, GRA])
    ax.set_ylabel("Andel av innbyggerne i gruppen")
    pst_akse(ax, "y")
    ferdig(fig, ax, "Andel som mottok sosialhjelp i 2025, etter alder og innvandrerbakgrunn",
           "13_andel_mottakere_etter_alder_og_innvandrerbakgrunn.png")

    # Mottakerne etter innvandringsgrunn (3, kolonneprosent, kolonne Ja)
    kat = ["Øvrig befolkning", "Innvandrere: flukt", "Innvandrere: familie", "Innvandrere: arbeid",
           "Innvandrere: utdanning, annet, ukjent eller mangler", "Norskfødte med innvandrerforeldre"]
    andel = [50.34, 30.76, 11.98, 1.61, 2.9, 2.59]
    farger = [GRA, TEAL, ORANSJE, "#6FA8A8", "#E0A86A", "#5F6B73"]
    fig, ax = smultring(kat, andel, farger)
    ferdig(fig, ax, "Sosialhjelpsmottakerne etter innvandrerbakgrunn og innvandringsgrunn (20–66 år)",
           "14_mottakere_etter_innvandringsgrunn.png",
           note="Andelene summerer ikke helt til 100 % på grunn av støy og avrunding.")
    lagre_data("14_mottakere_etter_innvandringsgrunn", {
        "Gruppe": kat, "Andel av mottakerne (%)": andel})

    # Andel mottakere etter innvandringsgrunn (4.2, radprosent, med innvandrere samlet)
    kat = ["Øvrig befolkning", "Innvandrere i alt", "Innvandrere: flukt", "Innvandrere: familie",
           "Innvandrere: arbeid", "Innvandrere: utdanning, annet, ukjent eller mangler",
           "Norskfødte med innvandrerforeldre"]
    andel = [3.18, 10.29, 19.15, 7.94, 1.91, 4.72, 7.14]
    farger = [GRA, ORANSJE, TEAL, TEAL, TEAL, TEAL, GRA]
    fig, ax = liggende(None, None, kat, andel, [pst(v) for v in andel],
                       "Andel av innbyggerne i gruppen", farger=farger, bredde=32,
                       referanse=(4.82, "Alle 20–66 år: 5 %"))
    pst_akse(ax)
    ferdig(fig, ax, "Andel som mottok sosialhjelp i 2025, etter innvandringsgrunn (20–66 år)",
           "15_andel_mottakere_etter_innvandringsgrunn.png")
    lagre_data("15_andel_mottakere_etter_innvandringsgrunn", {
        "Gruppe": kat + ["Alle 20–66 år"], "Andel mottakere (%)": andel + [4.82]})

    # Mottakerne etter fødeland, verdensregion (3, kolonneprosent, kolonne Ja)
    kat = ["Norge", "EU/EØS", "Europa utenom EU/EØS", "Afrika", "Asia med Tyrkia",
           "Amerika og Oseania"]
    andel = [51.36, 3.82, 8.45, 15.35, 18.5, 1.97]
    fig, ax = liggende(None, None, kat, andel, [pst(v) for v in andel], "Andel av mottakerne")
    pst_akse(ax)
    ferdig(fig, ax, "Sosialhjelpsmottakerne etter fødeland (20–66 år)",
           "16_mottakere_etter_fodeland_region.png")
    lagre_data("16_mottakere_etter_fodeland_region", {
        "Fødeland (verdensregion)": kat, "Andel av mottakerne (%)": andel})

    # De vanligste fødelandene utenom Norge (3, antall)
    land = ["Syria", "Somalia", "Ukraina", "Irak", "Eritrea", "Afghanistan", "Palestina",
            "Sverige", "Litauen", "Iran", "Kongo", "Polen", "Kosovo", "Sudan"]
    antall = [144, 116, 100, 48, 45, 35, 18, 15, 15, 14, 13, 12, 11, 11]
    fig, ax = liggende(None, None, land, antall, [str(a) for a in antall], "Antall mottakere")
    ferdig(fig, ax, "De vanligste fødelandene blant sosialhjelpsmottakerne, utenom Norge (20–66 år)",
           "17_mottakere_topp_fodeland.png",
           note="836 mottakere er født i Norge.")
    lagre_data("17_mottakere_topp_fodeland", {"Fødeland": land, "Antall mottakere": antall})

    # Utdanningsnivå (3, kolonneprosent)
    utd = ["Uoppgitt / ingen", "Grunnskole", "Videregående", "Fagskole",
           "Universitet/høgskole kort (til og med 4 år)",
           "Universitet/høgskole lang (over 4 år) og forsker"]
    serier = {
        "Sosialhjelpsmottakere": [6.06, 58.16, 22, 1.55, 8.41, 3.89],
        "Ikke mottakere": [3.51, 19.74, 36.09, 4, 27.39, 9.27],
    }
    lagre_data("18_utdanningsniva_mottakere", {
        "Utdanningsnivå": utd, **{f"{k} (%)": v for k, v in serier.items()}})
    fig, ax = gruppert(utd, serier, [TEAL, GRA], liggende_soyler=True, bredde=28)
    ax.set_xlabel("Andel")
    pst_akse(ax)
    ferdig(fig, ax, "Høyeste fullførte utdanning, sosialhjelpsmottakere og andre (20–66 år)",
           "18_utdanningsniva_mottakere.png",
           note="Utdanning per 1.8.2024. Mange innvandrere har ikke registrert utdanning fra hjemlandet.")


# ---------------------------------------------------------------------------
# Familieinnvandrede til flyktninger (avsnitt 6)
# ---------------------------------------------------------------------------

def familieinnvandrede():
    # Relasjon til flyktningen (6.1, alle aldre): smultringdiagram
    kat = ["Kom til ektefelle eller samboer",
           "Kom til forelder (personen er barn av flyktningen)",
           "Kom til barn (personen er forelder til flyktningen)"]
    antall = [479, 516, 23]
    prosent = [47.24, 50.89, 2.27]
    fig, ax = plt.subplots(figsize=(8, 5))
    kiler, _ = ax.pie(antall, colors=[TEAL, ORANSJE, GRA], startangle=90, counterclock=False,
                      wedgeprops={"width": 0.38, "edgecolor": "white", "linewidth": 2})
    ax.legend(kiler, [f"{k}: {pst(p)}" for k, p in zip(kat, prosent)], frameon=False,
              loc="center left", bbox_to_anchor=(0.95, 0.5))
    ax.text(0, 0, "Om lag\n1 000 personer", ha="center", va="center", fontsize=12)
    ax.set_aspect("equal")
    ferdig(fig, None, "Hvem kom familieinnvandrede til flyktninger til? (alle aldre)",
           "19_familieinnvandrede_relasjon.png",
           note="Alle familieinnvandrede til flyktninger bosatt i Skien 1.1.2026, uansett botid.")
    lagre_data("19_familieinnvandrede_relasjon", {
        "Relasjon til flyktningen": kat, "Antall": antall, "Andel (%)": prosent})

    note = "Familieinnvandrede til flyktninger som selv har bodd i Norge i 10 år eller mindre."

    # Alder (6.3)
    kat = ["Under 18 år", "18–19 år", "20–24 år", "25–29 år", "30–39 år", "40–49 år", "50–66 år"]
    antall = [108, 6, 24, 20, 84, 35, 16]
    prosent = [35.41, 1.97, 7.87, 6.56, 27.54, 11.48, 5.25]
    fig, ax = staende(None, None, kat, antall, [pst(p) for p in prosent], "Antall personer")
    ferdig(fig, ax, "Familieinnvandrede til flyktninger med kort botid, etter alder",
           "20_familieinnvandrede_alder.png", note=note)
    lagre_data("20_familieinnvandrede_alder", {
        "Aldersgruppe": kat, "Antall": antall, "Andel (%)": prosent})

    # Botid (6.3)
    kat = ["Under 3 år", "3–5 år", "6–10 år"]
    antall = [78, 73, 160]
    prosent = [25.57, 23.93, 52.46]
    fig, ax = staende(None, None, kat, antall, [pst(p) for p in prosent], "Antall personer",
                      hoyde=4.5)
    ax.set_xlabel("Botid i Norge")
    ferdig(fig, ax, "Familieinnvandrede til flyktninger med kort botid, etter botid (alle aldre)",
           "21_familieinnvandrede_botid.png", note=note)
    lagre_data("21_familieinnvandrede_botid", {
        "Botid i Norge": kat, "Antall": antall, "Andel (%)": prosent})

    # Fødeland, de 10 vanligste (6.3)
    land = ["Syria", "Eritrea", "Afghanistan", "Irak", "Kosovo", "Somalia", "Tyrkia", "Sudan",
            "Etiopia", "Iran"]
    antall = [68, 54, 29, 24, 16, 14, 14, 13, 13, 7]
    fig, ax = liggende(None, None, land, antall, [str(a) for a in antall], "Antall personer")
    ferdig(fig, ax, "Familieinnvandrede til flyktninger med kort botid, de 10 vanligste fødelandene",
           "22_familieinnvandrede_fodeland.png", note=note + " Alle aldre.")
    lagre_data("22_familieinnvandrede_fodeland", {"Fødeland": land, "Antall": antall})

    # Utdanningsnivå, 20-66 år (6.3)
    kat = ["Uoppgitt / ingen", "Grunnskole", "Videregående",
           "Universitet/høgskole kort (til og med 4 år)",
           "Universitet/høgskole lang (over 4 år) og forsker"]
    antall = [66, 69, 18, 23, 8]
    prosent = [36.26, 37.91, 9.89, 12.64, 4.4]
    fig, ax = liggende(None, None, kat, antall, [pst(p) for p in prosent], "Antall personer",
                       bredde=28)
    ferdig(fig, ax, "Familieinnvandrede til flyktninger med kort botid, etter utdanning (20–66 år)",
           "23_familieinnvandrede_utdanning.png",
           note=note + " Fagskole: 0–4 personer (vises ikke).")
    lagre_data("23_familieinnvandrede_utdanning", {
        "Utdanningsnivå": kat, "Antall": antall, "Andel (%)": prosent})


if __name__ == "__main__":
    samletabeller()
    kjennetegn()
    familieinnvandrede()
