import subprocess
import os
from datetime import datetime
from Helper_scripts.github_functions import compare_to_github, get_last_commit_time
from Helper_scripts.utility_functions import delete_files_in_temp_folder
import re
import sys

# Paths and configurations
base_path = os.getenv("PYTHONPATH")
if base_path is None:
    raise ValueError("PYTHONPATH environment variable is not set")

LOG_DIR = os.path.join(base_path, "Automatisering", "Task scheduler", "logs")
os.makedirs(LOG_DIR, exist_ok=True)

MASTER_LOG_FILE = os.path.join(LOG_DIR, "00_master_run.log")
EMAIL_LOG_FILE = os.path.join(LOG_DIR, "00_email.log")
CONDA_ENV = "analyse"
PYTHON_PATH = os.getenv("PYTHONPATH")
if PYTHON_PATH is None:
    raise ValueError("PYTHONPATH environment variable is not set")

TEMP_FOLDER = os.environ.get("TEMP_FOLDER")
if TEMP_FOLDER is None:
    raise ValueError("TEMP_FOLDER environment variable is not set")

SCRIPTS = [

    #### ------------ Tema- og faktasider ------------ ####

    ## Befolkning
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/befolkningsframskrivinger_historiske_07459.py"), "Befolkning - Befolkningsframskrivinger historiske_07459"), # Befolkning fram til nå
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/befolkningsframskrivinger_siste_tabell.py"), "Befolkning - Befolkningsframskrivinger siste tabell"), # Befolkning framover
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/kombiner_historisk_og_framskrevet.py"), "Befolkning - Historisk og framskrevet"), # Kombinerer de to over
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/befolkningsframskrivinger_egne_intervaller.py"), "Befolkning - Befolkningsframskrivinger egne intervaller"), # Framskrevet med egendefinerte aldersgrupper
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/bidrag_til_samlet_befolkningsvekst.py"), "Befolkning - Bidrag til samlet befolkningsvekst"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/andel_67_pluss.py"), "Befolkning - Andel 67 pluss"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsframskrivinger/befolkningsframskrivinger_graf.py"), "Befolkning - Sammenlikning historisk og framskrivinger"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Flytting/flytting_til_og_fra_telemark.py"), "Flytting - Til og fra Telemark"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Flytting/flytting_til_og_fra_kommunene.py"), "Flytting - Til og fra kommunene"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Flytting/inn_og_utvandring.py"), "Flytting - Inn og utvandring"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsutvikling/folketall.py"), "Befolkning - Folketall"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsutvikling/befolkningsvekst.py"), "Befolkning - Befolkningsvekst"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Befolkningsutvikling/befolkningsendringer.py"), "Befolkning - Befolkningsendringer"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Alderssammensetning/forsørgerevne.py"), "Befolkning - Forsørgerevne"),
    (os.path.join(PYTHON_PATH, "Queries/01_Befolkning/Husholdninger/aleneboende.py"), "Befolkning - Aleneboende"),

    ## Opplæring og kompetanse
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/Utdanningsnivå/utdanningsnivaa.py"), "Opplaering og kompetanse - Utdanningsnivaa"),
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/Utdanningsnivå/utdanningsnivaa_telemark_og_landet.py"), "Opplaering og kompetanse - Utdanningsnivaa Telemark og landet"),
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/Utenforskap/andel_unge_utenfor_kommuner.py"), "Opplaering og kompetanse - Andel unge utenfor etter kommune"),
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/Utenforskap/andel_utenfor_fylke_alder.py"), "Opplaering og kompetanse - Andel utenfor per fylke og alder"),
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/VGO/gjennomforing_vgo.py"), "Opplaering og kompetanse - Gjennomforing VGO"),
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/Læringsmiljø/mobbing_vgo.py"), "Opplaering og kompetanse - Mobbing VGO"),
    (os.path.join(PYTHON_PATH, "Queries/02_Opplæring_og_kompetanse/Læringsmiljø/trivsel_utdanningsprogram_vgo.py"), "Opplaering og kompetanse - Trivsel per utdanningsprogram VGO"),

    ## Arbeid og næringsliv
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/Sysselsetting/arbeidsmarkedstilknytning.py"), "Arbeid og naeringsliv - Arbeidsmarkedstilknytning per kommune"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/Sysselsetting/arbeidsmarkedstilknytning_pbi.py"), "Arbeid og naeringsliv - Arbeidsmarkedstilknytning pbi"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/Sysselsetting/sysselsetting_alder.py"), "Arbeid og naeringsliv - Sysselsatte etter aldersgruppe"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/Sysselsetting/sysselsetting_i_kommunene.py"), "Arbeid og naeringsliv - Sysselsatte i kommunene"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Naringsstruktur_og_arbeidsplasser/offentlig_vs_privat_sysselsetting.py"), "Arbeid og naeringsliv - Offentlig vs. privat naeringsliv"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Naringsstruktur_og_arbeidsplasser/arbeidsplasser_i_naringer.py"), "Arbeid og naeringsliv - Sysselsatte i naeringer"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Naringsstruktur_og_arbeidsplasser/arbeidsplasser_fliser.py"), "Arbeid og naeringsliv - Sysselsatte (fliser)"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Naringsstruktur_og_arbeidsplasser/endring_arbeidsplasser_over_tid.py"), "Arbeid og naeringsliv - Endring arbeidsplasser over tid"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Virksomheter/virksomheter.py"), "Arbeid og naeringsliv - Virksomheter"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Virksomheter/nace_klassifisering.py"), "Arbeid og naeringsliv - Standard for naeringsgruppering"),

    ## Arbeid og næringsliv - NAV
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/NAV/arbeidsledighet.py"), "NAV - Arbeidsledighet"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/NAV/nedsatt_arbeidsevne.py"), "NAV - Nedsatt arbeidsevne"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Arbeidsliv/NAV/soekere_stillinger_yrkespraksis.py"), "Opplaering og kompetanse - Sokere og stillinger etter yrkespraksis"),

    ## Klima og energi
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Klimagassutslipp/klimagassutslipp.py"), "Klima og energi - Sektorvise utslipp"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Klimagassutslipp/norskeutslipp.py"), "Klima og energi - Utslipp fra landbasert industri"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Ressursforvaltning/okologisk_tilstand.py"), "Klima og energi - Okologisk tilstand vann"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Ressursforvaltning/antall_felt.py"), "Klima og energi - Felte hjortedyr"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Kraft og energi/Produksjon/NVE/vannkraft.py"), "Klima og energi - Vannkraft Telemark"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Kraft og energi/Produksjon/SSB/kraftproduksjon_ssb.py"), "Klima og energi - Kraftproduksjon Telemark (SSB)"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Kraft og energi/Strompriser/strompriser.py"), "Klima og energi - Strompriser"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Kraft og energi/Forbruk/Elhub/elhub.py"), "Klima og energi - Stromforbruk (Elhub)"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Kraft og energi/Forbruk/Elhub/ssb_forbruk.py"), "Klima og energi - Stromforbruk (SSB)"),
    (os.path.join(PYTHON_PATH, "Queries/04_Klima_og_energi/Kraft og energi/Produksjon/Elhub/installert_effekt.py"), "Klima og energi - Installert_effekt (Elhub)"),

    ## Mobilitet og infrastruktur
    (os.path.join(PYTHON_PATH, "Queries/05_Mobilitet_og_infrastruktur/Pendling/pendling_per_kommune.py"), "Mobilitet og infrastruktur - Pendling per kommune"),
    (os.path.join(PYTHON_PATH, "Queries/05_Mobilitet_og_infrastruktur/Pendling/nettopendling_etter_naering.py"), "Mobilitet og infrastruktur - Nettopendling etter naering"),

    ## Idrett, friluftsliv og frivillighet (husk, ingen komma i oppgavenavn)
    (os.path.join(PYTHON_PATH, "Queries/07_Idrett_friluftsliv_og_frivillighet/Friluftsliv/andel_jegere.py"), "Idrett friluftsliv og frivillighet - Jegere"),

    ## Innvandrere og inkludering
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Innvandrerbefolkningen/andel_flyktninger_og_arbeidsinnvandrere.py"), "Innvandrere - Flyktninger og arbeidsinnvandrere"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Innvandrerbefolkningen/botid.py"), "Innvandrere - Botid"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Innvandrerbefolkningen/innvandrere_bosatt.py"), "Innvandrere - Bosatt"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Innvandrerbefolkningen/innvandringsgrunn.py"), "Innvandrere - Innvandringsgrunn"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Innvandrerbefolkningen/inn-ut-og-nettoinnvandring_per_aar.py"), "Innvandrere - Inn- ut- og nettoinnvandring per aar"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Arbeid_og_inntekt/andel_innvandrere_i_lavinntekt_fhi.py"), "Innvandrere - Lavinntekt"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Arbeid_og_inntekt/andel_sysselsatte_innvandrere.py"), "Innvandrere - Sysselsatte"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Arbeid_og_inntekt/andel_sysselsatte_etter_botid_og_landbakgrunn.py"), "Innvandrere - Sysselsatte etter botid og bakgrunn"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Arbeid_og_inntekt/andel_sysselsatte_etter_bakgrunn.py"), "Innvandrerbefolkningen - Sysselsatte etter bakgrunn"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Introduksjonsprogrammet/deltakere_introduksjonsprogram.py"), "Innvandrere - Deltakere introduksjonsprogrammet"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Introduksjonsprogrammet/etter_introduksjonsprogram.py"), "Innvandrere - Etter introduksjonsprogrammet"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Bosetting_av_flyktninger/enslige_mindreaarige.py"), "Innvandrere - Enslige mindreaarige"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Bosetting_av_flyktninger/anmodninger_og_faktisk_bosetting.py"), "Innvandrere - Anmodninger og faktisk bosetting"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Bosetting_av_flyktninger/sekundaerflytting.py"), "Innvandrere - Sekundaerflytting"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Utdanning/innv_fullfort_vgo.py"), "Innvandrere - Fullfort VGO"),
    (os.path.join(PYTHON_PATH, "Queries/09_Innvandrere_og_inkludering/Utdanning/innv_hoyeste_utdanning.py"), "Innvandrere - Hoyeste utdanning"),

    ## Folkehelse og levekår - FHI
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Grunnskole/grunnskolepoeng_etter_foreldrenes_utdanningsnivaa.py"), "Folkehelse - Grunnskolepoeng etter foreldrenes utdanningsnivå"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Grunnskole/leseferdigheter_treaarig_5_og_8_trinn.py"), "Folkehelse - Leseferdigheter treårig 5. og 8. trinn"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Grunnskole/mobbing_7_trinn_treaarig.py"), "Folkehelse - Mobbing 7. trinn treårig"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Grunnskole/regneferdighet_treaarig_5_og_8_trinn.py"), "Folkehelse - Regneferdighet treårig 5. og 8. trinn"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Grunnskole/trivsel_10_klasse_treaarig.py"), "Folkehelse - Trivsel 10. klasse treårig"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Dødsårsaker/doedsaarsaker_tiaarig.py"), "Folkehelse - Dødsårsaker tiårig"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Dødsårsaker/selvmord.py"), "Folkehelse - Selvmord"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Forventet levealder/forventet_levealder_7_aarig.py"), "Folkehelse - Forventet levealder 7 årig"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Forventet levealder/forventet_levealder_etter_utdanningsnivaa.py"), "Folkehelse - Forventet levealder etter utdanningsnivå"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Hjerte- og karsykdommer/hjerte_og_karsykdom_primaerhelsetjenesten_treaarige_tall.py"), "Folkehelse - Hjerte- og karsykdom - primærhelsetjenesten, treårige tall"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Hjerte- og karsykdommer/sykehusinnlagte_sykdommer_og_skader.py"), "Folkehelse - Sykehusinnlagte sykdommer og skader"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Psykisk helse/psykiske_symptomer_og_lidelser_primaerhelsetjenesten_ettaarige_tall.py"), "Folkehelse - Psykiske symptomer og lidelser - primærhelsetjenesten, ettårige tall"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Sykdomsgrupper/kreft_doedsaarsak_ettaarig.py"), "Folkehelse - Kreft dødsårsak ettårig"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Sykdomsgrupper/kreft_nye_tilfeller_tiaarige_tall.py"), "Folkehelse - Kreft, nye tilfeller, tiårige tall"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Sykdomsgrupper/muskel_og_skjelettplager_lidelser_kontakt_med_primaerhelsetjenesten_ettaarige_tall.py"), "Folkehelse - Muskel- og skjelettplager lidelser, kontakt med primærhelsetjenesten, ettårige tall"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Sykdomsgrupper/overvekt_og_fedme_17_aar_5aarige_tall_lks.py"), "Folkehelse - Overvekt og fedme, 17 år, 5årige tall (LKS)"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Vaksinasjon/barnevaksinasjonsprogrammet.py"), "Folkehelse - Barnevaksinasjonsprogrammet"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Helsetilstand/Vaksinasjon/influensavaksinerte_over_65_aar.py"), "Folkehelse - Influensavaksinerte over 65 år"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Miljø/drikkevann.py"), "Folkehelse - Drikkevann"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Miljø/luftforurensning.py"), "Folkehelse - Luftforurensning"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Oppvekst og levekår/Barnevern/barnevern.py"), "Folkehelse - barnevern"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Oppvekst og levekår/Levekår/Inntekt og gjeld/gjeld_over_tre_ganger_inntekt_husholdninger.py"), "Folkehelse - Gjeld over tre ganger inntekt, husholdninger"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Oppvekst og levekår/Levekår/Inntekt og gjeld/inntektsulikhet.py"), "Folkehelse - Inntektsulikhet"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Oppvekst og levekår/Levekår/Inntekt og gjeld/vedvarende_lavinntekt_etter_innvandringskategori_kommunegrense.py"), "Folkehelse - Vedvarende lavinntekt etter innvandringskategori, kommunegrense"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Oppvekst og levekår/Levekår/Trangboddhet/bor_trangt.py"), "Folkehelse - Bor trangt"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Skader og ulykker/Skader/hoftebrudd.py"), "Folkehelse - Hoftebrudd"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/FHI/scripts/Skader og ulykker/Skader/skader_sykehusinnlagte_somatikk_treaarige_tall.py"), "Folkehelse - Skader, sykehusinnlagte, somatikk, treårige tall"),

    ## Folkehelse og levekår - SSB
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/SSB/dekningsgrad.py"), "Folkehelse - Dekningsgrad"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/SSB/minoriteter_bhg_pbi.py"), "Folkehelse - Minoriteter bhg pbi"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/SSB/trafikkulykker_ssb.py"), "Folkehelse - Trafikkulykker"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/SSB/valgdeltakelse_kommunevalg.py"), "Folkehelse - Valgdeltakelse kommunevalg"),
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/SSB/valgdeltakelse_stortingsvalg.py"), "Folkehelse - Valgdeltakelse stortingsvalg"),

    ## Folkehelse og levekår - Udir
    (os.path.join(PYTHON_PATH, "Queries/08_Folkehelse_og_levekår/Udir/pedagognorm.py"), "Folkehelse - Pedagognorm barnehager"),

    ## Areal og stedsutvikling
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Areal_til_jordbruk/jordbruksareal_per_kommune.py"), "Areal - Jordbruksareal per kommune"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Areal_til_jordbruk/fulldyrka_vs_ikke-fulldyrka.py"), "Areal - Fulldyrka vs ikke-fulldyrka"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Dagens boligmasse/antall_boliger_etter_type_og_bosattes_alder.py"), "Bolig - Antall boliger etter type og bosattes alder"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Dagens boligmasse/boliger_etter_boligtype.py"), "Bolig - Boliger etter boligtype"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Dagens boligmasse/fullførte_boliger_etter_boligtype.py"), "Bolig - Fullforte boliger etter boligtype"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Dagens boligmasse/husholdninger_etter_boligtype.py"), "Bolig - Husholdninger etter boligtype"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Dagens boligmasse/igangsettelser_etter_boligtype.py"), "Bolig - Igangsettelser etter boligtype"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Fritidsboliger/antall_fritidsboliger.py"), "Fritidsboliger - Antall fritidsboliger"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Fritidsboliger/arealreserve_fritidsboliger_etter_avstand.py"), "Fritidsboliger - Arealreserve fritidsboliger etter avstand"),
    (os.path.join(PYTHON_PATH, "Queries/10_Areal_og_stedsutvikling/Bolig_og_fritidsboliger/Fritidsboliger/arealreserve_fritidsboliger_etter_arealformal.py"), "Fritidsboliger - Arealreserve fritidsboliger etter arealformal"),

    #### ------------ Rapporter og prosjekter ------------ ####

    ## Grenlandsbarometeret
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Klima/klimagassutslipp_vei.py"), "Bystrategi Grenland - Utslipp fra vei"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Klima/luftforurensning_grenland.py"), "Bystrategi Grenland - Luftforurensing"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Areal_og_byutvikling/arealprofiler.py"), "Bystrategi Grenland - Arealprofiler"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Areal_og_byutvikling/Befolkning/befolkning_250_m.py"), "Bystrategi Grenland - Befolkning 250m"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Areal_og_byutvikling/Bolig/bolig_250_m.py"), "Bystrategi Grenland - Bolig 250m"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Areal_og_byutvikling/Bedrifter/bedrifter_250_m.py"), "Bystrategi Grenland - Bedrifter 250m"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/vegtrafikkindeks.py"), "Bystrategi Grenland - Vegtrafikkindeks"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/trafikkutvikling_maned.py"), "Bystrategi Grenland - Trafikkutvikling maned"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/sykkelindeks.py"), "Bystrategi Grenland - Sykkelindeks"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/tellepunkter.py"), "Bystrategi Grenland - Tellepunkter"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/dogntrafikk_tellepunkter.py"), "Bystrategi Grenland - Dogntrafikk tellepunkter"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/byindeks.py"), "Bystrategi Grenland - Byindeks"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikksikkerhet/trafikkulykker_vegkart.py"), "Bystrategi Grenland - Trafikkulykker Vegkart"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikksikkerhet/trafikkulykker_ssb.py"), "Bystrategi Grenland - Trafikkulykker SSB"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/buss_punktlighet.py"), "Bystrategi Grenland - Buss punktlighet"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/buss_passasjerer.py"), "Bystrategi Grenland - Buss passasjerer"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/buss_ruter.py"), "Bystrategi Grenland - Buss ruter"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/jernbane_passasjerer.py"), "Bystrategi Grenland - Jernbane passasjerer"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/jernbane_punktlighet.py"), "Bystrategi Grenland - Jernbane punktlighet"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/jernbane_stasjoner.py"), "Bystrategi Grenland - Jernbane stasjoner"),

    ## Boligbehovsanalyse
    (os.path.join(PYTHON_PATH, "Queries/Rapporter og prosjekter/Boligbehovsanalyse/Framtidig boligbehov/framtidig_boligbehov.py"), "Boligbehovsanalyse - Framtidig boligbehov"),
    (os.path.join(PYTHON_PATH, "Queries/Rapporter og prosjekter/Boligbehovsanalyse/Bolyst og attraktivitet/Sykepleierindeksen/sykepleierindeksen.py"), "Boligbehovsanalyse - Sykepleierindeksen"),
    (os.path.join(PYTHON_PATH, "Queries/Rapporter og prosjekter/Boligbehovsanalyse/Tomme boliger/tomme_boliger.py"), "Boligbehovsanalyse - Tomme boliger"),

]

# Initialize master log
with open(MASTER_LOG_FILE, "w", encoding="utf-8") as log_file:
    log_file.write(f"[{datetime.now()}] Master script initialized\n")


def run_script(script_path, task_name):
    """Run a single script in the Conda environment and log its result."""
    script_name = os.path.basename(script_path) #Eks. "innvandrere_botid.py"
    # Use the task name as-is for the log file name
    script_log_file = os.path.join(LOG_DIR, f"{task_name}.log") #Eks. "Innvandrere - Botid.log"
    timestamp = datetime.now().strftime("%d.%m.%Y  %H:%M:%S")
    status = "Completed"
    new_data = "No"
    last_commit = None  # Initialize last_commit at the start

    try:
        # First read the script content to extract github_folder and file_name
        try:
            with open(script_path, 'r', encoding='utf-8') as f:
                script_content = f.read()
                
            # Extract github_folder and potential file names
            github_folder_match = re.search(r'github_folder\s*=\s*["\']([^"\']+)["\']', script_content)
            # Match both file_name and output_filename patterns
            file_name_matches = re.findall(r'(?:file_name|output_filename)\d*\s*=\s*["\']([^"\']+)["\']', script_content)
            
            github_folder = github_folder_match.group(1) if github_folder_match else None

            # Get the last commit time for the CSV files if we found the necessary info
            if github_folder and file_name_matches:
                from Helper_scripts.github_functions import get_last_commit_time
                # Get the most recent commit time among all related files
                commit_times = []
                for file_name in file_name_matches:
                    file_path = f"{github_folder}/{file_name}"
                    commit_time = get_last_commit_time(file_path)
                    if commit_time:
                        commit_times.append(commit_time)
                
                if commit_times:
                    # Use the most recent commit time
                    last_commit = max(commit_times)
            elif github_folder and not file_name_matches:
                # Fallback for scripts with dynamic file names (e.g. elhub.py)
                # Use the github_folder path to get the most recent commit to any file in it
                from Helper_scripts.github_functions import get_last_commit_time
                last_commit = get_last_commit_time(github_folder)
        except Exception as e:
            print(f"Warning: Could not extract file information from {script_path}: {e}")
            # Continue execution even if we can't get the commit time
        
        # Run the script and capture its output.
        # Reuse this process's own interpreter (already running inside the
        # `analyse` env) instead of shelling out through `conda run` - on
        # Windows, "conda" resolves to conda.bat, which subprocess.run()
        # can't launch without shell=True.
        # Force UTF-8 for the child process's stdio: when stdout/stderr are
        # redirected to a pipe (as they are here via capture_output), Python
        # falls back to the system codepage (cp1252 on this machine) instead
        # of UTF-8, which crashes any script that prints non-cp1252 characters
        # (e.g. "✓") with UnicodeEncodeError.
        child_env = os.environ.copy()
        child_env["PYTHONIOENCODING"] = "utf-8"

        result = subprocess.run(
            [sys.executable, script_path],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=True,
            env=child_env,
        )

        # Write script output to its log file
        with open(script_log_file, "w", encoding="utf-8") as log:
            log.write(result.stdout)
            if result.stderr:
                log.write("\nErrors/Warnings:\n")
                log.write(result.stderr)

        # Check if new data was detected
        if "New data detected" in result.stdout or "New data detected" in result.stderr:
            new_data = "Yes"

    except subprocess.CalledProcessError as e:
        status = "Failed"
        # Write error output to the script's log file
        with open(script_log_file, "w", encoding="utf-8") as log:
            if e.stdout:
                log.write(e.stdout)
            if e.stderr:
                log.write("\nErrors:\n")
                log.write(e.stderr)

    # Log to master log file
    with open(MASTER_LOG_FILE, "a", encoding="utf-8") as log:
        log_entry = f"[{timestamp}] {task_name}: {script_name}: {status}, {new_data}"
        if last_commit:
            log_entry += f", {last_commit}"
        log.write(log_entry + "\n")


def send_email():
    """Call the email script to format and send the email."""
    with open(EMAIL_LOG_FILE, "w", encoding="utf-8") as email_log:
        # Dynamically construct the path to the email script
        python_path = os.getenv("PYTHONPATH")
        if python_path is None:
            raise ValueError("PYTHONPATH environment variable is not set")
        
        email_script_path = os.path.join(
            python_path, "Automatisering", "Task scheduler", "email_when_run_completed.py"
        )
        
        # Quote the script path to handle spaces
        command = f'cmd.exe /c "conda activate {CONDA_ENV} && python \"{email_script_path}\""'
        child_env = os.environ.copy()
        child_env["PYTHONIOENCODING"] = "utf-8"
        subprocess.run(command, shell=True, stdout=email_log, stderr=subprocess.STDOUT, env=child_env)


def main():
    """Main function to execute all scripts and send the email."""
    # Clear all logs except readme.txt
    for file in os.listdir(LOG_DIR):
        if file != "readme.txt":
            os.remove(os.path.join(LOG_DIR, file))

    # Run each script
    for script, task_name in SCRIPTS:
        run_script(script, task_name)

    # Send email
    send_email()

    # Clean up individual status log files from the Python/Log folder
    status_log_dir = os.path.join(PYTHON_PATH, "Log")
    if os.path.exists(status_log_dir):
        for file in os.listdir(status_log_dir):
            if (file.startswith("new_data_status_") and file.endswith(".log")) or \
               (file.startswith("last_commit_") and file.endswith(".log")):
                try:
                    os.remove(os.path.join(status_log_dir, file))
                except Exception as e:
                    print(f"Warning: Could not remove status file {file}: {e}")

    # Final log entry
    with open(MASTER_LOG_FILE, "a", encoding="utf-8") as master_log:
        master_log.write(f"[{datetime.now()}] Master script completed\n")


if __name__ == "__main__":
    main()
