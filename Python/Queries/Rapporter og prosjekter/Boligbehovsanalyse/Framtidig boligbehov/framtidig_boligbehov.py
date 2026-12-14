import os
import re
import requests
import pandas as pd
from io import BytesIO

from Helper_scripts.github_functions import handle_output_data, GITHUB_TOKEN
# Capture the name of the current script
script_name = os.path.basename(__file__)

# Example list of error messages to collect errors during execution
error_messages = []

# GitHub settings
REPO = "evensrii/Telemark"
BRANCH = "main"


##################### Hjelpefunksjoner #####################

def list_github_folder(folder_path):
    """List files in a GitHub repository folder via the API."""
    url = f"https://api.github.com/repos/{REPO}/contents/{folder_path}?ref={BRANCH}"
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github.v3+json",
    }
    response = requests.get(url, headers=headers)

    if response.status_code == 200:
        return response.json()
    else:
        print(f"Failed to list folder {folder_path}: {response.status_code}")
        return []


def find_most_recent_csv(folder_path, file_prefix):
    """Find the most recent CSV file in a GitHub folder based on date in filename.
    Excludes files ending in '_siste.csv'."""
    files = list_github_folder(folder_path)

    # Filter to CSV files matching the prefix, excluding _siste.csv and lesmeg.txt
    csv_files = [
        f for f in files
        if f["name"].endswith(".csv")
        and f["name"].startswith(file_prefix)
        and "_siste" not in f["name"]
    ]

    if not csv_files:
        print(f"No CSV files found in {folder_path} with prefix '{file_prefix}'")
        return None

    # Sort by filename (contains ISO date, so alphabetical = chronological)
    csv_files.sort(key=lambda f: f["name"], reverse=True)
    most_recent = csv_files[0]

    print(f"Most recent file in {folder_path}: {most_recent['name']}")
    return most_recent


def download_csv_from_github(file_info):
    """Download a CSV file from GitHub and return as DataFrame."""
    url = file_info["download_url"]
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
    }
    response = requests.get(url, headers=headers)

    if response.status_code == 200:
        df = pd.read_csv(BytesIO(response.content))
        return df
    else:
        print(f"Failed to download {file_info['name']}: {response.status_code}")
        return None


##################### Konfigurasjon #####################

folders_config = [
    {
        "github_data_folder": "Data/Boligbehovsanalyse_2026/Framskrevet_husholdninger_alder",
        "output_file": "framskrevet_husholdninger_alder_siste.csv",
        "task_name": "Boligbehov - Framskrevet husholdninger alder",
        "file_prefix": "Boligetterspørsel",
    },
    {
        "github_data_folder": "Data/Boligbehovsanalyse_2026/Framskrevet_husholdninger_størrelse",
        "output_file": "framskrevet_husholdninger_størrelse_siste.csv",
        "task_name": "Boligbehov - Framskrevet husholdninger stoerrelse",
        "file_prefix": "Boligetterspørsel",
    },
    {
        "github_data_folder": "Data/Boligbehovsanalyse_2026/Framtidige_boligbehov",
        "output_file": "framtidige_boligbehov_siste.csv",
        "task_name": "Boligbehov - Framtidige boligbehov",
        "file_prefix": "Boligbalanse",
    },
]


##################### Prosessering #####################

for config in folders_config:
    print(f"\n{'='*60}")
    print(f"Processing: {config['task_name']}")
    print(f"{'='*60}")

    # Find and download the most recent CSV file from GitHub
    most_recent_file = find_most_recent_csv(
        config["github_data_folder"], config["file_prefix"]
    )

    if most_recent_file is None:
        error_messages.append(f"No CSV file found for {config['task_name']}")
        continue

    df = download_csv_from_github(most_recent_file)

    if df is None:
        error_messages.append(f"Failed to download CSV for {config['task_name']}")
        continue

    print(f"Downloaded {len(df)} rows from {most_recent_file['name']}")
    print(f"Columns: {list(df.columns)}")


    ##################### Transformering #####################

    output_file = config["output_file"]

    if output_file == "framskrevet_husholdninger_alder_siste.csv":
        # Newer raw files split the age group into "age_interval_from" and "age_interval_to"
        # (upper bound exclusive, empty for the open top group), e.g. 0,15 / 15,20 / ... / 80,(blank).
        # Convert to the older single-column format: "INTERVAL_0_14", ..., "INTERVAL_80_INF".
        if "age_interval" not in df.columns and {"age_interval_from", "age_interval_to"}.issubset(df.columns):
            def combine_age_interval(row):
                age_from = int(row["age_interval_from"])
                if pd.isna(row["age_interval_to"]) or str(row["age_interval_to"]).strip() == "":
                    return f"INTERVAL_{age_from}_INF"
                age_to = int(row["age_interval_to"]) - 1
                return f"INTERVAL_{age_from}_{age_to}"

            df["age_interval"] = df.apply(combine_age_interval, axis=1)
            df = df.drop(columns=["age_interval_from", "age_interval_to"])

            # Keep the same column order as the old format
            df = df[["municipality_code", "municipality_name", "year", "age_interval", "housing_demand"]]

        # Rename columns
        df = df.rename(columns={
            "municipality_code": "Kommunenummer",
            "municipality_name": "Kommune",
            "year": "År",
            "age_interval": "Aldersgruppe",
            "housing_demand": "Etterspørsel",
        })

        # Convert year to datetime format (YYYY-01-01)
        df["År"] = pd.to_datetime(df["År"], format="%Y").dt.strftime("%Y-%m-%d")

        # Rename age intervals: "INTERVAL_25_29" -> "25-29", "INTERVAL_80_INF" -> "80+"
        def rename_age_interval(val):
            val = val.replace("INTERVAL_", "")
            if val.endswith("_INF"):
                return val.replace("_INF", "+")
            return val.replace("_", "-")

        df["Aldersgruppe"] = df["Aldersgruppe"].apply(rename_age_interval)

    elif output_file == "framskrevet_husholdninger_størrelse_siste.csv":
        # Rename columns
        df = df.rename(columns={
            "municipality_code": "Kommunenummer",
            "municipality_name": "Kommune",
            "year": "År",
            "household_size": "Husholdningsstørrelse",
            "housing_demand": "Etterspørsel",
        })

        # Convert year to datetime format (YYYY-01-01)
        df["År"] = pd.to_datetime(df["År"], format="%Y").dt.strftime("%Y-%m-%d")

        # Map household sizes to 4 aggregated categories
        size_mapping = {
            "SIZE_1": "Én person",
            "SIZE_2": "To personer",
            "SIZE_3": "Tre personer",
            "SIZE_4": "Fire personer eller mer",
            "SIZE_5": "Fire personer eller mer",
            "SIZE_6_INF": "Fire personer eller mer",
        }
        df["Husholdningsstørrelse"] = df["Husholdningsstørrelse"].map(size_mapping)

        # Aggregate (sum) demand for the merged "Fire personer eller mer" category
        df["Etterspørsel"] = pd.to_numeric(df["Etterspørsel"], errors="coerce")
        df = df.groupby(["Kommunenummer", "Kommune", "År", "Husholdningsstørrelse"], as_index=False)["Etterspørsel"].sum()

        # Add Telemark total (sum of all municipalities)
        df_telemark = df.groupby(["År", "Husholdningsstørrelse"], as_index=False)["Etterspørsel"].sum()
        df_telemark["Kommunenummer"] = "40"
        df_telemark["Kommune"] = "Telemark"
        df = pd.concat([df, df_telemark], ignore_index=True)

    elif output_file == "framtidige_boligbehov_siste.csv":
        # Rename columns
        df = df.rename(columns={
            "municipality_code": "Kommunenummer",
            "municipality_name": "Kommune",
            "year": "År",
            "housing_demand": "Etterspørsel",
            "housing_supply": "Tilbud",
            "new_housing_demand": "Ny etterspørsel",
        })

        # Convert year to datetime format (YYYY-01-01)
        df["År"] = pd.to_datetime(df["År"], format="%Y").dt.strftime("%Y-%m-%d")

        # Add Telemark total (sum of all municipalities)
        df["Etterspørsel"] = pd.to_numeric(df["Etterspørsel"], errors="coerce")
        df["Tilbud"] = pd.to_numeric(df["Tilbud"], errors="coerce")
        df["Ny etterspørsel"] = pd.to_numeric(df["Ny etterspørsel"], errors="coerce")
        df_telemark = df.groupby(["År"], as_index=False)[["Etterspørsel", "Tilbud", "Ny etterspørsel"]].sum()
        df_telemark["Kommunenummer"] = "40"
        df_telemark["Kommune"] = "Telemark"
        df = pd.concat([df, df_telemark], ignore_index=True)

    # Ensure Kommunenummer is string (for github_functions compatibility)
    df["Kommunenummer"] = df["Kommunenummer"].astype(str)

    # Ensure numeric columns are float64 for github_functions compatibility
    numeric_cols = [c for c in df.columns if c not in ["Kommunenummer", "Kommune", "År", "Aldersgruppe", "Husholdningsstørrelse"]]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    print(f"\nTransformed data preview:")
    print(df.head(10).to_string())


    ##################### Lagre til csv, sammenlikne og eventuell opplasting til Github #####################

    file_name = output_file
    task_name = config["task_name"]
    github_folder = config["github_data_folder"]
    temp_folder = os.environ.get("TEMP_FOLDER")

    # Call the function and get the "New Data" status
    is_new_data = handle_output_data(
        df,
        file_name,
        github_folder,
        temp_folder,
        keepcsv=True,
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


    ##################### Indeks-fil for husholdninger etter alder #####################

    if output_file == "framskrevet_husholdninger_alder_siste.csv":
        print(f"\n--- Generating index file for age groups ---")

        # Work with a copy of the transformed df
        df_idx = df.copy()

        # Map age groups to aggregated categories: "0-69" and "70+"
        young_groups = ["0-14", "15-19", "20-24", "25-29", "30-39", "40-49", "50-59", "60-69"]
        old_groups = ["70-79", "80+"]

        def map_age_group(val):
            if val in young_groups:
                return "0-69"
            elif val in old_groups:
                return "70+"
            return val

        df_idx["Aldersgruppe"] = df_idx["Aldersgruppe"].apply(map_age_group)

        # Sum demand per Kommunenummer/Kommune/År/Aldersgruppe
        df_idx["Etterspørsel"] = pd.to_numeric(df_idx["Etterspørsel"], errors="coerce")
        df_kommune = df_idx.groupby(["Kommunenummer", "Kommune", "År", "Aldersgruppe"], as_index=False)["Etterspørsel"].sum()

        # Also create Telemark total (sum all municipalities)
        df_telemark = df_idx.groupby(["År", "Aldersgruppe"], as_index=False)["Etterspørsel"].sum()
        df_telemark["Kommunenummer"] = "40"
        df_telemark["Kommune"] = "Telemark"

        # Combine kommune-level and Telemark-level
        df_combined = pd.concat([df_kommune, df_telemark], ignore_index=True)

        # Determine base year (earliest year in data)
        base_year = df_combined["År"].min()
        print(f"Base year for index: {base_year}")

        # Calculate index: base_year = 100
        df_base = df_combined[df_combined["År"] == base_year][["Kommunenummer", "Aldersgruppe", "Etterspørsel"]].rename(
            columns={"Etterspørsel": "Base"}
        )
        df_combined = df_combined.merge(df_base, on=["Kommunenummer", "Aldersgruppe"], how="left")
        df_combined["Indeks"] = (df_combined["Etterspørsel"] / df_combined["Base"] * 100).round(1)

        # Select final columns
        df_indeks = df_combined[["Kommunenummer", "Kommune", "År", "Aldersgruppe", "Indeks"]].copy()

        # Ensure proper types
        df_indeks["Kommunenummer"] = df_indeks["Kommunenummer"].astype(str)
        df_indeks["Indeks"] = df_indeks["Indeks"].astype(float)

        print(f"\nIndex data preview (Telemark):")
        print(df_indeks[df_indeks["Kommune"] == "Telemark"].head(10).to_string())

        # Upload index file to GitHub
        indeks_file_name = "framskrevet_husholdninger_alder_indeks.csv"
        indeks_task_name = "Boligbehov - Framskrevet husholdninger alder indeks"
        indeks_github_folder = config["github_data_folder"]

        is_new_data_indeks = handle_output_data(
            df_indeks,
            indeks_file_name,
            indeks_github_folder,
            temp_folder,
            keepcsv=True,
        )

        # Log for index file
        indeks_task_safe = indeks_task_name.replace(".", "_").replace(" ", "_")
        indeks_log_file = os.path.join(log_dir, f"new_data_status_{indeks_task_safe}.log")

        with open(indeks_log_file, "w", encoding="utf-8") as log_file:
            log_file.write(f"{indeks_task_safe},{indeks_file_name},{'Yes' if is_new_data_indeks else 'No'}\n")

        if is_new_data_indeks:
            print("Index file: New data detected and pushed to GitHub.")
        else:
            print("Index file: No new data detected.")


    ##################### Kart-fil: samlet boligbehov per kommune frem til 2050 #####################

    if output_file == "framtidige_boligbehov_siste.csv":
        print(f"\n--- Generating map file for total housing need until 2050 ---")

        # Net housing need = change in demand from the earliest year in the data to 2050
        # (equals the sum of the yearly changes; supply is constant over the period in the source data)
        df_map = df[df["Kommune"] != "Telemark"].copy()
        df_map["Årstall"] = pd.to_datetime(df_map["År"]).dt.year
        df_map = df_map[df_map["Årstall"] <= 2050]

        first_year = df_map["Årstall"].min()
        last_year = df_map["Årstall"].max()
        print(f"Period: change from {first_year} to {last_year}")

        df_first = df_map[df_map["Årstall"] == first_year].set_index(["Kommunenummer", "Kommune"])["Etterspørsel"]
        df_last = df_map[df_map["Årstall"] == last_year].set_index(["Kommunenummer", "Kommune"])["Etterspørsel"]

        df_boligbehov = (df_last - df_first).rename("Boligbehov").reset_index()
        df_boligbehov = df_boligbehov[["Kommune", "Kommunenummer", "Boligbehov"]].sort_values("Kommunenummer")

        # Round to the nearest 5 (projections; avoids false precision in the map)
        df_boligbehov["Boligbehov"] = ((df_boligbehov["Boligbehov"] / 5).round() * 5).astype(int)
        # Map label: name and value on two lines, with a space as thousands separator, e.g. "Skien<br>3 035"
        # (a regular space: Datawrapper shows a non-breaking space literally as "&nbsp;")
        df_boligbehov["Label+Value"] = [
            f"{kommune}<br>{value:,}".replace(",", " ")
            for kommune, value in zip(df_boligbehov["Kommune"], df_boligbehov["Boligbehov"])
        ]

        # Only the three columns the Datawrapper map needs
        df_boligbehov = df_boligbehov[["Kommune", "Boligbehov", "Label+Value"]].reset_index(drop=True)

        print(df_boligbehov.to_string())

        # Upload map file to GitHub
        kart_file_name = "boligbehov_kommune_2050.csv"
        kart_task_name = "Boligbehov - Samlet boligbehov kommune 2050"

        is_new_data_kart = handle_output_data(
            df_boligbehov,
            kart_file_name,
            config["github_data_folder"],
            temp_folder,
            keepcsv=True,
        )

        # Log for map file
        kart_task_safe = kart_task_name.replace(".", "_").replace(" ", "_")
        kart_log_file = os.path.join(log_dir, f"new_data_status_{kart_task_safe}.log")

        with open(kart_log_file, "w", encoding="utf-8") as log_file:
            log_file.write(f"{kart_task_safe},{kart_file_name},{'Yes' if is_new_data_kart else 'No'}\n")

        if is_new_data_kart:
            print("Map file: New data detected and pushed to GitHub.")
        else:
            print("Map file: No new data detected.")


##################### Oppsummering #####################

if error_messages:
    print(f"\n{'='*60}")
    print("ERRORS during execution:")
    for msg in error_messages:
        print(f"  - {msg}")
else:
    print(f"\n{'='*60}")
    print("All folders processed successfully.")
