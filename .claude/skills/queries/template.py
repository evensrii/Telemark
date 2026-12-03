import os
import pandas as pd
from pyjstat import pyjstat  # only needed if you work with JSON-stat directly

# Import the utility functions from the Helper_scripts folder
from Helper_scripts.utility_functions import fetch_data
from Helper_scripts.github_functions import handle_output_data

# Capture the name of the current script
script_name = os.path.basename(__file__)

# List to collect errors during execution
error_messages = []

# ============================================================
# Step 1: Query <what> from <source>, table <XXXXX>.
#         <Describe regions, period and any codelist tricks here.>
# ============================================================

GET_URL = (
    "https://data.ssb.no/api/pxwebapi/v2/tables/XXXXX/data?lang=no"
    "&outputFormat=json-stat2"
    "&valueCodes[ContentsCode]=<contents>"
    "&valueCodes[Tid]=top(1)"
    "&valueCodes[Region]=F-40"
    "&codelist[Region]=agg_KommFylker"
    "&outputValues[Region]=aggregated"
)

try:
    df_raw = fetch_data(
        url=GET_URL,
        payload=None,  # None -> GET, dict -> POST
        error_messages=error_messages,
        query_name="<Query name>",
        response_type="json",  # or "csv" (+ delimiter/encoding)
    )
except Exception as e:
    print(f"Error occurred: {e}")
    raise RuntimeError(
        "A critical error occurred during data fetching, stopping execution."
    )

print(f"Raw data: {len(df_raw)} rows")
print(df_raw.head(15))

# ============================================================
# Step 2: Clean and reshape (top level, run cell by cell)
# ============================================================

df = df_raw.copy()
df["value"] = pd.to_numeric(df["value"], errors="coerce")

# ... rename, pivot, calculate, sort deterministically ...

df = df.reset_index(drop=True)

print(f"Cleaned data: {len(df)} rows")
print(df.head(20))

# ============================================================
# Step 3: Save to CSV, compare and upload to GitHub
# ============================================================

# Plain string literals: master_script.py reads these with a regex
file_name = "<dataset>.csv"
task_name = "<Topic> - <Description>"  # no commas, avoid periods
github_folder = "Data/<NN_Topic as spelled in Data/>/<Subfolder>"
temp_folder = os.environ.get("TEMP_FOLDER")

value_columns = ["<value column>"]

# Call the function and get the "New Data" status
is_new_data = handle_output_data(
    df, file_name, github_folder, temp_folder, keepcsv=True, value_columns=value_columns
)

# Write the "New Data" status to a unique log file
log_dir = os.environ.get("LOG_FOLDER", os.getcwd())
task_name_safe = task_name.replace(".", "_").replace(" ", "_")
new_data_status_file = os.path.join(log_dir, f"new_data_status_{task_name_safe}.log")

# Write the result in a detailed format
with open(new_data_status_file, "w", encoding="utf-8") as log_file:
    log_file.write(f"{task_name_safe},{file_name},{'Yes' if is_new_data else 'No'}\n")

# Output results for debugging/testing
if is_new_data:
    print("New data detected and pushed to GitHub.")
else:
    print("No new data detected.")

print(f"New data status log written to {new_data_status_file}")
