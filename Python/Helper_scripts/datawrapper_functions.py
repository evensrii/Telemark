import math
import re

import pandas as pd

## Map columns for the Datawrapper maps, added to the query scripts' original CSVs (add_map_label_columns):
##   - the value column under a fixed name without the year (e.g. "Andel aleneboende"), with one decimal, so the
##     maps keep working when the year changes (the map settings refer to the column by name)
##   - "Label+Value": map label with the name and the value on two lines, e.g. "Bamble<br>37%"
##   - "Data_fra_aar": the year (or period) of the data, e.g. "2026" or "2022-2026", for use in tooltips
## A new year is detected by handle_output_data as a value change (in "Data_fra_aar"), not a header change.
## Rules: Sandkasse/Datawrapper/Migrering/Formatering/formatering_map.txt


def is_share(name):
    return "andel" in str(name).lower()


def _round_half_up(value, decimals=0):
    factor = 10**decimals
    return math.floor(value * factor + 0.5) / factor


def _label_value(value, share, one_decimal):
    """Value as shown in the map label (tooltips show the value column with one decimal):
    - shares: whole number with "%"
    - other values: one decimal (decimal comma) if the largest value in the data set is 10 or lower,
      otherwise a whole number; no unit"""
    if pd.isna(value):
        return ""
    if share:
        return f"{int(_round_half_up(value))}%"
    if one_decimal:
        return f"{_round_half_up(value, 1):.1f}".replace(".", ",")
    return f"{int(_round_half_up(value))}"


def make_map_df(df, value_column, value_name, year, label_column="Label"):
    """Build the map columns for a data set: region, value (one decimal), label, "Label+Value", "Data_fra_aar".

    df:            the data set with unrounded values (first column: region names, e.g. "Region" or "Kommune")
    value_column:  the value column in df (rounded to one decimal here)
    value_name:    fixed name for the value column, without the year (e.g. "Andel aleneboende")
    year:          the year or period of the data (e.g. 2026 or "2022-2026"), stored in "Data_fra_aar"
    """
    region_column = df.columns[0]
    raw_values = pd.to_numeric(df[value_column], errors="coerce")
    share = is_share(value_name)
    one_decimal = (not share) and raw_values.max() <= 10

    map_df = pd.DataFrame(
        {
            region_column: df[region_column].values,
            value_name: raw_values.round(1).values,
            label_column: df[label_column].values,
        }
    )
    # Labels are rounded from the unrounded values (rounding 41.46 to 41.5 first would give 42 instead of 41)
    map_df["Label+Value"] = [
        f"{label}<br>{_label_value(value, share, one_decimal)}"
        for label, value in zip(map_df[label_column], raw_values)
    ]
    map_df["Data_fra_aar"] = str(year)
    return map_df


## Year or period at the end of a column name: "Andel (2025)", "Andel (2022-2026)", "Andel 2025"
_YEAR_SUFFIX = re.compile(r"\s*(\(\d{4}(-\d{4})?\)|\d{4}(-\d{4})?)$")


def add_map_label_columns(df, source_df, value_column, value_name, year, label_column="Label"):
    """Return a copy of df (the data set to upload) with the map columns the Datawrapper maps read:
    - the value column renamed to value_name, without the year (e.g. "Andel aleneboende (2026)" ->
      "Andel aleneboende"; the year is in "Data_fra_aar" instead), with one-decimal values
    - "Label+Value" and "Data_fra_aar"

    source_df holds the unrounded values (value_column); it may be df itself. Rows are matched on label_column.
    Regions without a match keep their value and get the plain label, with a warning, so the file is still
    uploaded."""
    map_df = make_map_df(source_df, value_column, value_name, year, label_column)
    labels = dict(zip(map_df[label_column], map_df["Label+Value"]))
    values = dict(zip(map_df[label_column], map_df[value_name]))

    out = df.copy()
    if value_name not in out.columns:
        renames = {c: value_name for c in out.columns if _YEAR_SUFFIX.sub("", str(c)) == value_name}
        if len(renames) == 1:
            out = out.rename(columns=renames)
        else:
            print(f"Warning: could not find one value column to rename to '{value_name}' (candidates: {list(renames)})")
    out["Label+Value"] = out[label_column].map(labels)
    missing = out["Label+Value"].isna()
    if missing.any():
        print(f"Warning: no map values for {out.loc[missing, label_column].tolist()}; keeping their values and plain labels")
        out.loc[missing, "Label+Value"] = out.loc[missing, label_column]
    if value_name in out.columns:
        out[value_name] = out[label_column].map(values).where(~missing, out[value_name])
    out["Data_fra_aar"] = str(year)
    return out
