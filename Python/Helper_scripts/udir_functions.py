"""
Helpers for Udir's Statistikkbanken API (v2 "Eksport"):
https://api.statistikkbanken.udir.no/api/rest/v2/Eksport/

Interactive console: https://apikonsoll.statistikkbanken.udir.no

The API in brief:
- GET /Eksport/                              -> list of tables (EksportID, Beskrivelse, ...)
- GET /Eksport/{id}/filterSpec               -> filters a table offers (TidID, EnhetID, ...)
- GET /Eksport/{id}/filterStatus?filterId=X&filter=...
                                             -> the IDs of filter X that have data
- GET /Eksport/{id}/sideData?filter=...      -> row count and number of pages
- GET /Eksport/{id}/data?filter=...&format=0&sideNummer=N
                                             -> one page of data as JSON

Filters are written as "Filter1(id1_id2)_Filter2(*)", sorted by filter name
(case-insensitive). "*" means all values. Udir writes numbers as text with
decimal comma and space as thousands separator, and "*" for suppressed values
(too few respondents); use udir_to_number() to convert them.
"""

import urllib.parse

import pandas as pd

from Helper_scripts.utility_functions import fetch_data

UDIR_BASE_URL = "https://api.statistikkbanken.udir.no/api/rest/v2/Eksport"


def udir_filter(filters):
    """Build Udir's filter string from a dict {filter_id: [ids]} (empty list = all)."""
    parts = []
    for key in sorted(filters, key=str.lower):
        values = filters[key]
        ids = "_".join(str(v) for v in sorted(values)) if values else "*"
        parts.append(f"{key}({ids})")
    return urllib.parse.quote("_".join(parts), safe="()_*-")


def fetch_udir_filter_values(eksport_id, filter_id, filters, error_messages, query_name):
    """Return the IDs of filter_id that have data, given the other filters."""
    url = (
        f"{UDIR_BASE_URL}/{eksport_id}/filterStatus"
        f"?filterId={filter_id}&filter={udir_filter(filters)}"
    )
    result = fetch_data(
        url=url,
        payload=None,
        error_messages=error_messages,
        query_name=f"{query_name} (filterStatus {filter_id})",
        response_type="json",
    )
    return result[filter_id]


def fetch_udir_data(eksport_id, filters, error_messages, query_name):
    """Fetch all pages of an Udir export as one DataFrame (all values as text)."""
    filter_string = udir_filter(filters)

    page_info = fetch_data(
        url=f"{UDIR_BASE_URL}/{eksport_id}/sideData?filter={filter_string}",
        payload=None,
        error_messages=error_messages,
        query_name=f"{query_name} (sideData)",
        response_type="json",
    )
    n_pages = page_info[0]["JSONSider"]
    print(f"{query_name}: {page_info[0]['Antall']} rows on {n_pages} page(s)")

    pages = []
    for page in range(1, n_pages + 1):
        rows = fetch_data(
            url=(
                f"{UDIR_BASE_URL}/{eksport_id}/data"
                f"?filter={filter_string}&format=0&sideNummer={page}"
            ),
            payload=None,
            error_messages=error_messages,
            query_name=f"{query_name} (page {page}/{n_pages})",
            response_type="json",
        )
        pages.append(pd.DataFrame(rows))

    return pd.concat(pages, ignore_index=True)


def udir_to_number(series):
    """Convert Udir's text numbers ("1 878", "3,6", "*", "") to floats (NaN if missing/suppressed)."""
    cleaned = (
        series.astype(str)
        .str.replace(" ", "", regex=False)
        .str.replace(" ", "", regex=False)
        .str.replace(",", ".", regex=False)
    )
    return pd.to_numeric(cleaned, errors="coerce")
