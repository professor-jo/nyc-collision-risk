'''
Manual check of paged traffic fetching against the live NYC DOT API.

1. Asks for traffic records from the last 30 minutes (New York time).
2. Reads up to 3 pages of 100 records, oldest first.
3. Prints each page's size, first timestamp and the total.
4. Warns if the page cap was hit, meaning more records may exist.

Run with: python test_incremental_traffic.py (needs internet).
'''

import json
from datetime import datetime, timedelta
from urllib.parse import urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo


TRAFFIC_API = (
    "https://data.cityofnewyork.us/"
    "resource/i4gi-tjb9.json"
)

PAGE_SIZE = 100
MAX_PAGES = 3

# Use New York local time for the API query.
ny_now = datetime.now(ZoneInfo("America/New_York"))

window_start = (
    ny_now - timedelta(minutes=30)
).replace(tzinfo=None)

window_end = ny_now.replace(tzinfo=None)

start_text = window_start.strftime("%Y-%m-%dT%H:%M:%S")
end_text = window_end.strftime("%Y-%m-%dT%H:%M:%S")


def fetch_traffic_page(offset):
    params = {
        "$select": (
            "link_id,speed,travel_time,"
            "data_as_of,borough,link_points"
        ),
        "$where": (
            f"data_as_of >= '{start_text}' "
            f"AND data_as_of < '{end_text}'"
        ),
        "$order": "data_as_of ASC, link_id ASC",
        "$limit": PAGE_SIZE,
        "$offset": offset,
    }

    url = TRAFFIC_API + "?" + urlencode(params)

    with urlopen(url, timeout=30) as response:
        return json.load(response)


def main():
    total_records = 0
    finished = False

    for page_number in range(MAX_PAGES):
        offset = page_number * PAGE_SIZE
        records = fetch_traffic_page(offset)

        total_records += len(records)

        print(
            f"Page {page_number + 1}: "
            f"{len(records)} records"
        )

        if records:
            print(
                "First timestamp:",
                records[0]["data_as_of"]
            )

        if len(records) < PAGE_SIZE:
            finished = True
            break

    print("Total fetched:", total_records)
    print("Pagination exhausted:", finished)

    if not finished:
        print(
            "WARNING: Page cap reached. "
            "More records may exist."
        )


if __name__ == "__main__":
    main()
