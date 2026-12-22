'''
P6.1: Fetch historical hourly weather from the Open-Meteo archive API.

One request covers one point and one date range. Hours come back in UTC
(timezone=GMT), so Bronze never holds the repeated 01:00 hour of the
November daylight-saving change. Silver converts to New York local time.

The API snaps each point to its nearest grid cell and returns that cell's
latitude and longitude, which Bronze keeps alongside the requested point.
'''

from ingestion.ingest_collisions import create_session

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

HOURLY_VARIABLES = [
    "temperature_2m",
    "precipitation",
    "rain",
    "snowfall",
    "snow_depth",
    "cloud_cover",
    "wind_speed_10m",
    "weather_code",
]

# One point per borough, near its geographic centre: (latitude, longitude).
BOROUGH_POINTS = {
    "manhattan": (40.7831, -73.9712),
    "brooklyn": (40.6782, -73.9442),
    "queens": (40.7282, -73.7949),
    "bronx": (40.8448, -73.8648),
    "staten_island": (40.5795, -74.1502),
}


class WeatherResponseError(Exception):
    pass


def build_params(latitude, longitude, start_date, end_date):
    '''Query parameters for one point and an inclusive date range (YYYY-MM-DD).'''
    return {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "GMT",
    }


def validate_response(payload):
    '''
    Check that the response holds one value per hour for every variable.

    A list shorter or longer than `time` would shift every later hour
    when Silver zips the lists together, so it fails the run instead.
    '''
    if payload.get("error"):
        raise WeatherResponseError(f"API error: {payload.get('reason')}")

    hourly = payload.get("hourly")
    if not hourly or "time" not in hourly:
        raise WeatherResponseError("Response has no hourly time list")

    expected = len(hourly["time"])
    if expected == 0:
        raise WeatherResponseError("Response has no hours")

    for variable in HOURLY_VARIABLES:
        if variable not in hourly:
            raise WeatherResponseError(f"Response is missing {variable}")
        if len(hourly[variable]) != expected:
            raise WeatherResponseError(
                f"{variable} has {len(hourly[variable])} values "
                f"but time has {expected}"
            )


def fetch_weather(latitude, longitude, start_date, end_date, session=None):
    '''
    Fetch hourly weather for one point and return the API response unchanged.

    Uses the ingestion retry session: up to 3 retries with backoff on
    429 and 5xx responses. A 400 (such as an end date in the future)
    is raised straight away.
    '''
    session = session or create_session()

    response = session.get(
        ARCHIVE_URL,
        params=build_params(latitude, longitude, start_date, end_date),
        timeout=60,
    )

    # Open-Meteo puts the reason for a 400 in the body. Surface it.
    if response.status_code == 400:
        raise WeatherResponseError(
            f"API rejected the request: {response.text[:300]}"
        )
    response.raise_for_status()

    payload = response.json()
    validate_response(payload)
    return payload
