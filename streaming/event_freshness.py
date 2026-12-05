from datetime import datetime, timezone, timedelta

# Freshness thresholds, set from the latency profiled in Athena (Nov 2026):
# NYC DOT traffic arrives 95-114 minutes after it's observed, and
# Open-Meteo weather 11-13 minutes after.
MAX_EVENT_AGE = {
    "traffic": timedelta(hours=3),
    "weather": timedelta(minutes=45),
}

FUTURE_TOLERANCE = timedelta(minutes=5)

def is_event_fresh(event, now=None):
    # Get the current UTC time.
    if now is None:
        now = datetime.now(timezone.utc)

    # Parse the source observation timestamp.
    observed_at = datetime.fromisoformat(
        event["observed_at"].replace("Z", "+00:00")
    )

    # Calculate the observation's age
    age = now - observed_at
    # Determine the allowed age for this event type.
    max_age = MAX_EVENT_AGE[event["event_type"]]

    return (
        -FUTURE_TOLERANCE <= age <= max_age
    )