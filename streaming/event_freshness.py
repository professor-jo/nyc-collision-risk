from datetime import datetime, timezone, timedelta

# Initial freshness thresholds (adjust after profiling API later latency)
MAX_EVENT_AGE = {
    "traffic": timedelta(minutes=30),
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