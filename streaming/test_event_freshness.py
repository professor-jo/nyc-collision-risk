
from datetime import datetime, timezone, timedelta

from event_freshness import is_event_fresh


now = datetime.now(timezone.utc)

# A recent weather observation should pass.
recent_event = {
    "event_type": "weather",
    "observed_at": (
        now - timedelta(minutes=10)
    ).isoformat(),
}

# An old traffic observation should fail.
stale_event = {
    "event_type": "traffic",
    "observed_at": (
        now - timedelta(hours=2)
    ).isoformat(),
}

assert is_event_fresh(recent_event, now)
assert not is_event_fresh(stale_event, now)

print("All freshness tests passed!")
