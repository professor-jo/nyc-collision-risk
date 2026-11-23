'''
Manual check of watermark.py against the real DynamoDB table.

1. Saves a watermark 5 minutes in the past and reads it back.
2. Checks that an older timestamp is rejected.
3. Checks that a newer timestamp is accepted and saved.

Run with WATERMARK_TABLE set and AWS credentials active.
Note: it writes to the real table, so it changes the live watermark.
'''

from datetime import datetime, timedelta, timezone

from watermark import get_watermark, update_watermark


now = datetime.now(timezone.utc)

# Save a watermark slightly in the past.
first_timestamp = now - timedelta(minutes=5)

assert update_watermark(first_timestamp) is True

saved = get_watermark()
assert saved == first_timestamp

print("Initial watermark write passed!")

# An older timestamp must be rejected.
older_timestamp = now - timedelta(minutes=10)

assert update_watermark(older_timestamp) is False

print("Backward update prevention passed!")

# A newer timestamp should be accepted.
newer_timestamp = now

assert update_watermark(newer_timestamp) is True

assert get_watermark() == newer_timestamp

print("Forward watermark update passed!")

