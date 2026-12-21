'''
Shared settings for the collision ingestion pipeline: the NYC Open Data
API endpoint, batch size, time limits, the lookback window for late
records and how many attempts a run gets to catch up.
'''

API_URL ="https://data.cityofnewyork.us/resource/h9gi-nx95.json"

# Number of records requested per API call.
BATCH_SIZE = 100

# Records per API call for backfills. Each call takes a few seconds
# whatever its size, so a month of history needs bigger pages to fit in
# one Lambda run. Daily ingestion keeps BATCH_SIZE.
BACKFILL_BATCH_SIZE = 1000

# Maximum time spent ingesting during one Lambda execution.
MAX_INGESTION_SECONDS = 240

# Days before the watermark that each run re-fetches for late-arriving records.
LOOKBACK_DAYS = 14

# Most Lambda invocations one Step Functions execution makes to catch up.
MAX_INGESTION_ATTEMPTS = 5
