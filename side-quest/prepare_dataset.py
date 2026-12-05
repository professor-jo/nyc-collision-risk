'''
Builds the reduced dataset used by nyc-crash-factors.ipynb.

Run locally, outside the submitted notebook:
    python prepare_dataset.py

Reads Motor_Vehicle_Collisions_-_Crashes_20261119.csv (all 29 columns, ~22 MB), keeps every row but only
the 13 columns the analysis needs, and writes nyc_collisions_2025.csv
(~11.7 MB) so the submission stays under the 20 MB limit.
'''

import pandas as pd

columns = [
    "COLLISION_ID", "CRASH DATE", "CRASH TIME", "BOROUGH",
    "LATITUDE", "LONGITUDE", "NUMBER OF PERSONS INJURED",
    "NUMBER OF PERSONS KILLED", "NUMBER OF PEDESTRIANS INJURED",
    "NUMBER OF CYCLIST INJURED", "CONTRIBUTING FACTOR VEHICLE 1",
    "CONTRIBUTING FACTOR VEHICLE 2", "VEHICLE TYPE CODE 1",
]

df = pd.read_csv("Motor_Vehicle_Collisions_-_Crashes_20261119.csv", usecols=columns)
df[columns].to_csv("nyc_collisions_2025.csv", index=False)
print(f"Wrote nyc_collisions_2025.csv: {len(df):,} rows x {len(columns)} columns")
