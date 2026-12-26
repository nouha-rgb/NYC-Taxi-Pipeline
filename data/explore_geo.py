import pandas as pd
import geopandas as gpd
from pathlib import Path

# 1. Load the taxi zone lookup table
zones_lookup = pd.read_csv(
    "data/geo/taxi_zone_lookup.csv"
)

print("\n===== TAXI ZONE LOOKUP =====")
print("Shape:", zones_lookup.shape)
print(zones_lookup.head(10).to_string(index=False))

# 2. Find and load the geographical shapefile
shapefile = next(
    Path("data/geo/taxi_zones").rglob("*.shp")
)

zones_geo = gpd.read_file(shapefile)

# 3. Explore geographical data
print("\n===== GEOGRAPHICAL ZONES =====")
print("Shape:", zones_geo.shape)
print("Columns:", zones_geo.columns.tolist())

print("\n===== FIRST 5 ZONES =====")
print(zones_geo.head())

# 4. Coordinate reference system
print("\n===== COORDINATE SYSTEM =====")
print(zones_geo.crs)

# 5. Geometry types
print("\n===== GEOMETRY TYPES =====")
print(zones_geo.geom_type.value_counts())

# 6. Identify the first trip's zones
print("\n===== FIRST TRIP LOCATIONS =====")
print(
    zones_lookup[
        zones_lookup["LocationID"].isin([186, 79])
    ]
)