import pandas as pd
import geopandas as gpd
from pathlib import Path

# Load geographical data
shapefile = next(
    Path("data/geo/taxi_zones").rglob("*.shp")
)

zones = gpd.read_file(shapefile)

lookup = pd.read_csv(
    "data/geo/taxi_zone_lookup.csv"
)

# Identify IDs without geographical boundaries
missing_ids = set(lookup["LocationID"]) - set(zones["LocationID"])

print("IDs without geometry:", sorted(missing_ids))

# Combine geometries belonging to the same zone ID
zones = zones[["LocationID", "geometry"]].dissolve(
    by="LocationID"
).reset_index()

# Calculate representative points in the projected CRS
points = zones.geometry.representative_point()

# Convert representative points to WGS 84
points = points.to_crs(epsg=4326)

# Convert polygons to WGS 84
zones = zones.to_crs(epsg=4326)

# Extract longitude and latitude
zones["longitude"] = points.x
zones["latitude"] = points.y

# Save geographical boundaries
zones.to_file(
    "data/geo/taxi_zones_wgs84.geojson",
    driver="GeoJSON"
)

# Save zone coordinates
zones[["LocationID", "longitude", "latitude"]].to_csv(
    "data/geo/zone_coordinates.csv",
    index=False
)

print("\n===== NEW COORDINATE SYSTEM =====")
print(zones.crs)

print("\n===== ZONE COORDINATES =====")
print(
    zones[["LocationID", "longitude", "latitude"]].head(10)
)

print("\nGeographical preparation completed!")