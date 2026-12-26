import pandas as pd

# 1. Load the historical taxi dataset
df = pd.read_parquet(
    "data/raw/yellow_tripdata_2025-01.parquet"
)

# 2. Dataset dimensions
print("\n===== DATASET SHAPE =====")
print("Number of trips:", df.shape[0])
print("Number of columns:", df.shape[1])

# 3. Display column names
print("\n===== COLUMNS =====")
print(df.columns.tolist())

# 4. Display first five trips
print("\n===== FIRST 5 TRIPS =====")
print(df.head().to_string())

# 5. Display data types
print("\n===== DATA TYPES =====")
print(df.dtypes)

# 6. Check missing values
print("\n===== MISSING VALUES =====")
print(df.isnull().sum())