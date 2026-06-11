import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta
from dotenv import load_dotenv
from google.cloud import storage
import os
import io

# Load env variables
load_dotenv()
PROJECT_ID  = os.getenv("GCP_PROJECT_ID")
BUCKET_NAME = os.getenv("GCS_BUCKET_NAME")

# Config
NUM_RECORDS = 10000
DATE        = datetime.today().strftime("%Y-%m-%d")   # e.g. 2024-01-15
GCS_PATH    = f"bronze/sales/date={DATE}/sales_{DATE}.csv"

# Reference Data
CATEGORIES = ["Electronics", "Clothing", "Grocery", "Furniture", "Sports"]

PRODUCTS = {
    "Electronics" : ["iPhone 15", "Samsung TV", "Sony Headphones", "Dell Laptop", "iPad Pro"],
    "Clothing"    : ["Nike Shirt", "Levi Jeans", "Adidas Jacket", "Zara Dress", "Puma Shoes"],
    "Grocery"     : ["Olive Oil", "Basmati Rice", "Almonds", "Green Tea", "Protein Bar"],
    "Furniture"   : ["Office Chair", "Standing Desk", "Bookshelf", "Sofa Set", "Bed Frame"],
    "Sports"      : ["Cricket Bat", "Football", "Yoga Mat", "Dumbbells", "Badminton Kit"],
}

REGIONS = ["Mumbai", "Delhi", "Bangalore", "Chennai", "Hyderabad", "Pune", "Kolkata"]

# Generate Data
def generate_sales_data(num_records: int, date_str: str) -> pd.DataFrame:

    random.seed(42)
    np.random.seed(42)

    records = []

    for i in range(1, num_records + 1):
        category    = random.choice(CATEGORIES)
        product     = random.choice(PRODUCTS[category])
        quantity    = random.randint(1, 20)
        unit_price  = round(random.uniform(50, 5000), 2)

        # Inject ~3% bad rows intentionally to test Silver cleaning
        if random.random() < 0.03:
            quantity   = random.choice([-1, 0, None])   # bad quantity
            unit_price = random.choice([-99, None])      # bad price

        records.append({
            "order_id"   : f"ORD-{date_str}-{i:06d}",
            "customer_id": f"CUST-{random.randint(1000, 9999)}",
            "product_name": product,
            "category"   : category,
            "quantity"   : quantity,
            "unit_price" : unit_price,
            "order_date" : date_str,
            "region"     : random.choice(REGIONS),
        })

    return pd.DataFrame(records)


# Upload to GCS
def upload_to_gcs(df: pd.DataFrame, bucket_name: str, gcs_path: str):

    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(bucket_name)
    blob   = bucket.blob(gcs_path)

    # Write df to in-memory buffer, upload directly — no local file needed
    buffer = io.StringIO()
    df.to_csv(buffer, index=False)
    buffer.seek(0)

    blob.upload_from_string(buffer.getvalue(), content_type="text/csv")
    print(f"Uploaded {len(df)} records to gs://{bucket_name}/{gcs_path}")


# Main
if __name__ == "__main__":

    print(f"Generating sales data for date: {DATE}")
    df = generate_sales_data(NUM_RECORDS, DATE)

    print(f"Sample data:")
    print(df.head(3))
    print(f"\nTotal records generated : {len(df)}")
    print(f"💀 Bad rows injected        : {df['quantity'].isna().sum() + (df['quantity'] < 0).sum()} approx")

    print(f"\nUploading to GCS Bronze...")
    upload_to_gcs(df, BUCKET_NAME, GCS_PATH)