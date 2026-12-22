from pathlib import Path

from airflow.sdk import Asset

# Airflow 3 name for a Dataset. The same URI must be an outlet of the
# last task in process_data_dag before an update can trigger the load DAG.
processed_reviews = Asset("processed_tiktok_reviews")
PROCESSED_REVIEWS_PATH = Path("/opt/airflow/input/processed/tiktok_reviews.csv")
