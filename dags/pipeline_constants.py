from pathlib import Path

from airflow.sdk import Asset

# Airflow 3 name for a Dataset. The same URI must be an outlet of the
# last task in process_data_dag before an update can trigger the load DAG.
processed_reviews = Asset("processed_tiktok_reviews")
PROCESSED_REVIEWS_PATH = Path("/opt/airflow/input/processed/tiktok_reviews.csv")

PROCESS_DATA_CSV_READ_CHUNK_SIZE = 50_000
LOAD_PROCESSED_DATA_MONGO_INSERT_BATCH_SIZE = 5_000
WAIT_FOR_FILE_SENSOR_POKE_INTERVAL_SECONDS = 10
WAIT_FOR_FILE_SENSOR_TIMEOUT_SECONDS = 60 * 60
