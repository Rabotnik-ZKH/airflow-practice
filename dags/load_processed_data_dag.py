import logging
import pandas as pd

from datetime import datetime
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.sdk import Asset, dag, task

logger = logging.getLogger("airflow.task")

# Airflow 3 name for a Dataset. The same URI must be an outlet of the
# last task in process_data_dag before an update can trigger this DAG.
processed_reviews = Asset("processed_tiktok_reviews")
PROCESSED_REVIEWS_PATH = "/opt/airflow/input/processed/tiktok_reviews.csv"


def _documents(df: pd.DataFrame) -> list[dict]:
    df = df.copy()
    df["rating"] = pd.to_numeric(df["score"], errors="coerce")
    df = df.drop(columns=["score"])
    df["created_date"] = pd.to_datetime(df["created_date"], errors="coerce")
    # Blank cells come back as NaN. Keep content a string so $strLenCP can run.
    df["content"] = df["content"].fillna("-")

    documents: list[dict] = []
    for record in df.to_dict(orient="records"):
        document = {}
        for key, value in record.items():
            if isinstance(value, pd.Timestamp):
                document[key] = None if pd.isna(value) else value.to_pydatetime()
            elif value is None or (not isinstance(value, (str, bytes)) and pd.isna(value)):
                document[key] = None
            elif hasattr(value, "item"):
                document[key] = value.item()
            else:
                document[key] = value
        documents.append(document)
    return documents


@dag(
    schedule=[processed_reviews],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["demo"],
)
def load_processed_data():
    @task
    def load_to_mongo():
        df = pd.read_csv(PROCESSED_REVIEWS_PATH)
        documents = _documents(df)
        hook = MongoHook(mongo_conn_id="mongo_default")
        deleted = hook.delete_many(
            mongo_collection="reviews",
            filter_doc={},
            mongo_db="tiktok",
        )
        logger.info(f"Cleared {deleted.deleted_count} existing reviews")
        for start in range(0, len(documents), 5000):
            hook.insert_many(
                mongo_collection="reviews",
                docs=documents[start : start + 5000],
                mongo_db="tiktok",
            )
        logger.info(f"Loaded {len(documents)} rows into tiktok.reviews")

    load_to_mongo()


load_processed_data()
