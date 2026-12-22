import logging
import pandas as pd

from datetime import datetime
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.sdk import dag, task

from pipeline_constants import (
    LOAD_PROCESSED_DATA_MONGO_INSERT_BATCH_SIZE,
    PROCESSED_REVIEWS_PATH,
    processed_reviews,
)

logger = logging.getLogger("airflow.task")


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
        for start in range(0, len(documents), LOAD_PROCESSED_DATA_MONGO_INSERT_BATCH_SIZE):
            hook.insert_many(
                mongo_collection="reviews",
                docs=documents[start : start + LOAD_PROCESSED_DATA_MONGO_INSERT_BATCH_SIZE],
                mongo_db="tiktok",
            )
        logger.info(f"Loaded {len(documents)} rows into tiktok.reviews")

    load_to_mongo()


load_processed_data()
