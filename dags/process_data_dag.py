import logging
import re
import unicodedata
import pandas as pd

from datetime import datetime
from airflow.sdk import Asset, dag, task, task_group
from pathlib import Path
from airflow.sdk.bases.sensor import PokeReturnValue


logger = logging.getLogger("airflow.task")

processed_reviews = Asset("processed_tiktok_reviews")
PROCESSED_REVIEWS_PATH = Path("/opt/airflow/input/processed/tiktok_reviews.csv")


def _write_processed(df: pd.DataFrame) -> str:
    PROCESSED_REVIEWS_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(PROCESSED_REVIEWS_PATH, index=False)
    logger.info(f"Wrote {len(df)} rows to {PROCESSED_REVIEWS_PATH}")
    return str(PROCESSED_REVIEWS_PATH)

# Letters, numbers, punctuation, and separators. Emoji and other symbols are dropped.
_TEXT_CATEGORIES = {"L", "N", "P", "Z"}


def _strip_to_text_and_punctuation(value: object) -> object:
    if not isinstance(value, str):
        return value
    kept: list[str] = []
    for char in unicodedata.normalize("NFC", value):
        if char.isspace():
            kept.append(" ")
        elif unicodedata.category(char)[0] in _TEXT_CATEGORIES:
            kept.append(char)
    return re.sub(r" {2,}", " ", "".join(kept)).strip()


def _file_has_rows(file_path: str) -> bool:
    try:
        df = pd.read_csv(file_path, nrows=1)
    except pd.errors.EmptyDataError:
        return False
    return not df.empty


@dag(
    schedule="@daily",          # Use None to run only when triggered manually
    start_date=datetime(2026, 1, 1),
    catchup=False,              # Don't run missed past dates automatically
    tags=["demo"],
)
def process_data_dag():

    @task.sensor(
        poke_interval=10,
        timeout=300,
        mode="poke",
    )
    def wait_for_file() -> PokeReturnValue:
        file_path = Path("/opt/airflow/input/tiktok_google_play_reviews.csv")
        logger.info(f"Waiting for file to exist: {file_path}")
        if file_path.exists():
            return PokeReturnValue(is_done=True, xcom_value=str(file_path))
        logger.info(f"File does not exist: {file_path}")
        return PokeReturnValue(is_done=False)

    @task.branch(task_id="branch")
    def branch(file_path: str) -> str:
        logger.info(f"Checking data in {file_path}")
        if not _file_has_rows(file_path):
            logger.error("File is empty")
            return "log_empty_file"
        logger.info("File contains data")
        return "process_data.replace_null_with_dash"

    @task.bash
    def log_empty_file() -> str:
        return 'echo "The file is empty"'

    @task_group(group_id="process_data")
    def process_data_group(file_path: str):
        @task
        def replace_null_with_dash(source_path: str) -> str:
            logger.info(f"Replacing null values in {source_path}")
            df = pd.read_csv(source_path)
            df = df.replace("null", pd.NA).fillna("-")
            return _write_processed(df)

        @task
        def sort_data_by_created_date(source_path: str) -> str:
            df = pd.read_csv(source_path)
            if "at" in df.columns:
                df = df.rename(columns={"at": "created_date"})
            logger.info("Sorting by created_date, newest first")
            return _write_processed(df.sort_values(by="created_date", ascending=False))

        @task(outlets=[processed_reviews])
        def remove_unnecessary_characters(source_path: str) -> str:
            df = pd.read_csv(source_path)
            df["content"] = df["content"].map(_strip_to_text_and_punctuation)
            logger.info("Removed unnecessary characters from the content column")
            return _write_processed(df)

        replaced = replace_null_with_dash(file_path)
        sorted_data = sort_data_by_created_date(replaced)
        remove_unnecessary_characters(sorted_data)

    source_path = wait_for_file()
    chosen = branch(source_path)
    empty_log = log_empty_file()
    process_group = process_data_group(source_path)
    source_path >> chosen >> [empty_log, process_group]


process_data_dag()
