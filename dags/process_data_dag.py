import logging
import re
import unicodedata
import pandas as pd

from datetime import datetime
from airflow.sdk import dag, task, task_group
from pathlib import Path
from airflow.sdk.bases.sensor import PokeReturnValue

from pipeline_constants import (
    PROCESS_DATA_CSV_READ_CHUNK_SIZE,
    PROCESSED_REVIEWS_PATH,
    WAIT_FOR_FILE_SENSOR_POKE_INTERVAL_SECONDS,
    WAIT_FOR_FILE_SENSOR_TIMEOUT_SECONDS,
    processed_reviews,
)


logger = logging.getLogger("airflow.task")


def _write_processed(df: pd.DataFrame) -> str:
    PROCESSED_REVIEWS_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(PROCESSED_REVIEWS_PATH, index=False)
    logger.info(f"Wrote {len(df)} rows to {PROCESSED_REVIEWS_PATH}")
    return str(PROCESSED_REVIEWS_PATH)


def _write_chunk(df: pd.DataFrame, path: Path, first_chunk: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(
        path,
        index=False,
        mode="w" if first_chunk else "a",
        header=first_chunk,
    )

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
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["demo"],
)
def process_data_dag():

    @task.sensor(
        poke_interval=WAIT_FOR_FILE_SENSOR_POKE_INTERVAL_SECONDS,
        timeout=WAIT_FOR_FILE_SENSOR_TIMEOUT_SECONDS,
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
        return "process_data.remove_unnecessary_characters"

    @task.bash
    def log_empty_file() -> str:
        return 'echo "The file is empty"'

    @task_group(group_id="process_data")
    def process_data_group(file_path: str):
        @task
        def remove_unnecessary_characters(source_path: str) -> str:
            first_chunk = True
            rows_written = 0
            for chunk in pd.read_csv(source_path, chunksize=PROCESS_DATA_CSV_READ_CHUNK_SIZE):
                chunk["content"] = chunk["content"].map(_strip_to_text_and_punctuation)
                _write_chunk(chunk, PROCESSED_REVIEWS_PATH, first_chunk)
                rows_written += len(chunk)
                first_chunk = False
            logger.info(
                "Removed unnecessary characters from the content column; wrote %s rows",
                rows_written,
            )
            return str(PROCESSED_REVIEWS_PATH)

        @task
        def replace_null_with_dash(source_path: str) -> str:
            logger.info(f"Replacing null and empty values in {source_path}")
            source = Path(source_path)
            temp_path = source.with_suffix(".tmp.csv")
            first_chunk = True
            rows_written = 0
            try:
                for chunk in pd.read_csv(source, chunksize=PROCESS_DATA_CSV_READ_CHUNK_SIZE):
                    chunk = chunk.replace("null", pd.NA)
                    chunk = chunk.replace(r"^\s*$", pd.NA, regex=True)
                    chunk = chunk.fillna("-")
                    _write_chunk(chunk, temp_path, first_chunk)
                    rows_written += len(chunk)
                    first_chunk = False
                temp_path.replace(source)
            finally:
                if temp_path.exists():
                    temp_path.unlink()
            logger.info("Wrote %s rows to %s", rows_written, source)
            return str(source)

        @task(outlets=[processed_reviews])
        def sort_data_by_created_date(source_path: str) -> str:
            df = pd.read_csv(source_path)
            if "at" in df.columns:
                df = df.rename(columns={"at": "created_date"})
            logger.info("Sorting by created_date, newest first")
            return _write_processed(df.sort_values(by="created_date", ascending=False))

        cleaned = remove_unnecessary_characters(file_path)
        replaced = replace_null_with_dash(cleaned)
        sort_data_by_created_date(replaced)

    source_path = wait_for_file()
    chosen = branch(source_path)
    empty_log = log_empty_file()
    process_group = process_data_group(source_path)
    source_path >> chosen >> [empty_log, process_group]


process_data_dag()
