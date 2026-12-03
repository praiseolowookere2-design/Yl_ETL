import json
import logging
from datetime import date

logger = logging.getLogger(__name__)

DATA_DIR = "/opt/airflow/data"


def load_data(file_date=None):
    file_date = file_date or date.today()
    file_path = f"{DATA_DIR}/video_data_{file_date}.json"

    try:
        logger.info("Processing file: %s", file_path)

        with open(file_path, "r", encoding="utf-8") as raw_data:
            data = json.load(raw_data)

        return data

    except FileNotFoundError:
        logger.error("File not found: %s", file_path)
        raise

    except json.JSONDecodeError:
        logger.error("Invalid JSON in file: %s", file_path)
        raise