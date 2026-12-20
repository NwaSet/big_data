import logging
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

import pendulum # Library to manipule date
from airflow.sdk import Param, dag, task, task_group


SOURCE_URL = "https://fr.ftp.opendatasoft.com/infrabel/PunctualityHistory"
OUTPUT_DIR = Path("/data/bronze/infrabel")
MONTH_PATTERN = r"^[0-9]{4}-(0[1-9]|1[0-2])$"
logger = logging.getLogger(__name__)


@dag(
    schedule=None,
    catchup=False,
    description="Download monthly Infrabel records and clean each month into Parquet with Spark.",
    params={
        "start_month": Param("2021-01", type="string", pattern=MONTH_PATTERN),
        "end_month": Param("2021-01", type="string", pattern=MONTH_PATTERN),
    },
)
def infrabel_history():
    @task
    def list_months(params):
        """Generate list of month to dl"""
        month = pendulum.parse(f"{params['start_month']}-01")
        end = pendulum.parse(f"{params['end_month']}-01")
        if month > end:
            raise ValueError("The end month must be on or after the start month.")

        months = []
        while month <= end:
            months.append(month.format("YYYY-MM"))
            month = month.add(months=1)
        return months

    @task(retries=2, max_active_tis_per_dag=2)
    def download_month(month):
        """ Download one month of the list"""

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        destination = OUTPUT_DIR / f"{month}.csv"

        # Verification of the CSV, use the old one if already exist
        if destination.is_file() and destination.stat().st_size > 0: 
            logger.info("Using existing file %s", destination)
            return str(destination)
        # infrabel use yearmonth (202101) in the name of the file
        file_name = f"Data_raw_punctuality_{month.replace('-', '')}.csv"
        url = f"{SOURCE_URL}/{file_name}"
        logger.info("Downloading %s", url)

        # Publish the CSV only after the download and checks have succeeded.
        with TemporaryDirectory(dir=OUTPUT_DIR) as temporary_dir:
            partial = Path(temporary_dir) / file_name
            with urlopen(url, timeout=120) as response, partial.open("wb") as target:
                shutil.copyfileobj(response, target, length=1024 * 1024 * 16) # limit the mo dl 1024*1024==1mo
                expected_size = response.headers.get("Content-Length")
                if expected_size is not None and target.tell() != int(expected_size):
                    raise ValueError(f"Incomplete download for {month}")

            with partial.open("rb") as source:
                header = source.readline(8192).upper()
                if b"TRAIN_NO" not in header or not source.readline(8192).strip():
                    raise ValueError(f"Unexpected or empty Infrabel CSV for {month}")
            partial.replace(destination)

        logger.info("Saved %s", destination)
        return str(destination)

    @task(retries=1, max_active_tis_per_dag=1)
    def clean_month(csv_path):
        subprocess.run(["spark-submit", "--master", "local[2]", "/job/infrabel.py", csv_path], check=True)

    @task_group(prefix_group_id=False)
    def process_month(month):
        clean_month(download_month(month))

    process_month.expand(month=list_months())


infrabel_history()
