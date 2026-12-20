import os
import subprocess
import sys
from datetime import timedelta

from airflow.sdk import Param, dag, task

""" Run the train for the prediction model"""

def run_job(command):
    subprocess.run(
        [sys.executable, "/job/delay_model.py", command],
        env={**os.environ, "OMP_NUM_THREADS": "3", "OPENBLAS_NUM_THREADS": "1"},
        check=True,
    )


@dag(
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"retrain": Param(True, type="boolean", description="Train a new model before prediction.")},
)
def arrival_delay():
    @task
    def train_and_evaluate(params):
        if params["retrain"]:
            run_job("train")

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def predict_next_arrivals():
        run_job("predict")

    train_and_evaluate() >> predict_next_arrivals()


arrival_delay()
