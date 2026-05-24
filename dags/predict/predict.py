from datetime import datetime, timedelta
from airflow.decorators import dag, task    

import sys
import os

# Add the parent directory to the PYTHONPATH
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.add_task import task_predict_model


@dag(
    dag_id="predict_model",
    start_date=datetime(2024, 1, 1),
    schedule=None
)
def mydag():
    task_predict_model()

first_dag = mydag()
