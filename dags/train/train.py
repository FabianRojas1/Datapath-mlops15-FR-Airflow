from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.utils.email import send_email

import sys
import os

PATH_COMMON = '../'
sys.path.append(PATH_COMMON)

from common.add_task import task_training_model

def success_email(context):
    task_instance = context.get('task_instance')
    task_status = 'Success'
    subject = f'Airflow Task {task_instance.task_id} {task_status}'
    body = (
        f'The task {task_instance.task_id} has completed with status: {task_status}\n\n'
        f'The task execution date is {context.get("execution_date")}\n'
        f'Log URL: {task_instance.log_url}\n\n'
    )
    to_email = 'fr.beltran94@gmail.com'
    send_email(to=to_email, subject=subject, html_content=body)

def failure_email(context):
    task_instance = context.get('task_instance')
    task_status = 'Failed'
    subject = f'Airflow Task {task_instance.task_id} {task_status}'
    body = (
        f'The task {task_instance.task_id} has completed with status: {task_status}\n\n'
        f'The task execution date is {context.get("execution_date")}\n'
        f'Log URL: {task_instance.log_url}\n\n'
    )
    to_email = 'fr.beltran94@gmail.com'
    send_email(to=to_email, subject=subject, html_content=body)

@dag(
    dag_id="train_model",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    on_success_callback=success_email,
    on_failure_callback=failure_email
)
def mydag():
    task_training_model()

first_dag = mydag()
