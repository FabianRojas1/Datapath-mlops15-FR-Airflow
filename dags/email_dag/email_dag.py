from datetime import datetime, timedelta
from airflow.decorators import dag
from airflow.utils.email import send_email
import sys
import os

# Add the parent directory to the PYTHONPATH
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.add_task import task_training_model
from common.add_task import task_predict_model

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


default_args = {
    'owner': 'datapath',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'email_on_success': True,
    'email_on_failure': True,
    'email_on_retry': False,
    'on_success_callback': success_email,
    'on_failure_callback': failure_email,
}


@dag(
    dag_id="email_dag",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    on_failure_callback=failure_email,
    on_success_callback=success_email,
)
def mydag():
    task_training_model()
    task_predict_model()


email_dag = mydag()

