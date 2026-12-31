from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from pendulum import timezone


def rodar():
    from src.bot_whatsapp import BotWhatsapp
    BotWhatsapp().run_bot()


# Cada execução atende por 50 min e termina; a do minuto seguinte continua de onde parou.
with DAG('bot-whatsapp',
        default_args = {'owner': 'heli', 'retries': 0},
        start_date=datetime(2026, 12, 1, tzinfo=timezone("America/Sao_Paulo")),
        schedule = '* * * * *',
        max_active_runs = 1,
        tags = ['manut', 'whatsapp', 'aux'],
        catchup = False) as dag:

    PythonOperator(task_id='run_bot', python_callable=rodar)
