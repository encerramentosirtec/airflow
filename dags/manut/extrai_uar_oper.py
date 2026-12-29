"""
Baixa os relatórios MATERIAL UAR ATIVO e MATERIAL UAR ATUALIZADO do GSE.Oper pelo acesso remoto
da Coelba e substitui os arquivos uar_ativo.txt e uar_atualizado.txt na pasta "uar" do Drive.
A DAG atualiza_uar (a cada minuto) percebe os arquivos novos e atualiza a BASE_UAR.

Cada execução pede uma aprovação no app da Microsoft: o número chega no Telegram.
"""
import os
import sys
from datetime import datetime

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

PATH = os.getenv('AIRFLOW_HOME')
sys.path.insert(0, PATH)

from src.oper_uar import extrair_uar_oper, enviar_uar_drive

default_args = {
    'depends_on_past': False,
    'owner': 'heli',
    'retries': 2,                 # nova tentativa = nova aprovação no app; melhor avisar e rodar na mão
}

with DAG(
    dag_id='extrai_uar_oper',
    tags=['manut', 'remoto'],
    schedule='10 7,12 * * 1-5',      # dias úteis 07:47, horário em que dá para aprovar no app
    default_args=default_args,
    start_date=datetime(2026, 12, 23, tzinfo=pendulum.timezone("America/Sao_Paulo")),
    max_active_runs=1,
    catchup=False,
) as dag:

    extrair = PythonOperator(
        task_id='extrair_uar_oper',
        python_callable=extrair_uar_oper,
        execution_timeout=pendulum.duration(minutes=40),
    )

    enviar = PythonOperator(
        task_id='enviar_drive',
        python_callable=enviar_uar_drive,
        execution_timeout=pendulum.duration(minutes=5),
        retries=2,
        retry_delay=pendulum.duration(seconds=30),
    )

    extrair >> enviar
