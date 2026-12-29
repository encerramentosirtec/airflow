"""
Baixa do GSE as pesquisas de projetos (Intervenção de Emergência (Filho) e Correção Cadastral, abertas
desde 01/01/2023) pelo acesso remoto da Coelba e substitui prj.csv e correcoes.csv na pasta "prj" do Drive.
A DAG atualizar_prj (a cada minuto) percebe os arquivos novos e atualiza as bases.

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

from src.gse_prj import extrair_prj_gse, enviar_prj_drive

default_args = {
    'depends_on_past': False,
    'owner': 'heli',
    'retries': 0,                 # nova tentativa = nova aprovação no app; melhor avisar e rodar na mão
}

with DAG(
    dag_id='extrai_prj_gse',
    tags=['manut', 'remoto'],
    schedule=None,                # só manual até validar
    default_args=default_args,
    start_date=datetime(2026, 12, 29, tzinfo=pendulum.timezone("America/Sao_Paulo")),
    max_active_runs=1,
    catchup=False,
) as dag:

    extrair = PythonOperator(
        task_id='extrair_prj_gse',
        python_callable=extrair_prj_gse,
        execution_timeout=pendulum.duration(minutes=110),   # inclui esperar a extração do Oper terminar
    )

    enviar = PythonOperator(
        task_id='enviar_drive',
        python_callable=enviar_prj_drive,
        execution_timeout=pendulum.duration(minutes=10),
        retries=2,
        retry_delay=pendulum.duration(seconds=30),
    )

    extrair >> enviar
