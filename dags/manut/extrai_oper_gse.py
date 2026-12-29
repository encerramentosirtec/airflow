"""
Extrações do Oper e do GSE na mesma sessão remota da Coelba, uma depois da outra:
  1. login_remoto: abre a sessão. Pede uma aprovação no app da Microsoft: o número chega no Telegram
  2. UAR (Oper): uar_ativo.txt e uar_atualizado.txt -> pasta "uar" do Drive (a DAG atualiza_uar lê de lá)
  3. Pagamento Turma (Oper): atendimentos do mês, OESTE e SUDOESTE -> downloads/oper_pagamento,
     e as OCs novas da Sirtec entram nas planilhas de postagem das bases (aba Ocorrências)
  4. Projetos (GSE): prj.csv e correcoes.csv -> pasta "prj" do Drive (a DAG atualizar_prj lê de lá)
  5. fechar_remoto: logoff, mesmo se alguma extração falhar

Se uma extração falhar, as outras rodam mesmo assim, menos quando a falha é de usuário ou senha.
Só há outra aprovação se a sessão cair ou travar no caminho.
"""
import os
import sys
from datetime import datetime

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

PATH = os.getenv('AIRFLOW_HOME')
sys.path.insert(0, PATH)

from src.acesso_remoto import fechar_remoto, login_remoto
from src.gse_prj import enviar_prj_drive, extrair_prj_gse
from src.ocs_manut import atualizar_planilhas_ocs
from src.oper_uar import enviar_uar_drive, extrair_pagamento_oper, extrair_uar_oper

default_args = {
    'depends_on_past': False,
    'owner': 'heli',
    'retries': 2,                 # 3 tentativas
    'retry_delay': pendulum.duration(minutes=1),      # curto, para a sessão remota não ficar parada
}

with DAG(
    dag_id='extrai_oper_gse',
    tags=['manut', 'remoto'],
    schedule='10 7,12 * * 1-5',      # dias úteis 07:10 e 12:10, horários em que dá para aprovar no app
    default_args=default_args,
    start_date=datetime(2026, 12, 23, tzinfo=pendulum.timezone("America/Sao_Paulo")),
    max_active_runs=1,
    catchup=False,
) as dag:

    login = PythonOperator(
        task_id='login_remoto',
        python_callable=login_remoto,
        execution_timeout=pendulum.duration(minutes=45),     # inclui esperar outra DAG soltar o portal
    )

    extrair_uar = PythonOperator(
        task_id='extrair_uar_oper',
        python_callable=extrair_uar_oper,
        execution_timeout=pendulum.duration(minutes=40),
    )

    enviar_uar = PythonOperator(
        task_id='enviar_uar_drive',
        python_callable=enviar_uar_drive,
        execution_timeout=pendulum.duration(minutes=5),
        retry_delay=pendulum.duration(seconds=30),
    )

    extrair_pagamento = PythonOperator(
        task_id='extrair_pagamento_oper',
        python_callable=extrair_pagamento_oper,
        trigger_rule='all_done',         # roda mesmo se a anterior falhar
        execution_timeout=pendulum.duration(minutes=65),
    )

    atualizar_ocs = PythonOperator(
        task_id='atualizar_planilhas_ocs',
        python_callable=atualizar_planilhas_ocs,
        execution_timeout=pendulum.duration(minutes=15),
    )

    extrair_prj = PythonOperator(
        task_id='extrair_prj_gse',
        python_callable=extrair_prj_gse,
        trigger_rule='all_done',
        execution_timeout=pendulum.duration(minutes=110),
    )

    enviar_prj = PythonOperator(
        task_id='enviar_prj_drive',
        python_callable=enviar_prj_drive,
        execution_timeout=pendulum.duration(minutes=10),
        retry_delay=pendulum.duration(seconds=30),
    )

    fechar = PythonOperator(
        task_id='fechar_remoto',
        python_callable=fechar_remoto,
        trigger_rule='all_done',
        execution_timeout=pendulum.duration(minutes=40),
    )

    # só fica verde se tudo deu certo; sem ela, uma falha no meio não apareceria no resultado da DAG
    concluido = EmptyOperator(task_id='concluido', retries=0)

    # em série: as três usam a mesma sessão remota
    login >> extrair_uar >> extrair_pagamento >> extrair_prj >> fechar
    extrair_uar >> enviar_uar
    extrair_pagamento >> atualizar_ocs
    extrair_prj >> enviar_prj
    [enviar_uar, atualizar_ocs, enviar_prj] >> concluido
