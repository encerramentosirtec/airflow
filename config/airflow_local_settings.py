"""
Tempo máximo de execução para todas as DAGs. O Airflow lê este arquivo sozinho (AIRFLOW_HOME/config).

Uma task ou DAG que define o próprio limite (execution_timeout / dagrun_timeout) continua com o dela.
Ao estourar, a task falha e segue as tentativas normais; a DAG é encerrada, e a próxima execução pode rodar.
"""
from datetime import timedelta

SEM_LIMITE = {'bot-telegram'}                    # fica rodando o tempo todo de propósito

LIMITE_TASK = timedelta(hours=1)
LIMITE_DAG = timedelta(hours=6)                  # soma de todas as tasks e tentativas

# DAGs que rodam a cada minuto: uma execução travada segura todas as seguintes
LIMITE_CURTO_TASK = timedelta(minutes=15)
LIMITE_CURTO_DAG = timedelta(minutes=45)
CURTAS = {'atualizar_prj', 'atualiza_uar', 'atualizar_mov_materiais', 'rejeicoes', 'controladora_relatorios', 'relatorio-reservas', 'solar', 'git_pull', 'cookie-manut', 'asbuilt_gpm', 'asbuilt'}


def task_policy(task):
    if task.dag_id not in SEM_LIMITE and task.execution_timeout is None:
        task.execution_timeout = LIMITE_CURTO_TASK if task.dag_id in CURTAS else LIMITE_TASK


def dag_policy(dag):
    if dag.dag_id not in SEM_LIMITE and dag.dagrun_timeout is None:
        dag.dagrun_timeout = LIMITE_CURTO_DAG if dag.dag_id in CURTAS else LIMITE_DAG
