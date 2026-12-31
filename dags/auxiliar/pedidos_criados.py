from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


import os
import sys
import pandas as pd
from pendulum import timezone
from datetime import datetime

PATH = os.getenv('AIRFLOW_HOME')
os.chdir(PATH)
sys.path.insert(0, PATH)

import src.spreadsheets as sh

from src.geoex import Geoex
from src.geoex_relatorio_id import id_relatorio_pedidos_criados, periodo_120_dias
GEOEX = Geoex('cookie_hugo.json')


from src.google_sheets import GoogleSheets # Objeto para interagir com as planilhas google
GS_SERVICE = GoogleSheets(credentials='causal_scarab.json')




def atualiza_pedidos_criados():
    inicio, fim = periodo_120_dias()
    print(f'Período do relatório: {inicio:%d/%m/%Y} a {fim:%d/%m/%Y}')
    id_relatorio = id_relatorio_pedidos_criados(inicio, fim)
    arquivo = GEOEX.baixar_relatorio(id_relatorio, name='Pedidos criados')
    
    if arquivo['sucess']:
        df_pedidos = pd.read_csv(os.path.join(PATH, 'downloads/Pedidos criados.csv'), encoding='ISO-8859-1', sep=';', dtype=str)
        pedidos_criados = []

        for _, i in df_pedidos.iterrows():
            pedidos = i['PEDIDOS'].split(', ')
            for pedido in pedidos:
                pedidos_criados.append([pedido, i['PROJETO'].replace('Y-', 'B-')])
        
        df = pd.DataFrame(pedidos_criados, columns=['Pedido', 'Id'])
        df.drop_duplicates(inplace=True, )
        att = GS_SERVICE.sobrescreve_planilha(sh.PEDIDOS, 'PEDIDOS GEOEX', df, input_option='USER_ENTERED')
        print(att)

    else:
        raise Exception(f"Erro ao baixar o relatório: {arquivo['status_code']} {arquivo['data']}")




if __name__ == '__main__':
    atualiza_pedidos_criados()


with DAG(
    dag_id='atualiza_pedidos_criados',
    tags=['auxiliar'],
    schedule=None,#'*/40 6-22 * * 1-6',
    max_active_runs = 1,
    start_date=datetime(2026, 4, 16, tzinfo=timezone("America/Sao_Paulo"))
):
    
    atualizacao = PythonOperator(
        task_id='atualiza_pedidos_criados',
        python_callable=atualiza_pedidos_criados
    )


    atualizacao