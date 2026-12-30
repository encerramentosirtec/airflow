import os
import json
import gspread
from google.oauth2 import service_account
import datetime
import pandas as pd
import pandas_gbq
from time import sleep
from src.geoex import Geoex
from src.geoex_relatorio_id import id_relatorio_hro
from pendulum import timezone
from hooks.geoex_hook import GeoexHook

class Bots:

    def __init__(self, cookie_path='assets/auth_geoex/cookie_ccm.json', cred_path='assets/auth_google/jimmy.json'):
        self.PATH = os.getenv('AIRFLOW_HOME')
        
        with open(os.path.join(self.PATH, cookie_path), 'r') as f:
            self.cookie = json.load(f)
            
        self.geoex = Geoex('cookie_ccm.json')
        self.hook = GeoexHook(self.cookie)
        self.cred_path = cred_path
        self.GS_SERVICE = gspread.service_account(filename=os.path.join(self.PATH, cred_path))
        self.br_tz = timezone("Brazil/East")
        self.arquivo_ids = os.path.join(self.PATH, 'downloads', 'hro_projeto_ids.json')

        self.url_geo = 'Cadastro/ConsultarProjeto/Item'
        self.url_pasta = 'ConsultarProjeto/EnvioPasta/Itens'
        #self.planilha_solar = '12NMUcBYJQTedvejCpemui4iAT7s6u4U8wtGk4MFgkCs'
        self.planilha_solar = '1ggBJ_4FFpi6Pwt-KbbbidBZjKQDM4LsoTxK9VZc-ntU'
        
        self.reservas_ids = {
            1: 'CRIADO',
            6 : 'CANCELADO',
            30 : 'ACEITO',
            31 : 'ACEITO COM RESTRIÇÕES',
            32 : 'REJEITADO',
            35 : 'VALIDADO'
        }
        self.statuspastaid = {
            1 : 'CRIADO',
            6 : 'CANCELADO',
            30 : 'ACEITO',
            31 : 'ACEITO COM RESTRIÇÕES',
            32 : 'REJEITADO',
            35 : 'VALIDADO'
        }
        
        self.status_hro = {
            '':                     'A - FALTA ENVIAR',
            'CRIADO':               'B - CRIADO',
            'ENVIADO':              'C - ENVIADO',
            'ENVIO CANCELADO':      'D - ENVIO CANCELADO',
            'VALIDANDO':            'E - VALIDANDO',
            'VALIDADO':             'F - VALIDADO',
            'VALIDAÇÃO CANCELADA':  'G - VALIDAÇÃO CANCELADA',
            'EM ANÁLISE':           'H - EM ANÁLISE',
            'ANALISADO':            'I - ANALISADO',
            'ANÁLISE CANCELADA':    'J - ANÁLISE CANCELADA',
            'REJEITADO':            'K - REJEITADO',
            'ACEITO':               'L - ACEITO',
            'EXPURGADO':            'M - EXPURGADO',
            'CANCELADO':            'N - CANCELADO',
        }
        self.meses = {
            'JAN': 'JANEIRO',
            'FEV': 'FEVEREIRO',
            'MAR': 'MARÇO',
            'ABR': 'ABRIL',
            'MAI': 'MAIO',
            'JUN': 'JUNHO',
            'JUL': 'JULHO',
            'AGO': 'AGOSTO',
            'SET': 'SETEMBRO',
            'OUT': 'OUTUBRO',
            'NOV': 'NOVEMBRO',
            'DEZ': 'DEZEMBRO',
        }



    def le_planilha_google(self, url, aba, intervalo=None, render_option='UNFORMATTED_VALUE'):
        try:
            sh = self.GS_SERVICE.open_by_url(url)
        except:
            sh = self.GS_SERVICE.open_by_key(url)
        ws = sh.worksheet(aba)
        if intervalo == None:
            df = ws.get_all_values(value_render_option=render_option)
        else:
            df = ws.get_all_values(range_name=intervalo, value_render_option=render_option)
        df = pd.DataFrame(df, columns = df.pop(0))

        return df


    # Pastas de Solar
    def consulta_projeto(self, projeto):
        datazps09, investimento, tipologia, contrato = '', '', '', ''
        try:
            r = self.hook.run("POST", self.url_geo, json={'id': projeto}).json()
        except Exception as e:
            print(projeto, r.content, str(r.status_code), str(r.reason))
            raise e
            
        try:
            body = {'ProjetoId': r['Content']['ProjetoId']}
        except Exception as e:
            print(projeto, r['Message'], r['Content'], r)
            raise e
        
        if r['Content']['DtZps09'] != None:
            if r['Content']['DtZps09']!=None:
                datazps09 = datetime.datetime.fromisoformat(r['Content']['DtZps09']).date().strftime("%d/%m/%Y")
            if r['Content']['PosicaoInvestimento']!=None:
                investimento = r['Content']['PosicaoInvestimento']
            if r['Content']['ProjetoGrupoItem']!=None:
                tipologia = r['Content']['ProjetoGrupoItem']['NomeCompleto']
            if len(r['Content']['Contratos'])!=0:
                contrato = r['Content']['Contratos'][0]['Numero']

        
        #ANALISTA	STATUS PASTA
        data_pasta, analista, data_validacao, status_pasta = '', '', '', ''
        sleep(1)
        try:
            r = self.hook.run("POST", self.url_pasta, json=body).json()
        except Exception as e:
            print(projeto, r.content, str(r.status_code), str(r.reason))
            raise e
        
        try:
            if len(r['Content']['Envios'])!=0:
                for i in r['Content']['Envios']:
                    if i['Empresa']=='SIRTEC/SINO' and i['Ultimo']!=None:
                        data_pasta = datetime.datetime.fromisoformat(i['Ultimo']['Data']).date().strftime("%d/%m/%Y")
                        analista = i['Ultimo']['Usuario']['NomeResumo']
                        if i['Ultimo']['DataValidacao']!=None:
                            data_validacao = datetime.datetime.fromisoformat(i['Ultimo']['DataValidacao']).date().strftime("%d/%m/%Y")
                        status_pasta = self.statuspastaid.get(i['Ultimo']['HistoricoStatusId'],i['Ultimo']['HistoricoStatusId'])
                        break
        except Exception as e:
            print(projeto, r['Message'], r['Content'])
            raise e
                
        return data_pasta, analista, data_validacao, status_pasta, datazps09, investimento, tipologia, contrato
        
    def atualiza_solar(self):
        sh = self.GS_SERVICE.open_by_key(self.planilha_solar)
        ws = sh.worksheet('Postagem de projetos')
        sheet = ws.get_all_values()
        sheet = pd.DataFrame(sheet, columns = sheet.pop(0))
        sheet['PROJETO'] = sheet['PROJETO'].str.strip()
        sheet = sheet[sheet['PROJETO']!='']
        
        valores1 = []
        valores2 = []
        for i, projeto in enumerate(sheet['PROJETO']):
            status = self.consulta_projeto(projeto)
            valores1.append(status[0:2])
            valores2.append(status[3:])
            print(f'{i+1}/{sheet.shape[0]}: {projeto}, {status}')
        
        ws.update(range_name='I2', values=valores1, value_input_option='USER_ENTERED')
        ws.update(range_name='M2', values=valores2, value_input_option='USER_ENTERED')
    

    # ProjetoId dos projetos do HRO já consultados hoje: a DAG roda 24 vezes por dia e o id não muda
    def _ids_de_hoje(self):
        try:
            with open(self.arquivo_ids) as f:
                guardado = json.load(f)
            return guardado['ids'] if guardado['dia'] == str(datetime.date.today()) else {}
        except (OSError, ValueError, KeyError):
            return {}

    def _guardar_ids(self, ids):
        with open(self.arquivo_ids + '.tmp', 'w') as f:
            json.dump({'dia': str(datetime.date.today()), 'ids': ids}, f)
        os.replace(self.arquivo_ids + '.tmp', self.arquivo_ids)

    # Relatório HRO
    def relatorio(self):
        # Projetos da aba Infos, coluna E (a partir da linha 2)
        hros = '1o8byF41_AmcXFykW8IcyN7fZkUmRZpICiJWqlpbT82M'
        sh = self.GS_SERVICE.open_by_key(hros)
        coluna = sh.worksheet('Infos').col_values(5)[1:]

        projetos = []
        for p in coluna:
            p = str(p).strip()
            if p.startswith('B-') and p not in projetos:
                projetos.append(p)
        print(f'{len(projetos)} projetos na planilha')
        if not projetos:
            raise Exception('Nenhum projeto na coluna E da aba Infos.')

        # ProjetoId de cada projeto no Geoex: consulta só os que ainda não foram consultados hoje
        ids = self._ids_de_hoje()
        faltam = [p for p in projetos if p not in ids]
        print(f'{len(projetos) - len(faltam)} projetos já consultados hoje, {len(faltam)} a consultar')
        sem_acesso = []
        try:
            for n, projeto in enumerate(faltam, 1):
                info = self.geoex.consultar_projeto(projeto)
                if info['sucess'] and info['data']:
                    ids[projeto] = info['data']['ProjetoId']
                    print(f'{n}/{len(faltam)}: {projeto} -> {ids[projeto]}')
                elif info['sucess'] or info['status_code'] in (400, 404):
                    # o Geoex respondeu, mas não libera este projeto (ex.: não direcionado para a Sirtec no SAP).
                    # Ele fica fora do relatório e os outros seguem; é consultado de novo na próxima execução
                    sem_acesso.append(projeto)
                    print(f'{n}/{len(faltam)}: {projeto} SEM ACESSO: {info["data"] or "projeto não encontrado"}')
                else:
                    # cookie vencido, limite de consultas, Geoex fora do ar: não é problema do projeto
                    raise Exception(f'Falha ao consultar {projeto} no Geoex: {info}')
        finally:
            self._guardar_ids(ids)            # mesmo com erro no meio: a nova tentativa aproveita
        itens = [(ids[p], p) for p in projetos if p in ids]

        if sem_acesso:
            print(f'ATENÇÃO: {len(sem_acesso)} projeto(s) fora do relatório: {", ".join(sem_acesso)}')
        if not itens:
            raise Exception(f'O Geoex não liberou nenhum dos {len(projetos)} projetos da aba Infos.')

        # Relatório Processos com HRO (Nota Comercial) só com esses projetos
        download = self.geoex.baixar_relatorio(id_relatorio_hro(itens), 'hro', 'downloads')

        if download['sucess']:
            print('Download concluido.')
        else:
            self._guardar_ids({})             # na dúvida, a nova tentativa consulta tudo de novo
            raise Exception(
                f"""
                Falha ao baixar csv.
                Statuscode: { download['status_code'] }
                Message: { download['data'] }
                """
            )
            
    def tratamento(self):
        df = pd.read_csv(os.path.join(self.PATH, 'downloads/hro.csv'), encoding='ISO-8859-1', sep=';', thousands='.', decimal=',', low_memory=False)
        print(f'lendo hro: {len(df)} linhas')
        
        print('ajustando status')
        df['STATUS AJUSTADO'] = df['STATUS'].map(self.status_hro)
        
        print('identificando ciclo')
        mask_indice = df['TITULO'].str.count(' / ') >= 4
        df = df[mask_indice].copy()
        df['CICLO'] = df['TITULO'].str.split(' / ').str[4].map(self.meses)

        #df['CICLO'] = df['TITULO'].apply(lambda x: x.split(' / ')[4]).map(self.meses)

        hros = '1o8byF41_AmcXFykW8IcyN7fZkUmRZpICiJWqlpbT82M'
        sh = self.GS_SERVICE.open_by_key(hros)
        '''ws = sh.worksheet('BASE_GEOEX')
        ws.clear()
        
        while True:
            print('atualizando planilha')
            try:
                print('titulos')
                ws.update(range_name='A1', values=[df.columns.tolist()])
                print('valores')
                ws.update(range_name='A2', values=df.fillna("").values.tolist())
                break
            except Exception as e:
                print(e)'''
        
        print('data')
        date_now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=-3))).strftime('%d/%m/%Y, %H:%M:%S')
        sh.worksheet('Infos').update_acell('B1', date_now)

        print('salvando no bigquery')
        credencial = service_account.Credentials.from_service_account_file(os.path.join(os.getcwd(), self.cred_path))
        client = gspread.authorize(credencial.with_scopes([
            'https://www.googleapis.com/auth/bigquery',
            'https://www.googleapis.com/auth/spreadsheets', 
            'https://www.googleapis.com/auth/drive'
        ]))

        df.rename(columns={'UNIDADE.1': 'UNIDADE1', 'STATUS.1': 'STATUS1'}, inplace=True)

        pandas_gbq.to_gbq(
            df, 
            destination_table='orcamentos.hro_stc', 
            project_id='famous-archway-473912-d9', 
            if_exists='replace',  # Substitui a tabela inteira
            credentials=credencial
        )
    