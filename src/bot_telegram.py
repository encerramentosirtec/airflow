import os
import json
#import logging
import telebot
import requests
import traceback
from datetime import datetime
#from airflow.sdk import Variable
from airflow.models import Variable
from hooks.geoex_hook import GeoexHook

def abre_json(arquivo):
    with open(arquivo) as dados:
        file = json.load(dados)
    return file

def escreve_json(arquivo, dicionario):
    with open(arquivo, "w") as outfile: 
        json.dump(dicionario, outfile)

CABECALHOS_COOKIE = {'cookie': 'cookie', 'gxsessao': 'gxsessao', 'gxbot': 'gxbot', 'user-agent': 'useragent'}

def extrair_cabecalhos(texto):
    """Lê Cookie, Gxsessao, Gxbot e User-Agent de um texto colado do navegador.

    Aceita:
    - "Copiar cabeçalhos da requisição" (uma linha "Nome: valor" por cabeçalho)
    - "Copiar como cURL" (bash, cmd ou PowerShell: -H 'Nome: valor', -b 'cookie')
    Devolve um dicionário com as chaves encontradas (cookie, gxsessao, gxbot, useragent).
    """
    import re
    achados = {}
    if not texto:
        return achados

    # cURL: -H 'Nome: valor' / -H "Nome: valor" / -H ^"Nome: valor^" (cmd)
    texto_limpo = texto.replace('^"', '"').replace('^', '')
    for nome, valor in re.findall(r'-H\s+[\'"]([^:\'"]+):\s*([^\'"]*)[\'"]', texto_limpo):
        chave = CABECALHOS_COOKIE.get(nome.strip().lower())
        if chave:
            achados[chave] = valor.strip()
    m = re.search(r'(?:-b|--cookie)\s+[\'"]([^\'"]+)[\'"]', texto_limpo)
    if m and 'cookie' not in achados:
        achados['cookie'] = m.group(1).strip()

    # Bloco de cabeçalhos: "Nome: valor" por linha
    if not achados:
        for linha in texto.splitlines():
            if ':' not in linha:
                continue
            nome, valor = linha.split(':', 1)
            chave = CABECALHOS_COOKIE.get(nome.strip().lower())
            if chave:
                achados[chave] = valor.strip()
    return achados

class Bots:

    def __init__(self):
        self.PATH = os.getenv('AIRFLOW_HOME')

        #os.environ['NO_PROXY'] = '*'
        API_TOKEN = Variable.get("telegram_api_key")
        self.bot = telebot.TeleBot(API_TOKEN, threaded=False)
        #telebot.logger.setLevel(logging.DEBUG) # Exibe log detalhado

        self.cookie, self.gxsessao, self.gxbot = '', '', ''
        self.data_heli = abre_json(os.path.join(self.PATH, 'assets/auth_geoex/cookie_heli.json'))
        self.data_bob = abre_json(os.path.join(self.PATH,'assets/auth_geoex/cookie_ccm.json'))
        self.data_hugo = abre_json(os.path.join(self.PATH,'assets/auth_geoex/cookie_hugo.json'))

    def testa_cookie(self, c='', g='', gb='', ua=None):
        url_geo = 'Cadastro/ConsultarProjeto/Item'
        if c=='' and g=='' and gb=='':
            return False
        id_projeto = ''
        r = ''
        projeto = 'B-1131975'

        cookie = {
            'cookie': c,
            'useragent': ua or 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36 Edg/126.0.0.0',
            'gxsessao': g,
            'gxbot': gb
        }
        body = {
            'id': projeto
        }

        while True:
            try:
                r = GeoexHook(cookie).run('POST', url_geo, json = body)
                r = r.json()
                break
            except Exception as e:
                print('Não foi possível acessar a página do GEOEX.')
                print(r.content)
                return False

        if r['Content'] != None:
            id_projeto = r['Content']['ProjetoId']
        elif r['IsUnauthorized']:
            print('Cookie inválido! Não autorizado')
            return False

        if id_projeto=='':
            return False
        else:
            return True

    def push_cookie(self):
        data_new = abre_json('assets/auth_geoex/cookie_ccm.json')
        
        Variable.set(key='cookie_manut', value=data_new['cookie'])
        Variable.set(key='gxsessao_manut', value=data_new['gxsessao'])
        Variable.set(key='gxbot_manut', value=data_new['gxbot'])
        if Variable.get("useragent_manut") == None:
            Variable.set(key='useragent_manut', value=data_new['useragent'])

    def get_cookie(self):
        cookie = Variable.get("cookie_manut")
        gxsessao = Variable.get("gxsessao_manut")
        gxbot = Variable.get("gxbot_manut")
        useragent = Variable.get("useragent_manut")
        #print(cookie, '\n', gxsessao, '\n', gxbot, '\n', useragent)
        return cookie, gxsessao, gxbot, useragent

    def get_token(self):
        auth_url = "http://localhost:8080/auth/token"
        senha = abre_json(os.path.join(self.PATH, 'simple_auth_manager_passwords.json.generated'))
        auth_data = {
            "username": "heli",
            "password": senha['heli']
        }

        auth_response = requests.post(auth_url, json=auth_data)
        token = auth_response.json().get('access_token')
        return token

    def trigger_dag(self, dag_id):
        token = self.get_token()
        headers = {'Content-Type': 'application/json',
                   'Authorization': f'Bearer {token}'
                    }
        
        response = requests.post(
            f"http://localhost:8080/api/v2/dags/{dag_id}/dagRuns",
            headers=headers,
            json={
                'logical_date': datetime.now().astimezone().isoformat()
            }
        )
        return response

    def run_bot(self):
        print("Iniciando bot")

        @self.bot.message_handler(commands=['help', 'start'])
        def send_welcome(message):
            self.bot.send_message(message.chat.id, """Bot para atualização das planilhas do Fechamento
            Comandos:
            /help - Ajuda sobre o funcionamento do bot 
            /cookie - Atualizar cookie e gxsessao (CCM)
            /cookie_hugo - Atualizar cookie e gxsessao (Hugo)
            /cookie_heli - Atualizar cookie e gxsessao (Heli)
            (aceita os cabeçalhos da requisição inteiros ou o cURL)
            /xcom - Atualizar XCom com o cookie
            """)

        @self.bot.message_handler(commands=['xcom'])
        def xcom_start(message):
            r = self.trigger_dag('cookie-manut')
            try:
                self.bot.send_message(message.chat.id, f'{r.status_code} | {json.dumps(r.json(), indent=4, ensure_ascii=False)}')
            except:
                self.bot.send_message(message.chat.id, f'{r.status_code} \n {r.text}')


        # Destinos dos comandos de cookie: comando -> (nome, dados, arquivo)
        destinos = {
            'cookie': ('', self.data_bob, 'assets/auth_geoex/cookie_ccm.json'),
            'cookie_hugo': (' - Hugo', self.data_hugo, 'assets/auth_geoex/cookie_hugo.json'),
            'cookie_heli': (' - Heli', self.data_heli, 'assets/auth_geoex/cookie_heli.json'),
        }

        def texto_da_mensagem(message):
            """Texto da mensagem; se vier um arquivo .txt, lê o conteúdo dele."""
            if message.content_type == 'document':
                arquivo = self.bot.get_file(message.document.file_id)
                return self.bot.download_file(arquivo.file_path).decode('utf-8', errors='ignore')
            return message.text or ''

        def iniciar_cookie(message, comando):
            nome, _, _ = destinos[comando]
            msg = self.bot.send_message(message.chat.id, f"""
            Atualizando informações de acesso ao Geoex{nome}.
            Cole os cabeçalhos da requisição inteiros (Copiar cabeçalhos da requisição),
            ou o "Copiar como cURL", ou envie como arquivo .txt.
            Ou insira só o Cookie, para informar um valor por vez:
            """)
            self.bot.register_next_step_handler(msg, ler_cookie, comando)

        def ler_cookie(message, comando):
            texto = texto_da_mensagem(message)
            dados = extrair_cabecalhos(texto)
            if dados.get('cookie') and dados.get('gxsessao') and dados.get('gxbot'):
                salvar_cookie(message, comando, dados)
                return
            if dados:  # colou um bloco, mas faltou algo
                faltando = [k for k in ('cookie', 'gxsessao', 'gxbot') if not dados.get(k)]
                self.bot.send_message(message.chat.id, f'Não encontrei: {", ".join(faltando)}. Comece de novo com /{comando}.')
                return
            # formato antigo: um valor por mensagem
            self.cookie = texto.strip()
            msg = self.bot.send_message(message.chat.id, 'Insira Gxbot:')
            self.bot.register_next_step_handler(msg, ler_gxbot, comando)

        def ler_gxbot(message, comando):
            self.gxbot = (message.text or '').strip()
            msg = self.bot.send_message(message.chat.id, 'Insira Gxsessao:')
            self.bot.register_next_step_handler(msg, ler_gxsessao, comando)

        def ler_gxsessao(message, comando):
            self.gxsessao = (message.text or '').strip()
            salvar_cookie(message, comando, {'cookie': self.cookie, 'gxsessao': self.gxsessao, 'gxbot': self.gxbot})

        def salvar_cookie(message, comando, dados):
            _, data, arquivo = destinos[comando]
            cookie_valido = False
            try:
                cookie_valido = self.testa_cookie(c=dados['cookie'], g=dados['gxsessao'], gb=dados['gxbot'], ua=dados.get('useragent'))
            except Exception:
                traceback.print_exc()

            if cookie_valido:
                data['cookie'] = dados['cookie']
                data['gxsessao'] = dados['gxsessao']
                data['gxbot'] = dados['gxbot']
                if dados.get('useragent'):
                    data['useragent'] = dados['useragent']

                escreve_json(os.path.join(self.PATH, arquivo), data)
                self.trigger_dag(dag_id='cookie-manut')
                msg = 'Informações atualizadas com sucesso!'
            else:
                msg = 'Dados inválidos.'
            self.bot.send_message(message.chat.id, msg)

        @self.bot.message_handler(commands=['cookie', 'cookie_hugo', 'cookie_heli'])
        def comando_cookie(message):
            comando = message.text.split()[0].lstrip('/').split('@')[0].lower()
            iniciar_cookie(message, comando)

        @self.bot.message_handler(commands=['senha'])
        def senha(message):
            senha = abre_json(os.path.join(self.PATH, 'simple_auth_manager_passwords.json.generated'))
            self.bot.send_message(message.chat.id, f'Login: admin\nSenha: {senha['admin']}')

        @self.bot.message_handler(commands=['link'])
        def link(message):
            with open(os.path.join(self.PATH, 'tunnel_link.txt'), 'r') as arquivo:
                linhas = [linha.strip() for linha in arquivo if linha.strip()]
            tunnel_link = ''
            ip_local = ''
            for linha in linhas:
                if linha.startswith('Link do túnel:'):
                    tunnel_link = linha.replace('Link do túnel:', '').strip()
                elif linha.startswith('IP da rede local:'):
                    ip_local = linha.replace('IP da rede local:', '').strip()
            msg = f'🔗 Link do túnel: {tunnel_link}\n🌐 IP da rede local: {ip_local}'
            self.bot.send_message(message.chat.id, msg)

        @self.bot.message_handler(func=lambda message: True)
        def echo_message(message):
            self.bot.send_message(message.chat.id, 'Comando Inválido.')

        self.bot.infinity_polling()