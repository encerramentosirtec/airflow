"""
Bot do WhatsApp: os mesmos comandos do bot do Telegram, pela Evolution API.

A cada poucos segundos consulta as mensagens que a Evolution recebeu e responde aos comandos.
Só atende os números da Variable `whatsapp_autorizados` (com 55 e DDD, separados por vírgula),
em conversa direta. Grupos e outros números são ignorados, sem resposta.
"""
import base64
import os
import re
import time
import traceback
from datetime import datetime, timedelta, timezone

import requests
from airflow.sdk import Variable

from src.bot_telegram import Bots, abre_json, escreve_json, extrair_cabecalhos
from src.evolution_api import EvolutionAPI

INTERVALO = 5                       # segundos entre as consultas
JANELA = timedelta(minutes=5)       # quanto olhar para trás (mensagem pode chegar atrasada)
DURACAO = timedelta(minutes=50)     # encerra antes do limite de 1 h das DAGs; a próxima execução continua
ESPERA_RESPOSTA = timedelta(minutes=5)
FORA_DO_AR = timedelta(minutes=10)  # Evolution sem responder por esse tempo: a task falha

# comando -> (nome, arquivo)
DESTINOS = {
    'cookie': ('CCM', 'assets/auth_geoex/cookie_ccm.json'),
    'cookie_hugo': ('Hugo', 'assets/auth_geoex/cookie_hugo.json'),
    'cookie_heli': ('Heli', 'assets/auth_geoex/cookie_heli.json'),
}

AJUDA = """Bot para atualização das planilhas do Fechamento

/ajuda - Lista de comandos
/cookie - Atualizar o acesso ao Geoex (CCM)
/cookie_hugo - Atualizar o acesso ao Geoex (Hugo)
/cookie_heli - Atualizar o acesso ao Geoex (Heli)
/xcom - Atualizar o XCom com o cookie
/link - Link do Airflow
/cancelar - Desistir do comando em andamento"""


def agora():
    return datetime.now(timezone.utc)


def normalizar_numero(numero):
    """Só os dígitos, sem o 9 extra dos celulares do Brasil (o WhatsApp usa os dois formatos)."""
    digitos = re.sub(r'\D', '', str(numero).split('@')[0].split(':')[0])
    if len(digitos) == 13 and digitos.startswith('55') and digitos[4] == '9':
        digitos = digitos[:4] + digitos[5:]
    return digitos


def ler_autorizados():
    texto = Variable.get('whatsapp_autorizados', default='') or ''
    return {normalizar_numero(n) for n in re.split(r'[,;\n]', texto) if normalizar_numero(n)}


def abrir_conteudo(conteudo):
    """Tira os envelopes (mensagem temporária, documento com legenda) e devolve o conteúdo."""
    conteudo = conteudo or {}
    for envelope in ('ephemeralMessage', 'viewOnceMessage', 'documentWithCaptionMessage'):
        if isinstance(conteudo.get(envelope), dict):
            return abrir_conteudo(conteudo[envelope].get('message'))
    return conteudo


class BotWhatsapp(Bots):

    def __init__(self):
        # não chama o __init__ do Telegram: aproveita só os métodos (testa_cookie, trigger_dag)
        self.PATH = os.getenv('AIRFLOW_HOME')
        self.evo = EvolutionAPI()
        self.arquivo_estado = os.path.join(self.PATH, 'downloads/bot_whatsapp.json')
        self.conversas = {}         # quem -> {'comando', 'etapa', 'dados', 'ate'}
        self.vistas = self._ler_vistas()

    # ---------- Evolution ----------
    def _post(self, rota, corpo):
        r = requests.post(f'{self.evo.api_url}/{rota}/{self.evo.instance}', json=corpo, timeout=30,
                          headers={'apikey': self.evo.api_key, 'Content-Type': 'application/json'})
        r.raise_for_status()
        return r.json()

    def buscar_mensagens(self):
        """Mensagens da janela, da mais antiga para a mais nova."""
        fim = agora() + timedelta(minutes=1)
        periodo = {'gte': (agora() - JANELA).isoformat(), 'lte': fim.isoformat()}
        registros, pagina = [], 1
        while True:
            r = self._post('chat/findMessages', {'where': {'messageTimestamp': periodo}, 'page': pagina, 'offset': 100})['messages']
            registros += r['records']
            if pagina >= min(int(r.get('pages') or 1), 20):
                break
            pagina += 1
        return sorted(registros, key=lambda m: int(m['messageTimestamp']))

    def responder(self, para, texto):
        self.evo.send_text_message(para, texto)

    def ler_texto(self, mensagem):
        """Texto da mensagem; se vier um arquivo (.txt), lê o conteúdo dele."""
        conteudo = abrir_conteudo(mensagem.get('message'))
        if conteudo.get('documentMessage') is not None:
            r = self._post('chat/getBase64FromMediaMessage', {'message': {'key': {'id': mensagem['key']['id']}}})
            return base64.b64decode(r['base64']).decode('utf-8', errors='ignore')
        return conteudo.get('conversation') or (conteudo.get('extendedTextMessage') or {}).get('text') or ''

    # ---------- mensagens já atendidas (para não repetir nem perder entre uma execução e outra) ----------
    def _ler_vistas(self):
        try:
            return {k: float(v) for k, v in abre_json(self.arquivo_estado).items()}
        except (FileNotFoundError, ValueError, AttributeError):
            # primeira execução (ou arquivo estragado): não responde ao que chegou antes
            return {'inicio': time.time()}

    def _marcar_vista(self, id_mensagem):
        limite = time.time() - 4 * JANELA.total_seconds()
        self.vistas = {k: v for k, v in self.vistas.items() if v > limite}
        self.vistas[id_mensagem] = time.time()
        self._salvar_vistas()

    def _salvar_vistas(self):
        temporario = self.arquivo_estado + '.tmp'
        escreve_json(temporario, self.vistas)
        os.replace(temporario, self.arquivo_estado)

    # ---------- quem enviou ----------
    @staticmethod
    def remetente(chave):
        """(identificação, endereço de resposta). O WhatsApp às vezes manda um código @lid no lugar do número."""
        jids = [chave.get(c) for c in ('remoteJid', 'remoteJidAlt', 'senderPn') if chave.get(c)]
        for jid in jids:
            if jid.endswith('@s.whatsapp.net'):
                return normalizar_numero(jid), jid.split('@')[0].split(':')[0]
        return (normalizar_numero(jids[0]), jids[0]) if jids else ('', '')

    # ---------- atendimento ----------
    def atender(self, mensagem, autorizados):
        chave = mensagem['key']
        if chave.get('fromMe') or not str(chave.get('remoteJid', '')).endswith(('@s.whatsapp.net', '@lid')):
            return
        if chave['id'] in self.vistas or int(mensagem['messageTimestamp']) < self.vistas.get('inicio', 0) - 1:
            return
        self._marcar_vista(chave['id'])         # antes de atender: um erro não faz o comando repetir

        quem, para = self.remetente(chave)
        if quem not in autorizados:
            if para.endswith('@lid'):
                print(f'Ignorada: o WhatsApp não informou o número, só o código {quem}. Para liberar, inclua o código em whatsapp_autorizados.')
            else:
                print(f'Ignorada: número não autorizado (final {quem[-4:]}).')
            return

        try:
            self.executar(quem, para, mensagem)
        except Exception:
            traceback.print_exc()
            self.conversas.pop(quem, None)
            self.responder(para, 'Deu erro ao executar o comando. O detalhe está no log da DAG bot-whatsapp.')

    def executar(self, quem, para, mensagem):
        conversa = self.conversas.get(quem)
        if conversa and conversa['ate'] < agora():
            self.conversas.pop(quem)
            conversa = None

        texto = self.ler_texto(mensagem).strip()
        comando = texto.split()[0].lstrip('/').lower() if texto.startswith('/') else ''
        print(f'Final {quem[-4:]}: ' + (f'/{comando}' if comando else 'resposta' if conversa else 'mensagem sem comando'))

        if comando:                             # um comando novo encerra o que estava em andamento
            self.conversas.pop(quem, None)
            if comando in DESTINOS:
                self.iniciar_cookie(quem, para, comando)
            elif comando in ('ajuda', 'help', 'start'):
                self.responder(para, AJUDA)
            elif comando == 'cancelar':
                self.responder(para, 'Cancelado.' if conversa else 'Nada em andamento.')
            elif comando == 'xcom':
                self.responder(para, self.rodar_cookie_manut())
            elif comando == 'link':
                self.responder(para, self.ler_link())
            else:
                self.responder(para, 'Comando inválido. Envie /ajuda para ver a lista.')
        elif conversa:
            self.continuar_cookie(quem, para, conversa, texto)
        elif texto:
            self.responder(para, 'Envie /ajuda para ver os comandos.')

    # ---------- comandos ----------
    def rodar_cookie_manut(self):
        r = self.trigger_dag('cookie-manut')
        return 'DAG cookie-manut iniciada.' if r.ok else f'A DAG cookie-manut não iniciou (código {r.status_code}).'

    def ler_link(self):
        try:
            with open(os.path.join(self.PATH, 'tunnel_link.txt')) as arquivo:
                linhas = [linha.strip() for linha in arquivo if linha.strip()]
        except FileNotFoundError:
            linhas = []
        return '\n'.join(linhas) or 'O link ainda não foi gerado.'

    def iniciar_cookie(self, quem, para, comando):
        self.conversas[quem] = {'comando': comando, 'etapa': 'cookie', 'dados': {}, 'ate': agora() + ESPERA_RESPOSTA}
        self.responder(para, f'Atualizando o acesso ao Geoex - {DESTINOS[comando][0]}.\n\n'
                             'Cole os cabeçalhos da requisição inteiros, ou o "Copiar como cURL", ou envie um arquivo .txt.\n'
                             'Ou envie só o Cookie, para informar um valor por vez.\n\n'
                             '/cancelar para desistir.')

    def continuar_cookie(self, quem, para, conversa, texto):
        if not texto:
            self.responder(para, 'Não consegui ler. Envie como texto ou arquivo .txt.')
            return
        conversa['ate'] = agora() + ESPERA_RESPOSTA
        dados = conversa['dados']

        if conversa['etapa'] == 'cookie':
            achados = extrair_cabecalhos(texto)
            if achados:
                self.conversas.pop(quem)
                faltando = [k for k in ('cookie', 'gxsessao', 'gxbot') if not achados.get(k)]
                if faltando:
                    self.responder(para, f'Não encontrei: {", ".join(faltando)}. Comece de novo com /{conversa["comando"]}.')
                else:
                    self.salvar_cookie(para, conversa['comando'], achados)
                return
            dados['cookie'], conversa['etapa'] = texto, 'gxbot'
            self.responder(para, 'Envie o Gxbot:')
        elif conversa['etapa'] == 'gxbot':
            dados['gxbot'], conversa['etapa'] = texto, 'gxsessao'
            self.responder(para, 'Envie o Gxsessao:')
        else:
            dados['gxsessao'] = texto
            self.conversas.pop(quem)
            self.salvar_cookie(para, conversa['comando'], dados)

    def salvar_cookie(self, para, comando, dados):
        try:
            valido = self.testa_cookie(c=dados['cookie'], g=dados['gxsessao'], gb=dados['gxbot'], ua=dados.get('useragent'))
        except Exception:
            traceback.print_exc()
            valido = False
        if not valido:
            self.responder(para, 'O Geoex não aceitou esses dados. Nada foi alterado.')
            return

        caminho = os.path.join(self.PATH, DESTINOS[comando][1])
        atual = abre_json(caminho)              # lê na hora: o bot do Telegram também grava aqui
        atual.update({k: dados[k] for k in ('cookie', 'gxsessao', 'gxbot', 'useragent') if dados.get(k)})
        escreve_json(caminho, atual)
        self.responder(para, 'Informações atualizadas com sucesso! ' + self.rodar_cookie_manut())

    # ---------- laço principal ----------
    def run_bot(self):
        autorizados = ler_autorizados()
        if not autorizados:
            from airflow.exceptions import AirflowSkipException
            raise AirflowSkipException('Cadastre a Variable whatsapp_autorizados com os números que podem usar o bot (com 55 e DDD, separados por vírgula).')

        if not os.path.exists(self.arquivo_estado):
            self._salvar_vistas()
        print(f'Bot iniciado: {len(autorizados)} número(s) autorizado(s).')
        fim, ultima_ok = agora() + DURACAO, agora()
        while True:
            try:
                mensagens = self.buscar_mensagens()
                ultima_ok = agora()
            except (requests.RequestException, KeyError, ValueError) as erro:
                print(f'Evolution não respondeu: {type(erro).__name__}: {erro}')
                if agora() - ultima_ok > FORA_DO_AR:
                    raise
                mensagens = []

            for mensagem in mensagens:
                try:
                    self.atender(mensagem, autorizados)
                except requests.RequestException as erro:
                    print(f'Não consegui responder: {erro}')

            em_conversa = any(c['ate'] > agora() for c in self.conversas.values())
            if agora() > fim and (not em_conversa or agora() > fim + ESPERA_RESPOSTA):
                print('Fim deste turno; a próxima execução continua.')
                return
            time.sleep(INTERVALO)
