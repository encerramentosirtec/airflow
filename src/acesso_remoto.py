"""
Acesso remoto às máquinas da Coelba: portal da Neoenergia (Citrix Gateway + login Microsoft
com aprovação no app) e sessão RDP numa tela virtual (Xvfb + xfreerdp3).

A sessão continua aberta entre as tasks (os dados dela ficam em acesso_remoto/sessao.json):
    login_remoto      pede a aprovação no app e abre a sessão
    extrações         rodar_na_sessao(...): usam a sessão aberta; se ela caiu ou travou, fazem outro login
    fechar_remoto     faz o logoff e fecha tudo
As tasks precisam rodar na mesma máquina.

A pasta compartilhada aparece na sessão remota como \\\\tsclient\\remoto. Só ela é compartilhada,
nunca a pasta do Airflow inteira.

Variables do Airflow:
    remoto_usuario            usuário da rede, sem domínio (ex.: E926624)
    remoto_password           senha da rede: portal e Windows remoto (o nome tem "password" para o Airflow mascarar)
    oper_password             senha do GSE.Oper e do GSE (diferente da senha da rede)
    remoto_telegram_chat_id   id do seu chat no Telegram (pegue com o @userinfobot)
  opcionais:
    remoto_dominio            padrão AMER
    remoto_email              padrão <usuario>@iberdrola.com
    remoto_portal_url         padrão PORTAL_URL abaixo
    remoto_telegram_token     padrão: a Variable telegram_api_key
    remoto_passos_pos_conexao padrão PASSOS_POS_CONEXAO abaixo

Programas necessários na máquina do Airflow: xvfb, freerdp3-x11, xdotool, xclip, imagemagick
e o Chromium do Playwright (playwright install chromium).
"""
import contextlib
import fcntl
import glob
import gzip
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import time
from datetime import datetime

import requests

AIRFLOW_HOME = os.getenv('AIRFLOW_HOME') or os.path.expanduser('~/airflow')
BASE = os.path.join(AIRFLOW_HOME, 'acesso_remoto')          # perfil do navegador, prints, pastas compartilhadas
PORTAL_URL = 'https://acessodigitalforn.neoenergia.com/logon/LogonPoint/tmindex.html'
RESOLUCAO = '1600x900'
SENHA_EXPIRADA = ('SENHA EXPIRADA: {onde} pediu a troca da senha da rede. Troque a senha e atualize a '
                  'Variable remoto_password no Airflow antes de rodar de novo.')
FAVORITO_GSE = 'GSE Coelba - Forn'
ARQUIVO_SESSAO = os.path.join(BASE, 'sessao.json')
ARQUIVO_SAIDA = 'saida.txt'       # saída do comando remoto, criada assim que ele abre
TEMPO_MAX_INICIO = 4 * 60          # o script remoto precisa criar o log dentro deste tempo

# Depois de conectar: espera, confirma a mensagem de aviso com Enter, espera a área de trabalho
PASSOS_POS_CONEXAO = 'esperar 25; print conectou; tecla Return; esperar 40; print area_de_trabalho'
# Fecha a sessão de verdade (logoff), para não deixar sessões penduradas
PASSOS_FECHAR = 'print fechando; tecla super+r; esperar 3; colar logoff; esperar 1; tecla Return; esperar 10'


def log(msg):
    print(f'[{datetime.now():%H:%M:%S}] {msg}', flush=True)


# ---------------------------------------------------------------- configuração
def _var(chave, padrao=None):
    try:
        from airflow.sdk import Variable
        return Variable.get(chave, default=padrao)
    except ImportError:
        from airflow.models import Variable
        return Variable.get(chave, default_var=padrao)


def config_remoto():
    usuario = (_var('remoto_usuario') or '').strip()
    cfg = {
        'USUARIO': usuario,
        'SENHA': _var('remoto_password'),
        'DOMINIO': _var('remoto_dominio', 'AMER'),
        'EMAIL_MICROSOFT': _var('remoto_email', f'{usuario.lower()}@iberdrola.com'),
        'PORTAL_URL': _var('remoto_portal_url', PORTAL_URL),
        'TELEGRAM_TOKEN': _var('remoto_telegram_token') or _var('telegram_api_key'),
        'TELEGRAM_CHAT_ID': _var('remoto_telegram_chat_id'),
        'PASSOS_POS_CONEXAO': _var('remoto_passos_pos_conexao', PASSOS_POS_CONEXAO),
    }
    faltando = [k for k, v in (('remoto_usuario', cfg['USUARIO']), ('remoto_password', cfg['SENHA']),
                               ('remoto_telegram_chat_id', cfg['TELEGRAM_CHAT_ID']),
                               ('telegram_api_key', cfg['TELEGRAM_TOKEN'])) if not v]
    if faltando:
        raise RuntimeError(f'Crie as Variables do Airflow: {", ".join(faltando)}')
    return cfg


def preparar_pasta(*partes, limpar=True):
    """Cria (e esvazia) uma pasta dentro de acesso_remoto/."""
    pasta = os.path.join(BASE, *partes)
    if limpar and os.path.isdir(pasta):
        shutil.rmtree(pasta)
    os.makedirs(pasta, exist_ok=True)
    os.chmod(pasta, 0o700)
    return pasta


@contextlib.contextmanager
def trava_portal(espera_max=1800):
    """Uma DAG por vez no portal: o perfil do navegador não pode ser aberto por dois Chromium."""
    os.makedirs(BASE, exist_ok=True)
    with open(os.path.join(BASE, 'portal.lock'), 'w') as f:
        fim = time.time() + espera_max
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.time() > fim:
                    raise RuntimeError('outra DAG está usando o portal há mais de 30 min')
                time.sleep(10)
        try:
            yield
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


# ---------------------------------------------------------------- senha recusada: não insistir
def problema_de_login(texto):
    """A falha foi no usuário ou na senha? Repetir nesse caso pode bloquear o usuário."""
    return bool(re.search(r"BLOQUEADO|SENHA EXPIRADA|Login recusado|etapa '(login|lendo usuário)", texto or ''))


def falhar(texto, ti=None):
    """Encerra a task com erro. Senha recusada não tem nova tentativa e as próximas extrações não rodam."""
    if problema_de_login(texto):
        from airflow.exceptions import AirflowFailException
        if ti:
            ti.xcom_push(key='login_recusado', value=texto.splitlines()[0])
        raise AirflowFailException(texto)
    raise RuntimeError(texto)


def conferir_login_anterior(ti, tarefas):
    """Sem o login no remoto, ou se uma extração anterior parou no login, não tenta de novo com a mesma senha."""
    if not ti:
        return
    if not ti.xcom_pull(task_ids='login_remoto'):
        from airflow.exceptions import AirflowFailException
        raise AirflowFailException('não rodou porque o login no remoto falhou (veja a task login_remoto)')
    for tarefa in tarefas:
        motivo = ti.xcom_pull(task_ids=tarefa, key='login_recusado')
        if motivo:
            from airflow.exceptions import AirflowFailException
            raise AirflowFailException(f'não rodou porque a task {tarefa} parou no login: {motivo}')


# ---------------------------------------------------------------- Telegram
class Telegram:
    def __init__(self, token, chat_id):
        self.url = f'https://api.telegram.org/bot{token}'
        self.chat_id = chat_id

    def _enviar(self, metodo, data, files=None):
        try:
            r = requests.post(f'{self.url}/{metodo}', data={'chat_id': self.chat_id, **data},
                              files=files, timeout=60)
            resp = r.json()
            if not resp.get('ok'):
                log(f'(Telegram recusou o envio: {resp.get("description")})')
                return False
            return True
        except Exception as e:
            log(f'(falha ao enviar no Telegram: {e})')
            return False

    def msg(self, texto):
        return self._enviar('sendMessage', {'text': texto[:4000]})

    def foto(self, caminho, legenda=''):
        with open(caminho, 'rb') as f:
            return self._enviar('sendPhoto', {'caption': legenda[:1000]}, files={'photo': f})


# ---------------------------------------------------------------- portal: login e download dos .rdp
def baixar_rdps(cfg, tg, favoritos, capturas):
    """
    Faz login no portal (uma aprovação no app) e baixa o .rdp de cada favorito.
    Devolve {favorito: caminho do .rdp}. Os .rdp valem ~5 min: abra a sessão logo em seguida.
    """
    from playwright.sync_api import sync_playwright, Error as PWError

    os.makedirs(capturas, exist_ok=True)
    pasta_rdp = preparar_pasta('rdp')
    resultado = {}

    with sync_playwright() as p:
        # Perfil fixo: guarda os cookies da Microsoft ("Continuar conectado"), o que pode
        # evitar novas aprovações enquanto a sessão valer
        contexto = p.chromium.launch_persistent_context(
            os.path.join(BASE, 'perfil_navegador'), headless=True,
            accept_downloads=True, viewport={'width': 1366, 'height': 768})
        try:
            page = contexto.pages[0] if contexto.pages else contexto.new_page()
            log('Abrindo o portal...')
            page.goto(cfg['PORTAL_URL'], wait_until='networkidle', timeout=60000)

            primeiro = page.get_by_text(favoritos[0], exact=True)
            estado = {'numero_enviado': False, 'aviso_tela': False, 'ultima_acao': time.time()}
            feito = set()
            fim_espera = time.time() + 300           # 5 min para o login todo (inclui a aprovação)

            def visivel(seletor):
                loc = page.locator(seletor)
                return loc.count() > 0 and loc.first.is_visible()

            def um_passo():
                """Olha a tela uma vez e faz a ação que couber. Devolve True ao chegar nos Favoritos."""
                if primeiro.count() and primeiro.first.is_visible():
                    return True

                # telas de senha expirada (Microsoft ou NetScaler): para na hora, sem tentar de novo
                expirou = page.get_by_text(re.compile(
                    r'password (has |is )?expired|update your password|senha (expirou|expirada|est[aá] expirada|venceu)'
                    r'|atualiz(e|ar) (a )?sua senha', re.I))
                if visivel('#currentPassword') or visivel('#newPassword') \
                        or (expirou.count() and expirou.first.is_visible()):
                    page.screenshot(path=os.path.join(capturas, '00_senha_expirada.png'))
                    erro = SENHA_EXPIRADA.format(onde='o login do portal')
                    tg.msg(erro)
                    raise RuntimeError(erro)

                if visivel('#login') and visivel('#passwd') and 'netscaler' not in feito:
                    log('NetScaler: usuário e senha')
                    page.fill('#login', cfg['USUARIO'])
                    page.fill('#passwd', cfg['SENHA'])
                    page.press('#passwd', 'Enter')
                    feito.add('netscaler')
                    estado['ultima_acao'] = time.time()
                    return False

                botao = page.get_by_role('button', name=re.compile(r'^(Continue|Continuar)$', re.I))
                if page.get_by_text(re.compile(r'Do you trust|Você confia|Confía', re.I)).count() \
                        and botao.count() and botao.first.is_visible():
                    log('Microsoft: confirmando a conta (Continue)')
                    botao.first.click()
                    estado['ultima_acao'] = time.time()
                    return False

                if visivel('input[name="loginfmt"]') and 'email' not in feito:
                    log('Microsoft: e-mail')
                    page.fill('input[name="loginfmt"]', cfg['EMAIL_MICROSOFT'])
                    page.click('#idSIButton9')
                    feito.add('email')
                    estado['ultima_acao'] = time.time()
                    return False

                if visivel('input[name="passwd"][type="password"]') and 'senha_ms' not in feito:
                    log('Microsoft: senha')
                    page.fill('input[name="passwd"][type="password"]', cfg['SENHA'])
                    page.click('#idSIButton9')
                    feito.add('senha_ms')
                    estado['ultima_acao'] = time.time()
                    return False

                if visivel('#idRichContext_DisplaySign') and not estado['numero_enviado']:
                    numero = page.inner_text('#idRichContext_DisplaySign').strip()
                    aviso = f'Login no portal Neoenergia{cfg.get("MOTIVO", "")}: aprove no app digitando {numero}'
                    log(aviso)
                    tg.msg(aviso)
                    estado['numero_enviado'] = True
                    estado['ultima_acao'] = time.time()
                    return False

                if visivel('#KmsiCheckboxField') or visivel('#KmsiDescription'):
                    log('Microsoft: continuar conectado (Sim)')
                    page.click('#idSIButton9')
                    estado['ultima_acao'] = time.time()
                    return False

                if visivel('#passwordError') or visivel('#usernameError'):
                    page.screenshot(path=os.path.join(capturas, '00_erro_login.png'))
                    erro = page.inner_text('#passwordError' if visivel('#passwordError') else '#usernameError')
                    tg.msg(f'Acesso remoto: login recusado pela Microsoft ({erro.strip()}). '
                           'Confira a Variable remoto_password; não vou tentar de novo com essa senha.')
                    raise RuntimeError(f'Login recusado pela Microsoft: {erro}')

                # tela sem ação conhecida por mais de 30 s: manda o print uma vez
                if not estado['numero_enviado'] and not estado['aviso_tela'] \
                        and time.time() - estado['ultima_acao'] > 30:
                    img = os.path.join(capturas, '00_tela_atual.png')
                    page.screenshot(path=img)
                    tg.foto(img, 'Login no portal: tela atual (se for a aprovação no app, aprove por aqui)')
                    estado['aviso_tela'] = True
                return False

            while time.time() < fim_espera:
                page.wait_for_timeout(2000)
                try:
                    if um_passo():
                        break
                except PWError as e:
                    # a página estava trocando de tela (redirecionamentos do login): tenta de novo
                    log(f'  (tela em transição: {str(e).splitlines()[0][:80]})')

            if not (primeiro.count() and primeiro.first.is_visible()):
                img = os.path.join(capturas, '00_sem_aprovacao.png')
                page.screenshot(path=img)
                tg.foto(img, 'Login no portal: não chegou nos Favoritos em 5 min (tela atual).')
                raise RuntimeError('não chegou na página de Favoritos do portal (aprovação não feita?)')
            log('Login aprovado.')

            # O clique pode baixar direto ou abrir outra aba que baixa: escuta as duas
            downloads = []

            def guardar(download):          # o Playwright exige uma função Python (não aceita list.append)
                downloads.append(download)
            page.on('download', guardar)
            contexto.on('page', lambda aba: aba.on('download', guardar))

            for i, fav in enumerate(favoritos):
                downloads.clear()
                log(f'Baixando o .rdp de "{fav}"...')
                page.get_by_text(fav, exact=True).first.click()
                for _ in range(60):
                    if downloads:
                        break
                    page.wait_for_timeout(500)
                if not downloads:
                    img = os.path.join(capturas, f'00_sem_download_{i}.png')
                    page.screenshot(path=img)
                    tg.foto(img, f'Portal: o clique em "{fav}" não baixou o arquivo de conexão (tela atual).')
                    raise RuntimeError(f'o clique em "{fav}" não baixou o .rdp')
                destino = os.path.join(pasta_rdp, f'{i}.rdp')
                downloads[0].save_as(destino)

                # liga a pasta compartilhada e desliga multimonitor
                with open(destino, encoding='utf-8', errors='ignore') as f:
                    conteudo = f.read()
                conteudo = conteudo.replace('redirectdrives:i:0', 'redirectdrives:i:1')
                conteudo = conteudo.replace('use multimon:i:1', 'use multimon:i:0')
                with open(destino, 'w', encoding='utf-8') as f:
                    f.write(conteudo)
                os.chmod(destino, 0o600)
                resultado[fav] = destino
        finally:
            contexto.close()
    return resultado


# ---------------------------------------------------------------- sessão RDP
def _display_livre():
    for n in range(99, 130):
        if not os.path.exists(f'/tmp/.X{n}-lock') and not os.path.exists(f'/tmp/.X11-unix/X{n}'):
            return f':{n}'
    raise RuntimeError('nenhuma tela virtual livre (:99 a :129)')


def _processo_vivo(pid, nome):
    """O processo existe, não terminou e é mesmo o programa esperado (o número pode ter sido reaproveitado)?"""
    try:
        with open(f'/proc/{pid}/stat') as f:
            if f.read().rsplit(')', 1)[1].split()[0] in 'ZX':
                return False
        with open(f'/proc/{pid}/cmdline', 'rb') as f:
            return nome.encode() in f.read()
    except OSError:
        return False


class SessaoRdp:
    """Os programas rodam soltos da task (start_new_session), para a sessão seguir aberta na próxima."""

    def __init__(self, cfg, tg, pasta_compartilhada, capturas, dados=None):
        self.cfg = cfg
        self.tg = tg
        self.pasta = pasta_compartilhada
        self.capturas = capturas
        dados = dados or {}
        self.display = dados.get('display') or _display_livre()
        self.env = dict(os.environ, DISPLAY=self.display)
        self.pid_xvfb = dados.get('xvfb')
        self.pid_rdp = dados.get('rdp')
        self.janela = dados.get('janela')
        self.aberta_em = dados.get('aberta_em')
        self.n_print = 0

    def salvar(self, ocupada):
        """ocupada: tem script rodando. Se a task morrer no meio, a próxima vê isso e não reaproveita a sessão."""
        dados = {'maquina': socket.gethostname(), 'display': self.display, 'xvfb': self.pid_xvfb, 'rdp': self.pid_rdp,
                 'janela': self.janela, 'pasta': self.pasta, 'aberta_em': self.aberta_em, 'ocupada': ocupada}
        with open(ARQUIVO_SESSAO + '.tmp', 'w') as f:
            json.dump(dados, f)
        os.replace(ARQUIVO_SESSAO + '.tmp', ARQUIVO_SESSAO)

    def x(self, *args):
        return subprocess.run(list(args), env=self.env, capture_output=True, text=True, timeout=60)

    def abrir(self, rdp_path):
        log(f'Iniciando a tela virtual {self.display}...')
        xvfb = subprocess.Popen(['Xvfb', self.display, '-screen', '0', f'{RESOLUCAO}x24', '-nolisten', 'tcp'],
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                start_new_session=True)
        self.pid_xvfb = xvfb.pid
        time.sleep(2)

        log('Conectando o RDP...')
        cmd = ['xfreerdp3', rdp_path,
               f'/d:{self.cfg["DOMINIO"]}', f'/u:{self.cfg["USUARIO"]}', '/from-stdin',
               '/cert:ignore', '+clipboard', f'/size:{RESOLUCAO}',
               f'/drive:remoto,{self.pasta}',                     # \\tsclient\remoto na sessão
               '/kbd:layout:0x00000409']                          # teclado US, para o xdotool digitar certo
        caminho_log = os.path.join(self.capturas, 'xfreerdp.log')
        # senha pela entrada padrão (não aparece no ps). O próprio xfreerdp segura a outra ponta do pipe:
        # assim a entrada dele não fecha quando esta task termina
        ler, escrever = os.pipe()
        try:
            with open(caminho_log, 'w') as saida:
                rdp = subprocess.Popen(cmd, env=self.env, stdin=ler, stdout=saida, stderr=subprocess.STDOUT,
                                       pass_fds=(escrever,), start_new_session=True)
            self.pid_rdp = rdp.pid
            os.write(escrever, (self.cfg['SENHA'] + '\n').encode())
        finally:
            os.close(ler)
            os.close(escrever)
        self.aberta_em = f'{datetime.now():%d/%m %H:%M}'

        for _ in range(30):
            time.sleep(1)
            if rdp.poll() is not None:
                with open(caminho_log, errors='replace') as f:
                    if re.search(r'PASSWORD_(CERTAINLY_)?EXPIRED|PASSWORD_MUST_CHANGE', f.read()):
                        raise RuntimeError(SENHA_EXPIRADA.format(onde='o Windows remoto'))
                raise RuntimeError('o xfreerdp fechou ao conectar (veja xfreerdp.log nas capturas)')
            r = self.x('xdotool', 'search', '--onlyvisible', '--class', 'freerdp')
            if r.stdout.strip():
                self.janela = r.stdout.split()[0]
                break
        if not self.janela:
            raise RuntimeError('a janela do RDP não apareceu')
        log('Sessão RDP aberta.')

    def print(self, nome, enviar=False):
        self.n_print += 1
        nome = f'{self.n_print:02d}_{nome}'
        caminho = os.path.join(self.capturas, f'{nome}.png')
        self.x('import', '-window', 'root', caminho)
        if enviar and os.path.exists(caminho):
            self.tg.foto(caminho, nome)
        log(f'print: {caminho}')
        return caminho

    def focar(self):
        self.x('xdotool', 'windowfocus', '--sync', self.janela)

    def passos(self, roteiro):
        """Executa 'cmd arg; cmd arg; ...': esperar N | print NOME | tecla K | colar TEXTO | digitar TEXTO."""
        for passo in [p.strip() for p in roteiro.split(';') if p.strip()]:
            cmd, _, arg = passo.partition(' ')
            if cmd == 'esperar':
                time.sleep(float(arg))
            elif cmd == 'print':
                self.print(arg or 'tela')
            elif cmd == 'tecla':
                self.focar()
                self.x('xdotool', 'key', '--clearmodifiers', arg)
            elif cmd == 'colar':
                # texto via área de transferência (evita problemas de teclado com \ e acentos).
                # O xclip fica servindo o texto em segundo plano: saída em DEVNULL para não travar.
                subprocess.run(['xclip', '-selection', 'clipboard'], input=arg, text=True, env=self.env,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
                time.sleep(1)
                self.focar()
                self.x('xdotool', 'key', '--clearmodifiers', 'ctrl+v')
            elif cmd == 'digitar':
                self.digitar(arg)
            else:
                raise ValueError(f'passo desconhecido: {passo}')

    def digitar(self, texto):
        """Tecla por tecla: não depende da área de transferência entre as duas máquinas."""
        self.focar()
        self.x('xdotool', 'type', '--clearmodifiers', '--delay', '40', texto)

    def viva(self):
        return _processo_vivo(self.pid_rdp, 'xfreerdp3')

    def fechar(self):
        for pid, nome in ((self.pid_rdp, 'xfreerdp3'), (self.pid_xvfb, 'Xvfb')):
            for sinal in (signal.SIGTERM, signal.SIGKILL):
                if not pid or not _processo_vivo(pid, nome):
                    break
                try:
                    os.kill(pid, sinal)
                except ProcessLookupError:
                    break
                fim = time.time() + 10
                while time.time() < fim and _processo_vivo(pid, nome):
                    time.sleep(0.3)


class AcompanharLog:
    """Repete no log da task cada linha nova do log do script remoto, na hora em que ela aparece."""
    AVISAR_PARADO = 60                  # sem linha nova por este tempo (s): diz em que passo está

    def __init__(self, caminho):
        self.caminho = caminho
        self.mostradas = 0
        self.ultima = ''
        self.mudou = self.avisou = time.time()

    def olhar(self, fim=False):
        try:
            with open(self.caminho, encoding='utf-8-sig', errors='replace') as f:
                texto = f.read()
        except OSError:
            texto = ''
        linhas = texto.splitlines()
        if texto and not texto.endswith('\n') and not fim:
            linhas.pop()                # linha ainda sendo gravada: mostra na próxima vez
        if len(linhas) < self.mostradas:
            self.mostradas = 0          # o script recomeçou o log
        novas = linhas[self.mostradas:]
        for linha in novas:
            print('   remoto | ' + linha, flush=True)
        self.mostradas = len(linhas)
        agora = time.time()
        if novas:
            self.ultima = novas[-1].strip()
            self.mudou = self.avisou = agora
        elif not fim and agora - self.avisou >= self.AVISAR_PARADO:
            log(f'... há {int(agora - self.mudou)} s em: {self.ultima or "esperando o script começar"}')
            self.avisou = agora


def esperar_status(pasta, arquivo_status, arquivo_log, limite, sessao):
    """Espera o script remoto gravar o arquivo de status. Devolve o texto dele ou None (tempo esgotado)."""
    caminho = os.path.join(pasta, arquivo_status)
    caminho_log = os.path.join(pasta, arquivo_log)
    fim = time.time() + limite
    avisou_parado = False
    limite_inicio = time.time() + TEMPO_MAX_INICIO
    acompanhar = AcompanharLog(caminho_log)
    try:
        while time.time() < fim:
            acompanhar.olhar()
            if not sessao.viva():
                raise RuntimeError('a sessão RDP fechou antes do script terminar')
            # script sem avançar há 3 min: provavelmente uma janela esperando resposta -> print
            if not avisou_parado and os.path.exists(caminho_log) \
                    and time.time() - os.path.getmtime(caminho_log) > 180:
                sessao.print('parado_3min', enviar=True)
                avisou_parado = True
            if os.path.exists(caminho):
                time.sleep(2)  # garante que terminou de gravar
                with open(caminho, encoding='utf-8-sig', errors='replace') as f:
                    return f.read().strip()
            # nem começou: não adianta esperar o tempo todo
            if time.time() > limite_inicio and not os.path.exists(caminho_log):
                return f'ERRO: o script remoto não começou em {TEMPO_MAX_INICIO // 60} min (não criou o {arquivo_log})'
            time.sleep(5)
        return None
    finally:
        acompanhar.olhar(fim=True)


def _saidas(pasta):
    return sorted(glob.glob(os.path.join(pasta, 'saida_*.txt')))


def abrir_script(sessao, pasta, comando, arquivo_log, tentativas=3, espera=40):
    """
    Roda o comando pelo Executar (Win+R) e confere se ele abriu: o log ou o arquivo de saída aparece na pasta.
    Às vezes a sessão ainda não aceita o Win+R; nesse caso tenta de novo.

    O comando vai num .cmd da pasta compartilhada, e o Executar só chama esse arquivo: ele corta o que passa
    de 259 caracteres, contados depois de trocar %TEMP% pelo caminho completo (que muda com o nº da sessão).
    Os arquivos têm nome novo a cada tentativa, para não disputar com um comando anterior ainda aberto.
    """
    linha = comando.removeprefix('cmd /c ')
    for n in range(1, tentativas + 1):
        hora = f'{datetime.now():%H%M%S}'
        with open(os.path.join(pasta, f'r{hora}.cmd'), 'w', encoding='ascii', newline='\r\n') as f:
            f.write('@' + linha.replace(ARQUIVO_SAIDA, f'saida_{hora}.txt') + '\n')
        modo = 'digitar' if n == 2 else 'colar'         # digitando, servidor lento já embaralhou o texto
        visivel = n == tentativas
        # na última, a janela fica aberta (/k) para o print mostrar o erro
        comando = f'cmd /{"k" if visivel else "c"} \\\\tsclient\\remoto\\r{hora}.cmd'
        log(f'Abrindo o script na máquina remota (tentativa {n} de {tentativas}, {modo}'
            f'{", janela aberta" if visivel else ""})...')
        # Escape fecha o aviso do Citrix Receiver que às vezes aparece (ou o Executar que ficou aberto).
        # Os prints mostram se o Executar abriu com o comando e o que apareceu depois do Enter
        sessao.passos(f'tecla Escape; esperar 2; tecla super+r; esperar 3; {modo} {comando}; esperar 2; '
                      f'print executar_{n}; tecla Return; esperar 2; print depois_do_enter_{n}')
        fim = time.time() + espera
        while time.time() < fim:
            if os.path.exists(os.path.join(pasta, arquivo_log)) or _saidas(pasta):
                log('O script abriu.')
                return True
            if not sessao.viva():
                raise RuntimeError('a sessão RDP fechou antes de o script abrir')
            time.sleep(2)
        if visivel:
            sessao.print('erro_do_comando', enviar=True)
    return False


def _eventos(log_windows, ids):
    return ("powershell -NoProfile -Command \"Get-WinEvent -FilterHashtable @{LogName='" + log_windows + "';Id=" + ids
            + ";StartTime=(Get-Date).AddMinutes(-20)} | Format-List TimeCreated,Id,Message | Out-String -Width 300\"")


# Só consultas: nada aqui executa nem altera o script de extração
TESTES_DIAGNOSTICO = (
    ('maquina', 'hostname'),
    ('ultimos comandos que chegaram ao Executar',
     r'reg query HKCU\Software\Microsoft\Windows\CurrentVersion\Explorer\RunMRU'),
    ('scripts na pasta temporaria', r'dir "%TEMP%\*.ps1"'),
    ('PowerShell', 'powershell -NoProfile -Command "$PSVersionTable.PSVersion.ToString(); '
                   '$ExecutionContext.SessionState.LanguageMode; Get-ExecutionPolicy -List | Out-String"'),
    ('bloqueios do antivirus (20 min)', _eventos('Microsoft-Windows-Windows Defender/Operational', '1116,1117,1121,1126')),
    ('bloqueios de programas (20 min)', _eventos('Microsoft-Windows-AppLocker/EXE and DLL', '8004')),
    ('bloqueios de scripts (20 min)', _eventos('Microsoft-Windows-AppLocker/MSI and Script', '8007')),
)


def escrever_diagnostico(pasta):
    """Grava o diag.cmd na pasta compartilhada. Ele responde em diag.txt e termina com a linha FIM."""
    linhas = ['@echo off', r'set S=\\tsclient\remoto\diag.txt', 'echo inicio >%S%']
    for nome, comando in TESTES_DIAGNOSTICO:
        linhas += [f'echo ### {nome} >>%S%', f'{comando} >>%S% 2>&1']
    linhas.append('echo FIM >>%S%')
    with open(os.path.join(pasta, 'diag.cmd'), 'w', encoding='ascii', newline='\r\n') as f:
        f.write('\n'.join(linhas) + '\n')


def diagnosticar(sessao, pasta, espera=150):
    """
    O comando não abriu: roda as consultas do diag.cmd e mostra as respostas no log. A linha digitada é
    curta de propósito: num servidor lento, linhas longas chegaram com letras fora de ordem.
    """
    log('Diagnóstico: consultando a máquina remota...')
    escrever_diagnostico(pasta)
    resposta = os.path.join(pasta, 'diag.txt')
    texto = ''
    for _ in range(2):
        sessao.passos('tecla Escape; esperar 2; tecla super+r; esperar 3; '
                      r'digitar cmd /c \\tsclient\remoto\diag.cmd; esperar 1; print diagnostico; tecla Return')
        fim = time.time() + espera
        while time.time() < fim:
            time.sleep(3)
            if os.path.exists(resposta):
                with open(resposta, encoding='cp850', errors='replace') as f:
                    texto = f.read()
                if texto.rstrip().endswith('FIM'):
                    break
            elif time.time() > fim - espera + 40:
                break                       # nem começou: tenta mais uma vez
        if texto:
            break
    if not texto:
        log('O diagnóstico também não abriu na máquina remota (veja o print diagnostico).')
    elif not texto.rstrip().endswith('FIM'):
        log('O diagnóstico parou no meio: a última parte abaixo é a que não respondeu.')
    for linha in [x.rstrip() for x in texto.splitlines() if x.strip()][:200]:
        print('   diag | ' + linha[:400])


# ---------------------------------------------------------------- sessão única para várias tasks
def _ler_sessao():
    try:
        with open(ARQUIVO_SESSAO) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def fechar_sessao(cfg, tg, capturas):
    """Faz logoff e fecha a sessão aberta, se houver."""
    dados = _ler_sessao()
    if not dados:
        log('Não há sessão remota aberta.')
        return
    if dados['maquina'] != socket.gethostname():
        raise RuntimeError(f'a sessão remota foi aberta em outra máquina ({dados["maquina"]}); feche por lá')
    sessao = SessaoRdp(cfg, tg, dados['pasta'], capturas, dados)
    try:
        if sessao.viva():
            log('Fechando a sessão remota (logoff)...')
            sessao.passos(PASSOS_FECHAR)
    except Exception as e:
        log(f'(logoff não confirmado: {e})')
    finally:
        sessao.fechar()
        os.remove(ARQUIVO_SESSAO)
    log('Sessão remota fechada.')


def abrir_sessao(cfg, tg, capturas):
    """Login no portal (uma aprovação no app) e sessão RDP pronta na área de trabalho."""
    if _ler_sessao():
        log('Tinha sobrado uma sessão anterior: fechando antes de abrir outra.')
        fechar_sessao(cfg, tg, capturas)
    rdp = baixar_rdps(cfg, tg, [FAVORITO_GSE], capturas)[FAVORITO_GSE]
    sessao = SessaoRdp(cfg, tg, preparar_pasta('compartilhada', 'sessao'), capturas)
    pronta = False
    try:
        sessao.abrir(rdp)
        sessao.passos(cfg['PASSOS_POS_CONEXAO'])
        if not sessao.viva():
            raise RuntimeError('a sessão RDP fechou logo depois de conectar')
        sessao.salvar(ocupada=False)
        pronta = True
    except Exception as e:
        tg.msg(f'Acesso remoto: {e}')
        try:
            sessao.print('erro', enviar=True)
        except Exception:
            pass
        raise
    finally:
        if not pronta:                   # inclusive se o Airflow interromper a task
            sessao.fechar()
        if os.path.exists(rdp):
            os.remove(rdp)
    log('Sessão remota pronta.')
    return sessao


def _obter_sessao(cfg, tg, capturas):
    dados = _ler_sessao()
    if dados and dados['maquina'] != socket.gethostname():
        raise RuntimeError(f'a sessão remota foi aberta em outra máquina ({dados["maquina"]}): '
                           'as tasks desta DAG precisam rodar no mesmo servidor')
    if dados and not dados['ocupada']:
        sessao = SessaoRdp(cfg, tg, dados['pasta'], capturas, dados)
        if sessao.viva():
            log(f'Usando a sessão remota aberta em {sessao.aberta_em}.')
            return sessao
    log('A sessão remota não está mais disponível: fazendo outro login (pede uma nova aprovação).')
    return abrir_sessao(cfg, tg, capturas)


def rodar_na_sessao(cfg, tg, script, arquivo_login, texto_login, comando, arquivo_status, arquivo_log,
                    limite, capturas):
    """
    Roda um script na sessão aberta e espera o arquivo de status. Devolve (status, pasta compartilhada);
    status é 'OK', 'ERRO: ...' ou None (tempo esgotado). A sessão só segue aberta se o script respondeu.
    """
    sessao = _obter_sessao(cfg, tg, capturas)
    pasta = sessao.pasta
    status, respondeu, diagnosticado = None, False, False
    login = os.path.join(pasta, arquivo_login)   # o script remoto apaga ao ler
    try:
        for nome in os.listdir(pasta):           # sobras da extração anterior
            os.remove(os.path.join(pasta, nome))
        shutil.copy(script, pasta)
        with open(os.open(login, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600), 'w',
                  encoding='cp1252', newline='\r\n') as f:
            f.write(texto_login)
        sessao.salvar(ocupada=True)
        if abrir_script(sessao, pasta, comando, arquivo_log):
            log('Acompanhando o script remoto:')
            status = esperar_status(pasta, arquivo_status, arquivo_log, limite, sessao)
            respondeu = os.path.exists(os.path.join(pasta, arquivo_status))
            for gz in glob.glob(os.path.join(pasta, '*.gz')) if status == 'OK' else ():
                with gzip.open(gz) as origem, open(gz[:-3], 'wb') as destino:      # confere o CRC ao ler
                    shutil.copyfileobj(origem, destino)
                os.remove(gz)
        else:
            status = 'ERRO: o comando não abriu na máquina remota (veja o diagnóstico no log da task)'
            diagnosticar(sessao, pasta)
            diagnosticado = True
        if _saidas(pasta):                       # nome fixo para quem lê depois
            shutil.copyfile(_saidas(pasta)[-1], os.path.join(pasta, ARQUIVO_SAIDA))
        # se o script remoto já deixou o print do erro na pasta, não manda a mesma tela de novo
        tem_print = any(n.lower().endswith('.png') for n in os.listdir(pasta))
        sessao.print('final', enviar=status != 'OK' and not diagnosticado and not (status and tem_print))
    except Exception as e:
        log(f'ERRO: {e}')
        try:
            sessao.print('erro', enviar=True)
        except Exception:
            pass
        status = status or f'ERRO: {e}'
    finally:
        if os.path.exists(login):                # se o script não chegou a ler, apaga aqui
            os.remove(login)
    # script que respondeu, mesmo com erro, não está mais rodando. Nos outros casos a sessão fica marcada
    # como ocupada, e a próxima tentativa abre outra (que pode cair em outro servidor)
    if respondeu and sessao.viva():
        sessao.salvar(ocupada=False)
    return status, pasta


# ---------------------------------------------------------------- tasks
def login_remoto(ti=None, **_):
    cfg = config_remoto()
    tg = Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID'])
    with trava_portal():
        try:
            sessao = abrir_sessao(cfg, tg, preparar_pasta('capturas', 'login'))
        except RuntimeError as e:
            falhar(str(e), ti)
    return sessao.aberta_em


def fechar_remoto(**_):
    cfg = config_remoto()
    tg = Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID'])
    with trava_portal():
        fechar_sessao(cfg, tg, preparar_pasta('capturas', 'fechar'))
