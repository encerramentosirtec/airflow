"""
Acesso remoto às máquinas da Coelba: portal da Neoenergia (Citrix Gateway + login Microsoft
com aprovação no app) e sessão RDP numa tela virtual (Xvfb + xfreerdp3).

Fluxo usado pelas DAGs:
    cfg = config_remoto()
    tg = Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID'])
    with trava_portal():
        rdps = baixar_rdps(cfg, tg, ['GSE Coelba - Forn'], capturas)   # o número da aprovação vai para o Telegram
    status = executar_script_remoto(cfg, tg, rdps['GSE Coelba - Forn'], pasta, comando, 'oper.status', ...)

A pasta compartilhada aparece na sessão remota como \\\\tsclient\\remoto. Só ela é compartilhada,
nunca a pasta do Airflow inteira.

Variables do Airflow:
    remoto_usuario            usuário da rede, sem domínio (ex.: E926624)
    remoto_password           senha da rede: portal e Windows remoto (o nome tem "password" para o Airflow mascarar)
    oper_password             senha do GSE.Oper, só para a DAG extrai_uar_oper (diferente da senha da rede)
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
import os
import re
import shutil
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
                    aviso = f'Login no portal Neoenergia: aprove no app digitando {numero}'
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
                    page.screenshot(path=os.path.join(capturas, f'00_sem_download_{i}.png'))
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


class SessaoRdp:
    def __init__(self, cfg, tg, pasta_compartilhada, capturas):
        self.cfg = cfg
        self.tg = tg
        self.pasta = pasta_compartilhada
        self.capturas = capturas
        self.display = _display_livre()
        self.env = dict(os.environ, DISPLAY=self.display)
        self.xvfb = None
        self.rdp = None
        self.janela = None
        self.n_print = 0
        self.log_rdp = None

    def x(self, *args):
        return subprocess.run(list(args), env=self.env, capture_output=True, text=True, timeout=60)

    def abrir(self, rdp_path):
        log(f'Iniciando a tela virtual {self.display}...')
        self.xvfb = subprocess.Popen(['Xvfb', self.display, '-screen', '0', f'{RESOLUCAO}x24', '-nolisten', 'tcp'],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(2)

        log('Conectando o RDP...')
        cmd = ['xfreerdp3', rdp_path,
               f'/d:{self.cfg["DOMINIO"]}', f'/u:{self.cfg["USUARIO"]}', '/from-stdin',
               '/cert:ignore', '+clipboard', f'/size:{RESOLUCAO}',
               f'/drive:remoto,{self.pasta}',                     # \\tsclient\remoto na sessão
               '/kbd:layout:0x00000409']                          # teclado US, para o xdotool digitar certo
        self.log_rdp = open(os.path.join(self.capturas, 'xfreerdp.log'), 'w')
        self.rdp = subprocess.Popen(cmd, env=self.env, stdin=subprocess.PIPE, stdout=self.log_rdp,
                                    stderr=subprocess.STDOUT, text=True)
        self.rdp.stdin.write(self.cfg['SENHA'] + '\n')            # senha via stdin (não aparece no ps)
        self.rdp.stdin.flush()

        for _ in range(30):
            time.sleep(1)
            if self.rdp.poll() is not None:
                with open(self.log_rdp.name, errors='replace') as f:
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
        return self.rdp is not None and self.rdp.poll() is None

    def fechar(self):
        for proc in (self.rdp, self.xvfb):
            if proc and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()
        if self.log_rdp:
            self.log_rdp.close()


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


def abrir_script(sessao, pasta, comando, arquivo_log, tentativas=2, espera=40):
    """
    Roda o comando pelo Executar (Win+R) e confere se ele abriu: o log ou o saida.txt aparece na pasta.
    Às vezes a sessão ainda não aceita o Win+R; nesse caso tenta de novo.
    """
    sinais = [os.path.join(pasta, n) for n in (arquivo_log, ARQUIVO_SAIDA)]
    for n in range(1, tentativas + 1):
        modo = 'colar' if n == 1 else 'digitar'         # se colar não funcionar, digita
        visivel = n == tentativas
        if visivel:
            # o mesmo comando, mas a janela fica aberta (/k) para o print mostrar o erro
            comando = comando.replace('cmd /c ', 'cmd /k ', 1)
        log(f'Abrindo o script na máquina remota (tentativa {n} de {tentativas}, {modo}'
            f'{", janela aberta" if visivel else ""})...')
        # Escape fecha o aviso do Citrix Receiver que às vezes aparece (ou o Executar que ficou aberto).
        # Os prints mostram se o Executar abriu com o comando e o que apareceu depois do Enter
        sessao.passos(f'tecla Escape; esperar 2; tecla super+r; esperar 3; {modo} {comando}; esperar 2; '
                      f'print executar_{n}; tecla Return; esperar 2; print depois_do_enter_{n}')
        fim = time.time() + espera
        while time.time() < fim:
            if any(os.path.exists(c) for c in sinais):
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


def executar_script_remoto(cfg, tg, rdp_path, pasta, comando, arquivo_status, arquivo_log,
                           limite, capturas):
    """
    Abre a sessão RDP, roda `comando` pelo Executar (Win+R), espera o arquivo de status na pasta
    compartilhada, faz logoff e fecha. Devolve o status ('OK', 'ERRO: ...' ou None).
    """
    sessao = SessaoRdp(cfg, tg, pasta, capturas)
    status = None
    diagnosticado = False
    try:
        sessao.abrir(rdp_path)
        sessao.passos(cfg['PASSOS_POS_CONEXAO'])
        if abrir_script(sessao, pasta, comando, arquivo_log):
            log('Acompanhando o script remoto:')
            status = esperar_status(pasta, arquivo_status, arquivo_log, limite, sessao)
        else:
            status = 'ERRO: o comando não abriu na máquina remota (veja o diagnóstico no log da task)'
            diagnosticar(sessao, pasta)
            diagnosticado = True
        # se o script remoto já deixou o print do erro na pasta, não manda a mesma tela de novo
        tem_print = any(n.lower().endswith('.png') for n in os.listdir(pasta))
        sessao.print('final', enviar=status != 'OK' and not diagnosticado and not (status and tem_print))
        sessao.passos(PASSOS_FECHAR)
    except Exception as e:
        log(f'ERRO: {e}')
        try:
            sessao.print('erro', enviar=True)
        except Exception:
            pass
        status = status or f'ERRO: {e}'
    finally:
        sessao.fechar()
    return status
