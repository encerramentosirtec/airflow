"""
Extração dos relatórios MATERIAL UAR ATIVO e MATERIAL UAR ATUALIZADO do GSE.Oper (máquina remota
"GSE Coelba - Forn") e envio para a pasta "uar" do Google Drive, de onde a DAG atualiza_uar lê.

O script que roda dentro da máquina remota é o include/remoto/oper.ps1 (grupo MCPSE, período de
um ano atrás até hoje, regionais OESTE e SUDOESTE).
"""
import os
import shutil

import pandas as pd

from src import acesso_remoto as ar

PATH = os.getenv('AIRFLOW_HOME') or os.path.expanduser('~/airflow')
SCRIPT_OPER = os.path.join(PATH, 'include', 'remoto', 'oper.ps1')
FAVORITO_GSE = 'GSE Coelba - Forn'
ARQUIVOS = ('uar_ativo.txt', 'uar_atualizado.txt')
PASTA_SAIDA = os.path.join(PATH, 'downloads', 'oper')
TEMPO_MAX_SCRIPT = 20 * 60          # o oper.ps1 leva ~2 min; folga para pesquisas lentas

# Roda pelo Executar (Win+R) na máquina remota. Copia o script para o %TEMP% antes de rodar:
# scripts direto da rede (\\tsclient) podem ser bloqueados pela política de execução.
# A saída do PowerShell vai para saida.txt: é onde aparece o erro se o script nem começar.
# O Executar aceita no máximo 259 caracteres.
COMANDO_OPER = ('cmd /c copy /y \\\\tsclient\\remoto\\oper.ps1 "%TEMP%\\oper.ps1" >nul & '
                'powershell -NoProfile -ExecutionPolicy Bypass -File "%TEMP%\\oper.ps1" -Pasta \\\\tsclient\\remoto >\\\\tsclient\\remoto\\saida.txt 2>&1')


def _ultimas_linhas(caminho, n=10, codificacao='utf-8-sig'):
    if not os.path.exists(caminho):
        return []
    with open(caminho, encoding=codificacao, errors='replace') as f:
        return f.read().strip().splitlines()[-n:]


def _ler_relatorio(caminho):
    """Lê o .txt exportado pelo Oper do mesmo jeito que a DAG atualiza_uar."""
    return pd.read_csv(caminho, sep='#', encoding='ISO-8859-1', skiprows=3, on_bad_lines='skip')


def extrair_uar_oper(**_):
    cfg = ar.config_remoto()
    # sem usar a senha da rede no lugar: uma senha errada conta para o bloqueio do usuário no Oper
    senha_oper = ar._var('oper_password')
    if not senha_oper:
        raise RuntimeError('Crie a Variable oper_password no Airflow com a senha do GSE.Oper '
                           '(a remoto_password é só do portal e do Windows remoto)')
    tg = ar.Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID'])
    if not os.path.exists(SCRIPT_OPER):
        raise FileNotFoundError(f'script do Oper não encontrado: {SCRIPT_OPER}')

    capturas = ar.preparar_pasta('capturas', 'oper')
    pasta = ar.preparar_pasta('compartilhada', 'oper')       # vira \\tsclient\remoto na sessão
    shutil.copy(SCRIPT_OPER, pasta)

    with ar.trava_portal():
        rdp = ar.baixar_rdps(cfg, tg, [FAVORITO_GSE], capturas)[FAVORITO_GSE]

        # login do Oper (usuário sem o domínio e a senha do Oper); o oper.ps1 apaga ao ler
        login = os.path.join(pasta, 'login_oper.txt')
        with open(login, 'w', encoding='cp1252', newline='\r\n') as f:
            f.write(f'{cfg["USUARIO"]}\n{senha_oper}\n')
        os.chmod(login, 0o600)
        try:
            status = ar.executar_script_remoto(cfg, tg, rdp, pasta, COMANDO_OPER, 'oper.status', 'oper.log',
                                               TEMPO_MAX_SCRIPT, capturas)
        finally:
            if os.path.exists(login):            # se o script não chegou a ler, apaga aqui
                os.remove(login)
            if os.path.exists(rdp):
                os.remove(rdp)

    # guarda o log e os prints do script junto com as capturas
    for nome in os.listdir(pasta):
        if nome in ('oper.log', 'saida.txt') or (nome.startswith('oper_') and nome.endswith('.png')):
            shutil.copy(os.path.join(pasta, nome), capturas)
    ar.log(f'Status do Oper: {status}')
    for linha in _ultimas_linhas(os.path.join(pasta, 'oper.log'), 150):
        print('   oper.log | ' + linha)
    saida = _ultimas_linhas(os.path.join(pasta, 'saida.txt'), 20, 'cp850')   # página de código do cmd
    if not os.path.exists(os.path.join(pasta, 'oper.log')):      # o mesmo conteúdo do oper.log: só serve se ele faltar
        for linha in saida:
            print('   saida.txt | ' + linha)

    if status != 'OK':
        resumo = f'Extração UAR (Oper): {status or "sem resposta do script (tempo esgotado)"}'
        ultimas = _ultimas_linhas(os.path.join(pasta, 'oper.log'), 8) or saida[-8:]
        causa_conhecida = any(t in (status or '') for t in ('BLOQUEADO', 'SENHA EXPIRADA'))
        if ultimas and not causa_conhecida:
            resumo += '\n\nÚltimos passos do script:\n' + '\n'.join(ultimas)
        tg.msg(resumo)
        # só o último print; os demais ficam em acesso_remoto/capturas/oper
        prints = sorted(n for n in os.listdir(pasta) if n.startswith('oper_') and n.endswith('.png'))
        if prints:
            tg.foto(os.path.join(pasta, prints[-1]), prints[-1])
        raise RuntimeError(resumo)

    # confere os arquivos antes de seguir
    os.makedirs(PASTA_SAIDA, exist_ok=True)
    linhas = {}
    for nome in ARQUIVOS:
        origem = os.path.join(pasta, nome)
        if not os.path.exists(origem) or os.path.getsize(origem) == 0:
            raise RuntimeError(f'o Oper terminou OK, mas {nome} não foi gerado')
        df = _ler_relatorio(origem)
        if df.empty or 'STATUS' not in df.columns:
            raise RuntimeError(f'{nome} veio sem dados ou sem a coluna STATUS (colunas: {list(df.columns)[:8]})')
        shutil.copy(origem, os.path.join(PASTA_SAIDA, nome))
        linhas[nome] = len(df)
        ar.log(f'{nome}: {len(df)} linha(s)')
    return linhas


def enviar_uar_drive(ti=None, **_):
    from src.google_drive import GoogleDrive

    drive = GoogleDrive()
    # mesma pasta de onde a DAG atualiza_uar lê: "uar" dentro da pasta raiz do GoogleDrive
    pasta_uar = drive.buscar_pasta_por_nome('uar')
    for nome in ARQUIVOS:
        r = drive.enviar_arquivo(os.path.join(PASTA_SAIDA, nome), pasta_id=pasta_uar, nome=nome)
        ar.log(f'{nome} enviado ao Drive (id {r.get("id")}, {r.get("modifiedTime")})')

    linhas = (ti.xcom_pull(task_ids='extrair_uar_oper') if ti else None) or {}
    try:
        cfg = ar.config_remoto()
        detalhes = ', '.join(f'{k.replace(".txt", "")}: {v} linhas' for k, v in linhas.items())
        ar.Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID']).msg(
            f'UAR do Oper atualizado no Drive ({detalhes}). A DAG atualiza_uar atualiza a base em seguida.')
    except Exception as e:
        ar.log(f'(aviso no Telegram não enviado: {e})')
