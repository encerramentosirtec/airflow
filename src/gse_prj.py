"""
Extração das pesquisas de projetos do GSE (máquina remota "GSE Coelba - Forn") e envio para a pasta
"prj" do Google Drive, de onde a DAG atualizar_prj lê prj.csv e correcoes.csv.

O script que roda dentro da máquina remota é o include/remoto/gse.ps1.
"""
import csv
import os
import shutil

from src import acesso_remoto as ar
from src.oper_uar import _ultimas_linhas

PATH = os.getenv('AIRFLOW_HOME') or os.path.expanduser('~/airflow')
SCRIPT_GSE = os.path.join(PATH, 'include', 'remoto', 'gse.ps1')
ARQUIVOS = ('prj.csv', 'correcoes.csv')
COLUNAS_MINIMAS = 20                # a atualizar_prj usa até a coluna T
PASTA_SAIDA = os.path.join(PATH, 'downloads', 'gse')
TEMPO_MAX_SCRIPT = 60 * 60

COMANDO_GSE = ('cmd /c copy /y \\\\tsclient\\remoto\\gse.ps1 "%TEMP%\\gse.ps1" >nul & '
               'powershell -NoProfile -ExecutionPolicy Bypass -File "%TEMP%\\gse.ps1" '
               '-Pasta \\\\tsclient\\remoto >\\\\tsclient\\remoto\\saida.txt 2>&1')


def _conferir_csv(caminho):
    """Confere se dá para ler como a atualizar_prj lê (utf-8, ponto e vírgula). Não altera o arquivo."""
    nome = os.path.basename(caminho)
    if not os.path.exists(caminho) or os.path.getsize(caminho) == 0:
        raise RuntimeError(f'o GSE terminou OK, mas {nome} não foi gerado')
    try:
        with open(caminho, encoding='utf-8-sig', newline='') as f:
            # o GSE não usa aspas para proteger texto: uma aspa solta na descrição é só um caractere
            leitor = csv.reader(f, delimiter=';', quoting=csv.QUOTE_NONE)
            cabecalho = next(leitor)
            linhas = sum(1 for linha in leitor if linha)
    except UnicodeDecodeError as e:
        raise RuntimeError(f'{nome} não está em utf-8, que é o que a atualizar_prj espera: {e}')
    if len(cabecalho) < COLUNAS_MINIMAS or not linhas:
        raise RuntimeError(f'{nome} veio com {len(cabecalho)} coluna(s) e {linhas} linha(s): {cabecalho[:5]}')
    return linhas


def extrair_prj_gse(ti=None, **_):
    ar.conferir_login_anterior(ti, ('extrair_uar_oper', 'extrair_pagamento_oper'))
    cfg = ar.config_remoto()
    cfg['MOTIVO'] = ' (nova sessão para projetos do GSE)'      # só aparece se a sessão tiver caído
    senha = ar._var('oper_password')         # o GSE usa a mesma senha do Oper
    if not senha:
        raise RuntimeError('Crie a Variable oper_password no Airflow com a senha do Oper/GSE')
    tg = ar.Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID'])
    if not os.path.exists(SCRIPT_GSE):
        raise FileNotFoundError(f'script do GSE não encontrado: {SCRIPT_GSE}')

    capturas = ar.preparar_pasta('capturas', 'gse')
    with ar.trava_portal():
        try:
            status, pasta = ar.rodar_na_sessao(cfg, tg, SCRIPT_GSE, 'login_gse.txt', f'{cfg["USUARIO"]}\n{senha}\n',
                                               COMANDO_GSE, 'gse.status', 'gse.log', TEMPO_MAX_SCRIPT, capturas)
        except RuntimeError as e:                # não conseguiu abrir a sessão
            ar.falhar(str(e), ti)

    for nome in os.listdir(pasta):
        if nome in ('gse.log', ar.ARQUIVO_SAIDA) or (nome.startswith('gse_') and nome.endswith('.png')):
            shutil.copy(os.path.join(pasta, nome), capturas)
    ar.log(f'Status do GSE: {status}')
    saida = _ultimas_linhas(os.path.join(pasta, ar.ARQUIVO_SAIDA), 20, 'cp850')
    if not os.path.exists(os.path.join(pasta, 'gse.log')):
        for linha in saida:
            print('   saida.txt | ' + linha)

    if status != 'OK':
        resumo = f'Extração PRJ (GSE): {status or "sem resposta do script (tempo esgotado)"}'
        ultimas = _ultimas_linhas(os.path.join(pasta, 'gse.log'), 8) or saida[-8:]
        if ultimas and not any(t in (status or '') for t in ('BLOQUEADO', 'SENHA EXPIRADA')):
            resumo += '\n\nÚltimos passos do script:\n' + '\n'.join(ultimas)
        tg.msg(resumo)
        prints = sorted(n for n in os.listdir(pasta) if n.startswith('gse_') and n.endswith('.png'))
        if prints:
            tg.foto(os.path.join(pasta, prints[-1]), prints[-1])
        ar.falhar(resumo, ti)

    os.makedirs(PASTA_SAIDA, exist_ok=True)
    linhas = {}
    for nome in ARQUIVOS:
        origem = os.path.join(pasta, nome)
        linhas[nome] = _conferir_csv(origem)
        shutil.copy(origem, os.path.join(PASTA_SAIDA, nome))
        ar.log(f'{nome}: {linhas[nome]} projeto(s)')
    return linhas


def enviar_prj_drive(ti=None, **_):
    from src.google_drive import GoogleDrive

    drive = GoogleDrive()
    pasta_prj = drive.buscar_pasta_por_nome('prj')           # ao lado da "uar", na pasta raiz
    for nome in ARQUIVOS:
        r = drive.enviar_arquivo(os.path.join(PASTA_SAIDA, nome), pasta_id=pasta_prj, nome=nome, mimetype='text/csv')
        ar.log(f'{nome} enviado ao Drive (id {r.get("id")}, {r.get("modifiedTime")})')

    linhas = (ti.xcom_pull(task_ids='extrair_prj_gse') if ti else None) or {}
    try:
        cfg = ar.config_remoto()
        detalhes = ', '.join(f'{k.replace(".csv", "")}: {v} projetos' for k, v in linhas.items())
        ar.Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID']).msg(
            f'PRJ do GSE atualizado no Drive ({detalhes}). A DAG atualizar_prj atualiza as bases em seguida.')
    except Exception as e:
        ar.log(f'(aviso no Telegram não enviado: {e})')
