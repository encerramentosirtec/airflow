"""
Extração dos relatórios MATERIAL UAR ATIVO e MATERIAL UAR ATUALIZADO do GSE.Oper (máquina remota
"GSE Coelba - Forn") e envio para a pasta "uar" do Google Drive, de onde a DAG atualiza_uar lê.

O script que roda dentro da máquina remota é o include/remoto/oper.ps1 (grupo MCPSE, período de
um ano atrás até hoje, regionais OESTE e SUDOESTE).

Com -Modo pagamento, o mesmo script baixa os atendimentos do relatório Turma > Pagamento Turma, do dia
1 do mês até hoje. Se o último relatório for de antes do dia 1, o período começa no dia dele. Os arquivos
ficam em downloads/oper_pagamento.
"""
import os
import shutil
from datetime import date

import pandas as pd

from src import acesso_remoto as ar

PATH = os.getenv('AIRFLOW_HOME') or os.path.expanduser('~/airflow')
SCRIPT_OPER = os.path.join(PATH, 'include', 'remoto', 'oper.ps1')
ARQUIVOS = ('uar_ativo.txt', 'uar_atualizado.txt')
PASTA_SAIDA = os.path.join(PATH, 'downloads', 'oper')
ARQUIVOS_PAGAMENTO = ('pagamento_oeste.txt', 'pagamento_sudoeste.txt')
PASTA_PAGAMENTO = os.path.join(PATH, 'downloads', 'oper_pagamento')
TEMPO_MAX_SCRIPT = 20 * 60          # o oper.ps1 leva ~2 min; folga para pesquisas lentas

# Roda pelo Executar (Win+R) na máquina remota. Copia o script para o %TEMP% antes de rodar:
# scripts direto da rede (\\tsclient) podem ser bloqueados pela política de execução.
# A saída do PowerShell vai para saida.txt: é onde aparece o erro se o script nem começar.
# O Executar aceita no máximo 259 caracteres.
COMANDO_OPER = ('cmd /c copy /y \\\\tsclient\\remoto\\oper.ps1 "%TEMP%\\oper.ps1" >nul & '
                'powershell -NoProfile -ExecutionPolicy Bypass -File "%TEMP%\\oper.ps1" -Pasta \\\\tsclient\\remoto >\\\\tsclient\\remoto\\saida.txt 2>&1')
# Data (AAAA-MM-DD) do último relatório de pagamento cujas OCs entraram nas planilhas
ULTIMO_PAGAMENTO = os.path.join(ar.BASE, 'ultimo_pagamento.txt')


def _ultimas_linhas(caminho, n=10, codificacao='utf-8-sig'):
    if not os.path.exists(caminho):
        return []
    with open(caminho, encoding=codificacao, errors='replace') as f:
        return f.read().strip().splitlines()[-n:]


def _ler_relatorio(caminho):
    """Lê o .txt exportado pelo Oper do mesmo jeito que a DAG atualiza_uar."""
    return pd.read_csv(caminho, sep='#', encoding='ISO-8859-1', skiprows=3, on_bad_lines='skip')


def _rodar_oper(ti, nome, titulo, comando, tempo_max):
    """Roda o oper.ps1 na máquina remota. Devolve a pasta com os arquivos gerados ou encerra a task com erro."""
    cfg = ar.config_remoto()
    cfg['MOTIVO'] = f' (nova sessão para {titulo})'      # só aparece se a sessão tiver caído
    # sem usar a senha da rede no lugar: uma senha errada conta para o bloqueio do usuário no Oper
    senha_oper = ar._var('oper_password')
    if not senha_oper:
        raise RuntimeError('Crie a Variable oper_password no Airflow com a senha do GSE.Oper '
                           '(a remoto_password é só do portal e do Windows remoto)')
    tg = ar.Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID'])
    if not os.path.exists(SCRIPT_OPER):
        raise FileNotFoundError(f'script do Oper não encontrado: {SCRIPT_OPER}')

    capturas = ar.preparar_pasta('capturas', nome)
    with ar.trava_portal():
        try:
            # login do Oper: usuário sem o domínio e a senha do Oper
            status, pasta = ar.rodar_na_sessao(cfg, tg, SCRIPT_OPER, 'login_oper.txt', f'{cfg["USUARIO"]}\n{senha_oper}\n',
                                               comando, 'oper.status', 'oper.log', tempo_max, capturas)
        except RuntimeError as e:                # não conseguiu abrir a sessão
            ar.falhar(str(e), ti)

    # guarda o log e os prints do script junto com as capturas
    for arq in os.listdir(pasta):
        if arq in ('oper.log', 'saida.txt') or (arq.startswith('oper_') and arq.endswith('.png')):
            shutil.copy(os.path.join(pasta, arq), capturas)
    ar.log(f'Status do Oper: {status}')
    saida = _ultimas_linhas(os.path.join(pasta, 'saida.txt'), 20, 'cp850')   # página de código do cmd
    if not os.path.exists(os.path.join(pasta, 'oper.log')):      # o mesmo conteúdo do oper.log: só serve se ele faltar
        for linha in saida:
            print('   saida.txt | ' + linha)

    if status != 'OK':
        resumo = f'Extração do Oper, {titulo}: {status or "sem resposta do script (tempo esgotado)"}'
        ultimas = _ultimas_linhas(os.path.join(pasta, 'oper.log'), 8) or saida[-8:]
        causa_conhecida = any(t in (status or '') for t in ('BLOQUEADO', 'SENHA EXPIRADA'))
        if ultimas and not causa_conhecida:
            resumo += '\n\nÚltimos passos do script:\n' + '\n'.join(ultimas)
        tg.msg(resumo)
        # só o último print; os demais ficam em acesso_remoto/capturas/<nome>
        prints = sorted(n for n in os.listdir(pasta) if n.startswith('oper_') and n.endswith('.png'))
        if prints:
            tg.foto(os.path.join(pasta, prints[-1]), prints[-1])
        ar.falhar(resumo, ti)
    return pasta


def extrair_uar_oper(ti=None, **_):
    ar.conferir_login_anterior(ti, ())
    pasta = _rodar_oper(ti, 'oper', 'UAR', COMANDO_OPER, TEMPO_MAX_SCRIPT)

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


def inicio_pagamento(hoje=None):
    """Dia 1 do mês ou, se o último relatório que entrou nas planilhas for de antes disso, o dia dele."""
    dia1 = (hoje or date.today()).replace(day=1)
    try:
        with open(ULTIMO_PAGAMENTO) as f:
            return min(date.fromisoformat(f.read().strip()), dia1)
    except FileNotFoundError:
        return dia1
    except ValueError as e:
        raise RuntimeError(f'{ULTIMO_PAGAMENTO} deve ter só uma data no formato AAAA-MM-DD ({e})')


def comando_pagamento(inicio):
    return COMANDO_OPER.replace(' >\\\\tsclient', f' -Modo pagamento -DataInicio {inicio:%Y-%m-%d} >\\\\tsclient')


def registrar_pagamento(dia):
    os.makedirs(ar.BASE, exist_ok=True)
    with open(ULTIMO_PAGAMENTO + '.tmp', 'w') as f:
        f.write(f'{dia:%Y-%m-%d}\n')
    os.replace(ULTIMO_PAGAMENTO + '.tmp', ULTIMO_PAGAMENTO)
    ar.log(f'Último relatório nas planilhas: {dia:%d/%m/%Y}')


def extrair_pagamento_oper(ti=None, **_):
    ar.conferir_login_anterior(ti, ('extrair_uar_oper',))
    inicio = inicio_pagamento()
    ar.log(f'Período do relatório: {inicio:%d/%m/%Y} até hoje')
    pasta = _rodar_oper(ti, 'pagamento', 'pagamento turma', comando_pagamento(inicio), 45 * 60)

    os.makedirs(PASTA_PAGAMENTO, exist_ok=True)
    linhas = {}
    for nome in ARQUIVOS_PAGAMENTO:
        origem = os.path.join(pasta, nome)
        if not os.path.exists(origem) or os.path.getsize(origem) == 0:
            raise RuntimeError(f'o Oper terminou OK, mas {nome} não foi gerado')
        with open(origem, 'rb') as f:
            linhas[nome] = sum(1 for linha in f if linha.strip())
        shutil.copy(origem, os.path.join(PASTA_PAGAMENTO, nome))
        ar.log(f'{nome}: {linhas[nome]} linha(s), contando o cabeçalho -> {PASTA_PAGAMENTO}')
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
