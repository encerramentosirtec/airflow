"""
Entrada de OCs nas planilhas de postagem das bases (aba Ocorrências), a partir do relatório Pagamento Turma
do Oper. É o tratamento do antigo ATUALIZAR.py: só turmas SIR/STC, sem Neoenergia e sem equipe LEVE, uma
linha por OC, e só as OCs que ainda não estão na junção (nem na planilha da própria base).

Para só conferir, sem gravar nada (no servidor, com o venv ativo, na pasta do Airflow):
    python -m src.ocs_manut
"""
import csv
import os
import re
import unicodedata
from datetime import datetime

import pandas as pd

import src.spreadsheets as sh
from src import acesso_remoto as ar
from src.oper_uar import ARQUIVOS_PAGAMENTO, PASTA_PAGAMENTO, registrar_pagamento

CREDENCIAL = 'causal_scarab.json'        # precisa ser editora das planilhas das bases
ABA = 'Ocorrências'
LOCALIDADE = {41: 'RURAL', 40: 'URBANO'}
PLANILHAS = {                            # Operacao na base de municípios -> planilha
    'BARREIRAS': sh.MANUT_BARREIRAS,
    'IBOTIRAMA': sh.MANUT_IBOTIRAMA,
    'LAPA': sh.MANUT_LAPA,
    'SANTA MARIA': sh.MANUT_LAPA,
    'GUANAMBI': sh.MANUT_GUANAMBI,
    'BRUMADO': sh.MANUT_BRUMADO,
    'LIVRAMENTO': sh.MANUT_BRUMADO,
    'JEQUIÉ': sh.MANUT_JEQUIE,
    'ITAPETINGA': sh.MANUT_ITAPETINGA,
    'CONQUISTA': sh.MANUT_CONQUISTA,
}


def _sem_acento(texto):
    return unicodedata.normalize('NFKD', str(texto)).encode('ascii', 'ignore').decode('ascii').strip().upper()


def ler_pagamento(caminhos):
    """Lê os relatórios e devolve uma linha por OC da Sirtec já encerrada, da mais antiga para a mais nova."""
    partes = [pd.read_csv(c, sep='#', skiprows=2, encoding='utf-8-sig', quoting=csv.QUOTE_NONE, on_bad_lines='warn')
              for c in caminhos]
    ocs = pd.concat(partes, ignore_index=True)
    equipe = ocs['Equipe'].astype(str)
    ocs = ocs[(ocs['EPS'] != 'NEOENERGIA') & (equipe.str.startswith('SIR') | equipe.str.startswith('STC'))
              & (ocs['Tipo Eqp'] != 'LEVE') & ocs['OC'].notna()].copy()
    ocs['OC'] = ocs['OC'].astype(str).str.strip()
    ocs['DH Enceram'] = pd.to_datetime(ocs['DH Enceram'], dayfirst=True, format='mixed', errors='coerce')
    abertas = ocs['DH Enceram'].isna()
    if abertas.any():
        ar.log(f'{abertas.sum()} atendimento(s) ainda sem data de encerramento: entram quando forem encerrados')
    return ocs[~abertas].sort_values('DH Enceram').drop_duplicates(subset='OC').reset_index(drop=True)


def ultimo_dia(caminhos):
    """Até que dia vão os relatórios. Está na 2ª linha de cada um: #01/12/2026 a 29/12/2026##"""
    dias = []
    for caminho in caminhos:
        with open(caminho, encoding='utf-8-sig') as f:
            periodo = re.search(r'\ba (\d{2}/\d{2}/\d{4})', f.readline() + f.readline())
        if not periodo:
            ar.log(f'(não achei o período na 2ª linha de {os.path.basename(caminho)})')
            return None
        dias.append(datetime.strptime(periodo.group(1), '%d/%m/%Y').date())
    return min(dias)


def _montar_linhas(ocs, operacao):
    """Colunas A a J da aba Ocorrências."""
    return [[oc, '', operacao, data.strftime('%d/%m/%Y %H:%M'), '', '', LOCALIDADE.get(ti, ''), '', '',
             'Pendente fechamento'] for oc, data, ti in zip(ocs['OC'], ocs['DH Enceram'], ocs['TI'])]


def _pode_editar(gs, planilha):
    r = gs.http_client.request('get', f'https://www.googleapis.com/drive/v3/files/{planilha.id}',
                               params={'fields': 'capabilities/canEdit', 'supportsAllDrives': 'true'})
    return r.json()['capabilities']['canEdit']


def _incluir(gs, ocs, operacao, simular):
    """Acrescenta as OCs no fim da planilha da base. Devolve quantas entraram."""
    planilha = gs.open_by_url(PLANILHAS[operacao])
    ws = planilha.worksheet(ABA)
    valores = ws.get_all_values()
    # confere também na própria planilha: a junção pode demorar a mostrar o que acabou de entrar
    ja_estao = {linha[0].strip() for linha in valores if linha}
    novas = ocs[~ocs['OC'].isin(ja_estao)]
    inicio = len(valores) + 1
    if simular:
        try:
            acesso = 'pode editar' if _pode_editar(gs, planilha) else 'ATENÇÃO: a credencial NÃO pode editar'
        except Exception as e:
            acesso = f'não consegui conferir a permissão de edição ({e})'
        ar.log(f'[simulação] {operacao}: {len(novas)} OC(s) entrariam na linha {inicio} de "{planilha.title}" ({acesso})')
    elif len(novas):
        falta = inicio + len(novas) - 1 - ws.row_count
        if falta > 0:
            ws.add_rows(falta)
        ws.update(range_name=f'A{inicio}', values=_montar_linhas(novas, operacao), value_input_option='USER_ENTERED')
        ar.log(f'{operacao}: {len(novas)} OC(s) incluída(s) a partir da linha {inicio}')
    for oc in novas['OC']:
        print('   ' + oc)
    return len(novas)


def atualizar_planilhas_ocs(simular=False, **_):
    from src.google_sheets import GoogleSheets

    google = GoogleSheets(CREDENCIAL)
    caminhos = [os.path.join(PASTA_PAGAMENTO, n) for n in ARQUIVOS_PAGAMENTO]
    fim = ultimo_dia(caminhos)
    ocs = ler_pagamento(caminhos)
    ar.log(f'{len(ocs)} OC(s) da Sirtec no relatório')

    juncao = google.le_planilha(sh.MANUT_POSTAGEM, ABA)
    if juncao.empty or 'OC/PES' not in juncao.columns:
        raise RuntimeError('a junção veio vazia ou sem a coluna OC/PES: nada foi gravado, para não repetir OCs')
    registradas = set(juncao['OC/PES'].astype(str).str.strip())
    ocs = ocs[~ocs['OC'].isin(registradas)]
    ar.log(f'{len(ocs)} ainda não estão na junção ({len(registradas)} OCs registradas)')

    municipios = google.le_planilha(sh.BASE_MUNICIPIOS, 'Base')
    operacoes = {_sem_acento(m): str(o).strip() for m, o in zip(municipios['Municipio'], municipios['Operacao'])}
    ocs = ocs.assign(Operacao=ocs['Municipio'].map(_sem_acento).map(operacoes))

    incluidas, avisos = {}, []
    sem_planilha = ocs[~ocs['Operacao'].isin(list(PLANILHAS))]
    for (municipio, operacao), grupo in sem_planilha.groupby(['Municipio', 'Operacao'], dropna=False):
        motivo = 'não está na base de municípios' if pd.isna(operacao) else f'operação "{operacao}" sem planilha'
        avisos.append(f'{municipio}: {len(grupo)} OC(s) de fora, {motivo}')

    erros = []
    for operacao in PLANILHAS:
        grupo = ocs[ocs['Operacao'] == operacao]
        if grupo.empty and not simular:
            continue
        try:                                   # uma planilha com problema não impede as outras
            n = _incluir(google.gs_service, grupo, operacao, simular)
            if n:
                incluidas[operacao] = n
        except Exception as e:
            erros.append(f'{operacao}: {type(e).__name__} {e}')

    for texto in avisos + erros:
        ar.log(texto)
    if simular:
        return incluidas

    if incluidas or avisos or erros:
        partes = [f'Entrada de OCs: {sum(incluidas.values())} incluída(s)'
                  + (' (' + ', '.join(f'{k}: {v}' for k, v in incluidas.items()) + ')' if incluidas else '')]
        partes += [f'Atenção, {a}' for a in avisos] + [f'ERRO em {e}' for e in erros]
        try:
            cfg = ar.config_remoto()
            ar.Telegram(cfg['TELEGRAM_TOKEN'], cfg['TELEGRAM_CHAT_ID']).msg('\n'.join(partes))
        except Exception as e:
            ar.log(f'(aviso no Telegram não enviado: {e})')
    if erros:
        # a nova tentativa não repete o que já entrou
        raise RuntimeError('planilhas não atualizadas: ' + ' | '.join(erros))
    if fim:
        registrar_pagamento(fim)          # na virada do mês, o próximo relatório começa neste dia
    return incluidas


if __name__ == '__main__':
    atualizar_planilhas_ocs(simular=True)
