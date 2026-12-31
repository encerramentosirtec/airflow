"""Geração do id de relatórios do Geoex (campo "Relatorio" do Relatorio/Agendar).

O Geoex codifica a configuração do relatório assim: JSON -> troca de caracteres -> base64.
Reservas e HRO por projeto partem de um modelo copiado do site e trocam só o que varia.
Os demais relatórios são montados por inteiro, a partir dos filtros escritos aqui.
"""
import base64
import json
from datetime import date, timedelta

# Troca de caracteres usada pelo Geoex: cada caractere da 1ª linha vira o de mesma posição na 2ª
CIFRA = dict(zip(' ",-./0123456789:>ABCDEFGHIJLMNOPQRSTUVXZ[]abcdefghijlmnoprstuvx{}ÁÃÇÉÊÍÓÕçóõ',
                 ' gl"s3nD]|oW7(i&PSrYh_LdAyV{;[XH#+B@I8^U$/ftK`\'4-m<a)EveTOqJu}!C2>ÁÃÇÉÊÍÓÕçóõ'))


def cifrar(texto):
    faltam = sorted(set(texto) - set(CIFRA))
    if faltam:
        raise ValueError(f'caracteres sem correspondência conhecida no Geoex: {faltam}')
    return ''.join(CIFRA[c] for c in texto)


def _iso(d):
    # meia-noite no horário de Brasília = 03:00 UTC, como o site envia
    return d.strftime('%Y-%m-%d') + 'T03:00:00.000Z'


def _texto_periodo(inicio, fim):
    return f"{inicio.strftime('%d/%m/%Y')} - {fim.strftime('%d/%m/%Y')}"


# ---------------------------------------------------------------------------
# Relatório de Solicitações de Reserva
# Modelo copiado do site em 15/12/2026 com: Todos / Responsável = Criação /
# Período = Solicitação de 01/08/2026 a 28/02/2027 / Empresa = SIRTEC/SINO.
# Para mudar os outros filtros, gere um novo no site e atualize as 3 constantes.
# ---------------------------------------------------------------------------
MODELO_RESERVAS = 'MmdCNEV0dVRxYVRnUGdAVEVhYGF1dGBUNEpCNEo0cSF0M2hUZUp9RXV0Z2xnI3RxdHY0dXFUSmdQMmdAdXR1fUpnUG9sZ0lhT1RCNEpPVGVKdCE0RWdQRGxncm00ZXU0SmdQZ2dsZ0lhT1RKW1QhYXY0ZXVUZ1BnZ2xnXzRPVEphdVRKZ1BnZ2xnX3R1dElhT1RnUERsZ190dXRWZWFgYVRnUGddbl03Im5pIm5ESW58UG5uUG5uc25ubiRnbGdfdHV0ZGF2Z1BnXW5dKCJuXSJdaUlufFBublBubnNubm4kZ2xnOGVhJ3QnNEpnUGdERGlsRFcmbERXKGxdXURsbzdsXUQmbF1dbmx8aWx8V2x8N2x8aV1sfGlubHxpfGx8KGx8Jmxvbmx8aVdsXV1dbF1db2xdXXxsXSZvbF0mfGx8RDdsfEQobHxdRGx8XV1sfF18bHxdb2x8XTdsfF0obHxdaWx8fF1sfHxvbHx8KGx8fGlsfHwmbHxvbmx8b0RsfG9vbHxvV2x8bzdsfG8obHxXbmx8V3xsfFdvbHxXV2x8VzdsfFcobHxXRGxEfCZsXUREbERvbmxEfG5sRG9vbHw3N2x8NyhsfFcmbF1EXWxdRG9sRF1pbF1EV2xEXXxsRHw3bF1EfGxEb3xsRF1EbERXb2xEV11sXVdsXUQobEREKGxdJldsbyhsV25sXSYobERvJmxdJjdsRFd8bHxEaWx8RCZsfF1ubHxdV2x8XSZsfHxubHx8RGx8fHxsfHxXbHx8N2x8b11sfG98bHxvaWx8byZsfFddbHxXaWx8N25sRHxpbF1sRG83bER8KGxXbERubER8RGxEfGxEb2xEV2xERGxEXWxEXSZsaWxEfF1sJmxEfG9sRG9dbDdsKGxdbmxdN2xdKGxEbyhsRF1vbEQmbERdbmxdRGxERCZsRG9XbF18bHxsb2xdXWxEb0RsRHxXbEQobERdKGxEN2xEXTdsRF1XbERsXW9sRGlsRF1dbF1dV2xvV2x8bnxsfG5EbHxuXWx8bm5sXSYmbF0maWx8bihsb2lsfG5XbF0mbmx8bjdsfG5vbF0mRGxvJmxEV0RsRFdubHxuaWxEV2lsRFc3bERXV2xvXWxvfGxvb2xdfF1sXXx8bF18b2dsZ0x2T3E0SnRKZ1BnKG5nbGdkYXF2dGdQZ1hMSExYTEJBVnIgIiBoSEw7WXJnbGdkYXF2dEpnUERsZ2RhcXZ0VidnUEQ+bGdkYUV1cVRKZ1AvMmdYVHY0Z1BnI0xCw41IX0ggIiBJViNIZ2xnXnRFVHFnUGdASDtWaFZJcsOHw4NIZz5sMmdYVHY0Z1BnI0xCw41IX0hnbGdedEVUcWdQZ25EM25pM11uXTcgIiBdaTNuXTNdbl0oZz5sMmdYVHY0Z1BnOFhWX3JfTGdsZ150RVRxZ1BnZz5sMmdYVHY0Z1BnTFsjQkxAcmdsZ150RVRxZ1BnQFZCSUxoM0BWWEhnPmwyZ1hUdjRnUGdJViNIIEJMQCNIWEDDgV5MO2dsZ150RVRxZ1BnaEJWcsOHw4NIZz5sMmdYVHY0Z1BnckFMWElMIEJMQCNIWEDDgV5MO2dsZ150RVRxZ1BnZz5sMmdYVHY0Z1BnSVYjSCBbSF5WW0xYSUhnbGdedEVUcWdQZ2c+bDJnWFR2NGdQZ19MI8OTQFZJSGdsZ150RVRxZ1BnZz5sMmdYVHY0Z1BnQFZJOHLDh8ODSGdsZ150RVRxZ1BnSUhfSEBnPmZsZ1tUJ31FVGdQZyNxVG1xdHZ0YHRUZ2xnWFR2NGdQZ0I0RXR1w7NxYVQgJzQgQFRFYWBhdXTDp8O1NEogJzQgQjRKNHEhdCAiIGhUZUp9RXV0Z2xnTEN1NGVKdFRWJ2dQfD4='
MODELO_RESERVAS_INICIO = date(2026, 8, 1)
MODELO_RESERVAS_FIM = date(2027, 2, 28)


def _trocar_uma_vez(texto, antigo, novo):
    if texto.count(antigo) != 1:
        raise ValueError(f'trecho esperado 1 vez no modelo, encontrado {texto.count(antigo)}')
    return texto.replace(antigo, novo)


def id_relatorio_reservas(inicio, fim):
    """Id do Relatório de Solicitações de Reserva para o período [inicio, fim] (datas)."""
    texto = base64.b64decode(MODELO_RESERVAS).decode('utf-8')
    texto = _trocar_uma_vez(texto, cifrar(_iso(MODELO_RESERVAS_INICIO)), cifrar(_iso(inicio)))
    texto = _trocar_uma_vez(texto, cifrar(_iso(MODELO_RESERVAS_FIM)), cifrar(_iso(fim)))
    texto = _trocar_uma_vez(texto,
                            cifrar(_texto_periodo(MODELO_RESERVAS_INICIO, MODELO_RESERVAS_FIM)),
                            cifrar(_texto_periodo(inicio, fim)))
    return base64.b64encode(texto.encode('utf-8')).decode()


def periodo_relatorio(hoje=None, meses_antes=4, dias_depois=1):
    """De (hoje - meses_antes meses) até (hoje + dias_depois dias).
    Ex.: em 15/12/2026, com o padrão, dá 15/08/2026 a 16/12/2026."""
    hoje = hoje or date.today()
    m = hoje.month - 1 - meses_antes
    ano, mes = hoje.year + m // 12, m % 12 + 1
    ultimo_dia = (date(ano + mes // 12, mes % 12 + 1, 1) - timedelta(days=1)).day
    inicio = date(ano, mes, min(hoje.day, ultimo_dia))
    fim = hoje + timedelta(days=dias_depois)
    return inicio, fim


# ---------------------------------------------------------------------------
# Processos com HRO (Registro Operacional) - filtrado por projetos
# Modelo copiado do site em 15/12/2026 com 1 projeto (B-1295352, ProjetoId 3556366) e:
# Tipo Processo = Nota Comercial / Período = Processo criado (sem datas) / Empresa = SIRTEC/SINO.
# ---------------------------------------------------------------------------
MODELO_HRO_NOTA_COMERCIAL = 'MmdCNEV0dVRxYVRnUGd5fUtCNG1hSnVxVEhPNHF0YGFUZXRFM2hUZUp9RXV0Z2xnI3RxdHY0dXFUSmdQMmdJYU9UI3FUYDRKSlRnUHxsZ0B1dHV9SiNxVGA0SkpUZ1BnZ2xnQHV0dX1KeUJIZ1BnZ2xnI3FUKTR1VEpnUGd8V1c3fDc3Z2xnOGVhJ3QnNEpnUGdERGlsRFcmbERXKGxdXURsbzdsXUQmbF1dbmx8aWx8V2x8N2x8aV1sfGlubHxpfGx8KGx8Jmxvbmx8aVdsXV1dbF1db2xdXXxsXSZvbF0mfGx8RDdsfEQobHxdRGx8XV1sfF18bHxdb2x8XTdsfF0obHxdaWx8fF1sfHxvbHx8KGx8fGlsfHwmbHxvbmx8b0RsfG9vbHxvV2x8bzdsfG8obHxXbmx8V3xsfFdvbHxXV2x8VzdsfFcobHxXRGxEfCZsXUREbERvbmxEfG5sRG9vbHw3N2x8NyhsfFcmbF1EXWxdRG9sRF1pbF1EV2xEXXxsRHw3bF1EfGxEb3xsRF1EbERXb2xEV11sXVdsXUQobEREKGxdJldsbyhsV25sXSYobERvJmxdJjdsRFd8bHxEaWx8RCZsfF1ubHxdV2x8XSZsfHxubHx8RGx8fHxsfHxXbHx8N2x8b11sfG98bHxvaWx8byZsfFddbHxXaWx8N25sRHxpbF1sRG83bER8KGxXbERubER8RGxEfGxEb2xEV2xERGxEXWxEXSZsaWxEfF1sJmxEfG9sRG9dbDdsKGxdbmxdN2xdKGxEbyhsRF1vbEQmbERdbmxdRGxERCZsRG9XbF18bHxsb2xdXWxEb0RsRHxXbEQobERdKGxEN2xEXTdsRF1XbERsXW9sRGlsRF1dbF1dV2xvV2x8bnxsfG5EbHxuXWx8bm5sXSYmbF0maWx8bihsb2lsfG5XbF0mbmx8bjdsfG5vbF0mRGxvJmxEV0RsRFdubHxuaWxEV2lsRFc3bERXV2xvXWxvfGxvb2xdfF1sXXx8bF18b2dsZ0x2T3E0SnRKZ1BnKG5nbGdkYXF2dGdQZ1hMSExYTEJBVnIgIiBoSEw7WXJnbGdkYXF2dEpnUERsZ2RhcXZ0VidnUEQ+bGdkYUV1cVRKZ1AvMmdYVHY0Z1BnI0xCw41IX0ggIiBJViNIZ2xnXnRFVHFnUGcjQkhoTEBASCBoQlZyX0hnPmwyZ1hUdjRnUGcjTELDjUhfSGdsZ150RVRxZ1BnZz5sMmdYVHY0Z1BnOFhWX3JfTGdsZ150RVRxZ1BnZz5sMmdYVHY0Z1BnTFsjQkxAcmdsZ150RVRxZ1BnQFZCSUxoM0BWWEhnPmwyZ1hUdjRnUGdBQjgjSEBnbGdedEVUcWdQZ2c+bDJnWFR2NGdQZzhAOMOBQlZIZ2xnXnRFVHFnUGdnPmwyZ1hUdjRnUGdJViNIICNCSHtMSUhnbGdedEVUcWdQZ1hISXIgaEhbTEJoVnI7Zz5sMmdYVHY0Z1BnQElySThAIHlCSGdsZ150RVRxZ1BnZz5sMmdYVHY0Z1BnQElySThAICNCSGhMQEBIZ2xnXnRFVHFnUGdnPmwyZ1hUdjRnUGcjQkh7TElIQGdsZ150RVRxZ1BnWSJEXSZXfFddZz5mbGdbVCd9RVRnUGcrckI0bWFKdXFUSE80cXRgYVRldEVnbGdYVHY0Z1BnI3FUYDRKSlRKIGBUdiB5QkggIiBoVGVKfUV1dGdsZ0xDdTRlSnRUVidnUHw+'


def id_relatorio_hro(projetos, modelo=MODELO_HRO_NOTA_COMERCIAL):
    """Id do relatório Processos com HRO para uma lista de projetos.

    projetos: lista de tuplas (ProjetoId, 'B-xxxxxxx').
    """
    texto = base64.b64decode(modelo).decode('utf-8')

    # ProjetoId(s): Parametros."Projetos"
    marcador = '#qT)4uTJgPg'
    ini_ids = texto.index(marcador) + len(marcador)
    fim_ids = texto.index('g', ini_ids)

    # nome(s): Filtros "PROJETOS"
    ini_nomes = texto.index('Y"', fim_ids)
    fim_nomes = texto.index('g', ini_nomes)

    ids = cifrar(','.join(str(i) for i, _ in projetos))
    nomes = cifrar(', '.join(n for _, n in projetos))

    texto = texto[:ini_ids] + ids + texto[fim_ids:ini_nomes] + nomes + texto[fim_nomes:]
    return base64.b64encode(texto.encode('utf-8')).decode()


# ---------------------------------------------------------------------------
# Relatórios da Manutenção, Pedidos criados e Rejeições
# Filtros iguais aos dos ids da planilha id_relatorios_geoex em 31/12/2026.
# O que filtra de verdade é "Parametros"; "Filtros" é só o texto que o site mostra.
# ---------------------------------------------------------------------------
UNIDADES_TODAS = (
    '118,159,157,221,46,219,220,38,35,36,382,380,383,37,39,40,385,222,224,223,294,293,316,317,321,322,'
    '323,324,326,327,328,332,334,337,338,339,340,341,344,345,346,347,350,353,354,355,356,357,351,139,211,'
    '140,130,144,366,367,359,212,214,128,215,123,136,213,143,121,154,152,25,217,117,295,47,50,297,149,'
    '296,153,318,319,320,325,329,330,331,333,335,336,342,343,348,349,352,358,360,138,2,146,137,5,10,131,'
    '13,14,15,11,12,129,8,132,9,134,142,6,7,20,26,27,147,124,19,120,21,119,145,23,3,4,22,141,135,17,127,'
    '16,126,125,1,24,18,122,225,45,303,301,302,300,299,298,307,48,305,290,306,304,291,49,151,150,308,158,'
    '156,155,42,43,44,232,233,234'
)

# UTDs do Sudoeste e do Oeste, na ordem dos códigos em UNIDADES_HRO
UNIDADES_HRO = '3,4,22,141,135,17,127,16,126,125,1,24,18,122'
UTDS_HRO = {
    'CENTRO OESTE': ['IRECÊ', 'ITABERABA', 'JEQUIÉ', 'LIVRAMENTO', 'SEABRA'],
    'OESTE': ['BARREIRAS', 'IBOTIRAMA', 'LAPA', 'LUIS EDUARDO', 'SANTA MARIA'],
    'SUDOESTE': ['BRUMADO', 'CONQUISTA', 'GUANAMBI', 'ITAPETINGA'],
}

EMPRESA = {'Empresas': '70'}         # SIRTEC/SINO
FIRMA = {'Firma': 'NEOENERGIA - COELBA', 'Firmas': 1, 'FirmaId': 1}


def periodo_120_dias(hoje=None):
    """Janela de 120 dias que termina amanhã, para o dia de hoje entrar inteiro.
    É o mesmo tamanho usado nos ids da planilha (02/09 a 31/12)."""
    fim = (hoje or date.today()) + timedelta(days=1)
    return fim - timedelta(days=120), fim


def gerar_id(relatorio, parametros, filtros, modulo, nome):
    config = {
        'Relatorio': relatorio,
        'Parametros': parametros,
        'Filtros': [{'Nome': n, 'Valor': v} for n, v in filtros.items()],
        'Modulo': modulo,
        'Nome': nome,
        'ExtensaoId': 3,             # csv
    }
    texto = json.dumps(config, ensure_ascii=False, separators=(',', ':'))
    return base64.b64encode(cifrar(texto).encode('utf-8')).decode()


def _datas(tipo, inicio, fim):
    return {'DataTipo': tipo, 'DataInicio': _iso(inicio), 'DataFim': _iso(fim)}


def _id_postagens(relatorio, nome, status, status_texto, data_tipo, data_texto, inicio, fim):
    return gerar_id(
        relatorio,
        {'Postagens': '', 'Status': status, 'TiposObras': '', **_datas(data_tipo, inicio, fim),
         'Unidades': UNIDADES_TODAS, **EMPRESA, 'FabricasConcretos': '',
         'ValorProjetoMinimo': None, 'ValorProjetoMaximo': None, **FIRMA},
        {'TIPO DE POSTAGEM': '', 'STATUS': status_texto, 'TIPO DE OBRA': '', 'PERÍODO - TIPO': data_texto,
         'PERÍODO': _texto_periodo(inicio, fim), 'UNIDADE': '', 'EMPRESA': 'SIRTEC/SINO', 'LOCALIDADE': '',
         'ETIQUETA': '', 'FABRICA DE CONCRETO': '', 'VALOR MÍNIMO DO PROJETO': None, 'VALOR MÁXIMO DO PROJETO': None},
        'EncerramentoContabil', nome)


def id_relatorio_medicoes(inicio, fim):
    """Acompanhamento - Detalhado: todos os status, pela data da postagem."""
    return _id_postagens(
        'PostagensMedicoes/Detalhado', 'Relatório - Acompanhamento - Detalhado', '1,2,3,4,5,6',
        'PARA RECEPCIONAR, PARA ATESTAR, PARA VALIDAR, VALIDADO, PEDIDOS CRIADOS, REJEITADOS', 1, 'POSTAGEM', inicio, fim)


def id_relatorio_pedidos_criados(inicio, fim):
    """Acompanhamento - Consulta: só pedidos criados, pela data de criação do pedido."""
    return _id_postagens(
        'PostagensMedicoes/Consulta', 'Relatório - Acompanhamento - Consulta', '5',
        'PEDIDOS CRIADOS', 5, 'PEDIDOS CRIADOS', inicio, fim)


def id_relatorio_envio_pastas(inicio, fim):
    """Envio de pastas - Consulta, pela data da solicitação."""
    return gerar_id(
        'EnvioPastas/Consulta',
        {'Status': '106,1,35,32,31,30', 'Todos': False, 'TiposObras': '', **_datas(1, inicio, fim),
         'Unidades': UNIDADES_TODAS, **EMPRESA, **FIRMA},
        {'STATUS': 'ENVIAR, CRIADO, VALIDADO, REJEITADO, ACEITO COM RESTRIÇÕES, ACEITO', 'TODOS': 'NÃO',
         'TIPO DE OBRA': '', 'PERÍODO STATUS ACEITO - TIPO': 'SOLICITAÇÃO',
         'PERÍODO STATUS ACEITO': _texto_periodo(inicio, fim), 'UNIDADE': '', 'EMPRESA': 'SIRTEC/SINO',
         'ETIQUETA': '', 'USUÁRIO': ''},
        'EncerramentoContabil', 'Acomp - Envio de pastas - Consulta')


def _id_hro_periodo(tipo, tipo_texto, inicio, fim):
    unidades = ', '.join(f'SUP COEL - OPERAÇÃO SUDOESTE OESTE -> DEP COEL - OPER {dep} -> UTD {utd}'
                         for dep, utds in UTDS_HRO.items() for utd in utds)
    return gerar_id(
        'HubRegistroOperacional/Consulta',
        {'TipoProcesso': tipo, 'StatusProcesso': '', 'StatusHRO': '', 'Projetos': '', **_datas(1, inicio, fim),
         'Unidades': UNIDADES_HRO, **EMPRESA, **FIRMA},
        {'PERÍODO - TIPO': 'PROCESSO CRIADO', 'PERÍODO': _texto_periodo(inicio, fim), 'UNIDADE': unidades,
         'EMPRESA': 'SIRTEC/SINO', 'GRUPOS': '', 'USUÁRIO': '', 'TIPO PROJETO': tipo_texto, 'STATUS HRO': '',
         'STATUS PROCESSO': '', 'PROJETOS': ''},
        'QARegistroOperacional', 'Processos com HRO - Consulta')


def id_relatorio_hro_ocorrencias(inicio, fim):
    return _id_hro_periodo(1, 'OCORRÊNCIA', inicio, fim)


def id_relatorio_hro_projeto_filho(inicio, fim):
    return _id_hro_periodo(2, 'PROJETO FILHO', inicio, fim)


def id_relatorio_rejeicoes():
    """Envio de pastas - Inconformidades: tudo o que está rejeitado, sem período."""
    return gerar_id(
        'EnvioPastas/Inconformidades',
        {**FIRMA, 'Unidades': UNIDADES_TODAS, 'TiposObras': '', **EMPRESA, 'Status': '32', 'Todos': False},
        {'STATUS': 'REJEITADO', 'TODOS': 'NÃO', 'TIPO DE OBRA': '', 'UNIDADE': '', 'EMPRESA': 'SIRTEC/SINO',
         'ETIQUETA': '', 'USUÁRIO': ''},
        'EncerramentoContabil', 'Acomp - Envio de pastas - Inconformidades')
