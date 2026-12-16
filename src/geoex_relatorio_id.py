"""Geração do id de relatórios do Geoex (campo "Relatorio" do Relatorio/Agendar).

O Geoex codifica a configuração do relatório assim: JSON -> troca de caracteres -> base64.
Aqui só trocamos os trechos que variam (datas), mantendo o resto do modelo copiado do site.
"""
import base64
from datetime import date, timedelta

# Troca de caracteres usada pelo Geoex (só os necessários para datas e projetos)
CIFRA = {'0': 'n', '1': 'D', '2': ']', '3': '|', '4': 'o', '5': 'W',
         '6': '7', '7': '(', '8': 'i', '9': '&', '-': '"', '/': '3',
         'T': 'I', ':': 'P', '.': 's', 'Z': '$', ' ': ' ', 'B': 'Y', ',': 'l'}


def cifrar(texto):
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
