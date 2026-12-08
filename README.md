# Airflow Sirtec

Repositório de DAGs e integrações do Apache Airflow utilizadas pela equipe de encerramentos da Sirtec.

O projeto automatiza rotinas relacionadas a Geoex, Google Sheets, Google Drive, Google BigQuery, e-mail, Telegram e WhatsApp/Evolution API.

## Principais funcionalidades

- Atualização de bases e relatórios de medição, HRO e UAR.
- Gestão de pastas e documentos em Google Drive e Google Sheets.
- Importação e exportação de dados no Google BigQuery.
- Envio de pendências e relatórios por e-mail, Telegram e WhatsApp.
- Integrações com as áreas de Manutenção, CCM e STC.
- Geração de gráficos, planilhas e dashboards.

## Estrutura

```text
.
├── dags/
│   ├── auxiliar/       # DAGs auxiliares e integrações gerais
│   ├── bigquery/       # Rotinas de carga e consulta no BigQuery
│   ├── ccm/            # Rotinas da área CCM
│   ├── manut/          # Rotinas da área de Manutenção
│   └── stc/            # Rotinas da área STC
├── src/                # Classes e funções compartilhadas
├── hooks/              # Hooks customizados do Airflow
├── assets/
│   ├── auth_geoex/     # Cookies/sessões do Geoex
│   ├── auth_google/    # Credenciais de conta de serviço do Google
│   ├── db/             # Dados locais auxiliares
│   ├── figures/        # Imagens e gráficos gerados
│   └── planilhas/      # Planilhas locais auxiliares
├── downloads/          # Arquivos temporários baixados pelas integrações
├── requirements.txt
├── start_airflow.sh
└── start_tunnel.sh
```

## Pré-requisitos

- Python 3.10 ou superior
- Apache Airflow 3.0.2 ou superior
- Ambiente Linux para os scripts de inicialização
- Cloudflared, quando houver acesso externo por túnel
- Playwright, quando alguma integração utilizar navegador
- Credenciais autorizadas para Geoex, Google e os demais serviços utilizados

## Instalação

1. Crie e ative um ambiente virtual:

```bash
python -m venv venv
source venv/bin/activate
```

2. Instale as dependências:

```bash
pip install --upgrade pip
pip install -r requirements.txt
```

3. Defina o diretório do Airflow e o diretório raiz do projeto:

```bash
export AIRFLOW_HOME=/caminho/para/a-pasta-do-projeto
export PYTHONPATH=/caminho/para/a-pasta-do-projeto
```

4. Coloque as credenciais privadas nos diretórios esperados:

```text
assets/auth_geoex/
assets/auth_google/
```

Não faça commit de cookies, contas de serviço, senhas ou tokens.

## Configuração

Algumas integrações utilizam arquivos de credenciais e variáveis do Airflow.

### Google

Os módulos esperam arquivos de conta de serviço em `assets/auth_google/`, por exemplo:

- `causal_scarab.json`
- `jimmy.json`
- `sirtec-bot.json`
- `global_brook.json`

Os arquivos correspondentes devem possuir permissão para acessar as planilhas, pastas e projetos configurados.

### Geoex

Os módulos podem carregar cookies JSON de `assets/auth_geoex/`, como:

- `cookie_hugo.json`
- `cookie_ccm.json`
- `cookie_heli.json`

### Variáveis do Airflow

As principais variáveis referenciadas no projeto são:

- `telegram_api_key`
- `cookie_manut`
- `gxsessao_manut`
- `gxbot_manut`
- `useragent_manut`
- `gpm_user`
- `gpm_pass`

Configure-as na interface do Airflow em **Admin > Variables**.

### Evolution API

A integração WhatsApp lê a variável de ambiente `EVOLUTION_API_KEY`:

```bash
export EVOLUTION_API_KEY="seu-token"
```

As credenciais do Evolution API podem ser armazenadas em um arquivo `.env`, pois o módulo utiliza `python-dotenv`.

## Executando o Airflow

Antes da primeira execução, ajuste os caminhos absolutos dos scripts `start_airflow.sh` e `start_tunnel.sh` para o diretório real da instalação.

Inicie o ambiente standalone:

```bash
chmod +x start_airflow.sh start_tunnel.sh
./start_airflow.sh
```

Por padrão, a interface do Airflow ficará disponível em `http://localhost:8080`.

Para publicar a interface em um túnel temporário do Cloudflare:

```bash
./start_tunnel.sh
```

O endereço público e o endereço local são registrados em `tunnel_link.txt`.

## DAGs

As DAGs são organizadas por área:

| Pasta | Uso |
|---|---|
| `dags/auxiliar/` | Relatórios, mensagens, Telegram e processos compartilhados |
| `dags/bigquery/` | Movimentações diárias e carga no Google BigQuery |
| `dags/ccm/` | Processos de asbuilt, LV, atesto, v5 e pastas |
| `dags/manut/` | Medições, HRO, PRJ, UAR e materiais |
| `dags/stc/` | Relatórios HRO e processos solares |

Algumas DAGs estão desativadas ou possuem agendamento manual no próprio arquivo por decisão operacional. Consulte a interface do Airflow antes de ativar execuções.

## Desenvolvimento

- Coloque integrações reutilizáveis em `src/`.
- Coloque hooks customizados em `hooks/`.
- Organize as DAGs por área funcional em `dags/<area>/`.
- Defina `AIRFLOW_HOME` e `PYTHONPATH` antes de importar módulos.
- Evite credenciais diretas em código e arquivos versionados.
- Teste funções compartilhadas com uma execução manual antes de ativar o agendamento.

## Segurança

Este repositório contém referências a serviços internos e integrações externas. Mantenha os itens abaixo fora do controle de versão:

- Arquivos JSON de conta de serviço;
- Cookies e sessões;
- Senhas e tokens;
- Arquivos `.env`;
- Bases locais;
- Downloads e logs;
- Relatórios e planilhas temporários.

Caso uma credencial tenha sido publicada anteriormente, ela deve ser revogada e substituída.
