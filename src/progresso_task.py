"""
Progresso de uma task, para a nova tentativa continuar de onde a anterior parou.

Usa o Task State Store (Airflow 3.3 ou mais novo). Em versão mais antiga, ou rodando fora do Airflow, nada é
guardado e a task recomeça do início, como antes. Vale só para as tentativas da mesma execução da DAG.
"""


class Progresso:
    def __init__(self, contexto):
        self._store = contexto.get('task_state_store')
        if self._store is None:
            print('Task State Store indisponível: uma nova tentativa recomeça do início.')

    def ler(self, chave, padrao=None):
        return padrao if self._store is None else self._store.get(chave, padrao)

    def salvar(self, chave, valor):
        """Uma falha ao guardar não derruba a task: no pior caso, a próxima tentativa refaz esse pedaço."""
        if self._store is None:
            return
        try:
            self._store.set(chave, valor)
        except Exception as e:
            print(f'(progresso não guardado: {e})')

    def limpar(self):
        """No fim, para quem rodar a task de novo de propósito começar do zero."""
        if self._store is None:
            return
        try:
            self._store.clear()
        except Exception as e:
            print(f'(progresso não apagado: {e})')
