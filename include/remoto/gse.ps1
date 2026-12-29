# Exporta do GSE a pesquisa de projetos (Consultar Projeto > Pesquisar > Exportar Dados) para a pasta compartilhada.
#
# Uso, dentro da sessão remota da máquina "GSE Coelba":
#   powershell -ExecutionPolicy Bypass -File \\tsclient\remoto\gse.ps1
#
# Entrada:  <Pasta>\login_gse.txt  1a linha usuário, 2a linha senha (apagado ao ler).
#           Sem o arquivo (teste manual), pergunta na tela.
# Filtros:  Tipo (um por relatório) e Abertura Início em -DataInicio. Os demais ficam vazios.
# Saída:    <Pasta>\prj.csv         Tipo "Intervenção de Emergência (Filho)"
#           <Pasta>\correcoes.csv   Tipo "Correção Cadastral"
#           <Pasta>\gse.status      "OK" ou "ERRO: ..."
#           <Pasta>\gse.log         passo a passo (e prints gse_*.png)
#
# As partes de janela, login e log são as mesmas do oper.ps1.

param(
    [string]$Pasta = "\\tsclient\remoto",
    [string]$Programa = "D:\GSE\GSEProjetos\GSE.exe",
    [datetime]$DataInicio = [datetime]::new(2023, 1, 1)
)

$Relatorios = @(
    @{ Tipo = "Intervenção de Emergência (Filho)"; Arquivo = "prj.csv" },
    @{ Tipo = "Correção Cadastral"; Arquivo = "correcoes.csv" }
)
$POR_PAGINA = 50
$PASTA_LOCAL = Join-Path $env:LOCALAPPDATA "ExtracaoGse"    # o GSE exporta aqui; depois o script copia

$ErrorActionPreference = "Stop"

# Um por vez na sessão: dois ao mesmo tempo poderiam tentar o login em dobro
$trava = New-Object System.Threading.Mutex($false, "Local\ExtracaoGse")
try { $livre = $trava.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $livre = $true }
if (-not $livre) { Write-Host "o gse.ps1 já está rodando nesta sessão; esta cópia não fez nada"; exit 2 }

if (-not (Test-Path -LiteralPath $Pasta)) {
    Write-Host "Pasta $Pasta não encontrada, usando $PSScriptRoot"
    $Pasta = $PSScriptRoot
}
$log = Join-Path $Pasta "gse.log"
$status = Join-Path $Pasta "gse.status"
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing

$cs = @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Accessibility;

public static class GseV1 {
    public delegate bool EnumProc(IntPtr h, IntPtr l);
    [DllImport("user32.dll")] static extern bool EnumWindows(EnumProc f, IntPtr l);
    [DllImport("user32.dll")] static extern bool EnumChildWindows(IntPtr p, EnumProc f, IntPtr l);
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr h);
    [DllImport("user32.dll")] public static extern bool IsWindowEnabled(IntPtr h);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern int GetWindowText(IntPtr h, StringBuilder s, int n);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern int GetClassName(IntPtr h, StringBuilder s, int n);
    [StructLayout(LayoutKind.Sequential)] public struct RECT { public int L, T, R, B; }
    [DllImport("user32.dll")] static extern bool GetWindowRect(IntPtr h, out RECT r);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern IntPtr SendMessage(IntPtr h, int msg, IntPtr w, string l);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern IntPtr SendMessage(IntPtr h, int msg, IntPtr w, StringBuilder l);
    [DllImport("user32.dll")] static extern IntPtr SendMessage(IntPtr h, int msg, IntPtr w, IntPtr l);
    [DllImport("user32.dll")] static extern bool PostMessage(IntPtr h, int msg, IntPtr w, IntPtr l);
    [DllImport("user32.dll")] static extern int GetDlgCtrlID(IntPtr h);
    [DllImport("user32.dll")] static extern IntPtr GetDlgItem(IntPtr d, int id);
    [DllImport("user32.dll")] static extern IntPtr GetParent(IntPtr h);
    [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
    [DllImport("user32.dll")] static extern uint GetWindowThreadProcessId(IntPtr h, out uint pid);
    [DllImport("kernel32.dll", SetLastError = true)] static extern IntPtr OpenProcess(int acesso, bool herda, uint pid);
    [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr h);
    [DllImport("kernel32.dll", SetLastError = true)] static extern IntPtr VirtualAllocEx(IntPtr p, IntPtr end, IntPtr tam, int tipo, int prot);
    [DllImport("kernel32.dll")] static extern bool VirtualFreeEx(IntPtr p, IntPtr end, IntPtr tam, int tipo);
    [DllImport("kernel32.dll")] static extern bool WriteProcessMemory(IntPtr p, IntPtr end, byte[] b, IntPtr n, out IntPtr w);
    [DllImport("kernel32.dll")] static extern bool ReadProcessMemory(IntPtr p, IntPtr end, byte[] b, IntPtr n, out IntPtr r);
    [DllImport("kernel32.dll")] static extern bool IsWow64Process(IntPtr p, out bool wow);
    [DllImport("oleacc.dll")] static extern int WindowFromAccessibleObject(IAccessible acc, out IntPtr h);
    [DllImport("user32.dll")] static extern bool AttachThreadInput(uint de, uint para, bool juntar);
    [DllImport("user32.dll")] static extern IntPtr SetFocus(IntPtr h);
    [DllImport("kernel32.dll")] static extern uint GetCurrentThreadId();
    [DllImport("user32.dll")] static extern bool SetCursorPos(int x, int y);
    [DllImport("user32.dll")] static extern void mouse_event(uint f, uint dx, uint dy, uint d, UIntPtr e);
    [DllImport("user32.dll")] static extern IntPtr GetAncestor(IntPtr h, uint flags);
    [DllImport("oleacc.dll")] static extern int AccessibleObjectFromWindow(IntPtr hwnd, uint id, ref Guid iid,
        [MarshalAs(UnmanagedType.IUnknown)] out object ppv);
    [DllImport("oleacc.dll")] static extern int AccessibleChildren(IAccessible acc, int start, int count,
        [Out] object[] children, out int obtained);

    public static string Titulo(IntPtr h) { var s = new StringBuilder(512); GetWindowText(h, s, 512); return s.ToString(); }
    public static string Classe(IntPtr h) { var s = new StringBuilder(256); GetClassName(h, s, 256); return s.ToString(); }
    public static uint Processo(IntPtr h) { uint p; GetWindowThreadProcessId(h, out p); return p; }
    public static RECT Ret(IntPtr h) { RECT r; GetWindowRect(h, out r); return r; }

    // Janela principal visível cujo título contém o texto
    public static IntPtr Janela(string parte) {
        IntPtr achou = IntPtr.Zero;
        EnumWindows(delegate(IntPtr h, IntPtr l) {
            string t = Titulo(h);
            if (IsWindowVisible(h) && t.IndexOf(parte, StringComparison.OrdinalIgnoreCase) >= 0
                && t.IndexOf("GSE.Oper", StringComparison.OrdinalIgnoreCase) < 0) { achou = h; return false; }   // o Oper pode estar aberto
            return true;
        }, IntPtr.Zero);
        return achou;
    }

    // Janelas visíveis de um processo com a classe informada (ex.: "#32770" = diálogos do Windows)
    public static List<IntPtr> JanelasDoProcesso(uint pid, string classe) {
        var r = new List<IntPtr>();
        EnumWindows(delegate(IntPtr h, IntPtr l) {
            if (IsWindowVisible(h) && Processo(h) == pid && Classe(h) == classe) r.Add(h);
            return true;
        }, IntPtr.Zero);
        return r;
    }

    // Controles visíveis cuja classe contém o texto, em ordem de leitura (de cima para baixo, da esquerda para a direita)
    public static List<IntPtr> Filhos(IntPtr pai, string classeContem) {
        var r = new List<IntPtr>();
        EnumChildWindows(pai, delegate(IntPtr h, IntPtr l) {
            if (IsWindowVisible(h) && Classe(h).IndexOf(classeContem, StringComparison.OrdinalIgnoreCase) >= 0) r.Add(h);
            return true;
        }, IntPtr.Zero);
        r.Sort(delegate(IntPtr a, IntPtr b) {
            RECT ra = Ret(a), rb = Ret(b);
            if (Math.Abs(ra.T - rb.T) > 5) return ra.T.CompareTo(rb.T);
            return ra.L.CompareTo(rb.L);
        });
        return r;
    }

    public static IntPtr FilhoComTexto(IntPtr pai, string classeContem, string texto) {
        foreach (var h in Filhos(pai, classeContem)) if (Titulo(h) == texto) return h;
        return IntPtr.Zero;
    }

    public static void Texto(IntPtr h, string t) { SendMessage(h, 0x000C, IntPtr.Zero, t); }            // WM_SETTEXT
    public static string LerTexto(IntPtr h) {
        int n = Int(SendMessage(h, 0x000E, IntPtr.Zero, IntPtr.Zero));                                    // WM_GETTEXTLENGTH
        var sb = new StringBuilder(n + 2); SendMessage(h, 0x000D, (IntPtr)(n + 1), sb); return sb.ToString(); // WM_GETTEXT
    }
    public static void Clicar(IntPtr botao) { PostMessage(botao, 0x00F5, IntPtr.Zero, IntPtr.Zero); }  // BM_CLICK (sem esperar)
    public static void Fechar(IntPtr janela) { PostMessage(janela, 0x0010, IntPtr.Zero, IntPtr.Zero); } // WM_CLOSE

    // Retorno de mensagem como int, sem estourar (o GSE pode ser 32 bits e o PowerShell 64)
    static int Int(IntPtr p) { return unchecked((int)p.ToInt64()); }

    // Itens de um combo: pelas mensagens do combo; se vierem vazios (combo desenhado pelo programa), pelo MSAA
    public static List<string> ItensCombo(IntPtr combo) {
        var r = new List<string>();
        int n = Int(SendMessage(combo, 0x0146, IntPtr.Zero, IntPtr.Zero));        // CB_GETCOUNT
        for (int k = 0; k < n && k < 2000; k++) {
            int len = Int(SendMessage(combo, 0x0149, (IntPtr)k, IntPtr.Zero));    // CB_GETLBTEXTLEN
            if (len < 0 || len > 4000) { r.Add(""); continue; }
            var sb = new StringBuilder(len + 2);
            SendMessage(combo, 0x0148, (IntPtr)k, sb);                             // CB_GETLBTEXT
            r.Add(sb.ToString());
        }
        if (r.TrueForAll(delegate(string x) { return String.IsNullOrEmpty(x); })) {
            var m = new List<string>();
            try { Coletar(Objeto(combo), 0, 34, m, 0); } catch { }                 // 34 = list item
            if (m.Count == n || r.Count == 0) return m;
        }
        return r;
    }
    static void Coletar(IAccessible acc, object id, int papel, List<string> r, int nivel) {
        if (nivel > 10) return;
        try {
            object p = acc.get_accRole(id);
            if (p is int && (int)p == papel) { r.Add(acc.get_accName(id) ?? ""); return; }
        } catch { }
        if (!(id is int) || (int)id != 0) return;
        int n = 0; try { n = acc.accChildCount; } catch { }
        if (n <= 0) return;
        var fs = new object[n]; int obt;
        if (AccessibleChildren(acc, 0, n, fs, out obt) != 0) return;
        for (int i = 0; i < obt; i++) {
            if (fs[i] is IAccessible) Coletar((IAccessible)fs[i], 0, papel, r, nivel + 1);
            else Coletar(acc, fs[i], papel, r, nivel + 1);
        }
    }
    // Abre/fecha a lista do combo (CB_SHOWDROPDOWN): dispara o evento DropDown, que pode carregar os itens
    public static void AbrirLista(IntPtr combo, bool abrir) { PostMessage(combo, 0x014F, (IntPtr)(abrir ? 1 : 0), IntPtr.Zero); }
    public static int IndiceAtual(IntPtr combo) { return Int(SendMessage(combo, 0x0147, IntPtr.Zero, IntPtr.Zero)); }  // CB_GETCURSEL
    // Clique de mouse de verdade no controle (traz a janela para frente antes).
    // doLadoDireito > 0: clica a essa distância da borda direita (setinha do combo)
    public static void CliqueReal(IntPtr h, int doLadoDireito) {
        SetForegroundWindow(GetAncestor(h, 2));
        Thread.Sleep(300);
        RECT r = Ret(h);
        int x = doLadoDireito > 0 ? r.R - doLadoDireito : doLadoDireito < 0 ? r.L - doLadoDireito : (r.L + r.R) / 2;
        int y = (r.T + r.B) / 2;
        SetCursorPos(x, y);
        Thread.Sleep(100);
        mouse_event(0x0002, 0, 0, 0, UIntPtr.Zero);   // botão esquerdo para baixo
        Thread.Sleep(80);
        mouse_event(0x0004, 0, 0, 0, UIntPtr.Zero);   // botão esquerdo para cima
    }
    public static int ContarCombo(IntPtr combo) { return Int(SendMessage(combo, 0x0146, IntPtr.Zero, IntPtr.Zero)); }
    // Caixa marcada? Pelo estado do MSAA (o GSE desenha as caixas por conta própria, então o
    // BM_GETCHECK do Windows não acompanha); se o MSAA falhar, usa o BM_GETCHECK
    public static bool Marcado(IntPtr botao) {
        try {
            Guid iid = new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");
            object o; AccessibleObjectFromWindow(botao, 0xFFFFFFFC, ref iid, out o);   // OBJID_CLIENT
            object st = ((IAccessible)o).get_accState(0);
            if (st is int) return (((int)st) & 0x10) != 0;                 // STATE_SYSTEM_CHECKED
        } catch { }
        return Int(SendMessage(botao, 0x00F0, IntPtr.Zero, IntPtr.Zero)) == 1;  // BM_GETCHECK
    }

    // Plano B: escolhe o item do combo pela ação padrão do MSAA (duplo clique no item, como o usuário)
    public static bool SelecionarMsaa(IntPtr combo, string texto) {
        IAccessible d; object f;
        if (!Achar(Objeto(combo), 0, 34, texto, 0, out d, out f)) return false;
        var t = new Thread(delegate() { try { d.accDoDefaultAction(f); } catch { } });
        t.IsBackground = true; t.SetApartmentState(ApartmentState.MTA); t.Start(); t.Join(5000);
        return true;
    }

    public static int IndiceCombo(IntPtr combo, string texto) {
        int i = Int(SendMessage(combo, 0x0158, (IntPtr)(-1), texto));             // CB_FINDSTRINGEXACT
        if (i >= 0) return i;
        var itens = ItensCombo(combo);
        for (int k = 0; k < itens.Count; k++)
            if (String.Equals(Norm(itens[k]), Norm(texto), StringComparison.OrdinalIgnoreCase)) return k;
        return -1;
    }
    // "Período *" (filtro obrigatório) = "Período"
    public static string Norm(string t) { return (t ?? "").Trim().TrimEnd('*').Trim();
    }

    // Escolhe um item do combo e avisa o programa (como se o usuário tivesse escolhido)
    public static bool EscolherCombo(IntPtr combo, string texto) {
        int i = IndiceCombo(combo, texto);
        if (i < 0) return false;
        SendMessage(combo, 0x014E, (IntPtr)i, IntPtr.Zero);              // CB_SETCURSEL
        int id = GetDlgCtrlID(combo);
        IntPtr pai = GetParent(combo);
        SendMessage(pai, 0x0111, (IntPtr)((1 << 16) | (id & 0xFFFF)), combo);   // WM_COMMAND / CBN_SELCHANGE
        SendMessage(pai, 0x0111, (IntPtr)((9 << 16) | (id & 0xFFFF)), combo);   // WM_COMMAND / CBN_SELENDOK (SelectionChangeCommitted)
        return true;
    }
    public static int ItensLista(IntPtr lista) { return Int(SendMessage(lista, 0x1004, IntPtr.Zero, IntPtr.Zero)); } // LVM_GETITEMCOUNT

    // ---- Campos de texto ----
    public static int TamanhoTexto(IntPtr h) { return Int(SendMessage(h, 0x000E, IntPtr.Zero, IntPtr.Zero)); }  // WM_GETTEXTLENGTH
    // Digita caractere por caractere no campo (WM_CHAR), como o teclado faria, sem precisar de foco
    public static void Digitar(IntPtr h, string t) {
        foreach (char ch in t) SendMessage(h, 0x0102, (IntPtr)ch, IntPtr.Zero);
    }
    // Põe o foco do teclado no campo (para o plano B com SendKeys)
    public static void Focar(IntPtr janela, IntPtr campo) {
        SetForegroundWindow(janela);
        uint p; uint t = GetWindowThreadProcessId(campo, out p);
        uint eu = GetCurrentThreadId();
        AttachThreadInput(eu, t, true);
        SetFocus(campo);
        AttachThreadInput(eu, t, false);
    }

    // Todas as janelas visíveis de um processo, de qualquer classe
    public static List<IntPtr> TodasDoProcesso(uint pid) {
        var r = new List<IntPtr>();
        EnumWindows(delegate(IntPtr h, IntPtr l) { if (IsWindowVisible(h) && Processo(h) == pid) r.Add(h); return true; }, IntPtr.Zero);
        return r;
    }

    // ---- Campo de senha e foco ----
    [DllImport("user32.dll")] static extern int GetWindowLong(IntPtr h, int i);
    [DllImport("user32.dll")] static extern bool IsWindow(IntPtr h);
    [DllImport("user32.dll")] static extern bool ShowWindow(IntPtr h, int cmd);
    [DllImport("user32.dll")] static extern bool BringWindowToTop(IntPtr h);
    [DllImport("user32.dll")] static extern IntPtr GetForegroundWindow();
    [DllImport("kernel32.dll")] static extern IntPtr GetConsoleWindow();
    [StructLayout(LayoutKind.Sequential)] public struct GUITHREADINFO {
        public int cbSize; public int flags; public IntPtr hwndActive, hwndFocus, hwndCapture, hwndMenuOwner, hwndMoveSize, hwndCaret; public RECT rcCaret;
    }
    [DllImport("user32.dll")] static extern bool GetGUIThreadInfo(uint tid, ref GUITHREADINFO g);

    // Campo mascarado (ES_PASSWORD ou caractere de senha definido)?
    public static bool CampoSenha(IntPtr h) {
        return (GetWindowLong(h, -16) & 0x20) != 0 || Int(SendMessage(h, 0x00D2, IntPtr.Zero, IntPtr.Zero)) != 0;  // EM_GETPASSWORDCHAR
    }
    public static bool SomenteLeitura(IntPtr h) { return (GetWindowLong(h, -16) & 0x800) != 0; }                    // ES_READONLY
    public static bool Utilizavel(IntPtr h) { return h != IntPtr.Zero && IsWindow(h) && IsWindowVisible(h); }
    // Minimiza a janela preta do próprio script: ela abre por cima do GSE e fica com o teclado
    public static void MinimizarConsole() { IntPtr c = GetConsoleWindow(); if (c != IntPtr.Zero) ShowWindow(c, 6); }
    // Traz a janela para frente e confere se veio (o Windows pode recusar o SetForegroundWindow)
    public static bool TrazerParaFrente(IntPtr janela) {
        IntPtr alvo = GetAncestor(janela, 2);
        for (int k = 0; k < 5; k++) {
            IntPtr atual = GetForegroundWindow();
            if (atual == alvo) return true;
            uint p; uint t = GetWindowThreadProcessId(atual, out p); uint eu = GetCurrentThreadId();
            bool junto = t != 0 && t != eu && AttachThreadInput(eu, t, true);
            BringWindowToTop(alvo); SetForegroundWindow(alvo);
            if (junto) AttachThreadInput(eu, t, false);
            Thread.Sleep(300);
        }
        return GetForegroundWindow() == alvo;
    }
    // O teclado está mesmo neste campo? (janela na frente e foco no campo)
    public static bool ComFoco(IntPtr campo) {
        if (GetForegroundWindow() != GetAncestor(campo, 2)) return false;
        uint p; var g = new GUITHREADINFO(); g.cbSize = Marshal.SizeOf(typeof(GUITHREADINFO));
        return GetGUIThreadInfo(GetWindowThreadProcessId(campo, out p), ref g) && g.hwndFocus == campo;
    }

    // Controle descendente com o id informado
    public static IntPtr PorId(IntPtr pai, int id) {
        IntPtr achou = IntPtr.Zero;
        EnumChildWindows(pai, delegate(IntPtr h, IntPtr l) {
            if (GetDlgCtrlID(h) == id && IsWindowVisible(h)) { achou = h; return false; }
            return true;
        }, IntPtr.Zero);
        return achou;
    }
    // Janela de arquivo (Salvar/Abrir) e não uma mensagem?
    public static bool JanelaDeArquivo(IntPtr dlg) {
        return PorId(dlg, 0x47C) != IntPtr.Zero || Filhos(dlg, "DirectUIHWND").Count > 0;
    }

    // ---- Janela padrão "Salvar como" do Windows: clica em Salvar (botão IDOK) ----
    public static bool ClicarSalvar(IntPtr dlg) {
        IntPtr ok = GetDlgItem(dlg, 1);
        if (ok == IntPtr.Zero) return false;
        Clicar(ok);
        return true;
    }

    // ---- Datas (DateTimePicker) ----
    // O ponteiro das mensagens do DateTimePicker precisa estar na memória do próprio GSE:
    // reserva um pedaço lá, grava a data, avisa o controle (DTM_SETSYSTEMTIME) e avisa o programa
    // com a mesma notificação de quando o usuário muda a data (WM_NOTIFY / DTN_DATETIMECHANGE).
    static byte[] SysTime(DateTime d) {
        short[] v = { (short)d.Year, (short)d.Month, (short)d.DayOfWeek, (short)d.Day,
                      (short)d.Hour, (short)d.Minute, (short)d.Second, 0 };
        var b = new byte[16]; Buffer.BlockCopy(v, 0, b, 0, 16); return b;
    }
    static void Gravar(IntPtr proc, IntPtr end, byte[] b) {
        IntPtr n; if (!WriteProcessMemory(proc, end, b, (IntPtr)b.Length, out n)) throw new Exception("WriteProcessMemory falhou");
    }
    public static string DefinirData(IntPtr dtp, DateTime d) {
        IntPtr proc = OpenProcess(0x0438, false, Processo(dtp));     // VM_OPERATION | VM_READ | VM_WRITE | QUERY_INFORMATION
        if (proc == IntPtr.Zero) throw new Exception("OpenProcess falhou: " + Marshal.GetLastWin32Error());
        try {
            bool wow = false;
            bool alvo32 = !Environment.Is64BitOperatingSystem || (IsWow64Process(proc, out wow) && wow);
            IntPtr mem = VirtualAllocEx(proc, IntPtr.Zero, (IntPtr)256, 0x3000, 0x04);
            if (mem == IntPtr.Zero) throw new Exception("VirtualAllocEx falhou: " + Marshal.GetLastWin32Error());
            try {
                byte[] st = SysTime(d);
                Gravar(proc, mem, st);
                SendMessage(dtp, 0x1002, IntPtr.Zero, mem);                   // DTM_SETSYSTEMTIME, GDT_VALID

                int id = GetDlgCtrlID(dtp);
                int hdr = alvo32 ? 12 : 24;                                   // tamanho do NMHDR
                var nm = new byte[hdr + 4 + 16 + 4];
                long hwnd = dtp.ToInt64();
                if (alvo32) {
                    BitConverter.GetBytes(unchecked((int)hwnd)).CopyTo(nm, 0);
                    BitConverter.GetBytes(id).CopyTo(nm, 4);
                    BitConverter.GetBytes(-759).CopyTo(nm, 8);                // DTN_DATETIMECHANGE
                } else {
                    BitConverter.GetBytes(hwnd).CopyTo(nm, 0);
                    BitConverter.GetBytes((long)id).CopyTo(nm, 8);
                    BitConverter.GetBytes(-759).CopyTo(nm, 16);
                }
                BitConverter.GetBytes(0).CopyTo(nm, hdr);                     // dwFlags = GDT_VALID
                st.CopyTo(nm, hdr + 4);
                IntPtr memNm = IntPtr.Add(mem, 64);
                Gravar(proc, memNm, nm);
                SendMessage(GetParent(dtp), 0x004E, (IntPtr)id, memNm);       // WM_NOTIFY

                // confere o que ficou no controle
                Gravar(proc, mem, new byte[16]);
                SendMessage(dtp, 0x1001, IntPtr.Zero, mem);                   // DTM_GETSYSTEMTIME
                var lido = new byte[16]; IntPtr r;
                ReadProcessMemory(proc, mem, lido, (IntPtr)16, out r);
                return String.Format("{0:D2}/{1:D2}/{2:D4}",
                    BitConverter.ToUInt16(lido, 6), BitConverter.ToUInt16(lido, 2), BitConverter.ToUInt16(lido, 0));
            } finally { VirtualFreeEx(proc, mem, IntPtr.Zero, 0x8000); }
        } finally { CloseHandle(proc); }
    }

    public static string LerData(IntPtr dtp) {
        IntPtr proc = OpenProcess(0x0438, false, Processo(dtp));
        if (proc == IntPtr.Zero) return "?";
        try {
            IntPtr mem = VirtualAllocEx(proc, IntPtr.Zero, (IntPtr)64, 0x3000, 0x04);
            if (mem == IntPtr.Zero) return "?";
            try {
                Gravar(proc, mem, new byte[16]);
                SendMessage(dtp, 0x1001, IntPtr.Zero, mem);                   // DTM_GETSYSTEMTIME
                var lido = new byte[16]; IntPtr r;
                ReadProcessMemory(proc, mem, lido, (IntPtr)16, out r);
                return String.Format("{0:D2}/{1:D2}/{2:D4}",
                    BitConverter.ToUInt16(lido, 6), BitConverter.ToUInt16(lido, 2), BitConverter.ToUInt16(lido, 0));
            } finally { VirtualFreeEx(proc, mem, IntPtr.Zero, 0x8000); }
        } finally { CloseHandle(proc); }
    }

    // Linhas de uma lista (ListView) pelo MSAA: texto da 1a coluna | demais colunas
    public static List<string> LinhasLista(IntPtr lista) {
        var r = new List<string>();
        IAccessible acc = Objeto(lista);
        int n = 0; try { n = acc.accChildCount; } catch { }
        for (int i = 1; i <= n; i++) {
            try {
                object papel = acc.get_accRole(i);
                if (!(papel is int) || (int)papel != 34) continue;           // list item
                string nome = acc.get_accName(i), desc = null;
                try { desc = acc.get_accDescription(i); } catch { }
                r.Add(nome + (String.IsNullOrEmpty(desc) ? "" : " | " + desc));
            } catch { }
        }
        return r;
    }

    // ---- MSAA (itens sem janela própria: menus e botões de barra de ferramentas) ----
    static IAccessible Objeto(IntPtr h) {
        Guid iid = new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");
        object o; AccessibleObjectFromWindow(h, 0, ref iid, out o); return (IAccessible)o;
    }
    static bool Achar(IAccessible acc, object id, int papel, string nome, int nivel, out IAccessible dono, out object filho) {
        dono = null; filho = null;
        if (nivel > 25) return false;
        try {
            object r = acc.get_accRole(id);
            if (r is int && (int)r == papel && acc.get_accName(id) == nome) { dono = acc; filho = id; return true; }
        } catch { }
        if (!(id is int) || (int)id != 0) return false;
        int n = 0; try { n = acc.accChildCount; } catch { }
        if (n <= 0) return false;
        var fs = new object[n]; int obt;
        if (AccessibleChildren(acc, 0, n, fs, out obt) != 0) return false;
        for (int i = 0; i < obt; i++) {
            bool ok = fs[i] is IAccessible
                ? Achar((IAccessible)fs[i], 0, papel, nome, nivel + 1, out dono, out filho)
                : Achar(acc, fs[i], papel, nome, nivel + 1, out dono, out filho);
            if (ok) return true;
        }
        return false;
    }
    public static bool ExisteMsaa(IntPtr janela, int papel, string nome) {
        IAccessible d; object f; return Achar(Objeto(janela), 0, papel, nome, 0, out d, out f);
    }
    // Janela (hwnd) de um elemento achado pelo MSAA (ex.: campo "Senha")
    public static IntPtr JanelaMsaa(IntPtr janela, int papel, string nome) {
        IAccessible d; object f;
        if (!Achar(Objeto(janela), 0, papel, nome, 0, out d, out f)) return IntPtr.Zero;
        IntPtr h; if (WindowFromAccessibleObject(d, out h) != 0) return IntPtr.Zero;
        return h == janela ? IntPtr.Zero : h;
    }
    // Executa a ação padrão (Press) numa thread separada: se ela abrir uma janela modal, o script não trava
    public static void AcaoMsaa(IntPtr janela, int papel, string nome) {
        var t = new Thread(delegate() {
            try {
                IAccessible d; object f;
                if (Achar(Objeto(janela), 0, papel, nome, 0, out d, out f)) d.accDoDefaultAction(f);
            } catch { }
        });
        t.IsBackground = true;
        t.SetApartmentState(ApartmentState.MTA);
        t.Start();
    }

    // ---- GSE: textos por papel de acessibilidade e janela "Procurar pasta"
    public static List<string> Nomes(IntPtr h, int papel) { var r = new List<string>(); try { Coletar(Objeto(h), 0, papel, r, 0); } catch { } return r; }
    public static bool JanelaDePasta(IntPtr dlg) { return Filhos(dlg, "SHBrowseForFolder").Count > 0; }
    // Escolhe a pasta pelo caminho (BFFM_SETSELECTIONW). O texto precisa estar na memória do próprio GSE
    public static void SelecionarPasta(IntPtr dlg, string caminho) {
        IntPtr proc = OpenProcess(0x0438, false, Processo(dlg));
        if (proc == IntPtr.Zero) throw new Exception("OpenProcess falhou: " + Marshal.GetLastWin32Error());
        try {
            var b = Encoding.Unicode.GetBytes(caminho + "\0");
            IntPtr mem = VirtualAllocEx(proc, IntPtr.Zero, (IntPtr)b.Length, 0x3000, 0x04);
            if (mem == IntPtr.Zero) throw new Exception("VirtualAllocEx falhou: " + Marshal.GetLastWin32Error());
            try { Gravar(proc, mem, b); SendMessage(dlg, 0x0467, (IntPtr)1, mem); }
            finally { VirtualFreeEx(proc, mem, IntPtr.Zero, 0x8000); }
        } finally { CloseHandle(proc); }
    }
}
'@
try { Add-Type -TypeDefinition $cs -ReferencedAssemblies Accessibility }
catch {
    # falha antes do bloco principal: avisa o Airflow em vez de deixá-lo esperando
    Set-Content -Path $status -Value "ERRO ao preparar o script: $_" -Encoding UTF8
    throw
}

$PAPEL_TEXTO = 41
$PAPEL_BOTAO = 43
$script:etapa = "início"
$script:nPrint = 0
$script:ultimoPrint = [datetime]::MinValue
$script:adiar = $false
$script:pendentes = @()

function Passo([string]$t) {
    $script:etapa = $t
    Log $t
}

function Log([string]$t) {
    $linha = (Get-Date -Format "dd/MM/yyyy HH:mm:ss") + "  " + $t
    # cada gravação na pasta compartilhada leva de 2 a 4 s: durante o login guarda na memória
    if ($script:adiar) { $script:pendentes += $linha; return }
    Write-Host $linha
    try { Add-Content -Path $log -Value $linha -Encoding UTF8 } catch {}
}

function SoltarLog {
    # grava de uma vez o que ficou guardado na memória
    $script:adiar = $false
    $l = $script:pendentes; $script:pendentes = @()
    if ($l.Count -eq 0) { return }
    Write-Host ($l -join "`r`n")
    try { Add-Content -Path $log -Value $l -Encoding UTF8 } catch {}
}

function Print([string]$nome) {
    # Print da tela inteira da sessão, para diagnóstico
    try {
        $script:nPrint++
        $b = [System.Windows.Forms.Screen]::PrimaryScreen.Bounds
        $bmp = New-Object System.Drawing.Bitmap $b.Width, $b.Height
        $g = [System.Drawing.Graphics]::FromImage($bmp)
        $g.CopyFromScreen($b.Location, [System.Drawing.Point]::Empty, $b.Size)
        $arq = Join-Path $Pasta ("gse_{0:D2}_{1}.png" -f $script:nPrint, $nome)
        $bmp.Save($arq, [System.Drawing.Imaging.ImageFormat]::Png)
        $g.Dispose(); $bmp.Dispose()
        $script:ultimoPrint = Get-Date
        Log "print salvo: $arq"
    } catch { Log "não consegui salvar o print: $_" }
}

function Esperar([scriptblock]$condicao, [int]$segundos, [string]$oque) {
    $fim = (Get-Date).AddSeconds($segundos)
    while ((Get-Date) -lt $fim) {
        $r = & $condicao
        if ($r) { return $r }
        Start-Sleep -Milliseconds 500
    }
    throw "tempo esgotado esperando: $oque"
}

# Espera uma condição sem dar erro: devolve o resultado ou $null
function Tentar([scriptblock]$condicao, [int]$segundos) {
    $fim = (Get-Date).AddSeconds($segundos)
    while ((Get-Date) -lt $fim) {
        $r = & $condicao
        if ($r) { return $r }
        Start-Sleep -Milliseconds 500
    }
    return $null
}

function EsperarItens($combo, [int]$segundos) {
    $fim = (Get-Date).AddSeconds($segundos)
    while ((Get-Date) -lt $fim) {
        if ([GseV1]::ContarCombo($combo) -gt 0) { return $true }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

function AcharCampoSenha($login) {
    # Procura de novo a cada chamada: o GSE pode recriar o campo, e a referência antiga deixa de valer.
    # Só aceita campo visível e mascarado: a senha nunca vai para um campo onde apareceria nos prints.
    $c = [GseV1]::JanelaMsaa($login, 42, "Senha")
    if ([GseV1]::Utilizavel($c) -and [GseV1]::CampoSenha($c)) { return $c }
    foreach ($e in [GseV1]::Filhos($login, "EDIT")) { if ([GseV1]::CampoSenha($e)) { return $e } }
    return [IntPtr]::Zero
}

function PreencherSenha($login, [string]$senha) {
    # Tenta três formas e confere pelo número de caracteres. Devolve $true só com a senha completa no campo.
    foreach ($modo in "mensagens", "texto direto", "teclado") {
        Passo "login: senha ($modo)"
        if (-not [GseV1]::Utilizavel($login)) { Log "   a tela de login sumiu"; return $false }
        $frente = [GseV1]::TrazerParaFrente($login)
        $campo = AcharCampoSenha $login
        if ($campo -eq [IntPtr]::Zero) { Log "   campo de senha não encontrado"; Start-Sleep -Seconds 2; continue }
        # clique de verdade: sai do campo usuário e entra no da senha, como uma pessoa faria
        if ($frente) {
            [GseV1]::CliqueReal($campo, 0)
            Start-Sleep -Milliseconds 700
            $campo = AcharCampoSenha $login
            if ($campo -eq [IntPtr]::Zero) { Log "   o campo de senha sumiu depois do clique"; continue }
        }
        Log ("   GSE na frente: {0}, foco no campo: {1}, habilitado: {2}, somente leitura: {3}" -f $frente,
             [GseV1]::ComFoco($campo), [GseV1]::IsWindowEnabled($campo), [GseV1]::SomenteLeitura($campo))

        [GseV1]::Texto($campo, "")
        if ($modo -eq "mensagens") { [GseV1]::Digitar($campo, $senha) }
        elseif ($modo -eq "texto direto") { [GseV1]::Texto($campo, $senha) }
        else {
            # sem o foco confirmado não digita: a senha iria para outra janela
            if (-not [GseV1]::ComFoco($campo)) { Log "   sem foco no campo, não digitei"; continue }
            $esc = ($senha.ToCharArray() | ForEach-Object { if ('+^%~(){}[]'.Contains([string]$_)) { "{$_}" } else { [string]$_ } }) -join ''
            [System.Windows.Forms.SendKeys]::SendWait($esc)
            $esc = $null
        }
        Start-Sleep -Milliseconds 500
        $n = [GseV1]::TamanhoTexto($campo)
        Log "   senha: $n caractere(s) no campo (esperado $($senha.Length))"
        if ($n -eq $senha.Length) { return $true }
    }
    return $false
}

function PreencherUsuario($login, [string]$usuario) {
    $campo = [GseV1]::JanelaMsaa($login, 42, "Usuário")
    if (-not [GseV1]::Utilizavel($campo)) {
        # pela posição: o primeiro campo que não é de senha
        $campo = [IntPtr]::Zero
        foreach ($e in [GseV1]::Filhos($login, "EDIT")) { if (-not [GseV1]::CampoSenha($e)) { $campo = $e; break } }
    }
    if ($campo -eq [IntPtr]::Zero) { Log "   campo de usuário não encontrado"; return $false }
    if ([GseV1]::LerTexto($campo) -ne $usuario) {
        [GseV1]::Texto($campo, "")
        [GseV1]::Digitar($campo, $usuario)
    }
    $lido = [GseV1]::LerTexto($campo)
    Log "   usuário no campo: '$lido'"
    return ($lido -eq $usuario)
}

function EnviarArquivo([string]$origem, [string]$destino) {
    # Leva o arquivo para a pasta compartilhada. Na DAG vai compactado (fica umas 8 vezes menor) e o Airflow
    # descompacta: a pasta passa por duas conexões remotas, e um arquivo grande leva vários minutos
    if ($Pasta -like "\\tsclient\remoto*") {
        $gz = "$origem.gz"
        $destino = "$destino.gz"
        $e = [System.IO.File]::OpenRead($origem)
        $s = New-Object System.IO.Compression.GZipStream ([System.IO.File]::Create($gz)), ([System.IO.Compression.CompressionMode]::Compress)
        try { $e.CopyTo($s) } finally { $s.Dispose(); $e.Dispose() }
    } else { $gz = $origem }
    $total = TamanhoArquivo $gz
    Passo ("enviando {0} ({1:N0} bytes)" -f (Split-Path $destino -Leaf), $total)
    $inicio = Get-Date; $aviso = 20; $feito = 0
    $bloco = New-Object byte[] 65536
    $e = [System.IO.File]::OpenRead($gz)
    $s = [System.IO.File]::Create($destino)
    try {
        while (($n = $e.Read($bloco, 0, $bloco.Length)) -gt 0) {
            $s.Write($bloco, 0, $n); $s.Flush(); $feito += $n
            $passou = ((Get-Date) - $inicio).TotalSeconds
            if ($passou -gt $aviso -and $feito -lt $total) { Log ("   enviados {0:N0} de {1:N0} bytes" -f $feito, $total); $aviso = $passou + 20 }
        }
    } finally { $s.Dispose(); $e.Dispose() }
    $copiado = TamanhoArquivo $destino
    if ($copiado -ne $total) { throw "o envio de $(Split-Path $destino -Leaf) ficou incompleto ($copiado de $total bytes)" }
    if ($gz -ne $origem) { Remove-Item -LiteralPath $gz -Force -ErrorAction SilentlyContinue }
    Passo ("enviado em {0:N0} s" -f ((Get-Date) - $inicio).TotalSeconds)
}

function TamanhoArquivo([string]$arq) {
    # -1 se não existir. O Windows cria e apaga um arquivo de teste ao salvar, então ele pode sumir entre uma olhada e outra
    try { $i = New-Object System.IO.FileInfo $arq; if ($i.Exists) { return $i.Length } } catch {}
    return -1
}

function LerLogin {
    $arq = Join-Path $Pasta "login_gse.txt"
    if (Test-Path $arq) {
        $l = @(Get-Content $arq)
        Remove-Item $arq -Force
        if ($l.Count -lt 2 -or -not $l[1]) { throw "login_gse.txt sem a senha na 2a linha" }
        return @(($l[0].Trim() -replace '^.*\\', ''), $l[1])
    }
    # teste manual
    $u = Read-Host "Usuário do GSE [Enter = $env:USERNAME]"
    if (-not $u) { $u = $env:USERNAME }
    $s = Read-Host "Senha do GSE (a mesma do Oper)" -AsSecureString
    $s = (New-Object System.Net.NetworkCredential("", $s)).Password
    if (-not $s) { throw "senha vazia" }
    return @(($u -replace '^.*\\', ''), $s)
}

# ------------------------------------------------------------------ mensagens do GSE
function BotaoCom($janela, [string]$padrao) {
    foreach ($b in [GseV1]::Filhos($janela, "BUTTON")) { if ((([GseV1]::Titulo($b)) -replace '&', '').Trim() -match $padrao) { return $b } }
    return [IntPtr]::Zero
}

function TextoDe($janela) {
    $t = @([GseV1]::Titulo($janela)) + @([GseV1]::Filhos($janela, "STATIC") | ForEach-Object { [GseV1]::Titulo($_) })
    return ((($t | Where-Object { $_ }) -join " | ") -replace '\s+', ' ').Trim()
}

function TratarMensagens([int]$idGse) {
    # Olha as mensagens abertas do GSE. Responde as conhecidas; numa desconhecida com escolha, para com print.
    # Devolve o texto da última que confirmou, ou "".
    $ultima = ""
    foreach ($j in @([GseV1]::TodasDoProcesso($idGse))) {
        $tit = [GseV1]::Titulo($j)
        if ($tit -like "Login GSE*" -or $tit -like "*>> Usu*" -or $tit -like "Resultados da Pesquisa*") { continue }
        if ([GseV1]::JanelaDePasta($j)) { continue }
        $botoes = @([GseV1]::Filhos($j, "BUTTON"))
        if ($botoes.Count -eq 0 -or $botoes.Count -gt 4) { continue }        # aviso de carregamento ou outra tela
        $txt = TextoDe $j
        $curto = $txt.Substring(0, [Math]::Min(400, $txt.Length))
        $sim = BotaoCom $j '^(Sim|Yes)$'
        $nao = BotaoCom $j '^(N.{1,2}o|No)$'
        $ok = BotaoCom $j '^OK$'

        if ($txt -match 'bloquead') { Print "mensagem"; throw "USUÁRIO BLOQUEADO NO GSE. Peça o desbloqueio ao suporte antes de rodar de novo. Mensagem: $curto" }
        if ($txt -match 'senha' -and $txt -match 'expir|vencid|venceu') { Print "mensagem"; throw "SENHA EXPIRADA no GSE. Troque a senha e atualize a Variable oper_password. Mensagem: $curto" }
        if ($tit -like "GSE - Erro*") {
            Print "erro_gse"
            $ign = [GseV1]::PorId($j, 5)                                     # Ignorar: nunca Abortar
            if ($ign -ne [IntPtr]::Zero) { [GseV1]::Clicar($ign) }
            throw "o GSE mostrou um erro: $curto"
        }
        if ($txt -match 'j. logado' -and $sim -ne [IntPtr]::Zero) {
            Passo "mensagem '$curto' -> Sim"; [GseV1]::Clicar($sim); $ultima = $txt; continue
        }
        # "Deseja continuar a sessão anterior?": não, começa sempre do zero
        if ($txt -match 'contin|restaur|recuper|reabr' -and $txt -match '\bse\S{1,6}o\b' -and $nao -ne [IntPtr]::Zero) {
            Passo "mensagem '$curto' -> Não"; [GseV1]::Clicar($nao); $ultima = $txt; continue
        }
        # depois de exportar pode perguntar se quer abrir o arquivo
        if ($txt -match 'abrir' -and $txt -match 'arquivo|pasta' -and $nao -ne [IntPtr]::Zero) {
            Passo "mensagem '$curto' -> Não"; [GseV1]::Clicar($nao); $ultima = $txt; continue
        }
        if ($botoes.Count -eq 1 -and $ok -ne [IntPtr]::Zero -and $txt -notmatch 'erro|falha|inv.{1,2}lid|incorret|nenhum') {
            Passo "mensagem '$curto' -> OK"; [GseV1]::Clicar($ok); $ultima = $txt; continue
        }
        Print "mensagem"
        throw "o GSE mostrou uma mensagem que o script não conhece: $curto"
    }
    return $ultima
}

function EsperarGse([scriptblock]$condicao, [int]$segundos, [string]$oque, [int]$idGse) {
    # Espera tratando as mensagens. Escreve no log a cada minuto para mostrar que está vivo
    $inicio = Get-Date; $aviso = 60
    while (((Get-Date) - $inicio).TotalSeconds -lt $segundos) {
        TratarMensagens $idGse | Out-Null
        $r = & $condicao
        if ($r) { return $r }
        if (((Get-Date) - $inicio).TotalSeconds -gt $aviso) { Log "   ainda esperando $oque ($aviso s)"; $aviso += 60 }
        Start-Sleep -Milliseconds 700
    }
    Print "tempo_esgotado"
    throw "tempo esgotado esperando: $oque"
}

# ------------------------------------------------------------------ login
function IniciarGse {
    # Pelo atalho da área de trabalho quando existir: ele pode ter parâmetros que o .exe sozinho não tem
    foreach ($d in [Environment]::GetFolderPath('Desktop'), [Environment]::GetFolderPath('CommonDesktopDirectory')) {
        if (-not $d) { continue }
        $a = Get-ChildItem -Path $d -Filter "GSE - *.lnk" -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($a) {
            try {
                $s = (New-Object -ComObject WScript.Shell).CreateShortcut($a.FullName)
                Log ("   atalho '{0}': {1} {2}" -f $a.Name, $s.TargetPath, $s.Arguments)
                if ($s.TargetPath -like "*\GSE.exe") { Start-Process -FilePath $a.FullName; return }
            } catch { Log "   não consegui ler o atalho: $_" }
        }
    }
    Log "   abrindo $Programa"
    Start-Process -FilePath $Programa -WorkingDirectory (Split-Path $Programa)
}

function AbrirGseLogado {
    $principal = [GseV1]::Janela(">> Usu")
    if ($principal -ne [IntPtr]::Zero) { Passo "GSE já aberto e logado"; return $principal }

    Passo "lendo usuário e senha"
    $usuario, $senha = LerLogin
    if ([GseV1]::Janela("Login GSE") -eq [IntPtr]::Zero) { Passo "abrindo o GSE"; IniciarGse }
    Passo "esperando a tela de login"
    $login = Esperar { $h = [GseV1]::Janela("Login GSE"); if ($h -ne [IntPtr]::Zero) { $h } } 120 "tela de login do GSE"
    $idGse = [int][GseV1]::Processo($login)
    [GseV1]::MinimizarConsole()
    $script:adiar = $true
    Start-Sleep -Seconds 2

    Passo "login: usuário"
    if (-not (PreencherUsuario $login $usuario)) { SoltarLog; Print "login"; throw "não consegui preencher o usuário no GSE" }
    # a senha só é liberada depois do usuário; se preciso, sai do campo com Tab
    $liberada = { $c = AcharCampoSenha $login; $c -ne [IntPtr]::Zero -and [GseV1]::IsWindowEnabled($c) }
    if (-not (Tentar $liberada 4)) {
        $campoUsu = [GseV1]::Filhos($login, "EDIT") | Where-Object { -not [GseV1]::CampoSenha($_) } | Select-Object -First 1
        if ($campoUsu -and [GseV1]::TrazerParaFrente($login)) {
            [GseV1]::CliqueReal($campoUsu, 0); Start-Sleep -Milliseconds 300
            if ([GseV1]::ComFoco($campoUsu)) { [System.Windows.Forms.SendKeys]::SendWait("{TAB}") }
        }
        if (-not (Tentar $liberada 10)) { SoltarLog; Print "login"; throw "o campo de senha do GSE não foi liberado depois do usuário" }
    }
    $okSenha = PreencherSenha $login $senha
    $senha = $null
    # sem a senha completa nem clica em Entrar: tentativa inválida conta para o bloqueio
    if (-not $okSenha) { SoltarLog; Print "login"; throw "não consegui preencher a senha no GSE" }
    $entrar = BotaoCom $login '^Entrar$'
    if ($entrar -eq [IntPtr]::Zero -or -not [GseV1]::IsWindowEnabled($entrar)) { SoltarLog; Print "login"; throw "o botão Entrar não está disponível" }
    Passo "login: Entrar"
    [GseV1]::Clicar($entrar)
    SoltarLog

    $principal = EsperarGse {
        $h = [GseV1]::Janela(">> Usu"); if ($h -ne [IntPtr]::Zero) { return $h }
        # recusa escrita no rodapé da tela de login, sem abrir mensagem
        $l = [GseV1]::Janela("Login GSE")
        if ($l -ne [IntPtr]::Zero) {
            $rodape = ([GseV1]::Nomes($l, $PAPEL_TEXTO)) -join " | "
            if ($rodape -match 'inv.{1,2}lid|incorret|bloquead|expirad|n.{1,2}o autorizad') { Print "login"; throw "o GSE recusou o login: $rodape" }
        }
    } 240 "o GSE abrir depois do login" $idGse
    Passo "login concluído"
    # a pergunta sobre continuar a sessão pode aparecer um pouco depois da tela principal
    $fim = (Get-Date).AddSeconds(15)
    while ((Get-Date) -lt $fim) { TratarMensagens $idGse | Out-Null; Start-Sleep -Seconds 1 }
    return $principal
}

# ------------------------------------------------------------------ pesquisa
function PainelPesquisa($principal) { [GseV1]::FilhoComTexto($principal, "Window", "Pesquisa Projetos") }

function CampoDoRotulo($painel, [string]$rotulo, [string]$classe) {
    # O campo na mesma linha do rótulo, à direita dele
    $r = [GseV1]::FilhoComTexto($painel, "STATIC", $rotulo)
    if ($r -eq [IntPtr]::Zero) { Print "filtros"; throw "não achei o rótulo '$rotulo' na pesquisa de projetos" }
    $a = [GseV1]::Ret($r); $meio = ($a.T + $a.B) / 2
    $melhor = $null; $dist = 14
    foreach ($c in [GseV1]::Filhos($painel, $classe)) {
        $b = [GseV1]::Ret($c)
        $d = [Math]::Abs(($b.T + $b.B) / 2 - $meio)
        if ($b.L -ge $a.L -and $d -lt $dist) { $melhor = $c; $dist = $d }
    }
    if (-not $melhor) { Print "filtros"; throw "não achei o campo de '$rotulo'" }
    return $melhor
}

function EscolherTipo($combo, [string]$texto) {
    if ([GseV1]::LerTexto($combo) -eq $texto) { Log "Tipo já está '$texto'"; return }
    [GseV1]::CliqueReal($combo, 8)                     # abre a lista pela setinha
    if (-not (EsperarItens $combo 20)) { Print "tipo"; throw "a lista de tipos não carregou" }
    Start-Sleep -Milliseconds 400
    $alvo = [GseV1]::IndiceCombo($combo, $texto)
    if ($alvo -lt 0) {
        [System.Windows.Forms.SendKeys]::SendWait("{ESC}")
        Log ("   tipos: " + (([GseV1]::ItensCombo($combo) | ForEach-Object { "'$_'" }) -join ', '))
        Print "tipo"; throw "não achei o tipo '$texto'"
    }
    # anda a partir do item atual: neste combo a tecla Home mexe no texto, não na lista
    $passos = $alvo - [Math]::Max([GseV1]::IndiceAtual($combo), -1)
    $tecla = if ($passos -ge 0) { "{DOWN}" } else { "{UP}" }
    [System.Windows.Forms.SendKeys]::SendWait(($tecla * [Math]::Abs($passos)) + "{ENTER}")
    Start-Sleep -Seconds 1
    $lido = [GseV1]::LerTexto($combo)
    Passo "Tipo = '$lido'"
    if ($lido -ne $texto) { Print "tipo"; throw "o Tipo ficou '$lido' em vez de '$texto'" }
}

function DigitarData($dtp, [datetime]$d, [string]$descricao) {
    # Pelo teclado, como o usuário: mudando a data por mensagem, a tela muda mas o GSE pesquisa com a antiga
    $quer = $d.ToString("dd/MM/yyyy")
    $antes = [GseV1]::LerData($dtp)
    if ($antes -eq $quer) { Log "$descricao já está $quer"; return }
    if ($antes -like "00/00*") {
        # desmarcada: marca a caixinha da esquerda primeiro
        [GseV1]::CliqueReal($dtp, -8)
        if (-not (Tentar { [GseV1]::LerData($dtp) -notlike "00/00*" } 5)) { Print "data"; throw "não consegui marcar a data de '$descricao'" }
    }
    [GseV1]::CliqueReal($dtp, -23)               # no dia, à direita da caixinha
    Start-Sleep -Milliseconds 500
    if (-not [GseV1]::ComFoco($dtp)) { Print "data"; throw "o campo '$descricao' não recebeu o teclado" }
    [System.Windows.Forms.SendKeys]::SendWait($d.ToString("dd") + "{RIGHT}" + $d.ToString("MM") + "{RIGHT}" + $d.ToString("yyyy") + "{TAB}")
    Start-Sleep -Seconds 1
    $lido = [GseV1]::LerData($dtp)
    Passo "$descricao = $lido (antes: $antes)"
    if ($lido -ne $quer) { Print "data"; throw "$descricao ficou $lido em vez de $quer" }
}

function MaisAntigo([string]$arq) {
    # Menor "Data de Inicio" do CSV: a primeira data com hora de cada linha
    $menor = $null; $d = [datetime]::MinValue
    $cultura = [Globalization.CultureInfo]::InvariantCulture
    foreach ($l in [System.IO.File]::ReadLines($arq)) {
        if ($l -match ';(\d{2}/\d{2}/\d{4}) \d{2}:\d{2}:\d{2};' -and
            [datetime]::TryParseExact($Matches[1], "dd/MM/yyyy", $cultura, 'None', [ref]$d) -and $d.Year -gt 1900) {
            if ($null -eq $menor -or $d -lt $menor) { $menor = $d }
        }
    }
    return $menor
}

function PreencherFiltros($principal, [string]$tipo) {
    $painel = PainelPesquisa $principal
    if ($painel -eq [IntPtr]::Zero) { Print "filtros"; throw "a tela Pesquisa Projetos não está aberta" }
    if (-not [GseV1]::TrazerParaFrente($principal)) { Log "   o GSE não veio para a frente" }
    EscolherTipo (CampoDoRotulo $painel "Tipo:" "COMBOBOX") $tipo

    $dtp = CampoDoRotulo $painel "Abertura Início:" "SysDateTimePick32"
    DigitarData $dtp $DataInicio "Abertura Início"
}

function ExportarRelatorio($principal, [string]$tipo, [string]$nomeArq) {
    $idGse = [int][GseV1]::Processo($principal)
    $destino = Join-Path $Pasta $nomeArq
    if (Test-Path $destino) { Remove-Item $destino -Force }
    $antigo = [GseV1]::Janela("Resultados da Pesquisa")
    if ($antigo -ne [IntPtr]::Zero) {
        [GseV1]::Fechar($antigo)
        EsperarGse { [GseV1]::Janela("Resultados da Pesquisa") -eq [IntPtr]::Zero } 60 "o resultado anterior fechar" $idGse | Out-Null
    }

    PreencherFiltros $principal $tipo
    Print ("filtros_" + ($nomeArq -replace '\.csv$', ''))

    Passo "Pesquisar"
    # só na barra da própria pesquisa: a tela principal tem outro botão com o mesmo nome
    $barra = [GseV1]::FilhoComTexto($principal, "Window", "toolStripPesquisarProjeto")
    if ($barra -eq [IntPtr]::Zero) { Print "barra"; throw "não achei a barra com o botão Pesquisar" }
    [GseV1]::AcaoMsaa($barra, $PAPEL_BOTAO, "Pesquisar")
    $res = EsperarGse { $h = [GseV1]::Janela("Resultados da Pesquisa"); if ($h -ne [IntPtr]::Zero) { $h } } 900 "o resultado da pesquisa" $idGse
    Start-Sleep -Seconds 3
    $paginas = 0
    $nav = [GseV1]::FilhoComTexto($res, "Window", "bindingNavigator1")
    if ($nav -ne [IntPtr]::Zero) {
        foreach ($t in [GseV1]::Nomes($nav, $PAPEL_TEXTO)) { if ($t -match '(?:of|de)\s+([\d.,]+)') { $paginas = [int]($Matches[1] -replace '[.,]', '') } }
    }
    Passo "resultado: $paginas página(s) de até $POR_PAGINA projetos"

    # pasta local vazia: o arquivo que aparecer nela é o exportado
    New-Item -ItemType Directory -Path $PASTA_LOCAL -Force | Out-Null
    Get-ChildItem $PASTA_LOCAL -File | Remove-Item -Force
    Passo "Exportar Dados"
    $barraRes = [GseV1]::FilhoComTexto($res, "Window", "toolStrip1")
    if ($barraRes -eq [IntPtr]::Zero) { $barraRes = $res }
    [GseV1]::AcaoMsaa($barraRes, $PAPEL_BOTAO, "Exportar Dados")
    $dlg = EsperarGse { foreach ($j in [GseV1]::JanelasDoProcesso($idGse, "#32770")) { if ([GseV1]::JanelaDePasta($j)) { return $j } } } 120 "a janela de escolher a pasta" $idGse
    Start-Sleep -Seconds 2
    [GseV1]::SelecionarPasta($dlg, $PASTA_LOCAL)
    Start-Sleep -Seconds 3
    $ok = [GseV1]::PorId($dlg, 1)
    if ($ok -eq [IntPtr]::Zero -or -not [GseV1]::IsWindowEnabled($ok)) { Print "pasta"; throw "não consegui escolher a pasta $PASTA_LOCAL" }
    Passo "pasta escolhida: $PASTA_LOCAL"
    [GseV1]::Clicar($ok)

    # terminou quando o arquivo fica com o mesmo tamanho em 4 conferências seguidas
    $script:tamAnt = -1; $script:iguais = 0
    $arq = EsperarGse {
        $f = Get-ChildItem $PASTA_LOCAL -File | Sort-Object LastWriteTime -Descending | Select-Object -First 1
        if (-not $f) { return }
        $t = TamanhoArquivo $f.FullName
        if ($t -gt 0 -and $t -eq $script:tamAnt) { $script:iguais++ } else { $script:iguais = 0 }
        $script:tamAnt = $t
        if ($script:iguais -ge 4) { return $f.FullName }
        Start-Sleep -Seconds 2
    } 1200 "o GSE gravar o arquivo" $idGse

    $linhas = 0
    foreach ($l in [System.IO.File]::ReadLines($arq)) { if ($l) { $linhas++ } }
    $registros = $linhas - 1
    Passo ("arquivo gerado: {0}, {1:N0} bytes, {2} linha(s) de dados" -f (Split-Path $arq -Leaf), $script:tamAnt, $registros)
    # todas as páginas, exceto a última, vêm cheias
    if ($paginas -gt 1 -and $registros -le ($paginas - 1) * $POR_PAGINA) {
        Print "incompleto"
        throw "o arquivo veio incompleto: $registros registro(s) para $paginas páginas de $POR_PAGINA"
    }
    if ($registros -lt 1) { throw "o arquivo $nomeArq veio sem registros" }

    # confere pelo resultado se o GSE usou mesmo a data: com anos de projetos, tem que haver algum antigo
    $primeiro = MaisAntigo $arq
    if ($null -eq $primeiro) { throw "não achei as datas de início em $nomeArq" }
    Log ("   projeto mais antigo: " + $primeiro.ToString("dd/MM/yyyy"))
    if ($primeiro -lt $DataInicio -or $primeiro -gt $DataInicio.AddYears(1)) {
        Print "data_ignorada"
        throw ("o GSE não usou a data {0:dd/MM/yyyy}: o projeto mais antigo de {1} é de {2:dd/MM/yyyy} ({3} registro(s))" -f $DataInicio, $nomeArq, $primeiro, $registros)
    }

    EnviarArquivo $arq $destino
    Remove-Item -LiteralPath $arq -Force
    Passo "exportado: $nomeArq"
}

function FecharGse($principal) {
    # Sai do GSE do jeito normal, para não deixar sessão aberta. Se não der, só registra
    try {
        $idGse = [int][GseV1]::Processo($principal)
        $res = [GseV1]::Janela("Resultados da Pesquisa")
        if ($res -ne [IntPtr]::Zero) { [GseV1]::Fechar($res); Start-Sleep -Seconds 2 }
        [GseV1]::Fechar($principal)
        $fim = (Get-Date).AddSeconds(30)
        while ((Get-Date) -lt $fim -and (Get-Process -Id $idGse -ErrorAction SilentlyContinue)) {
            foreach ($j in [GseV1]::JanelasDoProcesso($idGse, "#32770")) {
                $txt = TextoDe $j; $sim = BotaoCom $j '^(Sim|Yes|OK)$'
                if ($txt -match '\b(sair|fechar|encerrar|finalizar)\b' -and $sim -ne [IntPtr]::Zero) { Log "mensagem '$txt' -> Sim"; [GseV1]::Clicar($sim) }
            }
            Start-Sleep -Seconds 1
        }
        if (Get-Process -Id $idGse -ErrorAction SilentlyContinue) { Log "o GSE não fechou sozinho; o logoff vai encerrá-lo" } else { Log "GSE fechado" }
    } catch { Log "não consegui fechar o GSE: $_" }
}

# ------------------------------------------------------------------ principal
if (Test-Path $log) { Remove-Item $log -Force }
if (Test-Path $status) { Remove-Item $status -Force }
Get-ChildItem $Pasta -Filter "gse_*.png" -ErrorAction SilentlyContinue | Remove-Item -Force

try {
    Passo "máquina: $env:COMPUTERNAME"
    $principal = AbrirGseLogado
    $idGse = [int][GseV1]::Processo($principal)
    if ((PainelPesquisa $principal) -eq [IntPtr]::Zero) {
        Passo "Consultar Projeto"
        [GseV1]::AcaoMsaa($principal, $PAPEL_BOTAO, "Consultar Projeto")
        EsperarGse { (PainelPesquisa $principal) -ne [IntPtr]::Zero } 120 "a tela Pesquisa Projetos" $idGse | Out-Null
        Start-Sleep -Seconds 3
    }
    foreach ($r in $Relatorios) {
        Passo "=== $($r.Arquivo): $($r.Tipo) ==="
        ExportarRelatorio $principal $r.Tipo $r.Arquivo
    }
    FecharGse $principal
    Set-Content -Path $status -Value "OK" -Encoding UTF8
    Passo "concluído"
}
catch {
    SoltarLog
    $msg = "ERRO na etapa '$($script:etapa)': $($_.Exception.Message)"
    Passo $msg
    if (((Get-Date) - $script:ultimoPrint).TotalSeconds -gt 30) { Print "erro" }
    Set-Content -Path $status -Value $msg -Encoding UTF8
    exit 1
}
