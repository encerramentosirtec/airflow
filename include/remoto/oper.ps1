# Extração de relatórios do GSE.Oper (Módulos > Relatórios > Geral) para a pasta compartilhada.
#
# Uso, dentro da sessão remota da máquina "GSE Coelba":
#   powershell -ExecutionPolicy Bypass -File \\tsclient\remoto\oper.ps1
#
# Entrada:  <Pasta>\login_oper.txt  1a linha usuário, 2a linha senha (apagado ao ler).
#           Sem o arquivo (teste manual), pergunta na tela.
# Filtros:  Período de -DataInicio (padrão: um ano atrás) a -DataFim (padrão: hoje),
#           depois cada regional de -Regionais.
# Saída:   <Pasta>\uar_ativo.txt e <Pasta>\uar_atualizado.txt (uma por pesquisa)
#           com -Modo pagamento: <Pasta>\pagamento_oeste.txt e pagamento_sudoeste.txt (uma por regional)
#           <Pasta>\oper.status            "OK" ou "ERRO: ..."
#           <Pasta>\oper.log               passo a passo (e prints oper_*.png em caso de erro)

param(
    [string]$Pasta = "\\tsclient\remoto",
    [string]$Grupo = "MCPSE",
    [string[]]$Pesquisas = @("MATERIAL UAR ATIVO", "MATERIAL UAR ATUALIZADO"),
    [string[]]$Regionais = @("OESTE", "SUDOESTE"),
    [string]$Programa = "D:\GSE\Oper\Oper.exe",
    [datetime]$DataInicio = (Get-Date).Date.AddYears(-1),
    [datetime]$DataFim = (Get-Date).Date,
    # uar: as pesquisas acima. pagamento: Relatórios > Turma > Pagamento Turma; sem -DataInicio, do dia 1 do mês
    [ValidateSet("uar", "pagamento")][string]$Modo = "uar"
)

$ErrorActionPreference = "Stop"
$inicioInformado = $PSBoundParameters.ContainsKey("DataInicio")

# Um por vez na sessão: dois ao mesmo tempo poderiam tentar o login em dobro
$trava = New-Object System.Threading.Mutex($false, "Local\ExtracaoUarOper")
try { $livre = $trava.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $livre = $true }
if (-not $livre) { Write-Host "o oper.ps1 já está rodando nesta sessão; esta cópia não fez nada"; exit 2 }

if (-not (Test-Path -LiteralPath $Pasta)) {
    # sessão sem a pasta compartilhada (teste rodando direto na máquina): usa a pasta do script
    Write-Host "Pasta $Pasta não encontrada, usando $PSScriptRoot"
    $Pasta = $PSScriptRoot
}
$log = Join-Path $Pasta "oper.log"
$status = Join-Path $Pasta "oper.status"
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing

$cs = @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Accessibility;

public static class OperV1 {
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
            if (IsWindowVisible(h) && Titulo(h).IndexOf(parte, StringComparison.OrdinalIgnoreCase) >= 0) { achou = h; return false; }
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

    // Retorno de mensagem como int, sem estourar (o Oper pode ser 32 bits e o PowerShell 64)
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
    // Caixa marcada? Pelo estado do MSAA (o Oper desenha as caixas por conta própria, então o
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

    // ---- Duplo clique numa linha de lista, pelo texto da primeira coluna
    static bool CentroDoItem(IntPtr lista, string texto, out int x, out int y) {
        x = y = 0;
        IAccessible dono; object id;
        if (!Achar(Objeto(lista), 0, 34, texto, 0, out dono, out id)) return false;      // 34 = list item, nome exato
        int l, t, w, h; dono.accLocation(out l, out t, out w, out h, id);
        if (w <= 0 || h <= 0) return false;
        x = l + Math.Min(w / 2, 60); y = t + h / 2; return true;
    }
    // Primeira linha de uma lista grande, sem ler o resto ("" se não der para ler)
    public static string PrimeiraLinha(IntPtr lista) {
        try {
            Guid iid = new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");
            object o; AccessibleObjectFromWindow(lista, 0xFFFFFFFC, ref iid, out o);   // OBJID_CLIENT
            IAccessible a = (IAccessible)o;
            object p = a.get_accRole(1);
            if (!(p is int) || (int)p != 34) return "";
            return a.get_accName(1) + " | " + a.get_accDescription(1);
        } catch { return ""; }
    }
    public static bool DuploCliqueNoItem(IntPtr lista, string texto) {
        int x, y; if (!CentroDoItem(lista, texto, out x, out y)) return false;
        SetCursorPos(x, y); Thread.Sleep(150);
        for (int k = 0; k < 2; k++) {
            mouse_event(0x0002, 0, 0, 0, UIntPtr.Zero); Thread.Sleep(40);
            mouse_event(0x0004, 0, 0, 0, UIntPtr.Zero); Thread.Sleep(80);
        }
        return true;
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
    // Minimiza a janela preta do próprio script: ela abre por cima do Oper e fica com o teclado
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
    // O ponteiro das mensagens do DateTimePicker precisa estar na memória do próprio Oper:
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
}
'@
try { Add-Type -TypeDefinition $cs -ReferencedAssemblies Accessibility }
catch {
    # falha antes do bloco principal: avisa o Airflow em vez de deixá-lo esperando
    Set-Content -Path $status -Value "ERRO ao preparar o script: $_" -Encoding UTF8
    throw
}

$PAPEL_ITEM_MENU = 12
$PAPEL_BOTAO = 43
$script:etapa = "início"
$script:nPrint = 0
$script:arquivoGerado = $null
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
        $arq = Join-Path $Pasta ("oper_{0:D2}_{1}.png" -f $script:nPrint, $nome)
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

function LerLogin {
    $arq = Join-Path $Pasta "login_oper.txt"
    if (Test-Path $arq) {
        $l = @(Get-Content $arq)
        Remove-Item $arq -Force
        if ($l.Count -lt 2 -or -not $l[1]) { throw "login_oper.txt sem a senha na 2a linha" }
        return @(($l[0].Trim() -replace '^.*\\', ''), $l[1])   # sem o AMER\ na frente
    }
    # teste manual: Enter usa o usuário do Windows desta sessão; a senha é a do Oper
    $u = Read-Host "Usuário do Oper [Enter = $env:USERNAME]"
    if (-not $u) { $u = $env:USERNAME }
    $u = $u -replace '^.*\\', ''   # sem o AMER\ na frente
    $s = Read-Host "Senha do Oper" -AsSecureString
    $s = (New-Object System.Net.NetworkCredential("", $s)).Password
    # sem senha nem tenta: uma tentativa inválida conta para o bloqueio do usuário AMER
    if (-not $s) { throw "senha vazia: digite a senha no PowerShell quando ele pedir (aparecem asteriscos)" }
    return @($u, $s)
}

function AcharCampoSenha($login) {
    # Procura de novo a cada chamada: o Oper pode recriar o campo, e a referência antiga deixa de valer.
    # Só aceita campo visível e mascarado: a senha nunca vai para um campo onde apareceria nos prints.
    $c = [OperV1]::JanelaMsaa($login, 42, "Senha")
    if ([OperV1]::Utilizavel($c) -and [OperV1]::CampoSenha($c)) { return $c }
    foreach ($e in [OperV1]::Filhos($login, "EDIT")) { if ([OperV1]::CampoSenha($e)) { return $e } }
    return [IntPtr]::Zero
}

function PreencherSenha($login, [string]$senha) {
    # Tenta três formas e confere pelo número de caracteres. Devolve $true só com a senha completa no campo.
    foreach ($modo in "mensagens", "texto direto", "teclado") {
        Passo "login: senha ($modo)"
        if (-not [OperV1]::Utilizavel($login)) { Log "   a tela de login sumiu"; return $false }
        $frente = [OperV1]::TrazerParaFrente($login)
        $campo = AcharCampoSenha $login
        if ($campo -eq [IntPtr]::Zero) { Log "   campo de senha não encontrado"; Start-Sleep -Seconds 2; continue }
        # clique de verdade: sai do campo usuário e entra no da senha, como uma pessoa faria
        if ($frente) {
            [OperV1]::CliqueReal($campo, 0)
            Start-Sleep -Milliseconds 700
            $campo = AcharCampoSenha $login
            if ($campo -eq [IntPtr]::Zero) { Log "   o campo de senha sumiu depois do clique"; continue }
        }
        Log ("   Oper na frente: {0}, foco no campo: {1}, habilitado: {2}, somente leitura: {3}" -f $frente,
             [OperV1]::ComFoco($campo), [OperV1]::IsWindowEnabled($campo), [OperV1]::SomenteLeitura($campo))

        [OperV1]::Texto($campo, "")
        if ($modo -eq "mensagens") { [OperV1]::Digitar($campo, $senha) }
        elseif ($modo -eq "texto direto") { [OperV1]::Texto($campo, $senha) }
        else {
            # sem o foco confirmado não digita: a senha iria para outra janela
            if (-not [OperV1]::ComFoco($campo)) { Log "   sem foco no campo, não digitei"; continue }
            $esc = ($senha.ToCharArray() | ForEach-Object { if ('+^%~(){}[]'.Contains([string]$_)) { "{$_}" } else { [string]$_ } }) -join ''
            [System.Windows.Forms.SendKeys]::SendWait($esc)
            $esc = $null
        }
        Start-Sleep -Milliseconds 500
        $n = [OperV1]::TamanhoTexto($campo)
        Log "   senha: $n caractere(s) no campo (esperado $($senha.Length))"
        if ($n -eq $senha.Length) { return $true }
    }
    return $false
}

$AVISO_EXPIRADA = "SENHA EXPIRADA: {0}. Troque a senha da rede e atualize a Variable remoto_password no Airflow antes de rodar de novo"

function VerificarValidade([string]$usuario) {
    # Consulta no domínio até quando vale a senha da rede. Se a consulta falhar, só registra e segue.
    $expirada = $null
    try {
        if ($usuario -notmatch '^[\w.\-]+$') { return }
        $b = New-Object System.DirectoryServices.DirectorySearcher("(&(objectCategory=person)(sAMAccountName=$usuario))")
        $b.ClientTimeout = [TimeSpan]::FromSeconds(20)
        [void]$b.PropertiesToLoad.Add("msDS-UserPasswordExpiryTimeComputed")
        $r = $b.FindOne()
        if (-not $r -or $r.Properties["msds-userpasswordexpirytimecomputed"].Count -eq 0) { Log "   validade da senha: não informada pelo domínio"; return }
        $expirada = TextoValidade ([long]$r.Properties["msds-userpasswordexpirytimecomputed"][0])
    } catch { Log "   validade da senha: não consegui consultar o domínio ($($_.Exception.Message))" }
    if ($expirada) { throw ($AVISO_EXPIRADA -f $expirada) }
}

function TextoValidade([long]$v) {
    # Registra a validade e devolve um texto só quando a senha já não vale
    if ($v -eq 0) { return "o domínio exige a troca da senha no próximo login" }
    if ($v -eq [long]::MaxValue) { Log "   validade da senha: não expira"; return }
    $d = [datetime]::FromFileTime($v)
    if ($d -lt (Get-Date)) { return "venceu em " + $d.ToString("dd/MM/yyyy HH:mm") }
    Log ("   validade da senha: até " + $d.ToString("dd/MM/yyyy HH:mm"))
}

function VerificarAvisoExpirada([int]$idOper) {
    # Alguma janela do Oper (mensagem ou tela de troca) fala em senha expirada?
    foreach ($h in [OperV1]::TodasDoProcesso($idOper)) {
        $tit = [OperV1]::Titulo($h)
        if ($tit -like "*Acesso ao GSE.Oper*" -or $tit -like "*GSE.Oper - Rede Neo*") { continue }
        $txt = ((@($tit) + @([OperV1]::Filhos($h, "STATIC") | ForEach-Object { [OperV1]::Titulo($_) })) -join " ") -replace '\s+', ' '
        if ($txt -match 'senha.*(expir|vencid|venceu)|(expir|vencid|venceu).*senha|(alterar|altera..o|trocar|troca) (a |de |da )?(sua )?senha|password.*expired') {
            SoltarLog
            Print "senha_expirada"
            throw "SENHA EXPIRADA: o Oper mostrou '$($txt.Trim())'. Troque a senha do Oper e atualize a Variable oper_password no Airflow antes de rodar de novo"
        }
    }
}

function DiagnosticoOper([int]$idOper, [datetime]$desde) {
    # A tela de login sumiu: registra se o Oper fechou e o que o Windows anotou sobre isso
    try {
        $p = Get-Process -Id $idOper -ErrorAction SilentlyContinue
        Log ("   processo do Oper ({0}): {1}" -f $idOper, $(if ($p) { "ainda aberto" } else { "encerrado" }))
        Get-EventLog -LogName Application -EntryType Error -After $desde -Newest 20 -ErrorAction SilentlyContinue |
            Where-Object { $_.Message -like "*Oper.exe*" } | Select-Object -First 3 | ForEach-Object {
                $m = ($_.Message -replace '\s+', ' ')
                Log ("   evento do Windows ({0}): {1}" -f $_.Source, $m.Substring(0, [Math]::Min(700, $m.Length)))
            }
    } catch { Log "   sem acesso aos eventos do Windows: $_" }
}

function PreencherUsuario($login, [string]$usuario) {
    $campo = [OperV1]::JanelaMsaa($login, 42, "Usuário")
    if (-not [OperV1]::Utilizavel($campo)) {
        # pela posição: o primeiro campo que não é de senha
        $campo = [IntPtr]::Zero
        foreach ($e in [OperV1]::Filhos($login, "EDIT")) { if (-not [OperV1]::CampoSenha($e)) { $campo = $e; break } }
    }
    if ($campo -eq [IntPtr]::Zero) { Log "   campo de usuário não encontrado"; return $false }
    if ([OperV1]::LerTexto($campo) -ne $usuario) {
        [OperV1]::Texto($campo, "")
        [OperV1]::Digitar($campo, $usuario)
    }
    $lido = [OperV1]::LerTexto($campo)
    Log "   usuário no campo: '$lido'"
    return ($lido -eq $usuario)
}

function PreencherLogin([string]$usuario, [string]$senha) {
    # Abre o Oper e preenche o login. Se a tela sumir no meio, abre de novo (até 3 vezes).
    # Isso não gasta tentativa de senha: o Conectar só é clicado depois, com tudo preenchido.
    for ($vez = 1; $vez -le 3; $vez++) {
        $inicio = Get-Date
        if ($vez -gt 1) { Passo "reabrindo o Oper: a tela de login tinha sumido" }
        $sessao = (Get-Process -Id $PID).SessionId
        $nome = [IO.Path]::GetFileNameWithoutExtension($Programa)
        $aberto = @(Get-Process -Name $nome -ErrorAction SilentlyContinue | Where-Object { $_.SessionId -eq $sessao })
        if ($aberto.Count -eq 0) {
            Passo "abrindo o Oper ($Programa)"
            Start-Process -FilePath $Programa -WorkingDirectory (Split-Path $Programa)
        }
        Passo "esperando a tela de login"
        $login = Esperar { $h = [OperV1]::Janela("Acesso ao GSE.Oper"); if ($h -ne [IntPtr]::Zero) { $h } } 90 "tela de login do Oper"
        $idOper = [int][OperV1]::Processo($login)
        $script:adiar = $true
        [OperV1]::MinimizarConsole()
        Start-Sleep -Seconds 2
        foreach ($e in [OperV1]::Filhos($login, "EDIT")) {
            $r = [OperV1]::Ret($e)
            Log ("   campo: posição {0},{1}, {2} caractere(s), senha: {3}, habilitado: {4}" -f $r.L, $r.T,
                 [OperV1]::TamanhoTexto($e), [OperV1]::CampoSenha($e), [OperV1]::IsWindowEnabled($e))
        }

        # na 2a abertura inverte a ordem, para o caso de o usuário preenchido é que fecha a tela
        $okSenha = $false; $okUsu = $false
        $ordem = if ($vez -eq 2) { "senha", "usuário" } else { "usuário", "senha" }
        foreach ($c in $ordem) {
            if ($c -eq "senha") { $okSenha = PreencherSenha $login $senha }
            else { Passo "login: usuário"; $okUsu = PreencherUsuario $login $usuario }
            Start-Sleep -Milliseconds 500
            $viva = [OperV1]::Utilizavel($login)
            Log "   tela de login aberta depois de preencher ${c}: $viva"
            if (-not $viva) { break }
        }
        if ($viva -and $okUsu -and $okSenha) { return $login }
        if ($viva) { SoltarLog; Print "login_senha"; throw "não consegui preencher usuário e senha no Oper (veja oper.log e o print login_senha)" }
        VerificarAvisoExpirada $idOper
        DiagnosticoOper $idOper $inicio
        SoltarLog
        Print "login_sumiu"
        Start-Sleep -Seconds 5
    }
    throw "a tela de login do Oper fechou sozinha nas 3 aberturas (veja o motivo no oper.log)"
}

function AbrirOperLogado {
    $principal = [OperV1]::Janela("GSE.Oper - Rede Neo")
    if ($principal -ne [IntPtr]::Zero -and [OperV1]::Titulo($principal) -like "*Servidor:*") {
        Passo "Oper já aberto e logado"
        Remove-Item (Join-Path $Pasta "login_oper.txt") -Force -ErrorAction SilentlyContinue   # não vai ser usado
        return $principal
    }
    # lê antes de abrir o Oper, para não demorar com a tela de login aberta
    Passo "lendo usuário e senha"
    $usuario, $senha = LerLogin
    VerificarValidade $usuario
    $login = PreencherLogin $usuario $senha
    $senha = $null

    Passo "login: Conectar"
    $procOper = [OperV1]::Processo($login)
    [OperV1]::AcaoMsaa($login, $PAPEL_BOTAO, "Conectar")
    SoltarLog

    # espera a janela principal; se o Oper mostrar uma mensagem (senha errada etc.), para com o texto dela
    $fim = (Get-Date).AddSeconds(120)
    while ($true) {
        $h = [OperV1]::Janela("GSE.Oper - Rede Neo")
        if ($h -ne [IntPtr]::Zero -and [OperV1]::Titulo($h) -like "*Servidor:*" -and [OperV1]::Janela("Acesso ao GSE.Oper") -eq [IntPtr]::Zero) { break }
        VerificarAvisoExpirada ([int]$procOper)
        $msgs = [OperV1]::JanelasDoProcesso($procOper, "#32770")
        if ($msgs.Count -gt 0) {
            $m = $msgs[0]
            $tit = [OperV1]::Titulo($m)
            $txt = (@([OperV1]::Filhos($m, "Static")) | ForEach-Object { [OperV1]::Titulo($_) } | Where-Object { $_ }) -join " "
            $txt1 = ($txt -replace '\s+', ' ')
            if ($tit -like "*logado*") {
                # "Usuário já logado ... Usuário SO: xxx ... Continuar com o acesso ?" (Sim/Não)
                $outro = if ($txt -match 'Usu.rio SO:\s*(\S+?)(?=\s|Data|$)') { $Matches[1] } else { "" }
                $outro = $outro -replace '^.*\\', ''        # sem o domínio na frente
                $meu = $outro -and ($outro -ieq $env:USERNAME -or $outro -ieq $usuario)
                $sim = [OperV1]::PorId($m, 6)
                # "Sim" sempre: no Oper isso não derruba a outra sessão. Fica no log quem estava usando o login
                $quem = if ($meu) { "sessão do próprio usuário" } else { "ATENÇÃO: login em uso pelo usuário do Windows '$outro'" }
                Passo "login: '$tit' ($txt1) -> Sim, $quem"
                if ($sim -eq [IntPtr]::Zero) { Print "login_mensagem"; throw "não achei o botão Sim na mensagem '$tit'" }
                [OperV1]::Clicar($sim)
                Start-Sleep -Seconds 2
                continue
            }
            Print "login_mensagem"
            if ($txt1 -match 'bloquead') {
                throw "USUÁRIO BLOQUEADO NO OPER. Redefina a senha pela tela do Oper ou peça o desbloqueio ao suporte antes de rodar de novo"
            }
            throw ("o Oper mostrou a mensagem '{0}': {1}" -f $tit, $txt1)
        }
        if ((Get-Date) -gt $fim) { DiagnosticoOper ([int]$procOper) (Get-Date).AddMinutes(-4); Print "login"; throw "tempo esgotado esperando o Oper concluir o login" }
        Start-Sleep -Milliseconds 500
    }
    Passo "login concluído"
    return $h
}

function FecharTelas($principal) {
    # Na mesma sessão, a extração anterior pode ter deixado telas abertas (a do pagamento trava a principal)
    $proc = [OperV1]::Processo($principal)
    $telas = "Relatórios da Operação", "Relatório para pagamento de EPS"
    $fim = (Get-Date).AddSeconds(40)
    while ((Get-Date) -lt $fim) {
        foreach ($d in @([OperV1]::JanelasDoProcesso($proc, "#32770"))) { if ([OperV1]::JanelaDeArquivo($d)) { [OperV1]::Fechar($d) } }
        TratarPopups $proc | Out-Null
        $abertas = @($telas | ForEach-Object { [OperV1]::Janela($_) } | Where-Object { $_ -ne [IntPtr]::Zero })
        if ($abertas.Count -eq 0) { return }
        foreach ($h in $abertas) { Log ("   fechando a tela '" + [OperV1]::Titulo($h) + "' que ficou aberta"); [OperV1]::Fechar($h) }
        Start-Sleep -Seconds 2
    }
    Print "telas_abertas"
    throw "uma tela da extração anterior não fechou"
}

function AbrirRelatorios($principal) {
    $rel = [OperV1]::Janela("Relatórios da Operação")
    if ($rel -ne [IntPtr]::Zero) { [OperV1]::Fechar($rel); Start-Sleep -Seconds 2 }   # começa sempre com a tela limpa
    Passo "menu Módulos > Relatórios > Geral"
    [OperV1]::AcaoMsaa($principal, $PAPEL_ITEM_MENU, "Geral")
    $rel = Esperar { $h = [OperV1]::Janela("Relatórios da Operação"); if ($h -ne [IntPtr]::Zero) { $h } } 60 "a tela Relatórios da Operação"
    Start-Sleep -Seconds 2
    return $rel
}

function Combos($rel, [int]$minimo = 4) {
    # Em ordem de leitura: grupo de pesquisa, nome da pesquisa, campo do filtro, valor do filtro
    # (com o campo "Período" o combo de valor fica escondido, por isso o mínimo pode ser 3)
    $c = [OperV1]::Filhos($rel, "COMBOBOX")
    if ($c.Count -lt $minimo) { Print "combos"; throw "esperava $minimo combos na tela de relatórios, achei $($c.Count)" }
    return $c
}

function EsperarItens($combo, [int]$segundos) {
    $fim = (Get-Date).AddSeconds($segundos)
    while ((Get-Date) -lt $fim) {
        if ([OperV1]::ContarCombo($combo) -gt 0) { return $true }
        Start-Sleep -Milliseconds 500
    }
    return $false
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

function Norm([string]$t) { [OperV1]::Norm($t) }

# O Oper só carrega as listas e só reage às escolhas com mouse/teclado de verdade:
# clique na setinha (abre e carrega a lista), setas até o item e Enter. Se já estiver escolhido, não mexe.
function Escolher($combo, [string]$texto, [string]$descricao) {
    if (-not [OperV1]::IsWindowEnabled($combo)) { Print "combo_desabilitado"; throw "o combo '$descricao' está desabilitado" }
    if ((Norm ([OperV1]::LerTexto($combo))) -eq (Norm $texto)) { Log "$descricao já está '$texto'"; return }

    [OperV1]::CliqueReal($combo, 8)
    if (-not (EsperarItens $combo 20)) {
        [System.Windows.Forms.SendKeys]::SendWait("{ESC}")
        Print "combo_vazio"; throw "o combo '$descricao' não carregou nenhum item"
    }
    Start-Sleep -Milliseconds 300
    $idx = [OperV1]::IndiceCombo($combo, $texto)
    if ($idx -lt 0) {
        [System.Windows.Forms.SendKeys]::SendWait("{ESC}")
        $itens = [OperV1]::ItensCombo($combo)
        Log ("opções de '{0}' ({1}): {2}" -f $descricao, $itens.Count, (($itens | ForEach-Object { "'$_'" }) -join ', '))
        Print "combo"
        throw "não achei '$texto' em '$descricao'"
    }
    [System.Windows.Forms.SendKeys]::SendWait("{HOME}" + ("{DOWN}" * $idx) + "{ENTER}")
    Start-Sleep -Milliseconds 1500
    $atual = [OperV1]::LerTexto($combo)
    Passo "$descricao = '$atual'"
    if ((Norm $atual) -ne (Norm $texto)) { Print "combo_errado"; throw "'$descricao' ficou '$atual' em vez de '$texto'" }
}

# Digita a data na caixa (dia, seta para a direita, mês, seta, ano), como o usuário
function DigitarData($dtp, [datetime]$d, [string]$descricao) {
    $esperado = $d.ToString("dd/MM/yyyy")
    if ([OperV1]::LerData($dtp) -eq $esperado) { Log "$descricao já está $esperado"; return }
    $dia = $d.ToString("dd")
    $mesAno = "{RIGHT}" + $d.ToString("MM") + "{RIGHT}" + $d.ToString("yyyy")
    # A caixa recusa um dia que não existe no mês que está na tela (ex.: 31 com abril na tela). Nesse caso,
    # a segunda forma entra com o dia 01, acerta mês e ano e só então volta para o dia
    foreach ($teclas in ($dia + $mesAno), ("01" + $mesAno + "{LEFT}{LEFT}" + $dia + "{RIGHT}")) {
        [OperV1]::CliqueReal($dtp, -10)              # clique no dia (início da caixa)
        Start-Sleep -Milliseconds 500
        [System.Windows.Forms.SendKeys]::SendWait($teclas)
        Start-Sleep -Milliseconds 800
        $lido = [OperV1]::LerData($dtp)
        Passo "$descricao = $lido"
        if ($lido -eq $esperado) { return }
    }
    Print "data"
    throw "$descricao ficou $lido em vez de $esperado"
}

# Confirma as mensagens do Oper ("Confirma pesquisa?", "Arquivo ... gerado !"): clica OK e registra o texto.
# Não toca na janela de salvar arquivo. Devolve quantas confirmou.
function TratarPopups($proc) {
    $n = 0
    foreach ($m in @([OperV1]::JanelasDoProcesso($proc, "#32770"))) {
        if ([OperV1]::JanelaDeArquivo($m)) { continue }
        $txt = (@([OperV1]::Filhos($m, "Static")) | ForEach-Object { [OperV1]::Titulo($_) } | Where-Object { $_ }) -join " "
        $ok = [OperV1]::FilhoComTexto($m, "Button", "OK")
        if ($ok -eq [IntPtr]::Zero) { $b = @([OperV1]::Filhos($m, "Button")); if ($b.Count) { $ok = $b[0] } }
        Log ("mensagem '{0}': {1} -> OK" -f [OperV1]::Titulo($m), $txt)
        $script:ultimaMensagem = $txt
        # "Arquivo D:\...\REL_xxx.txt gerado !": guarda onde o Oper salvou
        if ($txt -match 'Arquivo\s+(\S.*?\.(?:txt|csv|xlsx?))\s+gerado') { $script:arquivoGerado = $Matches[1] }
        if ($ok -ne [IntPtr]::Zero) { [OperV1]::Clicar($ok) } else { [OperV1]::Fechar($m) }
        $n++
    }
    Start-Sleep -Milliseconds 500
    return $n
}

# Clica num botão/caixa: primeiro por mensagem; se nada mudar, com clique de mouse de verdade
function ClicarConferindo($botao, [scriptblock]$mudou, [string]$descricao) {
    [OperV1]::Clicar($botao)
    if (Tentar $mudou 4) { return }
    Log "$descricao`: clique por mensagem não funcionou, clicando com o mouse"
    [OperV1]::CliqueReal($botao, 0)
    if (Tentar $mudou 10) { return }
    Print "clique"
    throw "$descricao não funcionou"
}

function TamanhoArquivo([string]$arq) {
    # -1 se não existir. O Windows cria e apaga um arquivo de teste ao salvar, então ele pode sumir entre uma olhada e outra
    try { $i = New-Object System.IO.FileInfo $arq; if ($i.Exists) { return $i.Length } } catch {}
    return -1
}

function EsperarArquivo([string]$arq, [scriptblock]$aCadaVez, [int]$segundos, [int]$pausa = 2) {
    # Espera o arquivo existir, ter conteúdo e ficar com o mesmo tamanho em 3 conferências seguidas
    $fim = (Get-Date).AddSeconds($segundos); $ant = -1; $iguais = 0
    while ((Get-Date) -lt $fim) {
        & $aCadaVez | Out-Null
        $t = TamanhoArquivo $arq
        if ($t -gt 0 -and $t -eq $ant) { $iguais++ } else { $iguais = 0 }
        if ($iguais -ge 3) { return $t }
        $ant = $t
        Start-Sleep -Seconds $pausa
    }
    Print "sem_arquivo"
    throw "tempo esgotado esperando o arquivo $(Split-Path $arq -Leaf) (último tamanho visto: $ant)"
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

function TrazerArquivoGerado([string]$destino) {
    # Copia para $destino o arquivo que o Oper gerou e apaga só esse arquivo da pasta dele
    $origem = $script:arquivoGerado
    if (-not $origem -or $origem -eq $destino) { return }
    $script:arquivoGerado = $null
    $tam = TamanhoArquivo $origem
    if ($tam -le 0) { throw "o Oper disse que gerou $origem, mas o arquivo não existe ou está vazio" }
    Passo "copiando $origem ($tam bytes)"
    Copy-Item -LiteralPath $origem -Destination $destino -Force
    $copiado = TamanhoArquivo $destino
    if ($copiado -ne $tam) { throw "a cópia de $origem ficou incompleta ($copiado de $tam bytes)" }
    if ((Split-Path $origem -Leaf) -match '^(REL|MATPRONTATEND)_.*\.txt$') {
        try { Remove-Item -LiteralPath $origem -Force } catch { Log "   não consegui apagar ${origem}: $_" }
    }
}

function ExtrairPesquisa($rel, [string]$pesquisa) {
    # MATERIAL UAR ATIVO -> uar_ativo.txt ; MATERIAL UAR ATUALIZADO -> uar_atualizado.txt
    $nomeArq = ((($pesquisa -replace '^MATERIAL\s+', '') -replace '[^\w]+', '_').Trim('_')).ToLower() + ".txt"
    $destino = Join-Path $Pasta $nomeArq
    if (Test-Path $destino) { Remove-Item $destino -Force }

    $c = Combos $rel 3
    foreach ($x in [OperV1]::Filhos($rel, "COMBOBOX")) {
        $r = [OperV1]::Ret($x)
        Log ("   combo: posição {0},{1} tamanho {2}x{3}, {4} item(ns), selecionado {5}, texto '{6}', habilitado {7}" -f `
            $r.L, $r.T, ($r.R - $r.L), ($r.B - $r.T), [OperV1]::ContarCombo($x), [OperV1]::IndiceAtual($x), [OperV1]::LerTexto($x), [OperV1]::IsWindowEnabled($x))
    }
    Log ("   grupos: " + ((([OperV1]::ItensCombo($c[0])) | ForEach-Object { "'$_'" }) -join ', '))
    Escolher $c[0] $Grupo "grupo de pesquisa"
    $c = Combos $rel 3
    Escolher $c[1] $pesquisa "nome da pesquisa"

    # os filtros só ficam liberados com "Filtrar" marcado
    $chk = [OperV1]::FilhoComTexto($rel, "BUTTON", "Filtrar")
    if ($chk -eq [IntPtr]::Zero) { Print "filtrar"; throw "não achei a caixa Filtrar" }
    # quem diz que deu certo é o combo "Campo" ficar habilitado (o Oper só libera os filtros com Filtrar marcado)
    $c = Combos $rel 3
    $campoCombo = $c[2]
    if (-not [OperV1]::IsWindowEnabled($campoCombo)) {
        Passo "marcando Filtrar"
        [OperV1]::Clicar($chk)
        if (-not (Tentar { [OperV1]::IsWindowEnabled($campoCombo) } 8)) {
            Log ("   Filtrar marcado: {0}; campo habilitado: {1}" -f [OperV1]::Marcado($chk), [OperV1]::IsWindowEnabled($campoCombo))
            if ([OperV1]::Marcado($chk)) { Print "filtrar"; throw "Filtrar marcado, mas o campo do filtro continua desabilitado" }
            Log "marcar Filtrar: clicando com o mouse"
            [OperV1]::CliqueReal($chk, 0)
            if (-not (Tentar { [OperV1]::IsWindowEnabled($campoCombo) } 8)) { Print "filtrar"; throw "não consegui marcar Filtrar" }
        }
    }
    Log ("   Filtrar marcado: {0}; campo do filtro habilitado: {1}" -f [OperV1]::Marcado($chk), [OperV1]::IsWindowEnabled($campoCombo))

    $btnAplicar = [OperV1]::FilhoComTexto($rel, "BUTTON", "Aplicar")
    if ($btnAplicar -eq [IntPtr]::Zero) { Print "aplicar"; throw "não achei o botão Aplicar" }
    $listas = [OperV1]::Filhos($rel, "SysListView32")
    if ($listas.Count -lt 1) { Print "lista_filtros"; throw "não achei a lista de filtros" }
    $listaFiltros = $listas[0]

    # Ao trocar a pesquisa o Oper pode manter os filtros da anterior: só aplica se a lista estiver vazia
    $esperadas = 1 + $Regionais.Count
    $existentes = [OperV1]::ItensLista($listaFiltros)
    if ($existentes -eq $esperadas) {
        Passo "filtros mantidos da pesquisa anterior ($existentes linhas)"
    } elseif ($existentes -gt 0) {
        Print "filtros_inesperados"
        throw "a lista de filtros já tem $existentes linha(s); esperado 0 ou $esperadas"
    } else {
        # --- Período: de um ano atrás até hoje
        $c = Combos $rel 3
        Escolher $c[2] 'Período' 'campo do filtro'
        $datas = Tentar { $d = [OperV1]::Filhos($rel, "SysDateTimePick32"); if ($d.Count -ge 2) { ,$d } } 15
        if (-not $datas) { Print "sem_datas"; throw "as caixas de data do período não apareceram" }
        $esperadoIni = $DataInicio.ToString("dd/MM/yyyy")
        $esperadoFim = $DataFim.ToString("dd/MM/yyyy")
        DigitarData $datas[0] $DataInicio "data inicial"
        DigitarData $datas[1] $DataFim "data final"
        Start-Sleep -Milliseconds 500
        $antes = [OperV1]::ItensLista($listaFiltros)
        ClicarConferindo $btnAplicar { [OperV1]::ItensLista($listaFiltros) -gt $antes } "Aplicar o período"
        # confere o período que o Oper registrou na lista de filtros
        $linhas = @([OperV1]::LinhasLista($listaFiltros))
        $linhaPeriodo = $linhas | Where-Object { $_ -match '\d{2}/\d{2}/\d{4}' } | Select-Object -First 1
        if ($linhaPeriodo) {
            Log "   filtro: $linhaPeriodo"
            if ($linhaPeriodo -notlike "*$esperadoIni*$esperadoFim*") { Print "periodo_errado"; throw "o Oper registrou o período errado: $linhaPeriodo" }
        } else { Log "   (não consegui ler as datas na lista de filtros; confira no print)" }

        # --- Regionais
        foreach ($reg in $Regionais) {
            $c = Combos $rel 3
            Escolher $c[2] 'Regional $' 'campo do filtro'
            $c = Tentar { $x = [OperV1]::Filhos($rel, "COMBOBOX"); if ($x.Count -ge 4 -and [OperV1]::IsWindowEnabled($x[3])) { ,$x } } 15
            if (-not $c) { Print "sem_valor"; throw "o combo de valor da regional não ficou disponível" }
            Escolher $c[3] $reg "valor do filtro"
            $antes = [OperV1]::ItensLista($listaFiltros)
            ClicarConferindo $btnAplicar { [OperV1]::ItensLista($listaFiltros) -gt $antes } "Aplicar a regional $reg"
        }
    }
    Passo ("filtros aplicados: {0} linha(s) na lista de filtros" -f [OperV1]::ItensLista($listaFiltros))
    foreach ($l in [OperV1]::LinhasLista($listaFiltros)) { Log "   filtro: $l" }
    Print ("filtros_" + ($nomeArq -replace '\.txt$', ''))

    Passo "Pesquisar"
    $proc = [OperV1]::Processo($rel)
    $tituloAntes = [OperV1]::Titulo($rel)
    [OperV1]::Clicar([OperV1]::FilhoComTexto($rel, "BUTTON", "Pesquisar"))
    # a janela continua com o resultado da pesquisa anterior até chegar o novo: espera o título mudar
    $titulo = Tentar { TratarPopups $proc | Out-Null; $t = [OperV1]::Titulo($rel); if ($t -match 'registro' -and $t -ne $tituloAntes) { $t } } 600
    if (-not $titulo) {
        $titulo = [OperV1]::Titulo($rel)
        if ($titulo -notmatch 'registro') { Print "pesquisa"; throw "a pesquisa não terminou em 10 minutos" }
        Log "   o título não mudou (mesma quantidade de registros da pesquisa anterior?)"
    }
    Passo "resultado: $titulo"

    ExportarPara $rel $destino "Exportar Relatório" { [OperV1]::Clicar([OperV1]::FilhoComTexto($rel, "BUTTON", "Exportar Relatório")) }
}

function ExportarPara($rel, [string]$destino, [string]$descricao, [scriptblock]$clicar, [string]$regional = "") {
    # Clica em exportar, salva onde o Oper sugerir, confere o arquivo nesta máquina e só depois envia para $destino
    $local = Join-Path $env:TEMP (Split-Path $destino -Leaf)
    if (Test-Path $local) { Remove-Item $local -Force }
    $proc = [OperV1]::Processo($rel)
    $script:arquivoGerado = $null
    Passo $descricao
    & $clicar
    $dlg = Esperar {
        TratarPopups $proc | Out-Null
        if ($script:arquivoGerado) { return "direto" }          # gerou sem perguntar onde salvar
        $agora = @([OperV1]::JanelasDoProcesso($proc, "#32770")) | Where-Object { [OperV1]::JanelaDeArquivo($_) }
        if ($agora) { @($agora)[0] }
    } 60 "a janela de salvar"
    if ($dlg -isnot [string]) {
        Passo ("janela aberta: '" + [OperV1]::Titulo($dlg) + "'")
        Start-Sleep -Seconds 1

        # Salva com o nome e a pasta que o Oper sugere (ele ignora um caminho preenchido por mensagem);
        # a mensagem "Arquivo ... gerado" diz onde ficou, e o script copia de lá
        Passo "salvar com o nome sugerido pelo Oper"
        $script:arquivoGerado = $null
        $ok = [OperV1]::ClicarSalvar($dlg)
        if ($ok) { Tentar { TratarPopups $proc | Out-Null; -not [OperV1]::IsWindowVisible($dlg) } 20 | Out-Null }
        if (-not $ok -or [OperV1]::IsWindowVisible($dlg)) {
            # plano B: pelo teclado (cola o caminho no campo do nome e confirma)
            Passo "salvar: usando o teclado"
            Print "salvar"
            [System.Windows.Forms.Clipboard]::SetText($local)
            if (-not [OperV1]::TrazerParaFrente($dlg)) { Log "   a janela de salvar não veio para a frente" }
            Start-Sleep -Milliseconds 500
            [System.Windows.Forms.SendKeys]::SendWait("%n")       # Alt+N = campo "Nome"
            Start-Sleep -Milliseconds 300
            [System.Windows.Forms.SendKeys]::SendWait("^a")
            [System.Windows.Forms.SendKeys]::SendWait("^v")
            Start-Sleep -Milliseconds 500
            [System.Windows.Forms.SendKeys]::SendWait("{ENTER}")
        }
    }

    # fecha as mensagens que aparecerem no caminho (substituir arquivo?, "Arquivo ... gerado !")
    $t2 = EsperarArquivo $local { TratarPopups $proc; TrazerArquivoGerado $local } 300
    Passo ("exportado: $(Split-Path $destino -Leaf) ({0:N0} bytes)" -f $t2)

    # Mensagem "Arquivo ... gerado !": confirma, se ainda não foi
    Tentar { (TratarPopups $proc) -gt 0 } 5 | Out-Null

    if ($regional) { ConferirRegional $local $regional }
    EnviarArquivo $local $destino
    Remove-Item -LiteralPath $local -Force -ErrorAction SilentlyContinue
}

# ------------------------------------------------------------------ pagamento de EPS (Turma > Pagamento Turma)
function AbrirPagamento($principal) {
    $t = "Relatório para pagamento de EPS"
    $h = [OperV1]::Janela($t)
    if ($h -ne [IntPtr]::Zero) { [OperV1]::Fechar($h); Start-Sleep -Seconds 2 }   # começa sempre com a tela limpa
    Passo "menu Módulos > Relatórios > Turma > Pagamento Turma"
    [OperV1]::AcaoMsaa($principal, $PAPEL_ITEM_MENU, "Pagamento Turma")
    $h = Esperar { $x = [OperV1]::Janela($t); if ($x -ne [IntPtr]::Zero) { $x } } 60 "a janela '$t'"
    Start-Sleep -Seconds 2
    return $h
}

function ConsultarPagamento($rel) {
    $inicio = if ($inicioInformado) { $DataInicio.Date } else { $DataFim.AddDays(1 - $DataFim.Day) }
    if (-not [OperV1]::TrazerParaFrente($rel)) { Log "   a janela do relatório não veio para a frente" }
    $datas = @([OperV1]::Filhos($rel, "SysDateTimePick32"))
    if ($datas.Count -ne 2) { Print "datas"; throw "esperava 2 datas no relatório de pagamento, achei $($datas.Count)" }
    DigitarData $datas[0] $inicio "início"
    DigitarData $datas[1] $DataFim "fim"
    $grupo = @([OperV1]::Filhos($rel, "COMBOBOX"))[0]
    if ([OperV1]::LerTexto($grupo) -ne "Regional") { Escolher $grupo "Regional" "agrupamento" }
    $opcao = [OperV1]::FilhoComTexto($rel, "BUTTON", "Com e sem material")
    if ($opcao -ne [IntPtr]::Zero -and -not [OperV1]::Marcado($opcao)) { [OperV1]::CliqueReal($opcao, 0); Start-Sleep -Seconds 1 }

    Passo "Consultar"
    $proc = [OperV1]::Processo($rel)
    [OperV1]::AcaoMsaa($rel, $PAPEL_BOTAO, "Consultar")
    $resumo = @([OperV1]::Filhos($rel, "SysListView32"))[0]
    EsperarLista $resumo $proc 0 600 "o resumo por regional" | Out-Null
    Print "pagamento_resumo"
}

function EsperarLista($lista, $proc, [int]$antes, [int]$segundos, [string]$oque, [string]$regional = "") {
    # Espera a lista ter linhas e parar de mudar. Se já tinha linhas ($antes), dá um tempo para a troca acontecer
    $inicio = Get-Date; $ant = -1; $iguais = 0; $vazias = 0; $aviso = 60
    $script:ultimaMensagem = $null
    while (((Get-Date) - $inicio).TotalSeconds -lt $segundos) {
        TratarPopups $proc | Out-Null
        $n = [OperV1]::ItensLista($lista)          # durante a consulta o Oper não responde, e esta linha espera
        # respondeu com uma mensagem e a lista seguiu vazia: a consulta não vai trazer nada
        if ($n -eq 0) { $vazias++ } else { $vazias = 0 }
        if ($vazias -ge 30 -and $script:ultimaMensagem) {
            Print "lista_vazia"
            throw "o Oper respondeu '$($script:ultimaMensagem)' e não trouxe $oque"
        }
        $passou = ((Get-Date) - $inicio).TotalSeconds
        if ($n -gt 0 -and $n -eq $ant) { $iguais++ } else { $iguais = 0 }
        if ($iguais -ge 3) {
            # a lista já é da regional pedida? Se a tela mostrar a regional, é ela que decide
            $lida = if ($regional -and [OperV1]::PrimeiraLinha($lista) -match 'Regional:\s*([^,;|]+)') { $Matches[1].Trim() } else { "" }
            if ($lida) { if ($lida -eq $regional) { return $n } }
            elseif ($n -ne $antes -or $passou -gt 25) { return $n }
        }
        if ($passou -gt $aviso) { Log "   ainda esperando $oque ($aviso s)"; $aviso += 60 }
        $ant = $n
        Start-Sleep -Seconds 1
    }
    Print "lista_vazia"
    throw "tempo esgotado esperando $oque"
}

function ConferirRegional([string]$arq, [string]$regional) {
    # O arquivo é mesmo da regional pedida? Compara a coluna inteira: OESTE também faz parte de SUDOESTE
    $certas = 0; $outras = 0; $n = 0
    $sep = '[#;|\t]'
    $re = [regex]"(?:^|$sep)\s*(CENTRO|METROPOLITANA|NORTE|OESTE|SUDOESTE|SUL)\s*(?=$sep|$)"
    foreach ($l in [System.IO.File]::ReadLines($arq, [System.Text.Encoding]::GetEncoding(1252))) {
        if ($n -eq 0 -and $l.StartsWith("PK")) { throw "o relatório de pagamento veio em Excel, não em texto" }
        if ($n -lt 5) { Log ("   linha {0}: {1}" -f ($n + 1), $l.Substring(0, [Math]::Min(250, $l.Length))) }
        $n++
        $m = $re.Match($l)
        if ($m.Success -and $n -gt 3) { if ($m.Groups[1].Value -eq $regional) { $certas++ } else { $outras++ } }
    }
    Passo "arquivo com $n linha(s): $certas de $regional, $outras de outras regionais"
    if ($outras -gt $certas) { Print "regional_errada"; throw "o arquivo exportado não é da regional $regional" }
    if ($certas -eq 0) { Log "   ATENÇÃO: não achei a coluna da regional para conferir o arquivo" }
}

function ExtrairPagamento($rel, [string]$regional) {
    $destino = Join-Path $Pasta ("pagamento_" + $regional.ToLower() + ".txt")
    if (Test-Path $destino) { Remove-Item $destino -Force }
    $proc = [OperV1]::Processo($rel)
    $listas = @([OperV1]::Filhos($rel, "SysListView32"))
    if ($listas.Count -lt 2) { Print "listas"; throw "não achei as listas de resumo e atendimentos" }
    $antes = [OperV1]::ItensLista($listas[1])
    if (-not [OperV1]::TrazerParaFrente($rel)) { Log "   a janela do relatório não veio para a frente" }
    Passo "duplo clique em $regional"
    if (-not [OperV1]::DuploCliqueNoItem($listas[0], $regional)) { Print "regional"; throw "não achei a linha $regional no resumo" }
    $n = EsperarLista $listas[1] $proc $antes 600 "os atendimentos de $regional" $regional
    Passo "atendimentos de ${regional}: $n"
    Print ("pagamento_" + $regional.ToLower())
    ExportarPara $rel $destino "Exportar Atendimentos" { [OperV1]::AcaoMsaa($rel, $PAPEL_BOTAO, "Exportar Atendimentos") } $regional
}

# ------------------------------------------------------------------ principal
if (Test-Path $log) { Remove-Item $log -Force }
if (Test-Path $status) { Remove-Item $status -Force }
Get-ChildItem $Pasta -Filter "oper_*.png" -ErrorAction SilentlyContinue | Remove-Item -Force

try {
    Passo "máquina: $env:COMPUTERNAME"
    $principal = AbrirOperLogado
    FecharTelas $principal
    if ($Modo -eq "pagamento") {
        $rel = AbrirPagamento $principal
        ConsultarPagamento $rel
        foreach ($r in $Regionais) {
            Passo "=== pagamento: $r ==="
            ExtrairPagamento $rel $r
        }
    } else {
        $rel = AbrirRelatorios $principal
        foreach ($p in $Pesquisas) {
            Passo "=== pesquisa: $p ==="
            ExtrairPesquisa $rel $p
        }
    }
    Set-Content -Path $status -Value "OK" -Encoding UTF8
    Passo "concluído"
}
catch {
    SoltarLog
    $msg = "ERRO na etapa '$($script:etapa)': $($_.Exception.Message)"
    Passo $msg
    # a etapa que falhou quase sempre já tirou o print: não repete a mesma tela
    if (((Get-Date) - $script:ultimoPrint).TotalSeconds -gt 30) { Print "erro" }
    Set-Content -Path $status -Value $msg -Encoding UTF8
    exit 1
}
