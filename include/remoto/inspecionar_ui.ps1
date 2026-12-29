# Inspeciona as janelas de um programa: mostra botões, campos, combos, listas e menus.
# Só lê. Não clica em nada, não altera nada e não grava o conteúdo de campos de senha.
#
# Uso, dentro da máquina remota:
#   .\inspecionar_ui.ps1                          lista as janelas abertas
#   .\inspecionar_ui.ps1 -Janela "parte do título"   grava <Nome>.txt e <Nome>.png
# Opções:
#   -Nome login      nome dos arquivos gerados (padrão: o título da janela)
#   -Espera 8        espera 8 segundos antes de olhar (dá tempo de abrir um menu)
#   -Pasta C:\x      onde gravar (padrão: a pasta deste script)

param(
    [string]$Janela = "",
    [string]$Nome = "",
    [int]$Espera = 0,
    [string]$Pasta = $PSScriptRoot
)
$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing

$cs = @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using Accessibility;

public static class Insp1 {
    public delegate bool EnumProc(IntPtr h, IntPtr l);
    [DllImport("user32.dll")] static extern bool EnumWindows(EnumProc f, IntPtr l);
    [DllImport("user32.dll")] static extern bool EnumChildWindows(IntPtr p, EnumProc f, IntPtr l);
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr h);
    [DllImport("user32.dll")] public static extern bool IsWindowEnabled(IntPtr h);
    [DllImport("user32.dll")] static extern int GetDlgCtrlID(IntPtr h);
    [DllImport("user32.dll")] static extern IntPtr GetParent(IntPtr h);
    [DllImport("user32.dll")] static extern int GetWindowLong(IntPtr h, int i);
    [DllImport("user32.dll")] static extern uint GetWindowThreadProcessId(IntPtr h, out uint pid);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern int GetWindowText(IntPtr h, StringBuilder s, int n);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern int GetClassName(IntPtr h, StringBuilder s, int n);
    [StructLayout(LayoutKind.Sequential)] public struct RECT { public int L, T, R, B; }
    [DllImport("user32.dll")] static extern bool GetWindowRect(IntPtr h, out RECT r);
    [DllImport("user32.dll")] static extern IntPtr GetMenu(IntPtr h);
    [DllImport("user32.dll")] static extern int GetMenuItemCount(IntPtr m);
    [DllImport("user32.dll")] static extern int GetMenuItemID(IntPtr m, int pos);
    [DllImport("user32.dll")] static extern IntPtr GetSubMenu(IntPtr m, int pos);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern int GetMenuString(IntPtr m, uint id, StringBuilder s, int n, uint flags);
    // com limite de tempo: um programa travado não trava a inspeção
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern IntPtr SendMessageTimeout(IntPtr h, int msg, IntPtr w, IntPtr l, uint fl, uint ms, out IntPtr res);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern IntPtr SendMessageTimeout(IntPtr h, int msg, IntPtr w, StringBuilder l, uint fl, uint ms, out IntPtr res);
    [DllImport("oleacc.dll")] static extern int AccessibleObjectFromWindow(IntPtr hwnd, uint id, ref Guid iid, [MarshalAs(UnmanagedType.IUnknown)] out object ppv);
    [DllImport("oleacc.dll")] static extern int AccessibleChildren(IAccessible acc, int start, int count, [Out] object[] children, out int obtained);

    static int Msg(IntPtr h, int m, int w) { IntPtr r; if (SendMessageTimeout(h, m, (IntPtr)w, IntPtr.Zero, 2, 2000, out r) == IntPtr.Zero) return 0; return unchecked((int)r.ToInt64()); }
    static string Txt(IntPtr h, int m, int w, int tam) { var s = new StringBuilder(tam + 2); IntPtr r; SendMessageTimeout(h, m, (IntPtr)w, s, 2, 2000, out r); return s.ToString(); }
    static string Limpo(string t) { t = (t ?? "").Replace("\r", " ").Replace("\n", " ").Trim(); return t.Length > 150 ? t.Substring(0, 150) + "..." : t; }

    public static string Titulo(IntPtr h) { var s = new StringBuilder(512); GetWindowText(h, s, 512); return s.ToString(); }
    public static string Classe(IntPtr h) { var s = new StringBuilder(256); GetClassName(h, s, 256); return s.ToString(); }
    public static uint Processo(IntPtr h) { uint p; GetWindowThreadProcessId(h, out p); return p; }
    public static List<IntPtr> Janelas() {
        var r = new List<IntPtr>();
        EnumWindows(delegate(IntPtr h, IntPtr l) { if (IsWindowVisible(h)) r.Add(h); return true; }, IntPtr.Zero);
        return r;
    }
    static bool Tem(string c, string p) { return c.IndexOf(p, StringComparison.OrdinalIgnoreCase) >= 0; }

    // Textos dos campos de senha da janela, só para apagar do resultado qualquer lugar onde apareçam.
    // O Windows entrega esse texto por mais de um caminho (o "título" do campo, por exemplo).
    public static List<string> Segredos(IntPtr janela) {
        var r = new List<string>();
        EnumChildWindows(janela, delegate(IntPtr h, IntPtr l) {
            if (Tem(Classe(h), "EDIT") && ((GetWindowLong(h, -16) & 0x20) != 0 || Msg(h, 0x00D2, 0) != 0))
                foreach (var t in new string[] { Titulo(h), Limpo(Titulo(h)), Limpo(Txt(h, 0x000D, 512, 512)) }) if (t != "" && !r.Contains(t)) r.Add(t);
            return true;
        }, IntPtr.Zero);
        return r;
    }

    // ---- controles com janela própria
    public static List<string> Controles(IntPtr janela) {
        var hs = new List<IntPtr>();
        EnumChildWindows(janela, delegate(IntPtr h, IntPtr l) { hs.Add(h); return true; }, IntPtr.Zero);
        var r = new List<string>();
        foreach (var h in hs) {
            string c = Classe(h); RECT q; GetWindowRect(h, out q);
            int nivel = 0; for (var p = GetParent(h); p != IntPtr.Zero && p != janela && nivel < 20; p = GetParent(p)) nivel++;
            bool edit = Tem(c, "EDIT"), combo = Tem(c, "COMBO");
            // estilo 0x20 também é usado por outros tipos de controle: só vale para campos de texto
            bool senha = edit && ((GetWindowLong(h, -16) & 0x20) != 0 || Msg(h, 0x00D2, 0) != 0);
            string t = senha ? "(campo de senha: conteúdo não gravado)" : Limpo(Txt(h, 0x000D, 512, 512));
            r.Add(String.Format("{0}[{1}] '{2}' id={3} pos={4},{5} tam={6}x{7}{8}{9}", new String(' ', nivel * 2), c, t, GetDlgCtrlID(h),
                q.L, q.T, q.R - q.L, q.B - q.T, IsWindowVisible(h) ? "" : " INVISÍVEL", IsWindowEnabled(h) ? "" : " DESABILITADO"));
            string m = new String(' ', nivel * 2 + 4);
            if (combo) {
                int n = Msg(h, 0x0146, 0);
                r.Add(m + "itens: " + n + ", selecionado: " + Msg(h, 0x0147, 0));
                for (int k = 0; k < n && k < 60; k++) { int len = Msg(h, 0x0149, k); if (len > 0 && len < 2000) r.Add(m + "- " + Limpo(Txt(h, 0x0148, k, len))); }
            } else if (Tem(c, "LISTBOX")) {
                int n = Msg(h, 0x018B, 0); r.Add(m + "itens: " + n);
                for (int k = 0; k < n && k < 60; k++) { int len = Msg(h, 0x018A, k); if (len > 0 && len < 2000) r.Add(m + "- " + Limpo(Txt(h, 0x0189, k, len))); }
            } else if (Tem(c, "SysListView32")) r.Add(m + "linhas: " + Msg(h, 0x1004, 0));
            else if (Tem(c, "SysTreeView32")) r.Add(m + "nós: " + Msg(h, 0x1105, 0));
            else if (Tem(c, "SysTabControl32")) r.Add(m + "abas: " + Msg(h, 0x1304, 0));
        }
        return r;
    }

    // ---- menu clássico do Windows
    public static List<string> Menus(IntPtr janela) { var r = new List<string>(); Menu(GetMenu(janela), 0, r); return r; }
    static void Menu(IntPtr m, int nivel, List<string> r) {
        if (m == IntPtr.Zero || nivel > 6 || r.Count > 800) return;
        int n = GetMenuItemCount(m);
        for (int i = 0; i < n; i++) {
            var s = new StringBuilder(256); GetMenuString(m, (uint)i, s, 256, 0x400);
            IntPtr sub = GetSubMenu(m, i);
            r.Add(new String(' ', nivel * 2) + Limpo(s.ToString()) + (sub == IntPtr.Zero ? " (id " + GetMenuItemID(m, i) + ")" : " >"));
            Menu(sub, nivel + 1, r);
        }
    }

    // ---- MSAA: o que não tem janela própria (menus e barras do .NET, abas, tabelas)
    static readonly Dictionary<int, string> Papeis = new Dictionary<int, string> {
        {2,"barra de menu"},{9,"janela"},{10,"área"},{11,"menu"},{12,"item de menu"},{16,"painel"},{20,"grupo"},{22,"barra de ferramentas"},
        {24,"tabela"},{25,"cabeçalho"},{28,"linha"},{29,"célula"},{33,"lista"},{34,"item de lista"},{35,"árvore"},{36,"item de árvore"},{37,"aba"},
        {41,"texto"},{42,"campo"},{43,"botão"},{44,"caixa de marcar"},{45,"opção"},{46,"combo"},{57,"botão com menu"},{60,"abas"}};
    public static List<string> Acessiveis(IntPtr janela) {
        var r = new List<string>();
        try {
            Guid iid = new Guid("618736E0-3C3D-11CF-810C-00AA00389B71"); object o;
            if (AccessibleObjectFromWindow(janela, 0, ref iid, out o) == 0) Msaa((IAccessible)o, 0, 0, r);
        } catch (Exception e) { r.Add("(parou: " + e.Message + ")"); }
        return r;
    }
    static void Msaa(IAccessible a, object id, int nivel, List<string> r) {
        if (nivel > 25 || r.Count > 3000) return;
        int papel = 0, estado = 0; string nome = "", valor = "", acao = "";
        try { object p = a.get_accRole(id); if (p is int) papel = (int)p; } catch { }
        try { object s = a.get_accState(id); if (s is int) estado = (int)s; } catch { }
        // barra de título e barras de rolagem não interessam, e o "título" de um campo de senha é a própria senha
        if (papel == 1 || papel == 3) return;
        try { nome = Limpo(a.get_accName(id)); } catch { }
        if (papel == 2 && (nome == "System" || nome == "Application")) return;
        try { acao = Limpo(a.get_accDefaultAction(id)); } catch { }
        if ((estado & 0x20000000) != 0) valor = "(senha: não gravada)";
        else try { valor = Limpo(a.get_accValue(id)); } catch { }
        if (nome != "" || valor != "" || acao != "") {
            string np; if (!Papeis.TryGetValue(papel, out np)) np = "papel " + papel;
            r.Add(new String(' ', nivel) + np + " (" + papel + ") '" + nome + "'" + (valor != "" ? " valor='" + valor + "'" : "") + (acao != "" ? " ação='" + acao + "'" : "")
                + ((estado & 1) != 0 ? " DESABILITADO" : "") + ((estado & 0x8000) != 0 ? " INVISÍVEL" : "") + ((estado & 0x10) != 0 ? " MARCADO" : ""));
        }
        if (!(id is int) || (int)id != 0) return;
        int n = 0; try { n = a.accChildCount; } catch { }
        if (n <= 0) return;
        int pedir = Math.Min(n, 80); var fs = new object[pedir]; int obt;
        if (AccessibleChildren(a, 0, pedir, fs, out obt) < 0) return;
        for (int i = 0; i < obt; i++) {
            if (fs[i] is IAccessible) Msaa((IAccessible)fs[i], 0, nivel + 1, r);
            else if (fs[i] is int) Msaa(a, fs[i], nivel + 1, r);
        }
        if (n > pedir) r.Add(new String(' ', nivel + 1) + "... mais " + (n - pedir) + " item(ns)");
    }
}
'@
Add-Type -TypeDefinition $cs -ReferencedAssemblies Accessibility

function Programa($h) {
    try { $p = Get-Process -Id ([Insp1]::Processo($h)); $c = $null; try { $c = $p.Path } catch {}; if ($c) { $c } else { $p.ProcessName } } catch { "?" }
}

if ($Espera -gt 0) { Write-Host "Olhando em $Espera segundos. Deixe a tela ou o menu aberto."; Start-Sleep -Seconds $Espera }

$todas = @([Insp1]::Janelas() | Where-Object { [Insp1]::Titulo($_) -and [Insp1]::Classe($_) -ne "Progman" })
if (-not $Janela) {
    Write-Host "Janelas abertas:`n"
    foreach ($h in $todas) { Write-Host ("  '{0}'  [{1}]  {2}" -f [Insp1]::Titulo($h), [Insp1]::Classe($h), (Programa $h)) }
    Write-Host "`nAgora rode de novo com parte do título, por exemplo: .\inspecionar_ui.ps1 -Janela ""GSE"" -Nome login"
    return
}

# não confunde com a própria janela do PowerShell
$achadas = @($todas | Where-Object { [Insp1]::Titulo($_).IndexOf($Janela, [StringComparison]::OrdinalIgnoreCase) -ge 0 -and
                                     [Insp1]::Processo($_) -ne $PID -and [Insp1]::Classe($_) -ne "ConsoleWindowClass" })
if ($achadas.Count -eq 0) { Write-Host "Nenhuma janela com '$Janela' no título. Rode sem -Janela para ver a lista."; return }

if (-not $Nome) { $Nome = [Insp1]::Titulo($achadas[0]) }
$Nome = ($Nome -replace '[^\w\-]+', '_').Trim('_')
if ($Nome.Length -gt 60) { $Nome = $Nome.Substring(0, 60) }
if (-not $Pasta) { $Pasta = (Get-Location).ProviderPath }
$arq = Join-Path $Pasta "$Nome.txt"
$png = Join-Path $Pasta "$Nome.png"

# print primeiro, com o menu ainda aberto
try {
    $b = [System.Windows.Forms.SystemInformation]::VirtualScreen
    $bmp = New-Object System.Drawing.Bitmap $b.Width, $b.Height
    $g = [System.Drawing.Graphics]::FromImage($bmp)
    $g.CopyFromScreen($b.Location, [System.Drawing.Point]::Empty, $b.Size)
    $bmp.Save($png, [System.Drawing.Imaging.ImageFormat]::Png)
    $g.Dispose(); $bmp.Dispose()
} catch { Write-Host "Não consegui tirar o print: $_" }

$linhas = New-Object System.Collections.Generic.List[string]
$linhas.Add("Inspeção de $(Get-Date -Format 'dd/MM/yyyy HH:mm:ss'), máquina $env:COMPUTERNAME")

# a janela pedida e as outras do mesmo programa (mensagens, menus abertos, telas de login)
$pids = @($achadas | ForEach-Object { [Insp1]::Processo($_) } | Select-Object -Unique)
$alvo = @([Insp1]::Janelas() | Where-Object { $pids -contains [Insp1]::Processo($_) })
foreach ($h in $alvo) {
    $linhas.Add(""); $linhas.Add("=" * 100)
    $linhas.Add(("JANELA '{0}'  [{1}]  {2}" -f [Insp1]::Titulo($h), [Insp1]::Classe($h), (Programa $h)))
    foreach ($parte in @(@("MENU", [Insp1]::Menus($h)), @("CONTROLES", [Insp1]::Controles($h)), @("ACESSIBILIDADE (MSAA)", [Insp1]::Acessiveis($h)))) {
        $linhas.Add(""); $linhas.Add("--- $($parte[0]): $(@($parte[1]).Count) linha(s)")
        foreach ($l in @($parte[1])) { $linhas.Add($l) }
    }
}
# segunda proteção: se o texto de um campo de senha aparecer em qualquer linha, é apagado
$segredos = @($alvo | ForEach-Object { [Insp1]::Segredos($_) } | Where-Object { $_ } | Sort-Object Length -Descending)
for ($i = 0; $i -lt $linhas.Count; $i++) { foreach ($x in $segredos) { $linhas[$i] = $linhas[$i].Replace($x, "(senha)") } }
$linhas | Set-Content -Path $arq -Encoding UTF8
Write-Host "Gravado: $arq  ($($linhas.Count) linhas, $($alvo.Count) janela(s))"
Write-Host "Print:   $png"
