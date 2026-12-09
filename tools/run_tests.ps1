# Автоматизований прогін інтеграційних тестів T1-T6 для EventHub (Варіант 1).
# Спочатку запусти broker.exe (у папці з archive.exe):
#   .\build\Release\broker.exe --port 50707
# Приклади запуску:
#   .\tools\run_tests.ps1 -Port 50707
#   .\tools\run_tests.ps1 -Port 50707 -Tests T1,T2,T3,T4,T5 -EventsCsv .\events.csv
#   .\tools\run_tests.ps1 -Port 50707 -Tests T6

param(
    [int]$Port = 50707,
    [string[]]$Tests = @('T1', 'T2', 'T3', 'T4', 'T5'),
    [string]$EventsCsv = 'events.csv'
)

$ErrorActionPreference = 'Stop'

function New-HubClient([string]$Id, [int]$TimeoutMs = 3000) {
    $tcp = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port)
    $s = $tcp.GetStream()
    $s.ReadTimeout = $TimeoutMs
    $s.WriteTimeout = $TimeoutMs
    $w = [IO.StreamWriter]::new($s, [Text.UTF8Encoding]::new($false))
    $w.NewLine = "`n"
    $w.AutoFlush = $true
    $r = [IO.StreamReader]::new($s, [Text.UTF8Encoding]::new($false))
    [pscustomobject]@{
        Id     = $Id
        Tcp    = $tcp
        Stream = $s
        W      = $w
        R      = $r
        N      = 0
        Events = [System.Collections.Generic.List[string]]::new()
    }
}

function Invoke-Req($Cli, [string]$Op, [string]$ArgsStr = '') {
    $Cli.N++
    $rid = $Cli.N
    $line = "REQ;$rid;$($Cli.Id);$Op"
    if ($ArgsStr) { $line += ";$ArgsStr" }
    $Cli.W.WriteLine($line)

    $prefix = "RES;$rid;"
    while ($true) {
        $resp = $Cli.R.ReadLine()
        if ($null -eq $resp) { throw "EOF від сервера для $($Cli.Id)" }
        if ($resp.StartsWith('EVT;')) {
            $Cli.Events.Add($resp)
            continue
        }
        if ($resp.StartsWith($prefix)) {
            return $resp
        }
    }
}

function Read-Events($Cli, [int]$WaitMs = 500) {
    $old = $Cli.Stream.ReadTimeout
    $Cli.Stream.ReadTimeout = $WaitMs
    try {
        while ($true) {
            $l = $Cli.R.ReadLine()
            if ($null -eq $l) { break }
            if ($l.StartsWith('EVT;')) { $Cli.Events.Add($l) }
        }
    } catch { }
    finally {
        $Cli.Stream.ReadTimeout = $old
    }
}

function Close-HubClient($Cli, [bool]$SendQuit = $true) {
    if ($SendQuit) {
        try { [void](Invoke-Req $Cli 'QUIT') } catch { }
    }
    try { $Cli.Tcp.Close() } catch { }
}

function Assert-True([bool]$Cond, [string]$Msg) {
    if (-not $Cond) { throw "ASSERT FAILED: $Msg" }
}

function Test-T1 {
    Write-Host "`n=== T1: Одночасні A, B, C + PROBE через обидва IPC ===" -ForegroundColor Yellow
    $A = New-HubClient 'A'; $B = New-HubClient 'B'; $C = New-HubClient 'C'
    try {
        foreach ($cl in @($A, $B, $C)) {
            $h = Invoke-Req $cl 'HELLO'
            Write-Host "  $($cl.Id) HELLO -> $h"
            Assert-True ($h -match '^RES;\d+;OK;\d+$') "Некоректний HELLO: $h"
        }
        foreach ($cl in @($A, $B, $C)) {
            $tok = "t1_$($cl.Id)"
            $p = Invoke-Req $cl 'PROBE' $tok
            Write-Host "  $($cl.Id) PROBE -> $p"
            Assert-True ($p -match ";OK;$tok$") "PROBE не повернув token: $p"
        }
        Write-Host "  [PASS] T1" -ForegroundColor Green
    } finally {
        Close-HubClient $A; Close-HubClient $B; Close-HubClient $C
    }
}

function Test-T2 {
    Write-Host "`n=== T2: Контрольний сценарій EventHub (Варіант 1) ===" -ForegroundColor Yellow
    $A = New-HubClient 'A'; $B = New-HubClient 'B'; $C = New-HubClient 'C'
    try {
        foreach ($cl in @($A, $B, $C)) { Assert-True ((Invoke-Req $cl 'HELLO') -like '*;OK;*') 'HELLO failed' }
        Assert-True ((Invoke-Req $A 'SUB' 'TEMP') -like '*;OK;TEMP*') 'A SUB TEMP failed'
        Assert-True ((Invoke-Req $B 'SUB' 'BUILD') -like '*;OK;BUILD*') 'B SUB BUILD failed'

        Assert-True ((Invoke-Req $C 'PUB' 'E1;TEMP;21') -like '*;OK;E1*') 'PUB E1 failed'
        Assert-True ((Invoke-Req $C 'PUB' 'E2;BUILD;OK') -like '*;OK;E2*') 'PUB E2 failed'
        Assert-True ((Invoke-Req $C 'PUB' 'E3;TEMP;23') -like '*;OK;E3*') 'PUB E3 failed'

        Read-Events $A 500
        Read-Events $B 500
        Write-Host "  Події A: $($A.Events -join ' | ')"
        Write-Host "  Події B: $($B.Events -join ' | ')"

        Assert-True ($A.Events.Contains('EVT;EVENT;E1;TEMP;21') -and $A.Events.Contains('EVT;EVENT;E3;TEMP;23')) 'A не отримав E1/E3'
        Assert-True (-not $A.Events.Contains('EVT;EVENT;E2;BUILD;OK')) 'A помилково отримав E2'
        Assert-True ($B.Events.Contains('EVT;EVENT;E2;BUILD;OK')) 'B не отримав E2'

        Assert-True ((Invoke-Req $A 'UNSUB' 'TEMP') -like '*;OK;TEMP*') 'A UNSUB failed'
        $A.Events.Clear()
        Assert-True ((Invoke-Req $C 'PUB' 'E4;TEMP;25') -like '*;OK;E4*') 'PUB E4 failed'
        Read-Events $A 400
        Assert-True ($A.Events.Count -eq 0) "A отримав подію після UNSUB: $($A.Events -join ', ')"

        $dup = Invoke-Req $C 'PUB' 'E2;BUILD;OK'
        Write-Host "  Повтор E2 -> $dup"
        Assert-True ($dup -like '*;ERR;DUPLICATE*') "Очікували ERR;DUPLICATE, отримали: $dup"

        $stats = Invoke-Req $C 'STATS'
        Write-Host "  STATS -> $stats"
        Assert-True ($stats -like '*TEMP=3*BUILD=1*') "Очікували TEMP=3 та BUILD=1: $stats"

        if (Test-Path $EventsCsv) {
            $csvLines = Get-Content $EventsCsv
            foreach ($eid in @('E1', 'E2', 'E3', 'E4')) {
                $cnt = ($csvLines | Where-Object { $_ -like "$eid,*" }).Count
                Assert-True ($cnt -eq 1) "У $EventsCsv подія $eid зустрічається $cnt раз(ів), очікувалось 1"
            }
            Write-Host "  Перевірка ${EventsCsv}: E1..E4 записані рівно по 1 разу" -ForegroundColor Cyan
        }
        Write-Host "  [PASS] T2" -ForegroundColor Green
    } finally {
        Close-HubClient $A; Close-HubClient $B; Close-HubClient $C
    }
}

function Test-T3 {
    Write-Host "`n=== T3: Конкурентність (паралельні запити A, B, C) ===" -ForegroundColor Yellow
    $scriptBlock = {
        param($Port, $Id, $Op, $ArgsStr)
        $tcp = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port)
        $s = $tcp.GetStream(); $s.ReadTimeout = 5000
        $w = [IO.StreamWriter]::new($s, [Text.UTF8Encoding]::new($false)); $w.NewLine = "`n"; $w.AutoFlush = $true
        $r = [IO.StreamReader]::new($s, [Text.UTF8Encoding]::new($false))
        $w.WriteLine("REQ;1;$Id;HELLO"); [void]$r.ReadLine()
        $w.WriteLine("REQ;2;$Id;$Op;$ArgsStr")
        $ans = ''
        while ($true) {
            $l = $r.ReadLine()
            if ($l.StartsWith('RES;2;')) { $ans = $l; break }
        }
        $w.WriteLine("REQ;3;$Id;QUIT"); [void]$r.ReadLine()
        $tcp.Close()
        return $ans
    }

    $pool = [runspacefactory]::CreateRunspacePool(1, 3)
    $pool.Open()
    $tasks = @(
        @{ Id='A'; Op='PUB';   Args='EC1;TEMP;30' },
        @{ Id='B'; Op='PUB';   Args='EC2;BUILD;OK' },
        @{ Id='C'; Op='PROBE'; Args='t3_conc' }
    ) | ForEach-Object {
        $ps = [powershell]::Create()
        $ps.RunspacePool = $pool
        [void]$ps.AddScript($scriptBlock).AddArgument($Port).AddArgument($_.Id).AddArgument($_.Op).AddArgument($_.Args)
        [pscustomobject]@{ Id = $_.Id; PS = $ps; Handle = $ps.BeginInvoke() }
    }

    foreach ($t in $tasks) {
        $res = ($t.PS.EndInvoke($t.Handle) | Select-Object -First 1)
        $t.PS.Dispose()
        Write-Host "  $($t.Id) -> $res"
        Assert-True ($res -like '*;OK;*') "Паралельний запит $($t.Id) провалився: $res"
    }
    $pool.Close(); $pool.Dispose()
    Write-Host "  [PASS] T3" -ForegroundColor Green
}

function Test-T4 {
    Write-Host "`n=== T4: Валідація (невідома команда, невірна тема, дублікат ID) ===" -ForegroundColor Yellow
    $A1 = New-HubClient 'A'
    try {
        Assert-True ((Invoke-Req $A1 'HELLO') -like '*;OK;*') 'A1 HELLO failed'

        $r1 = Invoke-Req $A1 'FOO_OP'
        Write-Host "  Невідома команда -> $r1"
        Assert-True ($r1 -like '*;ERR;UNKNOWN_OP*') "Очікували UNKNOWN_OP: $r1"

        $r2 = Invoke-Req $A1 'PUB' 'E_BAD;WRONG_TOPIC;1'
        Write-Host "  Некоректна тема  -> $r2"
        Assert-True ($r2 -like '*;ERR;BAD_REQUEST*') "Очікували BAD_REQUEST: $r2"

        $A2 = New-HubClient 'A'
        $r3 = Invoke-Req $A2 'HELLO'
        Write-Host "  Дублікат ID A    -> $r3"
        Assert-True ($r3 -like '*;ERR;DUPLICATE*') "Очікували DUPLICATE: $r3"
        Close-HubClient $A2 $false

        $alive = Invoke-Req $A1 'PROBE' 't4_ok'
        Write-Host "  A1 після помилок -> $alive"
        Assert-True ($alive -like '*;OK;t4_ok*') "Сеанс A1 зламався: $alive"
        Write-Host "  [PASS] T4" -ForegroundColor Green
    } finally {
        Close-HubClient $A1
    }
}

function Test-T5 {
    Write-Host "`n=== T5: Раптовий розрив клієнта без QUIT ===" -ForegroundColor Yellow
    $A = New-HubClient 'A'; $B = New-HubClient 'B'
    try {
        Assert-True ((Invoke-Req $A 'HELLO') -like '*;OK;*') 'A HELLO failed'
        Assert-True ((Invoke-Req $B 'HELLO') -like '*;OK;*') 'B HELLO failed'
        Assert-True ((Invoke-Req $B 'SUB' 'TEMP') -like '*;OK;TEMP*') 'B SUB failed'

        $before = Invoke-Req $A 'STATS'
        Write-Host "  STATS до обриву B    -> $before"

        # Раптово закриваємо B без QUIT
        Close-HubClient $B $false
        Start-Sleep -Milliseconds 300

        $after = Invoke-Req $A 'STATS'
        Write-Host "  STATS після обриву B -> $after"
        Assert-True ($after -like '*SUBS=0*') "Підписка B не очистилась: $after"

        # Перевіряємо, що ID 'B' звільнився і може підключитися знову
        $B2 = New-HubClient 'B'
        $re = Invoke-Req $B2 'HELLO'
        Write-Host "  Повторний HELLO B    -> $re"
        Assert-True ($re -like '*;OK;*') "ID B залишився заблокованим: $re"
        Close-HubClient $B2
        Write-Host "  [PASS] T5" -ForegroundColor Green
    } finally {
        Close-HubClient $A
    }
}

function Test-T6 {
    Write-Host "`n=== T6: Падіння помічника Archive ===" -ForegroundColor Yellow
    Read-Host "  >> Завершіть процес archive.exe (Task Manager або 'Stop-Process -Name archive -Force') і натисніть Enter"
    $C = New-HubClient 'C' 12000
    try {
        Assert-True ((Invoke-Req $C 'HELLO') -like '*;OK;*') 'C HELLO failed'
        $r = Invoke-Req $C 'PROBE' 't6_after_kill'
        Write-Host "  PROBE після падіння Archive -> $r"
        Assert-True ($r -like '*;ERR;HELPER_ERROR*') "Очікували ERR;HELPER_ERROR, отримали: $r"
        Write-Host "  [PASS] T6" -ForegroundColor Green
    } finally {
        Close-HubClient $C
    }
}

$map = @{
    T1 = { Test-T1 }; T2 = { Test-T2 }; T3 = { Test-T3 }
    T4 = { Test-T4 }; T5 = { Test-T5 }; T6 = { Test-T6 }
}

foreach ($t in $Tests) {
    $key = $t.Trim().ToUpper()
    if ($map.ContainsKey($key)) { & $map[$key] }
}
