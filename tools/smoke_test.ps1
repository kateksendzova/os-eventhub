# Швидка перевірка Broker без готового клієнта. Спочатку запусти: build\Release\broker.exe --port 50707
param([int]$Port = 50707)

function New-Cli($id) {
    $c = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port)
    $s = $c.GetStream()
    $s.ReadTimeout = 600
    $w = [IO.StreamWriter]::new($s)
    $w.NewLine = "`n"
    $w.AutoFlush = $true
    [pscustomobject]@{ Id = $id; Tcp = $c; R = [IO.StreamReader]::new($s); W = $w; N = 0 }
}

function Read-Lines($cli) {
    $out = @()
    try {
        while ($true) {
            $l = $cli.R.ReadLine()
            if ($null -eq $l) { break }
            $out += $l
        }
    } catch { }
    $out
}

function Step($cli, $op, $a = '') {
    $cli.N++
    $line = "REQ;$($cli.N);$($cli.Id);$op"
    if ($a) { $line += ";$a" }
    $cli.W.WriteLine($line)
    Write-Host ("{0} > {1} {2}" -f $cli.Id, $op, $a) -ForegroundColor Cyan
    Read-Lines $cli | ForEach-Object { Write-Host "     <- $_" }
}

$A = New-Cli 'A'; $B = New-Cli 'B'; $C = New-Cli 'C'
Step $A HELLO; Step $B HELLO; Step $C HELLO

Write-Host "`n== Повторний HELLO з зайнятим ID (очікуємо ERR DUPLICATE)" -ForegroundColor Yellow
$A2 = New-Cli 'A'; Step $A2 HELLO; $A2.Tcp.Close()

Write-Host "`n== Контрольний сценарій" -ForegroundColor Yellow
Step $A SUB 'TEMP'; Step $B SUB 'BUILD'
Step $C PUB 'E1;TEMP;21'; Step $C PUB 'E2;BUILD;OK'; Step $C PUB 'E3;TEMP;23'
Write-Host "A отримав (очікуємо E1, E3):" -ForegroundColor Green; Read-Lines $A | ForEach-Object { "     <- $_" }
Write-Host "B отримав (очікуємо E2):" -ForegroundColor Green;     Read-Lines $B | ForEach-Object { "     <- $_" }

Step $A UNSUB 'TEMP'
Step $C PUB 'E4;TEMP;25'
Write-Host "A після UNSUB (очікуємо нічого):" -ForegroundColor Green; Read-Lines $A | ForEach-Object { "     <- $_" }
Step $C PUB 'E2;BUILD;OK'   # ERR DUPLICATE
Step $C STATS               # TEMP=3;BUILD=1

Write-Host "`n== Валідація (T4)" -ForegroundColor Yellow
Step $C FOO
Step $C PUB 'E9;WRONG;1'
Step $C PROBE 'tok123'

Write-Host "`n== T5: B закрито без QUIT" -ForegroundColor Yellow
$B.Tcp.Close()
Step $C STATS               # SUBS має зменшитись

Step $A QUIT; Step $C QUIT
