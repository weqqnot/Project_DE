<#
=====================================================================
KIỂM THỬ HẠ TẦNG DATA PLATFORM (chạy thật trên stack đang bật)
=====================================================================
Cách chạy (PowerShell, từ thư mục gốc repo, stack đã `docker compose up -d`):

    powershell -ExecutionPolicy Bypass -File infrastructure/scripts/kiem_thu_ha_tang.ps1
    ... -BoQuaKhoiDongLai     # bỏ VH-05/VH-06 (stop rồi start cả stack, mất ~5 phút)
    ... -ChiDonDep            # chỉ xoá dữ liệu thử còn sót (khi lần chạy trước dừng giữa chừng)

5 nhóm test case:
  HT  Khởi động & sức khoẻ      MN  Mạng          BM  Bảo mật & phân quyền
  KN  Kết nối & luồng dữ liệu   VH  Vận hành & khôi phục

Mỗi ca cho 1 trong 3 kết quả:
  DAT        : đạt
  KHONG DAT  : đo được và sai
  LOI DO     : không đo được (lệnh lỗi, hết giờ) -> phải xem lại, KHÔNG coi là đạt
Mã thoát: 0 = mọi ca DAT | 1 = có ca KHONG DAT | 2 = không có KHONG DAT nhưng có LOI DO.

Kết quả ghi ra bao-cao/kiem-thu-ha-tang/:
  ket-qua-<giờ>.json : dữ liệu để sinh biên bản Word (bao-cao/nguon/build_kiem_thu.js)
  ket-qua-<giờ>.log  : đầu ra thô của từng lệnh (đã che mật khẩu)

Dữ liệu thử script tự tạo rồi tự xoá ở cuối:
  bảng lakehouse.platform_kiem_thu.t, object lakehouse/_kiem_thu/, DB restore_drill,
  thư mục log giả infrastructure/airflow/logs/kiem_thu_vh04.
Mật khẩu đọc từ .env và infrastructure/trino/.auth/*.credential.xml,
đưa vào container qua biến môi trường (docker exec -e TEN), không nằm trên dòng lệnh.
=====================================================================
#>
param(
    [switch]$BoQuaKhoiDongLai,
    [switch]$ChiDonDep,
    [string]$ThuMucKetQua = "bao-cao/kiem-thu-ha-tang"
)

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)

# Service chạy dài (phải healthy) và service chạy 1 lần (phải thoát mã 0)
$SERVICE_CHAY_DAI = @(
    "oracle-db", "minio", "postgres", "pg-backup", "iceberg-rest", "spark-master", "spark-worker",
    "trino", "airflow-webserver", "airflow-scheduler", "superset", "redis", "superset-worker",
    "superset-beat", "mailpit"
)
$SERVICE_CHAY_MOT_LAN = @("minio-init", "airflow-init", "superset-init", "airflow-log-cleanup")

$danhSachCa = New-Object System.Collections.ArrayList
$gioBatDau = Get-Date
$nhanGio = $gioBatDau.ToString("yyyyMMdd-HHmmss")
New-Item -ItemType Directory -Force $ThuMucKetQua | Out-Null
$fileLog = Join-Path $ThuMucKetQua "ket-qua-$nhanGio.log"
$fileJson = Join-Path $ThuMucKetQua "ket-qua-$nhanGio.json"


# ---------------------------------------------------------------
# 1. Đọc mật khẩu
# ---------------------------------------------------------------
function Doc-Env($duongDan) {
    $bien = @{}
    foreach ($dong in Get-Content -Encoding UTF8 $duongDan) {
        $dong = $dong.Trim()
        if ($dong -eq "" -or $dong.StartsWith("#") -or -not $dong.Contains("=")) { continue }
        $viTri = $dong.IndexOf("=")
        $bien[$dong.Substring(0, $viTri).Trim()] = $dong.Substring($viTri + 1).Trim().Trim('"').Trim("'")
    }
    return $bien
}

function Doc-MatKhauTrino($taiKhoan) {
    # File PSCredential do người cài tạo (Export-Clixml); chỉ đúng user Windows đó đọc được
    $duongDan = "infrastructure/trino/.auth/$taiKhoan.credential.xml"
    if (Test-Path $duongDan) {
        return (Import-Clixml $duongDan).GetNetworkCredential().Password
    }
    return $null
}

$ENV_FILE = Doc-Env ".env"
$MK_HOCVIEN = Doc-MatKhauTrino "hocvien"
$MK_SUPERSET_SERVICE = Doc-MatKhauTrino "superset_service"
if (-not $MK_SUPERSET_SERVICE) { $MK_SUPERSET_SERVICE = $ENV_FILE["TRINO_SUPERSET_PASSWORD"] }
$MK_AIRFLOW_SERVICE = $ENV_FILE["TRINO_AIRFLOW_PASSWORD"]

# Mọi giá trị bí mật: dùng để che trong log/JSON
$BI_MAT = New-Object System.Collections.ArrayList
foreach ($ten in $ENV_FILE.Keys) {
    if ($ten -match "PASSWORD|SECRET|_KEY") {
        $giaTri = $ENV_FILE[$ten]
        if ($giaTri -and $giaTri.Length -ge 8) { [void]$BI_MAT.Add($giaTri) }
    }
}
foreach ($giaTri in @($MK_HOCVIEN, $MK_SUPERSET_SERVICE)) {
    if ($giaTri -and $giaTri.Length -ge 8) { [void]$BI_MAT.Add($giaTri) }
}

function Che($chu) {
    if ($null -eq $chu) { return "" }
    $ketQua = [string]$chu
    foreach ($giaTri in $BI_MAT) { $ketQua = $ketQua.Replace($giaTri, "***") }
    return $ketQua
}


# ---------------------------------------------------------------
# 2. Hàm chạy lệnh
# ---------------------------------------------------------------
function Bao-ThamSo($thamSo) {
    # Ghép tham số thành 1 chuỗi dòng lệnh Windows (bọc ngoặc kép khi có dấu cách)
    $phan = @()
    foreach ($t in $thamSo) {
        if ($t -match '[\s"]' -or $t -eq "") { $phan += '"' + $t.Replace('"', '\"') + '"' }
        else { $phan += $t }
    }
    return ($phan -join " ")
}

function Chay-Lenh {
    param(
        [string]$ChuongTrinh,
        [string[]]$ThamSo,
        [string]$NhapVao = $null,
        [hashtable]$BienMoiTruong = @{},
        [int]$GioiHanGiay = 180
    )
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $ChuongTrinh
    $psi.Arguments = Bao-ThamSo $ThamSo
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.RedirectStandardInput = $true
    $psi.StandardOutputEncoding = [System.Text.Encoding]::UTF8
    $psi.StandardErrorEncoding = [System.Text.Encoding]::UTF8
    foreach ($ten in $BienMoiTruong.Keys) { $psi.EnvironmentVariables[$ten] = [string]$BienMoiTruong[$ten] }

    $p = [System.Diagnostics.Process]::Start($psi)
    $docRa = $p.StandardOutput.ReadToEndAsync()
    $docLoi = $p.StandardError.ReadToEndAsync()
    if ($NhapVao) {
        # Ghi dạng byte UTF-8, xuống dòng kiểu Linux
        $byte = (New-Object System.Text.UTF8Encoding($false)).GetBytes($NhapVao.Replace("`r`n", "`n"))
        $p.StandardInput.BaseStream.Write($byte, 0, $byte.Length)
    }
    $p.StandardInput.Close()

    if (-not $p.WaitForExit($GioiHanGiay * 1000)) {
        try { $p.Kill() } catch {}
        return [pscustomobject]@{ Ma = -1; Ra = "HET GIO sau $GioiHanGiay giay" }
    }
    $p.WaitForExit()
    $ra = ($docRa.Result + $docLoi.Result).Trim()
    return [pscustomobject]@{ Ma = $p.ExitCode; Ra = $ra }
}

function Docker([string[]]$ThamSo, [int]$GioiHanGiay = 180) {
    return Chay-Lenh -ChuongTrinh "docker" -ThamSo $ThamSo -GioiHanGiay $GioiHanGiay
}

# Chạy một đoạn script sh (hoặc python) bên trong container, script đưa qua stdin
function Trong {
    param(
        [string]$Container,
        [string]$Script,
        [hashtable]$Bien = @{},
        [string]$TrinhChay = "sh",
        [int]$GioiHanGiay = 180
    )
    # Script đi qua biến môi trường KT_SCRIPT (không qua stdin, không nằm trên dòng lệnh)
    $bienDayDu = @{ KT_SCRIPT = $Script.Replace("`r`n", "`n") }
    foreach ($ten in $Bien.Keys) { $bienDayDu[$ten] = $Bien[$ten] }
    $thamSo = @("exec")
    foreach ($ten in $bienDayDu.Keys) { $thamSo += @("-e", $ten) }   # -e TEN: lấy giá trị từ môi trường tiến trình docker
    $thamSo += $Container
    if ($TrinhChay -eq "python") {
        $thamSo += @("python", "-c", 'import os; exec(compile(os.environ["KT_SCRIPT"], "kiem_thu", "exec"))')
    } else {
        $thamSo += @("sh", "-c", 'eval "$KT_SCRIPT"')
    }
    return Chay-Lenh -ChuongTrinh "docker" -ThamSo $thamSo -BienMoiTruong $bienDayDu -GioiHanGiay $GioiHanGiay
}

# Chạy 1 câu SQL trên Trino qua HTTPS + mật khẩu (CLI trong container trino, CA của lab)
function Trino-Sql($taiKhoan, $matKhau, $sql) {
    # Bỏ 2 dòng cảnh báo "Unable to create a system terminal" của CLI (chạy không có TTY), giữ mã thoát thật
    $script = 'ra=$(trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt ' +
              '--user "$KT_USER" --password --output-format TSV --execute "$KT_SQL" 2>&1); ma=$?; ' +
              'printf "%s\n" "$ra" | grep -v -e "org.jline" -e "Unable to create a system terminal"; exit $ma'
    return Trong -Container "trino" -Script $script -Bien @{ KT_USER = $taiKhoan; TRINO_PASSWORD = $matKhau; KT_SQL = $sql }
}

# Đoạn lệnh mc đặt alias root (dùng lại ở nhiều ca)
$MC_ROOT = 'mc --config-dir /tmp/mc-kt alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null'
$MC = 'mc --config-dir /tmp/mc-kt'
$TIEU_DE_KN10 = "KIEM THU KN-10 $nhanGio"   # VH-06 kiểm thư này còn trong Mailpit sau khi khởi động lại

function Lay-TrangThaiCompose {
    $kq = Docker @("compose", "ps", "-a", "--format", "json")
    $danhSach = @()
    $chu = $kq.Ra.Trim()
    if ($chu.StartsWith("[")) {
        $danhSach = $chu | ConvertFrom-Json
    } else {
        foreach ($dong in ($chu -split "`n")) {
            if ($dong.Trim().StartsWith("{")) { $danhSach += ($dong | ConvertFrom-Json) }
        }
    }
    return $danhSach
}

function Cho-Healthy([int]$GioiHanGiay = 900) {
    # Trả về số giây chờ đến khi mọi service chạy dài healthy, -1 nếu hết giờ
    $batDau = Get-Date
    while (((Get-Date) - $batDau).TotalSeconds -lt $GioiHanGiay) {
        $trangThai = Lay-TrangThaiCompose
        $soHealthy = 0
        foreach ($s in $trangThai) {
            if ($SERVICE_CHAY_DAI -contains $s.Service -and $s.Health -eq "healthy") { $soHealthy++ }
        }
        if ($soHealthy -eq $SERVICE_CHAY_DAI.Count) { return [int]((Get-Date) - $batDau).TotalSeconds }
        Start-Sleep -Seconds 10
    }
    return -1
}


# ---------------------------------------------------------------
# 3. Ghi kết quả từng ca
# ---------------------------------------------------------------
function Ghi-Log($chu) {
    Add-Content -Encoding UTF8 -Path $fileLog -Value (Che $chu)
}

function Chay-Ca {
    param(
        [string]$Ma, [string]$Nhom, [string]$Ten, [string]$MucDich,
        [string]$Lenh, [string]$MongDoi, [scriptblock]$Kiem
    )
    $batDau = Get-Date
    try {
        # Khối $Kiem trả về @{ Dat = $true/$false; ThucTe = "..."; BangChung = "..." }
        $r = & $Kiem
        if ($r.Dat) { $ketQua = "DAT" } else { $ketQua = "KHONG DAT" }
        $thucTe = $r.ThucTe
        $bangChung = $r.BangChung
    } catch {
        $ketQua = "LOI DO"
        $thucTe = "Không đo được: " + $_.Exception.Message
        $bangChung = $_.ScriptStackTrace
    }
    $giay = [math]::Round(((Get-Date) - $batDau).TotalSeconds, 1)
    $bangChung = Che $bangChung
    if ($bangChung.Length -gt 2500) { $bangChung = $bangChung.Substring(0, 2500) + "`n...(cắt bớt, xem file .log)" }

    $ca = [ordered]@{
        ma = $Ma; nhom = $Nhom; ten = $Ten; muc_dich = $MucDich; lenh = $Lenh
        mong_doi = $MongDoi; thuc_te = (Che $thucTe); ket_qua = $ketQua
        bang_chung = $bangChung; thoi_gian_giay = $giay
        luc = $batDau.ToString("yyyy-MM-dd HH:mm:ss")
    }
    [void]$danhSachCa.Add($ca)

    $mau = "Green"
    if ($ketQua -eq "KHONG DAT") { $mau = "Red" }
    if ($ketQua -eq "LOI DO") { $mau = "Yellow" }
    Write-Host ("[{0,-9}] {1} {2} -> {3}" -f $ketQua, $Ma, $Ten, (Che $thucTe)) -ForegroundColor $mau
    Ghi-Log ("===== {0} | {1} | {2} | {3}s`nLenh: {4}`nMong doi: {5}`nThuc te: {6}`n--- dau ra ---`n{7}`n" -f
        $Ma, $Ten, $ketQua, $giay, $Lenh, $MongDoi, $thucTe, $bangChung)
}

function Kq($dat, $thucTe, $bangChung) {
    return @{ Dat = [bool]$dat; ThucTe = $thucTe; BangChung = [string]$bangChung }
}


# ---------------------------------------------------------------
# 4. Dọn dữ liệu thử
# ---------------------------------------------------------------
$SPARK_SCRIPT = @'
import sys
from pyspark.sql import SparkSession

che_do = sys.argv[1]
spark = SparkSession.builder.appName("kiem_thu_ha_tang").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
bang = "lakehouse.platform_kiem_thu.t"

if che_do == "tao":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.platform_kiem_thu")
    spark.sql(f"DROP TABLE IF EXISTS {bang} PURGE")
    spark.sql(f"CREATE TABLE {bang} (id INT, ten STRING) USING iceberg")
    spark.sql(f"INSERT INTO {bang} VALUES (1, 'mot'), (2, 'hai'), (3, 'ba')")

if che_do in ("tao", "dem"):
    so_dong = spark.sql(f"SELECT count(*) AS n FROM {bang}").collect()[0]["n"]
    print(f"SO_DONG={so_dong}")
    print("MASTER=" + spark.sparkContext.master)
    # Số executor đã đăng ký (trừ driver) -> chứng minh job chạy trên spark-worker
    so_executor = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
    print(f"SO_EXECUTOR={so_executor}")

if che_do == "don":
    spark.sql(f"DROP TABLE IF EXISTS {bang} PURGE")
    spark.sql("DROP NAMESPACE IF EXISTS lakehouse.platform_kiem_thu")
    print("DA_DON")

spark.stop()
'@

function Chay-Spark($cheDo) {
    $chep = Trong -Container "airflow-scheduler" -Script ("cat > /tmp/kiem_thu_spark.py <<'HET_FILE'`n" + $SPARK_SCRIPT + "`nHET_FILE`n")
    if ($chep.Ma -ne 0) { throw "Khong chep duoc script Spark: $($chep.Ra)" }
    $script = "spark-submit --master spark://spark-master:7077 --deploy-mode client /tmp/kiem_thu_spark.py $cheDo 2>&1 | grep -v -E '^\s*$' | tail -n 40"
    return Trong -Container "airflow-scheduler" -Script $script -GioiHanGiay 900
}

function Don-DuLieuThu {
    Write-Host "Don du lieu thu..." -ForegroundColor Cyan
    $r1 = Chay-Spark "don"
    $r2 = Trong -Container "minio" -Script "$MC_ROOT; $MC rm --recursive --versions --force local/lakehouse/_kiem_thu/ 2>&1; echo XONG"
    $r3 = Trong -Container "postgres" -Script 'psql -U "$POSTGRES_USER" -c "DROP DATABASE IF EXISTS restore_drill" 2>&1; rm -f /tmp/restore.dump'
    $r4 = Trong -Container "airflow-scheduler" -Script "rm -rf /opt/airflow/logs/kiem_thu_vh04; echo XONG"
    return "Spark: $($r1.Ra)`nMinIO: $($r2.Ra)`nPostgres: $($r3.Ra)`nLog: $($r4.Ra)"
}

if ($ChiDonDep) {
    Write-Host (Che (Don-DuLieuThu))
    exit 0
}


# ---------------------------------------------------------------
# 5. Thông tin môi trường
# ---------------------------------------------------------------
Write-Host "Cho stack healthy..." -ForegroundColor Cyan
$giayChoBanDau = Cho-Healthy 900
$thongTin = [ordered]@{
    thoi_diem_bat_dau = $gioBatDau.ToString("yyyy-MM-dd HH:mm:ss") + " (gio may, UTC+7)"
    may = $env:COMPUTERNAME
    he_dieu_hanh = (Get-CimInstance Win32_OperatingSystem).Caption
    docker_server = (Docker @("version", "--format", "{{.Server.Version}}")).Ra
    docker_compose = (Docker @("compose", "version", "--short")).Ra
    docker_ram_gb = [math]::Round([double](Docker @("info", "--format", "{{.MemTotal}}")).Ra / 1GB, 1)
    docker_cpu = (Docker @("info", "--format", "{{.NCPU}}")).Ra
    git_nhanh = (Chay-Lenh "git" @("rev-parse", "--abbrev-ref", "HEAD")).Ra
    git_commit = (Chay-Lenh "git" @("log", "-1", "--format=%h %s")).Ra
    compose_project = $ENV_FILE["COMPOSE_PROJECT_NAME"]
    giay_cho_healthy_luc_dau = $giayChoBanDau
}
Ghi-Log ("THONG TIN MOI TRUONG`n" + ($thongTin | ConvertTo-Json))


# =================================================================
# A. KHỞI ĐỘNG & SỨC KHOẺ
# =================================================================
Chay-Ca -Ma "HT-01" -Nhom "Khởi động & sức khoẻ" -Ten "File compose hợp lệ" `
    -MucDich "docker-compose.yml + .env được Docker Compose chấp nhận, không thiếu biến bắt buộc" `
    -Lenh "docker compose config --quiet" -MongDoi "Mã thoát 0, không in lỗi" -Kiem {
    $r = Docker @("compose", "config", "--quiet")
    Kq ($r.Ma -eq 0) "Mã thoát $($r.Ma)" $r.Ra
}

$trangThai = Lay-TrangThaiCompose
$bangTrangThai = ($trangThai | ForEach-Object { "{0,-20} {1,-8} {2,-10} exit={3}" -f $_.Service, $_.State, $_.Health, $_.ExitCode }) -join "`n"

Chay-Ca -Ma "HT-02" -Nhom "Khởi động & sức khoẻ" -Ten "15 service chạy dài đều healthy" `
    -MucDich "Mọi service có healthcheck và đang ở trạng thái healthy" `
    -Lenh "docker compose ps -a --format json" -MongDoi "15/15 service chạy dài: State=running, Health=healthy" -Kiem {
    $loi = @()
    foreach ($ten in $SERVICE_CHAY_DAI) {
        $s = $trangThai | Where-Object { $_.Service -eq $ten }
        if (-not $s) { $loi += "${ten}: khong co"; continue }
        if ($s.State -ne "running" -or $s.Health -ne "healthy") { $loi += "${ten}: $($s.State)/$($s.Health)" }
    }
    $soDat = $SERVICE_CHAY_DAI.Count - $loi.Count
    Kq ($loi.Count -eq 0) ("$soDat/$($SERVICE_CHAY_DAI.Count) healthy; chờ lúc đầu $giayChoBanDau s " + ($loi -join "; ")) $bangTrangThai
}

Chay-Ca -Ma "HT-03" -Nhom "Khởi động & sức khoẻ" -Ten "Service chạy 1 lần thoát mã 0" `
    -MucDich "minio-init, airflow-init, superset-init, airflow-log-cleanup làm xong việc rồi thoát êm" `
    -Lenh "docker compose ps -a --format json (State, ExitCode)" -MongDoi "4/4: State=exited, ExitCode=0" -Kiem {
    $loi = @()
    foreach ($ten in $SERVICE_CHAY_MOT_LAN) {
        $s = $trangThai | Where-Object { $_.Service -eq $ten }
        if (-not $s) { $loi += "${ten}: khong co"; continue }
        if ($s.State -ne "exited" -or [int]$s.ExitCode -ne 0) { $loi += "${ten}: $($s.State) exit=$($s.ExitCode)" }
    }
    Kq ($loi.Count -eq 0) ("$($SERVICE_CHAY_MOT_LAN.Count - $loi.Count)/$($SERVICE_CHAY_MOT_LAN.Count) thoát mã 0 " + ($loi -join "; ")) $bangTrangThai
}

Chay-Ca -Ma "HT-04" -Nhom "Khởi động & sức khoẻ" -Ten "Cổng chỉ mở trên 127.0.0.1" `
    -MucDich "Không service nào mở cổng ra mạng LAN (0.0.0.0)" `
    -Lenh "docker compose ps --format json (Publishers.URL)" -MongDoi "Mọi cổng publish có URL = 127.0.0.1" -Kiem {
    $dong = @(); $sai = @()
    foreach ($s in $trangThai) {
        foreach ($p in $s.Publishers) {
            if ([int]$p.PublishedPort -gt 0) {
                $dong += "$($s.Service): $($p.URL):$($p.PublishedPort)->$($p.TargetPort)"
                if ($p.URL -ne "127.0.0.1") { $sai += "$($s.Service) $($p.URL):$($p.PublishedPort)" }
            }
        }
    }
    Kq (($sai.Count -eq 0) -and ($dong.Count -gt 0)) ("$($dong.Count) cổng publish, $($sai.Count) cổng sai " + ($sai -join "; ")) ($dong -join "`n")
}

$tenContainer = @(($trangThai | ForEach-Object { $_.Name }))
$kiemTra = Docker (@("inspect", "--format", "{{.Name}}|{{.HostConfig.Memory}}|{{.HostConfig.LogConfig.Type}}|{{index .HostConfig.LogConfig.Config ""max-size""}}|{{index .HostConfig.LogConfig.Config ""max-file""}}|{{.HostConfig.RestartPolicy.Name}}|{{.Config.Image}}") + $tenContainer)
$dongInspect = @($kiemTra.Ra -split "`n" | Where-Object { $_.Contains("|") })

Chay-Ca -Ma "HT-05" -Nhom "Khởi động & sức khoẻ" -Ten "Container nào cũng có giới hạn RAM" `
    -MucDich "mem_limit chặn 1 service ăn hết RAM của cả máy" `
    -Lenh "docker inspect --format '{{.HostConfig.Memory}}' <container>" -MongDoi "Memory > 0 với mọi container" -Kiem {
    $sai = @(); $tong = 0
    foreach ($d in $dongInspect) {
        $c = $d.Split("|")
        $tong += [double]$c[1]
        if ([double]$c[1] -le 0) { $sai += $c[0] }
    }
    $chiTiet = ($dongInspect | ForEach-Object { $c = $_.Split("|"); "{0,-22} {1,6} MB" -f $c[0].TrimStart("/"), ([double]$c[1] / 1MB) }) -join "`n"
    Kq ($sai.Count -eq 0) ("$($dongInspect.Count - $sai.Count)/$($dongInspect.Count) có mem_limit; tổng trần " + [math]::Round($tong / 1GB, 1) + " GB " + ($sai -join ", ")) $chiTiet
}

Chay-Ca -Ma "HT-06" -Nhom "Khởi động & sức khoẻ" -Ten "Xoay vòng log Docker" `
    -MucDich "Log container không phình vô hạn: json-file, 10 MB x 5 file" `
    -Lenh "docker inspect --format '{{.HostConfig.LogConfig}}' <container>" -MongDoi "json-file, max-size=10m, max-file=5 với mọi container" -Kiem {
    $sai = @()
    foreach ($d in $dongInspect) {
        $c = $d.Split("|")
        if ($c[2] -ne "json-file" -or $c[3] -ne "10m" -or $c[4] -ne "5") { $sai += "$($c[0]) $($c[2]) $($c[3]) $($c[4])" }
    }
    Kq ($sai.Count -eq 0) ("$($dongInspect.Count - $sai.Count)/$($dongInspect.Count) đúng cấu hình " + ($sai -join "; ")) ($dongInspect -join "`n")
}

Chay-Ca -Ma "HT-07" -Nhom "Khởi động & sức khoẻ" -Ten "Tự khởi động lại khi lỗi" `
    -MucDich "Service chạy dài có restart: unless-stopped (tự lên lại khi crash / Docker khởi động lại)" `
    -Lenh "docker inspect --format '{{.HostConfig.RestartPolicy.Name}}'" -MongDoi "unless-stopped với 15 service chạy dài" -Kiem {
    $sai = @()
    foreach ($d in $dongInspect) {
        $c = $d.Split("|")
        $ten = $c[0].TrimStart("/")
        if ($SERVICE_CHAY_DAI -contains $ten -and $c[5] -ne "unless-stopped") { $sai += "$ten=$($c[5])" }
    }
    Kq ($sai.Count -eq 0) ("$($SERVICE_CHAY_DAI.Count - $sai.Count)/$($SERVICE_CHAY_DAI.Count) unless-stopped " + ($sai -join ", ")) ($dongInspect -join "`n")
}

Chay-Ca -Ma "HT-08" -Nhom "Khởi động & sức khoẻ" -Ten "Image ghim phiên bản" `
    -MucDich "Không dùng tag latest/không tag -> dựng lại máy khác ra đúng phiên bản" `
    -Lenh "docker compose config --images" -MongDoi "Mọi image có tag cụ thể, không có ':latest'" -Kiem {
    $r = Docker @("compose", "config", "--images")
    $anh = @($r.Ra -split "`n" | ForEach-Object { $_.Trim() } | Where-Object { $_ } | Sort-Object -Unique)
    $sai = @($anh | Where-Object { $_ -match ":latest$" -or $_ -notmatch ":" })
    Kq (($r.Ma -eq 0) -and ($sai.Count -eq 0)) ("$($anh.Count) image, $($sai.Count) không ghim " + ($sai -join ", ")) ($anh -join "`n")
}

Chay-Ca -Ma "HT-09" -Nhom "Khởi động & sức khoẻ" -Ten "Docker được cấp đủ RAM" `
    -MucDich "Tổng mem_limit của stack cần máy Docker ≥ 7,5 GB" `
    -Lenh "docker info --format '{{.MemTotal}} {{.NCPU}}'" -MongDoi "MemTotal ≥ 7,5 GB" -Kiem {
    Kq ($thongTin.docker_ram_gb -ge 7.5) ("$($thongTin.docker_ram_gb) GB RAM, $($thongTin.docker_cpu) CPU") ""
}


# =================================================================
# B. MẠNG
# =================================================================
function Thu-KetNoiTuSuperset($danhSachDich) {
    $py = "import socket`n" +
          "for h, p in [" + (($danhSachDich | ForEach-Object { "('" + $_.Split(":")[0] + "', " + $_.Split(":")[1] + ")" }) -join ", ") + "]:`n" +
          "    try:`n" +
          "        socket.create_connection((h, p), 3).close()`n" +
          "        print(f'{h}:{p} MO')`n" +
          "    except Exception as e:`n" +
          "        print(f'{h}:{p} DONG ({type(e).__name__}: {e})')`n"
    return Trong -Container "superset" -Script $py -TrinhChay "python"
}

Chay-Ca -Ma "MN-01" -Nhom "Mạng" -Ten "Superset (bi_net) không chạm được lớp dữ liệu" `
    -MucDich "Tách mạng: lớp khai thác không thấy Iceberg REST, MinIO, Oracle, Spark master" `
    -Lenh "docker exec superset python: socket.create_connection(host, port)" `
    -MongDoi "iceberg-rest:8181, minio:9000, oracle-db:1521, spark-master:7077 đều DONG" -Kiem {
    $r = Thu-KetNoiTuSuperset @("iceberg-rest:8181", "minio:9000", "oracle-db:1521", "spark-master:7077")
    $soMo = ([regex]::Matches($r.Ra, " MO")).Count
    $soDong = ([regex]::Matches($r.Ra, " DONG")).Count
    Kq (($soDong -eq 4) -and ($soMo -eq 0)) "$soDong/4 đích bị chặn" $r.Ra
}

Chay-Ca -Ma "MN-02" -Nhom "Mạng" -Ten "Superset tới được đúng các service cần" `
    -MucDich "bi_net vẫn đủ đường: Trino (đọc dữ liệu), Postgres (metadata), Redis (Celery), Mailpit (mail)" `
    -Lenh "docker exec superset python: socket.create_connection(host, port)" `
    -MongDoi "trino:8443, postgres:5432, redis:6379, mailpit:1025 đều MO" -Kiem {
    $r = Thu-KetNoiTuSuperset @("trino:8443", "postgres:5432", "redis:6379", "mailpit:1025")
    $soMo = ([regex]::Matches($r.Ra, " MO")).Count
    Kq ($soMo -eq 4) "$soMo/4 đích mở" $r.Ra
}

Chay-Ca -Ma "MN-03" -Nhom "Mạng" -Ten "Cổng không có xác thực không mở ra máy host" `
    -MucDich "Spark master 7077 và Iceberg REST 8181 không có xác thực nên không được publish" `
    -Lenh "TcpClient.Connect(127.0.0.1, 7077 / 8181) từ máy host" -MongDoi "Cả 2 cổng từ chối kết nối" -Kiem {
    $dong = @()
    $soDong = 0
    foreach ($cong in @(7077, 8181)) {
        $tcp = New-Object System.Net.Sockets.TcpClient
        try {
            $ok = $tcp.ConnectAsync("127.0.0.1", $cong).Wait(3000)
            if ($ok -and $tcp.Connected) { $dong += "127.0.0.1:$cong MO" } else { $dong += "127.0.0.1:$cong DONG (het gio)"; $soDong++ }
        } catch {
            $dong += "127.0.0.1:$cong DONG ($($_.Exception.InnerException.Message))"; $soDong++
        } finally { $tcp.Close() }
    }
    Kq ($soDong -eq 2) "$soDong/2 cổng đóng" ($dong -join "`n")
}


# =================================================================
# C. BẢO MẬT & PHÂN QUYỀN
# =================================================================
$BIEN_HOCVIEN = @{ HV_PASS = $MK_HOCVIEN }

Chay-Ca -Ma "BM-01" -Nhom "Bảo mật & phân quyền" -Ten "Trino từ chối truy vấn qua HTTP" `
    -MucDich "Mật khẩu không bao giờ đi qua kênh không mã hoá (allow-insecure-over-http=false)" `
    -Lenh "curl -u hocvien:<đúng mật khẩu> -X POST http://trino:8080/v1/statement -d 'SELECT 1'" `
    -MongDoi "HTTP khác 200 (bị từ chối) dù mật khẩu đúng" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Bien $BIEN_HOCVIEN -Script 'curl -s -o /tmp/bm01.txt -w "%{http_code}" -u "hocvien:$HV_PASS" -X POST -d "SELECT 1" http://trino:8080/v1/statement; echo; head -c 300 /tmp/bm01.txt'
    $ma = ($r.Ra -split "`n")[0].Trim()
    Kq (($ma -ne "200") -and ($ma -match "^\d{3}$")) "HTTP $ma" $r.Ra
}

Chay-Ca -Ma "BM-02" -Nhom "Bảo mật & phân quyền" -Ten "Sai mật khẩu bị từ chối" `
    -MucDich "Xác thực PASSWORD (file password.db, bcrypt) hoạt động" `
    -Lenh "curl --cacert ca.crt -u hocvien:sai-mat-khau https://trino:8443/v1/statement" -MongDoi "HTTP 401" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'curl -s -o /dev/null -w "%{http_code}" --cacert /opt/airflow/trino-ca/ca.crt -u "hocvien:sai-mat-khau-kiem-thu" -X POST -d "SELECT 1" https://trino:8443/v1/statement'
    Kq ($r.Ra.Trim() -eq "401") "HTTP $($r.Ra.Trim())" $r.Ra
}

Chay-Ca -Ma "BM-03" -Nhom "Bảo mật & phân quyền" -Ten "Không tin CA thì không kết nối" `
    -MucDich "Chứng chỉ TLS thật sự được kiểm (client không có CA của lab bị chặn)" `
    -Lenh "curl https://trino:8443/v1/info (không --cacert)" -MongDoi "curl lỗi 60 (không xác minh được chứng chỉ)" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'curl -sS -o /dev/null https://trino:8443/v1/info; echo "EXIT=$?"'
    Kq ($r.Ra -match "EXIT=60") ((($r.Ra -split "`n") | Where-Object { $_ -match "EXIT=|curl:" }) -join "; ") $r.Ra
}

Chay-Ca -Ma "BM-04" -Nhom "Bảo mật & phân quyền" -Ten "Đúng mật khẩu + CA thì truy vấn được" `
    -MucDich "Tài khoản người dùng hocvien đăng nhập HTTPS thành công" `
    -Lenh "trino --server https://localhost:8443 --truststore-path ca.crt --user hocvien --password --execute 'SHOW CATALOGS'" `
    -MongDoi "Thấy catalog iceberg, oracle, system" -Kiem {
    if (-not $MK_HOCVIEN) { throw "Khong co infrastructure/trino/.auth/hocvien.credential.xml" }
    $r = Trino-Sql "hocvien" $MK_HOCVIEN "SHOW CATALOGS"
    $dat = ($r.Ma -eq 0) -and ($r.Ra -match "iceberg") -and ($r.Ra -match "oracle") -and ($r.Ra -match "system")
    Kq $dat ("Catalog: " + (($r.Ra -split "`n" | ForEach-Object { $_.Trim().Trim('"') }) -join ", ")) $r.Ra
}

function La-BiChan($chu) { return ($chu -match "Access Denied" -or $chu -match "not found" -or $chu -match "does not exist") }

Chay-Ca -Ma "BM-05" -Nhom "Bảo mật & phân quyền" -Ten "airflow_service không đọc được Oracle" `
    -MucDich "rules.json: tài khoản dịch vụ chỉ được đọc iceberg, cấm catalog oracle" `
    -Lenh "trino --user airflow_service --execute 'SHOW SCHEMAS FROM oracle'" -MongDoi "Access Denied / catalog không tồn tại với user này" -Kiem {
    $r = Trino-Sql "airflow_service" $MK_AIRFLOW_SERVICE "SHOW SCHEMAS FROM oracle"
    if ($r.Ra -match "401|Unauthorized|Invalid credentials") { throw "Mat khau airflow_service trong .env khong khop password.db: $($r.Ra)" }
    Kq (($r.Ma -ne 0) -and (La-BiChan $r.Ra)) (($r.Ra -split "`n")[0]) $r.Ra
}

Chay-Ca -Ma "BM-06" -Nhom "Bảo mật & phân quyền" -Ten "airflow_service không ghi được iceberg" `
    -MucDich "Tài khoản dịch vụ chỉ đọc (read-only) trên iceberg" `
    -Lenh "trino --user airflow_service --execute 'CREATE SCHEMA iceberg.kiem_thu_bm06'" -MongDoi "Access Denied" -Kiem {
    $r = Trino-Sql "airflow_service" $MK_AIRFLOW_SERVICE "CREATE SCHEMA iceberg.kiem_thu_bm06"
    Kq (($r.Ma -ne 0) -and ($r.Ra -match "Access Denied")) (($r.Ra -split "`n")[0]) $r.Ra
}

Chay-Ca -Ma "BM-07" -Nhom "Bảo mật & phân quyền" -Ten "superset_service: đọc iceberg, cấm oracle" `
    -MucDich "Superset chỉ khai thác được Lakehouse, không chạm nguồn Oracle" `
    -Lenh "trino --user superset_service: 'SHOW SCHEMAS FROM iceberg' rồi 'SHOW SCHEMAS FROM oracle'" `
    -MongDoi "iceberg trả danh sách schema; oracle bị chặn" -Kiem {
    $r1 = Trino-Sql "superset_service" $MK_SUPERSET_SERVICE "SHOW SCHEMAS FROM iceberg"
    $r2 = Trino-Sql "superset_service" $MK_SUPERSET_SERVICE "SHOW SCHEMAS FROM oracle"
    $dat = ($r1.Ma -eq 0) -and ($r2.Ma -ne 0) -and (La-BiChan $r2.Ra)
    $schemaIceberg = (($r1.Ra -split "`n" | ForEach-Object { $_.Trim().Trim('"') }) -join ", ")
    Kq $dat ("iceberg: [$schemaIceberg]; oracle: " + (($r2.Ra -split "`n")[0])) ("--- iceberg ---`n$($r1.Ra)`n--- oracle ---`n$($r2.Ra)")
}

Chay-Ca -Ma "BM-08" -Nhom "Bảo mật & phân quyền" -Ten "hocvien: đọc Oracle được, ghi Oracle bị chặn" `
    -MucDich "Người dùng chỉ đọc nguồn Oracle (không sửa được dữ liệu nguồn qua Trino)" `
    -Lenh "trino --user hocvien: 'SHOW TABLES FROM oracle.lakehouse' rồi 'CREATE TABLE oracle.lakehouse.kiem_thu_bm08 (x int)'" `
    -MongDoi "Đọc ra danh sách bảng; CREATE bị Access Denied" -Kiem {
    $r1 = Trino-Sql "hocvien" $MK_HOCVIEN "SHOW TABLES FROM oracle.lakehouse"
    $r2 = Trino-Sql "hocvien" $MK_HOCVIEN "CREATE TABLE oracle.lakehouse.kiem_thu_bm08 (x int)"
    $dat = ($r1.Ma -eq 0) -and ($r2.Ma -ne 0) -and ($r2.Ra -match "Access Denied")
    $soBang = @($r1.Ra -split "`n" | Where-Object { $_.Trim() }).Count
    Kq $dat ("Đọc: $soBang bảng; Ghi: " + (($r2.Ra -split "`n")[0])) ("--- doc ---`n$($r1.Ra)`n--- ghi ---`n$($r2.Ra)")
}

Chay-Ca -Ma "BM-09" -Nhom "Bảo mật & phân quyền" -Ten "User ứng dụng MinIO quyền tối thiểu" `
    -MucDich "Spark/Trino/REST dùng user lakehouse-rw: ghi/đọc/xoá object được, không tạo bucket, không quản trị IAM" `
    -Lenh "mc (user ứng dụng): mb, pipe, cat, rm, admin user list" `
    -MongDoi "mb và admin bị AccessDenied; pipe/cat/rm trong bucket lakehouse thành công" -Kiem {
    $script = @'
mc --config-dir /tmp/mc-app alias set app http://localhost:9000 "$APP_KEY" "$APP_SECRET" >/dev/null
mc --config-dir /tmp/mc-app mb app/kiemthu-bm09 >/tmp/o 2>&1; echo "TAO_BUCKET=$? $(head -c 150 /tmp/o)"
echo "bm09" | mc --config-dir /tmp/mc-app pipe app/lakehouse/_kiem_thu/bm09.txt >/tmp/o 2>&1; echo "GHI=$?"
echo "DOC=$(mc --config-dir /tmp/mc-app cat app/lakehouse/_kiem_thu/bm09.txt 2>&1)"
mc --config-dir /tmp/mc-app rm app/lakehouse/_kiem_thu/bm09.txt >/tmp/o 2>&1; echo "XOA=$?"
mc --config-dir /tmp/mc-app admin user list app >/tmp/o 2>&1; echo "QUAN_TRI=$? $(head -c 150 /tmp/o)"
rm -rf /tmp/mc-app /tmp/o
'@
    $r = Trong -Container "minio" -Script $script -Bien @{ APP_KEY = $ENV_FILE["MINIO_APP_ACCESS_KEY"]; APP_SECRET = $ENV_FILE["MINIO_APP_SECRET_KEY"] }
    $dat = ($r.Ra -match "TAO_BUCKET=[1-9]") -and ($r.Ra -match "GHI=0") -and ($r.Ra -match "DOC=bm09") -and
           ($r.Ra -match "XOA=0") -and ($r.Ra -match "QUAN_TRI=[1-9]")
    $tom = (($r.Ra -split "`n" | ForEach-Object { ($_ -split " ")[0] }) -join " ")
    Kq $dat $tom $r.Ra
}

Chay-Ca -Ma "BM-10" -Nhom "Bảo mật & phân quyền" -Ten "Redis/Valkey bắt buộc mật khẩu" `
    -MucDich "Broker Celery không cho truy cập ẩn danh" `
    -Lenh "valkey-cli ping (không mật khẩu) rồi REDISCLI_AUTH=... valkey-cli ping" -MongDoi "Không mật khẩu: NOAUTH; có mật khẩu: PONG" -Kiem {
    $r = Trong -Container "redis" -Script 'echo "KHONG_MK: $(valkey-cli ping 2>&1)"; echo "CO_MK: $(REDISCLI_AUTH="$REDIS_PASSWORD" valkey-cli ping 2>&1)"'
    Kq (($r.Ra -match "KHONG_MK: NOAUTH") -and ($r.Ra -match "CO_MK: PONG")) ($r.Ra -replace "`n", "; ") $r.Ra
}

Chay-Ca -Ma "BM-11" -Nhom "Bảo mật & phân quyền" -Ten "Bí mật không nằm trong Git" `
    -MucDich ".env, khoá/chứng chỉ Trino, bản sao lưu không bị commit" `
    -Lenh "git ls-files .env infrastructure/trino/.auth backups ; git check-ignore" -MongDoi "ls-files rỗng; cả 3 đường dẫn bị .gitignore bỏ qua" -Kiem {
    $r1 = Chay-Lenh "git" @("ls-files", ".env", "infrastructure/trino/.auth", "backups")
    $r2 = Chay-Lenh "git" @("check-ignore", ".env", "infrastructure/trino/.auth/files/password.db", "backups/postgres")
    $soBoQua = @($r2.Ra -split "`n" | Where-Object { $_.Trim() }).Count
    Kq (($r1.Ra.Trim() -eq "") -and ($soBoQua -eq 3)) "Đang theo dõi: $(@($r1.Ra -split "`n" | Where-Object { $_.Trim() }).Count) file; bị bỏ qua: $soBoQua/3" ("ls-files: [$($r1.Ra)]`ncheck-ignore:`n$($r2.Ra)")
}

Chay-Ca -Ma "BM-12" -Nhom "Bảo mật & phân quyền" -Ten "Chứng chỉ TLS Trino hợp lệ" `
    -MucDich "Chứng chỉ server ký bởi CA lab, đúng tên trino/localhost, còn hạn > 30 ngày" `
    -Lenh "python ssl: wrap_socket(trino:8443, cafile=ca.crt, server_hostname='trino')" -MongDoi "Bắt tay TLS thành công, SAN có trino + localhost, còn > 30 ngày" -Kiem {
    $py = @'
import socket, ssl, time
ctx = ssl.create_default_context(cafile="/opt/airflow/trino-ca/ca.crt")
with socket.create_connection(("trino", 8443), 5) as s:
    with ctx.wrap_socket(s, server_hostname="trino") as t:
        c = t.getpeercert()
        print("TLS=" + t.version())
con_ngay = int((ssl.cert_time_to_seconds(c["notAfter"]) - time.time()) / 86400)
print("SAN=" + ",".join(v for k, v in c["subjectAltName"]))
print("HET_HAN=" + c["notAfter"])
print(f"CON_NGAY={con_ngay}")
'@
    $r = Trong -Container "airflow-scheduler" -Script $py -TrinhChay "python"
    $conNgay = 0
    if ($r.Ra -match "CON_NGAY=(-?\d+)") { $conNgay = [int]$Matches[1] }
    $dat = ($r.Ma -eq 0) -and ($r.Ra -match "SAN=.*trino") -and ($r.Ra -match "SAN=.*localhost") -and ($conNgay -gt 30)
    Kq $dat ($r.Ra -replace "`n", "; ") $r.Ra
}

Chay-Ca -Ma "BM-13" -Nhom "Bảo mật & phân quyền" -Ten "Airflow có Fernet key" `
    -MucDich "Mật khẩu trong Connection/Variable của Airflow được mã hoá trong DB" `
    -Lenh "docker exec airflow-scheduler: độ dài AIRFLOW__CORE__FERNET_KEY (không in giá trị)" -MongDoi "44 ký tự (khoá base64 32 byte)" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'printf "DO_DAI=%s" "${#AIRFLOW__CORE__FERNET_KEY}"'
    Kq ($r.Ra -match "DO_DAI=44") $r.Ra $r.Ra
}


# =================================================================
# D. KẾT NỐI & LUỒNG DỮ LIỆU
# =================================================================
Chay-Ca -Ma "KN-01" -Nhom "Kết nối & luồng dữ liệu" -Ten "Airflow gọi được Iceberg REST catalog" `
    -MucDich "Driver Spark (trong airflow-scheduler) tìm được catalog" `
    -Lenh "curl http://iceberg-rest:8181/v1/config" -MongDoi "HTTP 200, JSON có defaults/overrides" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'curl -s -w "\nHTTP=%{http_code}" http://iceberg-rest:8181/v1/config'
    Kq (($r.Ra -match "HTTP=200") -and ($r.Ra -match "defaults")) (($r.Ra -split "`n")[-1]) $r.Ra
}

Chay-Ca -Ma "KN-02" -Nhom "Kết nối & luồng dữ liệu" -Ten "Spark có worker ALIVE" `
    -MucDich "Spark standalone sẵn sàng nhận job: 1 worker, 2 core, 2 GB" `
    -Lenh "curl http://spark-master:8080/json/" -MongDoi "1 worker ALIVE, cores=2, memory=2048 MB" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'curl -s http://spark-master:8080/json/'
    $j = $r.Ra | ConvertFrom-Json
    $alive = @($j.workers | Where-Object { $_.state -eq "ALIVE" })
    $dat = ($alive.Count -ge 1) -and ($alive[0].cores -eq 2) -and ($alive[0].memory -eq 2048)
    Kq $dat ("Master $($j.status), worker ALIVE: $($alive.Count), cores=$($alive[0].cores), memory=$($alive[0].memory) MB") $r.Ra
}

Chay-Ca -Ma "KN-03" -Nhom "Kết nối & luồng dữ liệu" -Ten "Postgres: 3 DB và 3 user ứng dụng" `
    -MucDich "Metadata Airflow, Superset, Iceberg catalog có DB riêng, user riêng đăng nhập được" `
    -Lenh "psql -l ; PGPASSWORD=... psql -h 127.0.0.1 -U <user> -d <db> -c 'SELECT 1'" -MongDoi "Có airflow, superset, iceberg_catalog_lakehouse; 3 user đăng nhập OK" -Kiem {
    $script = @'
echo "DB: $(psql -U "$POSTGRES_USER" -tAc "SELECT string_agg(datname, ',' ORDER BY datname) FROM pg_database WHERE NOT datistemplate")"
echo "$(PGPASSWORD="$AIRFLOW_DB_PASSWORD" psql -h 127.0.0.1 -U airflow -d airflow -tAc "SELECT 'airflow OK'" 2>&1)"
echo "$(PGPASSWORD="$SUPERSET_DB_PASSWORD" psql -h 127.0.0.1 -U superset -d superset -tAc "SELECT 'superset OK'" 2>&1)"
echo "$(PGPASSWORD="$ICEBERG_CATALOG_DB_PASSWORD" psql -h 127.0.0.1 -U iceberg -d iceberg_catalog_lakehouse -tAc "SELECT 'iceberg OK'" 2>&1)"
'@
    $r = Trong -Container "postgres" -Script $script
    $dat = ($r.Ra -match "airflow OK") -and ($r.Ra -match "superset OK") -and ($r.Ra -match "iceberg OK") -and ($r.Ra -match "iceberg_catalog_lakehouse")
    Kq $dat ($r.Ra -replace "`n", "; ") $r.Ra
}

Chay-Ca -Ma "KN-04" -Nhom "Kết nối & luồng dữ liệu" -Ten "Spark ghi/đọc bảng Iceberg qua REST + MinIO" `
    -MucDich "Đường ghi chính: Airflow (driver) -> Spark worker -> Iceberg REST -> MinIO" `
    -Lenh "spark-submit --master spark://spark-master:7077 kiem_thu_spark.py tao (CREATE + INSERT 3 dòng + đếm)" `
    -MongDoi "SO_DONG=3, MASTER=spark://spark-master:7077, SO_EXECUTOR ≥ 1" -Kiem {
    $r = Chay-Spark "tao"
    $so = ""; $ex = 0
    if ($r.Ra -match "SO_DONG=(\d+)") { $so = $Matches[1] }
    if ($r.Ra -match "SO_EXECUTOR=(\d+)") { $ex = [int]$Matches[1] }
    $dat = ($so -eq "3") -and ($r.Ra -match "MASTER=spark://spark-master:7077") -and ($ex -ge 1)
    Kq $dat "SO_DONG=$so, SO_EXECUTOR=$ex, mã thoát $($r.Ma)" $r.Ra
}

Chay-Ca -Ma "KN-05" -Nhom "Kết nối & luồng dữ liệu" -Ten "File bảng nằm trên MinIO" `
    -MucDich "Dữ liệu (Parquet) và metadata Iceberg thật sự lưu ở bucket lakehouse" `
    -Lenh "mc ls -r local/lakehouse/platform_kiem_thu/" -MongDoi "Có file .parquet trong data/ và *.metadata.json trong metadata/" -Kiem {
    $r = Trong -Container "minio" -Script "$MC_ROOT; $MC ls -r local/lakehouse/platform_kiem_thu/ 2>&1"
    $soParquet = ([regex]::Matches($r.Ra, "\.parquet")).Count
    $soMeta = ([regex]::Matches($r.Ra, "metadata\.json")).Count
    Kq (($soParquet -ge 1) -and ($soMeta -ge 1)) "$soParquet file parquet, $soMeta file metadata.json" $r.Ra
}

Chay-Ca -Ma "KN-06" -Nhom "Kết nối & luồng dữ liệu" -Ten "Trino đọc bảng Spark vừa ghi" `
    -MucDich "Spark và Trino dùng chung 1 catalog (lakehouse trong Spark = iceberg trong Trino)" `
    -Lenh "trino --user hocvien --execute 'SELECT count(*) FROM iceberg.platform_kiem_thu.t'" -MongDoi "3" -Kiem {
    $r = Trino-Sql "hocvien" $MK_HOCVIEN "SELECT count(*) FROM iceberg.platform_kiem_thu.t"
    Kq ($r.Ra.Trim().Trim('"') -eq "3") "count = $($r.Ra.Trim())" $r.Ra
}

Chay-Ca -Ma "KN-07" -Nhom "Kết nối & luồng dữ liệu" -Ten "Trino đọc được nguồn Oracle" `
    -MucDich "Catalog oracle (JDBC tới oracle-db:1521/XEPDB1) hoạt động" `
    -Lenh "trino --user hocvien --execute 'SHOW TABLES FROM oracle.lakehouse'" -MongDoi "Ít nhất 1 bảng nguồn" -Kiem {
    $r = Trino-Sql "hocvien" $MK_HOCVIEN "SHOW TABLES FROM oracle.lakehouse"
    $bang = @($r.Ra -split "`n" | ForEach-Object { $_.Trim().Trim('"') } | Where-Object { $_ })
    Kq (($r.Ma -eq 0) -and ($bang.Count -ge 1)) ("$($bang.Count) bảng: " + ($bang -join ", ")) $r.Ra
}

Chay-Ca -Ma "KN-08" -Nhom "Kết nối & luồng dữ liệu" -Ten "Connection Airflow trino_default dùng được" `
    -MucDich "Platform cấp sẵn lối đọc Trino cho DAG: HTTPS 8443 + CA + airflow_service" `
    -Lenh "python trong airflow-scheduler: trino.dbapi.connect(... từ AIRFLOW_CONN_TRINO_DEFAULT, verify=TRINO_CA_CERT)" `
    -MongDoi "SELECT current_user trả 'airflow_service'" -Kiem {
    $py = @'
import json, os
import trino
c = json.loads(os.environ["AIRFLOW_CONN_TRINO_DEFAULT"])
ket_noi = trino.dbapi.connect(host=c["host"], port=c["port"], user=c["login"], http_scheme="https",
                              auth=trino.auth.BasicAuthentication(c["login"], c["password"]),
                              verify=os.environ["TRINO_CA_CERT"])
cur = ket_noi.cursor()
cur.execute("SELECT current_user")
print("USER=" + cur.fetchone()[0])
'@
    $r = Trong -Container "airflow-scheduler" -Script $py -TrinhChay "python"
    Kq ($r.Ra -match "USER=airflow_service") (($r.Ra -split "`n")[-1]) $r.Ra
}

Chay-Ca -Ma "KN-09" -Nhom "Kết nối & luồng dữ liệu" -Ten "Superset SQL Lab truy vấn qua Trino" `
    -MucDich "Đường người dùng cuối: Superset -> Trino (HTTPS, superset_service) -> Iceberg" `
    -Lenh "API Superset: login -> /api/v1/database -> POST /api/v1/sqllab/execute/ (SELECT count(*) FROM iceberg.platform_kiem_thu.t)" `
    -MongDoi "Có kết nối Trino; SQL Lab trả 3" -Kiem {
    $goc = "http://localhost:8088"
    $dangNhap = @{ username = $ENV_FILE["SUPERSET_ADMIN_USER"]; password = $ENV_FILE["SUPERSET_ADMIN_PASSWORD"]; provider = "db"; refresh = $false } | ConvertTo-Json
    $phien = $null
    $tk = Invoke-RestMethod -Method Post -Uri "$goc/api/v1/security/login" -Body $dangNhap -ContentType "application/json" -SessionVariable phien
    $hdr = @{ Authorization = "Bearer " + $tk.access_token; Referer = $goc }
    $csrf = Invoke-RestMethod -Uri "$goc/api/v1/security/csrf_token/" -Headers $hdr -WebSession $phien
    $hdr["X-CSRFToken"] = $csrf.result
    $ghiChu = ""
    $ds = Invoke-RestMethod -Uri "$goc/api/v1/database/?q=(page_size:100)" -Headers $hdr -WebSession $phien
    $trino = @($ds.result | Where-Object { $_.backend -eq "trino" })
    if ($trino.Count -eq 0) {
        # Bước cài đặt chuẩn (docs/01-cai-dat.md bước 8) chưa làm -> làm bằng script có sẵn
        $dk = Chay-Lenh "python" @("infrastructure/scripts/dang_ky_trino_superset.py", "--env-file", ".env")
        $ghiChu = "Chưa có kết nối, đã chạy dang_ky_trino_superset.py: $($dk.Ra). "
        $ds = Invoke-RestMethod -Uri "$goc/api/v1/database/?q=(page_size:100)" -Headers $hdr -WebSession $phien
        $trino = @($ds.result | Where-Object { $_.backend -eq "trino" })
    }
    if ($trino.Count -eq 0) { return Kq $false ($ghiChu + "Không có database Trino trong Superset") "" }
    $cau = @{ database_id = $trino[0].id; sql = "SELECT count(*) AS so_dong FROM iceberg.platform_kiem_thu.t"; runAsync = $false
              client_id = ("kt" + (Get-Random -Maximum 99999999)); tab = "kiem_thu"; json = $true; schema = $null } | ConvertTo-Json
    $kq = Invoke-RestMethod -Method Post -Uri "$goc/api/v1/sqllab/execute/" -Headers $hdr -WebSession $phien -Body $cau -ContentType "application/json"
    $giaTri = $kq.data[0].so_dong
    Kq ($giaTri -eq 3) ($ghiChu + "Database '$($trino[0].database_name)' (id $($trino[0].id)), SQL Lab: so_dong = $giaTri, trạng thái $($kq.status)") ($kq | ConvertTo-Json -Depth 4)
}

Chay-Ca -Ma "KN-10" -Nhom "Kết nối & luồng dữ liệu" -Ten "Airflow gửi email cảnh báo tới Mailpit" `
    -MucDich "Đường cảnh báo DAG: airflow.utils.email.send_email -> SMTP mailpit:1025 (cấu hình mặc định của compose)" `
    -Lenh "python trong airflow-scheduler, ép SMTP mặc định (mailpit:1025, không TLS) cho riêng tiến trình thử: send_email(...); GET http://localhost:8025/api/v1/messages" `
    -MongDoi "Mailpit có thư đúng tiêu đề; ghi lại SMTP đang cấu hình thật trong .env" -Kiem {
    $tieuDe = $TIEU_DE_KN10
    # SMTP thật đang cấu hình (chỉ đọc tên host/conn, không gửi thử ra ngoài)
    $smtpThat = Trong -Container "airflow-scheduler" -Script 'echo "$AIRFLOW__SMTP__SMTP_HOST:$AIRFLOW__SMTP__SMTP_PORT conn=$AIRFLOW__EMAIL__EMAIL_CONN_ID"'
    $py = "import os`nfrom airflow.utils.email import send_email`nsend_email(to=os.environ['AIRFLOW_ALERT_EMAIL_TO'], subject='$tieuDe', html_content='Thu kiem thu ha tang')`nprint('DA_GUI')`n"
    # Biến AIRFLOW__* đặt bằng -e chỉ có hiệu lực trong tiến trình thử này -> không gửi mail thật ra ngoài
    $epMailpit = @{
        AIRFLOW__SMTP__SMTP_HOST = "mailpit"; AIRFLOW__SMTP__SMTP_PORT = "1025"
        AIRFLOW__SMTP__SMTP_STARTTLS = "False"; AIRFLOW__SMTP__SMTP_SSL = "False"
        AIRFLOW__EMAIL__EMAIL_CONN_ID = "smtp_default"; AIRFLOW__SMTP__SMTP_MAIL_FROM = "airflow@example.com"
    }
    $r = Trong -Container "airflow-scheduler" -Script $py -TrinhChay "python" -Bien $epMailpit
    Start-Sleep -Seconds 2
    $hop = Invoke-RestMethod -Uri "http://localhost:8025/api/v1/messages?limit=50"
    $thu = @($hop.messages | Where-Object { $_.Subject -eq $tieuDe })
    $nguoiNhan = ""
    if ($thu.Count -gt 0) { $nguoiNhan = ($thu[0].To | ForEach-Object { $_.Address }) -join "," }
    $raSach = ($r.Ra -replace "\x1b\[[0-9;]*m", "")
    Kq ($thu.Count -ge 1) "Mailpit nhận $($thu.Count) thư '$tieuDe' gửi tới $nguoiNhan. SMTP đang cấu hình trong .env: $($smtpThat.Ra.Trim())" (($raSach -split "`n" | Select-Object -Last 5) -join "`n")
}

Chay-Ca -Ma "KN-11" -Nhom "Kết nối & luồng dữ liệu" -Ten "Pool Airflow 'spark' = 1 slot" `
    -MucDich "Mọi job Spark chạy lần lượt (worker chỉ 2 core / 2 GB)" `
    -Lenh "airflow pools get spark -o json" -MongDoi "slots = 1" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'airflow pools get spark -o json 2>/dev/null'
    $j = ($r.Ra.Substring($r.Ra.IndexOf("["))) | ConvertFrom-Json
    Kq ([int]$j[0].slots -eq 1) "pool $($j[0].pool): slots = $($j[0].slots)" $r.Ra
}

Chay-Ca -Ma "KN-12" -Nhom "Kết nối & luồng dữ liệu" -Ten "Celery worker Superset nhận lệnh qua Redis" `
    -MucDich "Alerts & Reports chạy được: worker kết nối broker Valkey có mật khẩu" `
    -Lenh "celery -A superset.tasks.celery_app:app inspect ping" -MongDoi "pong từ celery@superset-worker" -Kiem {
    $r = Trong -Container "superset-worker" -Script 'celery -A superset.tasks.celery_app:app inspect ping -d "celery@$HOSTNAME" 2>&1 | tail -n 5' -GioiHanGiay 120
    Kq ($r.Ra -match "pong") (($r.Ra -split "`n" | Where-Object { $_ -match "pong|OK" }) -join "; ") $r.Ra
}


Chay-Ca -Ma "KN-13" -Nhom "Kết nối & luồng dữ liệu" -Ten "Link trong email trỏ đúng giao diện Airflow" `
    -MucDich "Email cảnh báo (alert_email.py) tạo link log từ webserver.base_url; phải là cổng host 8083 của Airflow, không phải 8080 (Spark)" `
    -Lenh "airflow config get-value webserver base_url" -MongDoi "http://localhost:8083" -Kiem {
    $r = Trong -Container "airflow-scheduler" -Script 'airflow config get-value webserver base_url 2>/dev/null'
    $giaTri = ($r.Ra -split "`n" | Select-Object -Last 1).Trim()
    Kq ($giaTri -eq "http://localhost:8083") "base_url = $giaTri" $r.Ra
}


# =================================================================
# E. VẬN HÀNH & KHÔI PHỤC
# =================================================================
Chay-Ca -Ma "VH-01" -Nhom "Vận hành & khôi phục" -Ten "pg-backup có bản sao lưu mới, đủ thành phần" `
    -MucDich "Sao lưu Postgres tự động mỗi 24 h ra ./backups/postgres" `
    -Lenh "Get-ChildItem backups/postgres (thư mục mới nhất, không .partial)" -MongDoi "Bản mới < 36 giờ, có airflow.dump, superset.dump, iceberg_catalog_lakehouse.dump, globals.sql" -Kiem {
    $moiNhat = Get-ChildItem "backups/postgres" -Directory | Where-Object { $_.Name -notlike "*.partial" } | Sort-Object Name | Select-Object -Last 1
    if (-not $moiNhat) { return Kq $false "Không có bản sao lưu nào" "" }
    $file = Get-ChildItem $moiNhat.FullName -File
    $danhSach = ($file | ForEach-Object { "{0,-34} {1,10:N0} byte" -f $_.Name, $_.Length }) -join "`n"
    $tuoiGio = [math]::Round(((Get-Date) - $moiNhat.LastWriteTime).TotalHours, 1)
    $canCo = @("airflow.dump", "superset.dump", "iceberg_catalog_lakehouse.dump", "globals.sql")
    $thieu = @($canCo | Where-Object { -not ($file.Name -contains $_) })
    $tongSo = (Get-ChildItem "backups/postgres" -Directory | Where-Object { $_.Name -notlike "*.partial" }).Count
    Kq (($tuoiGio -lt 36) -and ($thieu.Count -eq 0)) "Bản $($moiNhat.Name), $tuoiGio giờ trước, $($file.Count) file, đang giữ $tongSo bản; thiếu: $($thieu -join ',')" $danhSach
}

Chay-Ca -Ma "VH-02" -Nhom "Vận hành & khôi phục" -Ten "Diễn tập khôi phục catalog Iceberg" `
    -MucDich "Bản dump thật sự khôi phục được (docs/08-sao-luu-khoi-phuc.md §2.2), không đụng DB thật" `
    -Lenh "pg_restore iceberg_catalog_lakehouse.dump -> DB restore_drill; so số bảng theo namespace với DB thật" `
    -MongDoi "pg_restore thành công; số bảng mỗi namespace trong bản khôi phục = bản gốc lúc sao lưu (bảng thử platform_kiem_thu tạo sau sao lưu được loại ra)" -Kiem {
    $moiNhat = Get-ChildItem "backups/postgres" -Directory | Where-Object { $_.Name -notlike "*.partial" } | Sort-Object Name | Select-Object -Last 1
    $cp = Docker @("compose", "cp", (Join-Path $moiNhat.FullName "iceberg_catalog_lakehouse.dump"), "postgres:/tmp/restore.dump")
    if ($cp.Ma -ne 0) { throw "docker compose cp loi: $($cp.Ra)" }
    $script = @'
psql -U "$POSTGRES_USER" -q -c "DROP DATABASE IF EXISTS restore_drill" -c "CREATE DATABASE restore_drill"
pg_restore -U "$POSTGRES_USER" -d restore_drill --no-owner /tmp/restore.dump; echo "RESTORE_EXIT=$?"
SQL="SELECT table_namespace || '=' || count(*) FROM iceberg_tables WHERE table_namespace <> 'platform_kiem_thu' GROUP BY table_namespace ORDER BY 1"
echo "KHOI_PHUC: $(psql -U "$POSTGRES_USER" -d restore_drill -tA -c "$SQL" | tr '\n' ' ')"
echo "DB_THAT:   $(psql -U "$POSTGRES_USER" -d iceberg_catalog_lakehouse -tA -c "$SQL" | tr '\n' ' ')"
psql -U "$POSTGRES_USER" -q -c "DROP DATABASE restore_drill"; rm -f /tmp/restore.dump
'@
    $r = Trong -Container "postgres" -Script $script -GioiHanGiay 300
    $khoiPhuc = ""; $that = ""
    if ($r.Ra -match "KHOI_PHUC: (.*)") { $khoiPhuc = $Matches[1].Trim() }
    if ($r.Ra -match "DB_THAT:\s+(.*)") { $that = $Matches[1].Trim() }
    $dat = ($r.Ra -match "RESTORE_EXIT=0") -and ($khoiPhuc -ne "") -and ($khoiPhuc -eq $that)
    Kq $dat "Bản $($moiNhat.Name): khôi phục [$khoiPhuc] / thật [$that]" $r.Ra
}

Chay-Ca -Ma "VH-03" -Nhom "Vận hành & khôi phục" -Ten "MinIO versioning cứu file bị xoá nhầm" `
    -MucDich "Xoá nhầm file Iceberg vẫn lấy lại được (versioning + ILM giữ bản cũ 7 ngày)" `
    -Lenh "mc pipe -> mc rm -> mc cat (lỗi) -> mc undo -> mc cat; mc version info; mc ilm rule ls" `
    -MongDoi "Sau rm đọc lỗi; sau undo đọc lại đúng nội dung; versioning Enabled; có rule NoncurrentDays=7" -Kiem {
    $script = $MC_ROOT + @'

F=local/lakehouse/_kiem_thu/vh03.txt
echo "noi-dung-vh03" | mc --config-dir /tmp/mc-kt pipe $F >/dev/null
mc --config-dir /tmp/mc-kt rm $F >/dev/null
mc --config-dir /tmp/mc-kt cat $F >/dev/null 2>&1; echo "DOC_SAU_XOA=$?"
mc --config-dir /tmp/mc-kt ls --versions $F
mc --config-dir /tmp/mc-kt undo $F >/dev/null 2>&1; echo "UNDO=$?"
echo "DOC_SAU_UNDO=$(mc --config-dir /tmp/mc-kt cat $F 2>&1)"
echo "VERSIONING=$(mc --config-dir /tmp/mc-kt version info local/lakehouse 2>&1)"
mc --config-dir /tmp/mc-kt ilm rule ls local/lakehouse 2>&1
'@
    $r = Trong -Container "minio" -Script $script
    $dat = ($r.Ra -match "DOC_SAU_XOA=[1-9]") -and ($r.Ra -match "UNDO=0") -and ($r.Ra -match "DOC_SAU_UNDO=noi-dung-vh03") -and
           ($r.Ra -match "(?i)versioning is enabled|Enabled") -and ($r.Ra -match "7")
    $tom = (($r.Ra -split "`n" | Where-Object { $_ -match "^(DOC_SAU|UNDO)" }) -join "; ")
    Kq $dat $tom $r.Ra
}

Chay-Ca -Ma "VH-04" -Nhom "Vận hành & khôi phục" -Ten "Dọn log Airflow cũ" `
    -MucDich "airflow-log-cleanup xoá log > 30 ngày, giữ log mới" `
    -Lenh "tạo old.log (sửa ngày về 40 ngày trước) + new.log; docker compose run --rm airflow-log-cleanup" `
    -MongDoi "old.log bị xoá, new.log còn" -Kiem {
    $tao = Trong -Container "airflow-scheduler" -Script 'mkdir -p /opt/airflow/logs/kiem_thu_vh04 && cd /opt/airflow/logs/kiem_thu_vh04 && echo cu > old.log && echo moi > new.log && touch -d "40 days ago" old.log && ls -l --time-style=+%Y-%m-%d'
    $chay = Docker @("compose", "run", "--rm", "airflow-log-cleanup") 300
    $sau = Trong -Container "airflow-scheduler" -Script 'ls /opt/airflow/logs/kiem_thu_vh04 2>&1; rm -rf /opt/airflow/logs/kiem_thu_vh04'
    $dat = ($chay.Ma -eq 0) -and ($sau.Ra -notmatch "old.log") -and ($sau.Ra -match "new.log")
    Kq $dat ("Còn lại: " + ($sau.Ra -replace "`n", ", ")) ("--- truoc ---`n$($tao.Ra)`n--- cleanup ---`n$($chay.Ra)`n--- sau ---`n$($sau.Ra)")
}

if (-not $BoQuaKhoiDongLai) {
    $ketQuaDung = $null
    Chay-Ca -Ma "VH-05" -Nhom "Vận hành & khôi phục" -Ten "Tắt stack êm (không bị SIGKILL)" `
        -MucDich "docker compose stop: DB và app nhận SIGTERM và tự thoát trong stop_grace_period" `
        -Lenh "docker compose stop; docker inspect --format '{{.State.ExitCode}} {{.State.OOMKilled}}'" `
        -MongDoi "Không container chạy dài nào thoát mã 137 (bị giết); Postgres ghi 'database system is shut down'" -Kiem {
        $batDau = Get-Date
        $dung = Docker @("compose", "stop") 600
        $giayDung = [int]((Get-Date) - $batDau).TotalSeconds
        $dong = @(); $biGiet = @()
        foreach ($ten in $SERVICE_CHAY_DAI) {
            $i = Docker @("inspect", "--format", "{{.State.ExitCode}} {{.State.OOMKilled}}", $ten)
            $dong += "{0,-20} exit={1}" -f $ten, $i.Ra
            if ($i.Ra -match "^137" -or $i.Ra -match "true") { $biGiet += $ten }
        }
        $logPg = Docker @("logs", "--tail", "5", "postgres")
        $pgEm = $logPg.Ra -match "database system is shut down"
        Kq (($biGiet.Count -eq 0) -and $pgEm) "Dừng trong $giayDung s; bị giết: $($biGiet.Count) [$($biGiet -join ', ')]; Postgres tắt êm: $pgEm" (($dong -join "`n") + "`n--- postgres log ---`n" + $logPg.Ra)
    }

    Chay-Ca -Ma "VH-06" -Nhom "Vận hành & khôi phục" -Ten "Bật lại: healthy và dữ liệu còn nguyên" `
        -MucDich "Dữ liệu nằm trên volume, bền qua stop/start; đo thời gian khôi phục dịch vụ" `
        -Lenh "docker compose start; chờ healthy; trino SELECT count(*) FROM iceberg.platform_kiem_thu.t" `
        -MongDoi "15/15 healthy trong < 15 phút; count = 3; thư KN-10 vẫn còn trong Mailpit (volume mailpit_data)" -Kiem {
        $bat = Docker @("compose", "start") 900
        $giay = Cho-Healthy 900
        $r = Trino-Sql "hocvien" $MK_HOCVIEN "SELECT count(*) FROM iceberg.platform_kiem_thu.t"
        $dem = $r.Ra.Trim().Trim('"')
        # Mailpit lưu thư vào volume mailpit_data: thư KN-10 phải còn sau stop/start
        $hop = Invoke-RestMethod -Uri "http://localhost:8025/api/v1/messages?limit=200"
        $conThu = @($hop.messages | Where-Object { $_.Subject -eq $TIEU_DE_KN10 }).Count
        Kq (($giay -ge 0) -and ($dem -eq "3") -and ($conThu -ge 1)) "Healthy sau $giay s (start: mã $($bat.Ma)); count = $dem; thư KN-10 còn trong Mailpit: $conThu" ("--- start ---`n$($bat.Ra)`n--- trino ---`n$($r.Ra)`n--- mailpit ---`ntong thu: $($hop.total), thu KN-10: $conThu")
    }
}

Chay-Ca -Ma "VH-07" -Nhom "Vận hành & khôi phục" -Ten "Dọn sạch dữ liệu thử" `
    -MucDich "Kiểm thử không để rác: bảng thử (PURGE cả file MinIO), object thử, DB tạm" `
    -Lenh "spark DROP TABLE ... PURGE + DROP NAMESPACE; mc rm --versions _kiem_thu/; kiểm lại bằng Trino và mc ls" `
    -MongDoi "Không còn schema platform_kiem_thu, không còn object dưới platform_kiem_thu/ và _kiem_thu/" -Kiem {
    $don = Don-DuLieuThu
    $r1 = Trino-Sql "hocvien" $MK_HOCVIEN "SHOW SCHEMAS FROM iceberg LIKE 'platform_kiem_thu'"
    $r2 = Trong -Container "minio" -Script "$MC_ROOT; echo `"CON_LAI=`$($MC ls -r local/lakehouse/platform_kiem_thu/ 2>/dev/null | wc -l) `$($MC ls -r local/lakehouse/_kiem_thu/ 2>/dev/null | wc -l)`""
    $conSchema = $r1.Ra.Trim() -ne ""
    $dat = (-not $conSchema) -and ($r2.Ra -match "CON_LAI=0 0")
    Kq $dat "Schema còn: $conSchema; object còn (bảng, _kiem_thu): $(($r2.Ra -split '=')[-1])" ($don + "`n--- kiem lai ---`n" + $r1.Ra + "`n" + $r2.Ra)
}


# ---------------------------------------------------------------
# 6. Tổng kết
# ---------------------------------------------------------------
$soDat = @($danhSachCa | Where-Object { $_.ket_qua -eq "DAT" }).Count
$soKhongDat = @($danhSachCa | Where-Object { $_.ket_qua -eq "KHONG DAT" }).Count
$soLoi = @($danhSachCa | Where-Object { $_.ket_qua -eq "LOI DO" }).Count
$thongTin["thoi_diem_ket_thuc"] = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
$thongTin["tong_thoi_gian_phut"] = [math]::Round(((Get-Date) - $gioBatDau).TotalMinutes, 1)

$baoCao = [ordered]@{
    thong_tin = $thongTin
    tong_ket = [ordered]@{ tong = $danhSachCa.Count; dat = $soDat; khong_dat = $soKhongDat; loi_do = $soLoi }
    cac_ca = $danhSachCa
}
$json = Che ($baoCao | ConvertTo-Json -Depth 6)
[System.IO.File]::WriteAllText((Resolve-Path $ThuMucKetQua).Path + "\ket-qua-$nhanGio.json", $json, (New-Object System.Text.UTF8Encoding($false)))

Write-Host ""
Write-Host "TONG KET: $($danhSachCa.Count) ca | DAT $soDat | KHONG DAT $soKhongDat | LOI DO $soLoi" -ForegroundColor Cyan
Write-Host "Ket qua: $fileJson"
Write-Host "Log    : $fileLog"

if ($soKhongDat -gt 0) { exit 1 }
if ($soLoi -gt 0) { exit 2 }
exit 0
