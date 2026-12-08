# =====================================================================
# DỰNG / BẬT / TẮT STACK THỬ CÔ LẬP (project lakehouse_test)
# =====================================================================
# Stack thử là một bản sao Lakehouse dựng TỪ MỘT COMMIT CỤ THỂ, chạy trong
# thư mục riêng (git worktree), với volume, cổng, tên container, mật khẩu
# và dữ liệu GIẢ riêng. Dùng để kiểm thử mà không đụng stack chính.
#
# Cách dùng (PowerShell, từ thư mục gốc repo chính):
#   .\infrastructure\scripts\stack_thu.ps1 chuan-bi -Commit <ma-commit>   # tạo worktree + .env + dữ liệu + tài khoản Trino
#   .\infrastructure\scripts\stack_thu.ps1 bat                            # build + bật 19 service
#   .\infrastructure\scripts\stack_thu.ps1 tat                            # XOÁ SẠCH stack thử (container + volume)
#   .\infrastructure\scripts\stack_thu.ps1 go-bo                          # gỡ luôn worktree
#
# Trước khi "bat": dừng stack chính để đủ RAM (docker compose stop ở thư mục chính).
# Chi tiết: docs/platform/stack-thu.md
# =====================================================================
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('chuan-bi', 'bat', 'tat', 'go-bo')]
    [string]$Lenh,
    [string]$Commit = 'HEAD',
    [string]$ThuMuc = 'C:\repo\Project_DE_test'
)
# 'Continue': PowerShell 5.1 coi dòng thông báo bình thường của git/docker (in ra stderr) là lỗi nếu đặt 'Stop'.
# Mọi lệnh ngoài đều được kiểm $LASTEXITCODE và dừng bằng throw khi lỗi thật.
$ErrorActionPreference = 'Continue'
$TenProject = 'lakehouse_test'
$RepoChinh = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path

# Gọi docker compose cho stack thử (luôn 2 file + đúng thư mục worktree)
function Invoke-ComposeThu {
    param([string[]]$DoiSo)
    Push-Location $ThuMuc
    try {
        & docker compose -p $TenProject -f docker-compose.yml -f docker-compose.test.yml @DoiSo
        if ($LASTEXITCODE -ne 0) { throw "docker compose $($DoiSo -join ' ') that bai (ma $LASTEXITCODE)" }
    } finally {
        Pop-Location
    }
}

# Sinh chuỗi ngẫu nhiên chỉ gồm chữ số hex (an toàn cho mọi file cấu hình: không có @ : / ? # " \)
# Dài 24 ký tự: Oracle giới hạn mật khẩu 30 ký tự (dài hơn -> ORA-00972, Oracle khởi tạo hỏng
# mà healthcheck vẫn "healthy", và image gvenzl in câu lệnh lỗi KÈM MẬT KHẨU ra docker logs).
function New-MatKhau {
    $bytes = New-Object byte[] 12
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    return ($bytes | ForEach-Object { $_.ToString('x2') }) -join ''
}

function New-FernetKey {
    $bytes = New-Object byte[] 32
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    return [Convert]::ToBase64String($bytes).Replace('+', '-').Replace('/', '_')
}

if ($Lenh -eq 'chuan-bi') {
    # ---- 1. Worktree từ đúng commit bàn giao ----
    if (Test-Path $ThuMuc) { throw "Thu muc $ThuMuc da ton tai. Chay 'tat' va 'go-bo' truoc." }
    git -C $RepoChinh worktree add --detach $ThuMuc $Commit
    if ($LASTEXITCODE -ne 0) { throw 'git worktree add that bai' }
    $maCommit = git -C $ThuMuc rev-parse HEAD
    Write-Host "Worktree: $ThuMuc @ $maCommit"

    # ---- 2. File .env riêng với mật khẩu ngẫu nhiên (không in ra màn hình) ----
    $dong = Get-Content (Join-Path $ThuMuc '.env.example')
    $ketQua = foreach ($d in $dong) {
        if ($d -match '^COMPOSE_PROJECT_NAME=') { "COMPOSE_PROJECT_NAME=$TenProject" }
        elseif ($d -match '^POSTGRES_HOST_PORT=') { 'POSTGRES_HOST_PORT=15432' }
        elseif ($d -match '^AIRFLOW__CORE__FERNET_KEY=') { "AIRFLOW__CORE__FERNET_KEY=$(New-FernetKey)" }
        elseif ($d -match '^([A-Z_]*(PASSWORD|SECRET|KEY)[A-Z_]*)=') { "$($Matches[1])=$(New-MatKhau)" }
        else { $d }
    }
    # Mật khẩu 2 tài khoản Trino còn lại (chỉ stack thử dùng, để tự động hoá bước tạo tài khoản)
    $ketQua += "TRINO_SUPERSET_PASSWORD=$(New-MatKhau)"
    $ketQua += "TRINO_HOCVIEN_PASSWORD=$(New-MatKhau)"
    Set-Content -Path (Join-Path $ThuMuc '.env') -Value $ketQua -Encoding Ascii
    Write-Host '.env stack thu: da sinh (mat khau ngau nhien, khong in ra)'

    # ---- 3. Dữ liệu GIẢ: seed Oracle + CSV đợt 1 (đợt 2 để dành cho bước kiểm tra nạp tăng dần) ----
    $raDuLieu = Join-Path $ThuMuc 'infrastructure\testdata\sinh-ra'
    python (Join-Path $ThuMuc 'infrastructure\testdata\sinh_du_lieu_thu.py') --dot2 --ra $raDuLieu | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'sinh du lieu thu that bai' }
    foreach ($bang in 'customers', 'stores', 'products', 'sales') {
        $dich = Join-Path $ThuMuc "data\$bang"
        New-Item -ItemType Directory -Force $dich | Out-Null
        Copy-Item (Join-Path $raDuLieu "data\$bang\2026-12-01.csv") $dich
    }
    Write-Host "Du lieu thu: $raDuLieu (ky vong o ky_vong.json)"

    # ---- 4. Chứng chỉ + tài khoản Trino riêng của stack thử ----
    $trinoFolder = Join-Path $ThuMuc 'infrastructure\trino'
    $authFolder = Join-Path $trinoFolder '.auth'
    New-Item -ItemType Directory -Force $authFolder | Out-Null
    $authMount = "type=bind,source=$authFolder,target=/work"
    $scriptMount = "type=bind,source=$trinoFolder\init-auth.sh,target=/init-auth.sh,readonly"
    # Không truyền tên tài khoản -> chỉ tạo chứng chỉ, trino.env, password.db rỗng
    docker run --rm --user 1000:1000 --mount $authMount --mount $scriptMount --entrypoint sh httpd:2.4.71 /init-auth.sh
    if ($LASTEXITCODE -ne 0) { throw 'init-auth.sh that bai' }
    $env_ = @{}
    Get-Content (Join-Path $ThuMuc '.env') | Where-Object { $_ -match '^[A-Z_]+=' } | ForEach-Object {
        $ten, $giaTri = $_ -split '=', 2; $env_[$ten] = $giaTri
    }
    $taiKhoan = @{ hocvien = 'TRINO_HOCVIEN_PASSWORD'; superset_service = 'TRINO_SUPERSET_PASSWORD'; airflow_service = 'TRINO_AIRFLOW_PASSWORD' }
    foreach ($ten in $taiKhoan.Keys) {
        # KHÔNG pipe mật khẩu từ PowerShell vào docker: PowerShell 5.1 chèn thêm BOM + "\r\n"
        # vào stdin -> mật khẩu lưu sai, Trino báo 401 Invalid credentials.
        # Cách đúng: đặt biến môi trường MAT_KHAU, "-e MAT_KHAU" chỉ nêu TÊN biến (giá trị không
        # nằm trên dòng lệnh), rồi printf bên trong container đưa vào htpasswd -i.
        $env:MAT_KHAU = $env_[$taiKhoan[$ten]]
        docker run --rm -e MAT_KHAU --user 1000:1000 --mount $authMount httpd:2.4.71 sh -c "printf '%s' `"`$MAT_KHAU`" | htpasswd -i -B -C 10 /work/files/password.db $ten"
        $maThoat = $LASTEXITCODE
        Remove-Item Env:\MAT_KHAU
        if ($maThoat -ne 0) { throw "tao tai khoan Trino $ten that bai" }
    }
    Write-Host 'Xong buoc chuan bi. Tiep theo: dung stack chinh roi chay "stack_thu.ps1 bat".'
}

elseif ($Lenh -eq 'bat') {
    # Chốt an toàn: cấu hình gộp phải mang đúng tên project thử
    Push-Location $ThuMuc
    $ten = (docker compose -f docker-compose.yml -f docker-compose.test.yml config --format json | ConvertFrom-Json).name
    Pop-Location
    if ($ten -ne $TenProject) { throw "Ten project la '$ten', khong phai '$TenProject'. Kiem tra COMPOSE_PROJECT_NAME trong $ThuMuc\.env" }
    Invoke-ComposeThu @('up', '-d', '--build')
    Write-Host 'Stack thu da bat. Cho healthy roi chay:'
    Write-Host "  python infrastructure\scripts\dang_ky_trino_superset.py --env-file .env      (trong $ThuMuc)"
    Write-Host "  python infrastructure\scripts\platform_check.py --project $TenProject --env-file .env"
}

elseif ($Lenh -eq 'tat') {
    Invoke-ComposeThu @('down', '-v', '--remove-orphans')
    Write-Host "Da xoa container + volume cua $TenProject (stack chinh khong bi anh huong)."
}

elseif ($Lenh -eq 'go-bo') {
    git -C $RepoChinh worktree remove --force $ThuMuc
    if (Test-Path $ThuMuc) {
        # git có thể không xoá được file do container Linux tạo ra trên ổ Windows
        # ("Function not implemented") -> xoá bằng PowerShell rồi dọn sổ worktree của git
        Remove-Item -Recurse -Force $ThuMuc
        git -C $RepoChinh worktree prune
    }
    if (Test-Path $ThuMuc) { throw "Khong xoa duoc $ThuMuc" }
    Write-Host "Da go worktree $ThuMuc"
}
