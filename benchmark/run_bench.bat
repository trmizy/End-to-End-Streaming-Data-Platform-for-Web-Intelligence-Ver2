@echo off
setlocal

REM ── Cấu hình ──────────────────────────────────────────────────
set MINIO_ENDPOINT=100.74.195.110:30900
set MINIO_ACCESS_KEY=minioadmin
set MINIO_SECRET_KEY=Bigdata@MinIO2025
set MINIO_BUCKET=binance
set DATA_ROOT=d:\HK2_2025-2026\DLL\Project\DATA_SPLIT
set WORKERS=4
set RUNS=5

REM ── Đường dẫn script ──────────────────────────────────────────
set SCRIPT_DIR=%~dp0
cd /d %SCRIPT_DIR%\..

REM ── Bước 1: Test kết nối MinIO ────────────────────────────────
echo.
echo [1/2] Kiem tra ket noi MinIO %MINIO_ENDPOINT% ...
python -c "
import boto3, sys
from botocore.config import Config
try:
    s3 = boto3.client('s3', endpoint_url='http://%MINIO_ENDPOINT%',
        aws_access_key_id='%MINIO_ACCESS_KEY%',
        aws_secret_access_key='%MINIO_SECRET_KEY%',
        config=Config(signature_version='s3v4', connect_timeout=5, read_timeout=10))
    buckets = [b['Name'] for b in s3.list_buckets()['Buckets']]
    print('  OK - Buckets:', buckets)
except Exception as e:
    print('  FAILED:', e)
    sys.exit(1)
"
if errorlevel 1 (
    echo.
    echo [ERROR] Khong ket noi duoc MinIO. Kiem tra lai endpoint va workers.
    pause
    exit /b 1
)

REM ── Bước 2: Chạy benchmark ────────────────────────────────────
echo.
echo [2/2] Bat dau benchmark: %RUNS% runs x 5 datasets, workers=%WORKERS%
echo.

python benchmark\bench_upload.py ^
    --data-root "%DATA_ROOT%" ^
    --runs %RUNS% ^
    --workers %WORKERS% ^
    --clean

echo.
echo [DONE] Xem ket qua tai: benchmark\results\upload_summary.csv
pause
