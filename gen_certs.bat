@echo off
REM ============================================================================
REM gen_certs.bat  —  Generate TLS Certificate on Windows
REM ============================================================================
REM Applications Required:
REM   Option A: Git for Windows (includes OpenSSL) — https://git-scm.com/download/win
REM   Option B: Win64 OpenSSL Light — https://slproweb.com/products/Win32OpenSSL.html
REM
REM How to run:
REM   Double-click gen_certs.bat   OR   run it from Command Prompt inside the
REM   weathercore folder.
REM ============================================================================

echo.
echo  WeatherCore — TLS Certificate Generator (Windows)
echo  ==================================================
echo.

REM ── Check if openssl is available ──────────────────────────────────────────
where openssl >nul 2>&1
if %ERRORLEVEL% NEQ 0 (
    echo  [ERROR] openssl.exe not found in PATH.
    echo.
    echo  Please install one of the following:
    echo    Option A ^(Recommended^): Git for Windows
    echo      https://git-scm.com/download/win
    echo      After install, run this .bat from "Git Bash" or add Git\usr\bin to PATH.
    echo.
    echo    Option B: Win64 OpenSSL Light
    echo      https://slproweb.com/products/Win32OpenSSL.html
    echo      After install, add C:\Program Files\OpenSSL-Win64\bin to PATH.
    echo.
    pause
    exit /b 1
)

echo  [OK] OpenSSL found:
openssl version
echo.

REM ── Create certs folder if it doesn't exist ────────────────────────────────
if not exist "certs" mkdir certs

REM ── Generate certificate ───────────────────────────────────────────────────
echo  Generating RSA-4096 self-signed certificate...
echo  (Valid for 365 days, for localhost)
echo.

openssl req -x509 -newkey rsa:4096 ^
  -keyout certs\server.key ^
  -out    certs\server.crt ^
  -days   365 ^
  -nodes ^
  -subj "/C=IN/ST=Karnataka/L=Udupi/O=WeatherCore/CN=localhost" ^
  -addext "subjectAltName=IP:127.0.0.1,DNS:localhost"

if %ERRORLEVEL% NEQ 0 (
    echo.
    echo  [ERROR] Certificate generation failed.
    echo  If -addext is not supported by your OpenSSL version, try the
    echo  alternative command below in Command Prompt:
    echo.
    echo  openssl req -x509 -newkey rsa:4096 -keyout certs\server.key -out certs\server.crt -days 365 -nodes -subj "/CN=localhost"
    echo.
    pause
    exit /b 1
)

echo.
echo  ============================================================
echo   Certificates generated successfully:
echo     certs\server.crt
echo     certs\server.key
echo  ============================================================
echo.
echo  NOTE: This is a self-signed certificate.
echo  Your browser will show a security warning — that is normal
echo  for local development. Click "Advanced" then "Proceed".
echo.
echo  For WSS (secure WebSocket), change frontend\index.html:
echo    const WS_URL = "wss://localhost:8765";
echo.
pause
