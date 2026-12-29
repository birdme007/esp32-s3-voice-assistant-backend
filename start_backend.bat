@echo off
chcp 65001 >nul
cd /d D:\temp\httpd

rem Fall back: read ASR_API_KEY from registry if env not set (do not hardcode key here)
if not defined ASR_API_KEY (
    for /f "tokens=2,*" %%a in ('reg query "HKCU\Environment" /v ASR_API_KEY 2^>nul') do set "ASR_API_KEY=%%b"
)

rem Fall back: read DEEPSEEK_API_KEY from registry if env not set
if not defined DEEPSEEK_API_KEY (
    for /f "tokens=2,*" %%a in ('reg query "HKCU\Environment" /v DEEPSEEK_API_KEY 2^>nul') do set "DEEPSEEK_API_KEY=%%b"
)

py backend_full_loop.py
pause
