@echo off
setlocal
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
if not exist "%SystemRoot%\System32\wsl.exe" (
  echo ERROR: WSL executable not found at %SystemRoot%\System32\wsl.exe
  exit /b 1
)
"%SystemRoot%\System32\wsl.exe" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Oracle_Sampled_Strategy_Comparison/run_comparison.sh"
if errorlevel 1 (
  echo COMPARISON FAILED. Read the error above.
  exit /b 1
)
echo.
echo COMPARISON SUCCEEDED.
pause
