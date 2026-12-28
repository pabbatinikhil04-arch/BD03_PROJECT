@echo off
setlocal
cd /d "%~dp0.."
"%SystemRoot%\System32\wsl.exe" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Oracle_Sampled_HeavyKey_Analysis/run_analysis.sh"
if errorlevel 1 (
  echo.
  echo ORACLE VS SAMPLED ANALYSIS FAILED.
  pause
  exit /b 1
)
echo.
echo ORACLE VS SAMPLED ANALYSIS COMPLETED.
pause
