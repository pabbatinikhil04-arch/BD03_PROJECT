@echo off
setlocal
cd /d "%~dp0.."
echo ========== BD-03 COST TERM ABLATION ==========
"%SystemRoot%\System32\wsl.exe" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Cost_Term_Ablation/run_ablation.sh"
if errorlevel 1 (
  echo.
  echo COST TERM ABLATION FAILED. Read the error above.
) else (
  echo.
  echo COST TERM ABLATION COMPLETED.
)
pause
endlocal
