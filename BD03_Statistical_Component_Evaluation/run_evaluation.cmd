@echo off
setlocal
cd /d "%~dp0\.."
echo ============================================================
echo BD-03 STATISTICAL + COMPONENT EVALUATION
echo ============================================================
"%SystemRoot%\System32\wsl.exe" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Statistical_Component_Evaluation/run_evaluation.sh"
if errorlevel 1 (
  echo.
  echo EVALUATION FAILED. Read the error above.
  pause
  exit /b 1
)
echo.
echo SUCCESS: Statistical evaluation completed.
pause
