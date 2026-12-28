@echo off
setlocal
wsl bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Selector_Diagnostics/run_diagnostics.sh"
if errorlevel 1 (
  echo.
  echo DIAGNOSTICS FAILED. Read the error above.
  pause
  exit /b 1
)
echo.
echo SUCCESS: selector diagnostics completed.
pause
