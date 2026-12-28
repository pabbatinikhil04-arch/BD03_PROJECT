@echo off
setlocal
"%SystemRoot%\System32\wsl.exe" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Package1_Cost_Model_Completion/run_package1.sh"
if errorlevel 1 (
  echo PACKAGE 1 FAILED. Read the WSL error above.
  pause
  exit /b 1
)
echo PACKAGE 1 COMPLETED.
pause
endlocal
