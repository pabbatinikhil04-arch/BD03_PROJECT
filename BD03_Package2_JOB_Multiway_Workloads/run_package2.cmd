@echo off
setlocal
cd /d "%~dp0\.."
set "WSL_EXE=%SystemRoot%\System32\wsl.exe"
if not exist "%WSL_EXE%" (
  echo ERROR: WSL executable not found at %WSL_EXE%
  pause
  exit /b 2
)
"%WSL_EXE%" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Package2_JOB_Multiway_Workloads/run_package2.sh"
if errorlevel 1 (
  echo JOB workload pipeline failed. Read logs/job/package2_job_workloads.log
  pause
  exit /b 1
)
echo JOB workload pipeline completed.
pause
