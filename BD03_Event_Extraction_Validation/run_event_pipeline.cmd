@echo off
setlocal
set "PROJECT_WSL=/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"

echo ============================================================
echo BD-03 Event Extraction and Validation
echo ============================================================
echo.
where wsl.exe >nul 2>nul
if errorlevel 1 (
  echo ERROR: WSL was not found. Open Ubuntu 22.04 manually and run run_event_pipeline.sh.
  exit /b 2
)

wsl.exe bash -lc "cd '%PROJECT_WSL%' && bash 'BD03_Event_Extraction_Validation/run_event_pipeline.sh'"
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" (
  echo.
  echo Pipeline reported an error. Read the WSL output above and fix the reported input or validation issue.
  exit /b %RC%
)
echo.
echo Pipeline completed successfully.
endlocal
