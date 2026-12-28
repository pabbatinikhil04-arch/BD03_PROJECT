@echo off
setlocal
cd /d "%~dp0.."
"%SystemRoot%\System32\wsl.exe" bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash BD03_Sampled_Key_Strategy_Benchmark/run_sampled_benchmark.sh"
if errorlevel 1 (
  echo.
  echo SAMPLED-KEY BENCHMARK FAILED. Read the error above.
  pause
  exit /b 1
)
echo.
echo SAMPLED-KEY BENCHMARK COMPLETED.
pause
