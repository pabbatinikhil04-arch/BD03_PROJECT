@echo off
setlocal

echo ============================================================
echo BD-03 PER-KEY COST MODEL AND SELECTOR
echo ============================================================
echo.

wsl.exe bash -lc "cd '/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT' && bash 'BD03_Per_Key_Cost_Model_Selector/run_cost_model.sh'"

if errorlevel 1 (
    echo.
    echo ERROR: Cost-model pipeline failed. Check logs/job/per_key_cost_model_v1.log
    pause
    exit /b 1
)

echo.
echo SUCCESS: Cost-model pipeline completed.
pause
endlocal
