@echo off
setlocal
cd /d "%~dp0"
set "EXIT_CODE=1"

if not exist "venv\Scripts\python.exe" (
    echo No se encontro el entorno virtual del proyecto.
    echo Ejecuta: py -3.14 -m venv venv
    echo Luego: venv\Scripts\python.exe -m pip install -r requirements.txt
    goto finish
)

"venv\Scripts\python.exe" -c "import pandas, openpyxl, dotenv, pyodbc" >nul 2>&1
if errorlevel 1 (
    echo Faltan dependencias o el entorno virtual no es valido.
    echo Ejecuta: venv\Scripts\python.exe -m pip install -r requirements.txt
    goto finish
)

call venv\Scripts\activate.bat
python src\run_full_pipeline.py %*
if errorlevel 1 (
    echo ERROR: fallo el pipeline completo. Revisa el mensaje anterior.
    goto finish
)

echo Python ETL y SQL Server finalizados correctamente.
set "EXIT_CODE=0"

:finish
pause
exit /b %EXIT_CODE%
