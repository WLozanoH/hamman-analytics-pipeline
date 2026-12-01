
import os
from pathlib import Path

from dotenv import load_dotenv


# ============================================================
# CONFIGURACIÓN DE RUTAS Y VARIABLES DE ENTORNO
# ============================================================

# Carga las variables definidas en el archivo .env
load_dotenv()

# Define la raíz del proyecto (dos niveles por encima de este archivo)
BASE_DIR = Path(__file__).resolve().parent.parent


# ============================================================
# CONFIGURACIÓN DE ARCHIVOS
# ============================================================

# Obtiene las rutas de entrada y salida desde el archivo .env
FILE_PATH = BASE_DIR / os.getenv("FILE_PATH", "")
OUTPUT_PATH = BASE_DIR / os.getenv("OUTPUT_PATH", "")


# ============================================================
# CONFIGURACIÓN DE SQL SERVER
# ============================================================

# Obtiene los parámetros de conexión desde las variables de entorno
SQL_SERVER = os.getenv("SQL_SERVER")
SQL_DATABASE = os.getenv("SQL_DATABASE")

# Configura el controlador ODBC y las opciones de autenticación
SQL_DRIVER = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")
SQL_TRUST_CERT = os.getenv("SQL_TRUST_CERT", "yes")
SQL_USE_WINDOWS_AUTH = os.getenv("SQL_USE_WINDOWS_AUTH", "yes")

# Credenciales para autenticación mediante usuario y contraseña
SQL_USERNAME = os.getenv("SQL_USERNAME")
SQL_PASSWORD = os.getenv("SQL_PASSWORD")


# ============================================================
# VALIDACIÓN DE ARCHIVO DE ENTRADA
# ============================================================

# Comprueba que el archivo de entrada exista antes de continuar
if not FILE_PATH.is_file():
    raise FileNotFoundError(
        f"No se encontró el archivo de entrada: {FILE_PATH}"
    )
