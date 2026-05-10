import logging
import sys

# Configuración centralizada del logging
# logging.basicConfig(
#     level=logging.INFO,
#     format='%(asctime)s - %(levelname)s - %(message)s'
# )

def get_logger(name):
    """
    Retorna una instancia de logger configurada para el módulo que la solicita.
    """
    logger = logging.getLogger(name)

    # Evitamos duplicar handlers si se llama varias veces a get_logger
    if not logger.handlers:
        # Forzamos el nivel a INFO para este logger específico
        logger.setLevel(logging.INFO)

        # Creamos un handler para la salida estándar (consola)
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)

        logger.addHandler(handler)

        # Opcional: Evitar que los logs se dupliquen si el root logger ya tiene handlers
        logger.propagate = False

    return logger

# Puedes añadir aquí otras utilidades genéricas
def format_path(base, suffix):
    return f"{base}/{suffix}".replace("//", "/")