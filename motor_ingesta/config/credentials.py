import os
from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient
from databricks.connect import DatabricksSession


# Carga las variables del archivo .env al entorno de Python
load_dotenv()

def get_spark_session():
    """
    Inicializa una sesión remota de Spark en Databricks.

    Esta función intenta establecer una conexión con un clúster específico de Azure
    Databricks utilizando Databricks Connect. Utiliza una configuración explícita
    que incluye el host, el token y el ID del clúster. Tomadas de las variables de entorno:
    DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_CLUSTER_ID

    Regresa:
        databricks.connect.session.DatabricksSession: Una sesión de Spark conectada
            de forma remota al clúster si tiene éxito; de lo contrario, None.

    Errores:
        Exception: Si la sesión no puede inicializarse, el error se captura y
            se imprime en la consola.
    """
    spark = None
    execution_environment = os.getenv("EXECUTION_ENVIRONMENT")
    if execution_environment == "databricks":
        host = os.getenv("DATABRICKS_HOST")
        token = os.getenv("DATABRICKS_TOKEN")
        cluster_id = os.getenv("DATABRICKS_CLUSTER_ID")
        try:
            # 1. Obtener la sesión correctamente usando configuración explícita
            spark = DatabricksSession.builder \
                .remote(host=host, token=token, cluster_id=cluster_id) \
                .getOrCreate()
            print(f"Inicio DatabricksSession")
        except Exception as e:
            print(f"No se pudo iniciar DatabricksSession: {e}")

    else:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()

    return spark

def get_workspace_client():
    """
    Inicializa el cliente del SDK de Databricks para el espacio de trabajo.

    Este cliente permite interactuar con la API REST de Databricks para gestionar
    objetos del entorno como tareas (jobs), secretos y el sistema de archivos (DBFS).
    Tomadas de las variables de entorno:
    DATABRICKS_HOST, DATABRICKS_TOKEN

    Regresa:
        databricks.sdk.WorkspaceClient: Una instancia del cliente de Databricks
            configurada con el host y el token del proyecto.
    """
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    return WorkspaceClient(host=host, token=token)