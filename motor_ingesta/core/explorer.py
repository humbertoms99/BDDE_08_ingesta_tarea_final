from pyspark.sql import functions as F
from pyspark.sql.window import Window
import pandas as pd

from motor_ingesta.utils.logger import get_logger

logger = get_logger(__name__)

class DataExplorer:
    """
    Provee herramientas de auditoría y visualización de archivos en el Lakehouse.
    """

    def __init__(self, spark):
        self.spark = spark

    def list_files(self, base_path: str) -> pd.DataFrame:
        """
        Escanea el directorio Landing y extrae metadatos de los archivos encontrados.

        Args:
            base_path (str): Ruta a explorar.

        Returns:
            pd.DataFrame: Resumen de archivos, fuentes y lotes.
        """
        try:
            df_files = self.spark.read.format("text").load(f"{base_path}/**/*") \
                .select(F.input_file_name().alias("full_path")) \
                .distinct()

            formatted_df = df_files.withColumn("parts", F.split(F.col("full_path"), "/")) \
                .withColumn("source", F.col("parts").getItem(3)) \
                .withColumn("batch", F.col("parts").getItem(4)) \
                .select("source", "batch", "full_path")

            return formatted_df.toPandas()
        except Exception as e:
            logger.error(f"Error listando archivos: {e}")
            return pd.DataFrame()

    def get_bronze_summary(self, bronze_base_path: str) -> pd.DataFrame:
        """
        Analiza las tablas Delta en Bronze para obtener una muestra de metadatos.

        Args:
            bronze_base_path (str): Ruta raíz de Bronze.

        Returns:
            pd.DataFrame: Resumen de auditoría (timestamps y rutas de origen).
        """
        try:
            df_paths = self.spark.read.format("delta").load(bronze_base_path) \
                .select(F.input_file_name().alias("full_path"), "_ingestion_timestamp", "_source_file")

            window_spec = Window.partitionBy("_source_file").orderBy("_ingestion_timestamp")

            # Mantenemos el nombre de variable solicitado
            df_with_flight_time = df_paths.withColumn("row_num", F.row_number().over(window_spec)) \
                .filter(F.col("row_num") <= 2) \
                .drop("row_num")

            return df_with_flight_time.toPandas()
        except Exception as e:
            logger.error(f"Error en metadatos Bronze: {e}")
            return pd.DataFrame()
