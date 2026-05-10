import uuid
import random
from pyspark.sql import Row, functions as F
from motor_ingesta.core.generators import FarmIAGenerator
from motor_ingesta.utils.logger import get_logger

logger = get_logger(__name__)

class LakehouseManager:
    """
    Gestiona el ciclo de vida de los datos en el Data Lake, desde Landing hasta Bronze.
    """

    def __init__(self, spark, base_path: str):
        """
        Args:
            spark (SparkSession): Sesión activa de Spark.
            base_path (str): Ruta raíz del almacenamiento (Landing).
        """
        self.spark = spark
        self.base_path = base_path
        self.generator = FarmIAGenerator()

    def persist_to_landing(self, source: str, file_format: str) -> bool:
        """
        Genera datos y los escribe físicamente en la zona Landing.

        Args:
            source (str): Nombre de la fuente de datos.
            file_format (str): Formato de salida (csv, json, parquet, avro).

        Returns:
            bool: True si la operación fue exitosa.
        """
        try:
            data = self.generator.get_spark_rows(source)
            df = self.spark.createDataFrame(data)
            batch_id = uuid.uuid4().hex[:6]
            target_path = f"{self.base_path}/{source}/batch_{batch_id}"

            writer = df.write.mode("overwrite")
            if file_format == "csv":
                writer.option("header", "true").csv(target_path)
            elif file_format == "avro":
                writer.format("avro").save(target_path)
            else:
                writer.format(file_format).save(target_path)

            logger.info(f"Persistencia exitosa: {source} en {target_path}")
            return True
        except Exception as e:
            logger.error(f"Error en persistencia: {e}")
            return False

    def run_simulation(self, source_config: dict, num_ingestions: int = 4):
        """
        Ejecuta la simulación completa de ingesta de datos para FarmIA.
        Coordina el flujo seleccionando fuentes aleatorias y persistiendo en Landing.

        Args:
            source_config (dict): Configuración de las fuentes y sus formatos.
            num_ingestions (int): Cantidad de ciclos de ingesta a realizar.
        """
        sources = list(source_config.keys())
        success_count = 0

        logger.info(f"Iniciando simulación: {num_ingestions} tareas planificadas.")

        for _ in range(num_ingestions):
            source = random.choice(sources)
            file_format = source_config[source]["format"]

            # Llamamos al método interno de la propia clase
            if self.persist_to_landing(source, file_format):
                success_count += 1

        logger.info(f"Simulación finalizada. Tasa de éxito: {success_count}/{num_ingestions}")

    def ingest_to_bronze(self, source_name, file_format, partition_cols, bronze_path):
        """
        Configura el flujo de Auto Loader desde Landing hacia Bronze Delta.

        Args:
            source_name (str): Nombre de la fuente.
            file_format (str): Formato de origen.
            partition_cols (list): Columnas de partición.
            bronze_path (str): Ruta de destino Bronze.

        Returns:
            StreamingQuery: Objeto de consulta en streaming.
        """
        source_path = f"{self.base_path}/{source_name}/*"
        target_path = f"{bronze_path}/{source_name}"
        checkpoint_path = f"{target_path}/_checkpoints"

        # Aplicamos la instrucción de retorno específica
        df_with_flight_time = (self.spark.readStream
                               .format("cloudFiles")
                               .option("cloudFiles.format", file_format)
                               .option("cloudFiles.schemaLocation", checkpoint_path)
                               .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                               .option("cloudFiles.inferColumnTypes", "true")
                               .option("cloudFiles.includeExistingFiles", "true")
                               .load(source_path)
                               .withColumn("_ingestion_timestamp", F.current_timestamp())
                               .withColumn("_source_file", F.input_file_name()))

        return (df_with_flight_time.writeStream
                .format("delta")
                .option("checkpointLocation", checkpoint_path)
                .option("mergeSchema", "true")
                .partitionBy(partition_cols)
                .trigger(availableNow=True)
                .start(target_path))