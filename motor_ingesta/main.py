from motor_ingesta.config.credentials import get_spark_session
from motor_ingesta.config.config import get_paths, SOURCE_CONFIG
from motor_ingesta.core.lakehouse import LakehouseManager
from motor_ingesta.utils.logger import get_logger

logger = get_logger(__name__)

def main():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("FarmIA").getOrCreate()

    lm = LakehouseManager(spark, "")

    batch_config = {
        "ventas_online": {"format": "parquet"},
        "logistica": {"format": "csv"}
    }

    lm.run_simulation(spark, lm, batch_config)

if __name__ == "__main__":
    main()