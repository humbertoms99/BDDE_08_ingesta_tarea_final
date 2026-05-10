import random
import time

from confluent_kafka.schema_registry import SchemaRegistryClient
from pyspark.sql import Row, functions as F
### Kafka imports
import json
from confluent_kafka.serialization import SerializationContext, MessageField, StringSerializer
from pyspark.sql.avro.functions import from_avro

from motor_ingesta.config.config import KAFKA_SOURCE_CONFIG, SCHEMA_REGISTRY_CONF
from motor_ingesta.core.generators import FarmIAGenerator
from motor_ingesta.utils.logger import get_logger

logger = get_logger(__name__)

class KafkaManager:
    """
    Orquestador para la integración con Confluent Kafka (Producción e Ingesta).
    """

    def __init__(self, spark, config_path="dbfs:/FileStore/client_properties"):
        """
        Args:
            spark (SparkSession): Sesión activa de Spark.
            config_path (str): Ruta al archivo de configuración de Kafka.
        """
        self.spark = spark
        self.kafka_conf = self._read_config(config_path)
        self.generator = FarmIAGenerator()

    def _read_config(self, path: str) -> dict:
        """
        Lee el archivo de propiedades de Kafka desde DBFS.
        """
        config = {}
        df = self.spark.read.text(path)
        for row in df.collect():
            line = row[0].strip()
            if line and not line.startswith("#") and '=' in line:
                k, v = line.split('=', 1)
                config[k.strip()] = v.strip()
        return config

    @staticmethod
    def _delivery_report(err, msg):
        """
        Informa sobre el éxito o fallo de la entrega del mensaje a Kafka.
        """
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    def produce_simulation_message(self, producer, topic, config, string_serializer, avro_serializer=None):
        """
        Envía un mensaje simulado a un tópico de Kafka.

        Args:
            producer: Productor de Confluent.
            topic (str): Tópico destino.
            config (dict): Configuración del tópico.
            string_serializer: Serializador para la clave.
            avro_serializer: Serializador opcional para Avro.
        """
        try:
            data = self.generator.generate_kafka_payload(topic)
            key = string_serializer(data[config["key_field"]])

            if config["format"] == "json":
                value = json.dumps(data).encode('utf-8')
            else:
                if avro_serializer is None:
                    raise ValueError(f"Se requiere avro_serializer para el tópico {topic}")
                value = avro_serializer(data, SerializationContext(topic, MessageField.VALUE))

            producer.produce(
                topic=topic,
                key=key,
                value=value,
                on_delivery=self._delivery_report
            )
            producer.poll(0)
            return True
        except Exception as e:
            logger.error(f"Error produciendo mensaje en {topic}: {e}")
            return False

    def run_kafka_simulation(self, producer, num_messages: int = 10, string_serializer=StringSerializer('utf_8'),avro_serializer=None):
        """
        Ejecuta la simulación completa de tráfico de mensajes hacia Kafka.

        Args:
            producer: Instancia del productor de Confluent Kafka.
            num_messages (int): Cantidad de mensajes a generar.
            string_serializer: Serializador para las claves de los mensajes.
            avro_serializer: Serializador opcional para Avro.
        """
        topics = list(KAFKA_SOURCE_CONFIG.keys())
        success_count = 0
        logger.info(f"Starting Kafka simulation: {num_messages} messages planned.")

        for _ in range(num_messages):
            topic = random.choice(topics)
            config = KAFKA_SOURCE_CONFIG[topic]

            if self.produce_simulation_message(producer, topic, config, string_serializer, avro_serializer):
                success_count += 1

            time.sleep(random.uniform(0.5, 1.5))

        producer.flush()  # Vacía el buffer antes de terminar
        logger.info(f"Simulation finished. Success rate: {success_count}/{num_messages}")

    def ingest_kafka_to_bronze(self, topic, items, bronze_path):
        """
        Crea un flujo de Spark Streaming para consumir de Kafka y escribir en Delta.

        Args:
            topic (str): Tópico a consumir.
            items (dict): Esquema y formato del tópico.
            bronze_path (str): Ruta destino en Bronze.

        Returns:
            StreamingQuery: Objeto de consulta en streaming.
        """
        options = {
            "kafka.bootstrap.servers": self.kafka_conf["bootstrap.servers"],
            "kafka.security.protocol": self.kafka_conf["security.protocol"],
            "kafka.sasl.mechanism": self.kafka_conf["sasl.mechanisms"],
            "kafka.sasl.jaas.config": f"kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username='{self.kafka_conf['sasl.username']}' password='{self.kafka_conf['sasl.password']}';",
            "subscribe": topic,
            "startingOffsets": "earliest"
        }

        schema_registry_client = SchemaRegistryClient(SCHEMA_REGISTRY_CONF)

        df_raw = self.spark.readStream.format("kafka").options(**options).load()

        if items["format"] == "json":
            df_final = df_raw.withColumn("payload",
                                         F.from_json(F.col("value").cast("string"), items["schema_ddl"])
                                         ).select("payload.*", F.col("timestamp").alias("_kafka_timestamp"))
        elif items["format"] == "avro":
            value_subject = f"{topic}-value"
            value_schema = schema_registry_client.get_latest_version(value_subject).schema.schema_str

            # 2. Skip the first 5 bytes (Magic Byte + Schema ID) and decode
            df_final = (df_raw
                        .withColumn("payload",
                                    from_avro(F.expr("substring(value, 6, length(value)-5)"), value_schema))
                        .withColumn("_ingestion_timestamp", F.current_timestamp())
                        .select("payload.*", "_ingestion_timestamp", F.col("timestamp").alias("_kafka_timestamp"))
            )

        target_path = f"{bronze_path}/{topic}"
        return (df_final.writeStream
                .format("delta")
                .option("mergeSchema", "true")
                .option("checkpointLocation", f"{target_path}/_checkpoint")
                .trigger(processingTime="60 seconds")
                .start(target_path)
        )


