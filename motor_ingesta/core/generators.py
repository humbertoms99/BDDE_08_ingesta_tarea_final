import random
from pyspark.sql import Row
import time
from faker import Faker
from faker.providers import BaseProvider

from motor_ingesta.utils.logger import get_logger

logger = get_logger(__name__)

class DataGeneratorProvider(BaseProvider):
    """
    Proveedor personalizado para la librería Faker que genera datos específicos de FarmIA.
    """
    def app_event(self):
        """
        Genera un evento aleatorio de interacción en la aplicación móvil.

        Returns:
            dict: Diccionario con session_id (UUID), acción realizada y timestamp en milisegundos.
        """
        return {
            "session_id": self.generator.uuid4(),
            "action": random.choice(["login", "view_item", "add_to_cart", "checkout"]),
            "timestamp": int(time.time() * 1000)
        }

    def sensor_reading(self):
        """
        Genera una lectura simulada de un sensor de humedad y pH en el campo.

        Returns:
            dict: Diccionario con sensor_id, porcentaje de humedad y nivel de pH.
        """
        return {
            "sensor_id": f"SENSOR_{random.randint(100, 999)}",
            "moisture": round(random.uniform(10.5, 95.0), 2),
            "ph_level": round(random.uniform(4.0, 9.0), 2)
        }

class FarmIAGenerator:
    """
    Encapsula la lógica de generación de datos sintéticos para simulaciones de Spark y Kafka.
    """

    def __init__(self):
        self.fake = Faker()
        self.fake.add_provider(DataGeneratorProvider)

    def get_spark_rows(self, source_type: str):
        """
        Genera una lista de objetos Row de Spark según el tipo de fuente.

        Args:
            source_type (str): Tipo de datos a generar (ventas_online, inventario, etc.).

        Returns:
            list[Row]: Lista de filas con datos aleatorios.
        """
        generators = {
            "ventas_online":    lambda: [Row(order_id=1000 + i, amount=random.uniform(50, 200)) for i in range(10)],
            "inventario":       lambda: [Row(sku=f"SEED-{random.randint(10, 99)}", stock_level=random.randint(500, 5000)) for
                                   i in range(10)],
            "logistica":        lambda: [Row(shipment_id=f"SHIP_{i}", provider="AgroTrans", lead_time=random.randint(2, 7)) for
                                  i in range(10)],
            "meteorologia":     lambda: [Row(forecast_date="2026-04-16", condition=random.choice(["Sunny", "Storm"]),
                                         temperature=round(random.uniform(10.0, 35.0), 1), humidity=random.randint(30, 90)) for i in range(10)]
        }
        # TESTS SCHEMMAS - decomentar alguno para añadir cambios en este dataset
        # humidity=random.randint(30, 90),
        # station_id=f"ST-{random.randint(1, 5)}",
        # is_alert=random.choice([True, False])
        return generators.get(source_type, lambda: [Row(msg="Datos Genéricos")])()

    def generate_kafka_payload(self, topic: str):
        """
        Genera un diccionario compatible con mensajes de Kafka mediante Faker.

        Args:
            topic (str): Nombre del tópico para determinar el esquema del mensaje.

        Returns:
            dict: Payload del mensaje.
        """
        if topic == "eventos_app":
            return self.fake.app_event()
        elif topic == "sensores_iot":
            return self.fake.sensor_reading()
        return {"msg": "Generic data"}
