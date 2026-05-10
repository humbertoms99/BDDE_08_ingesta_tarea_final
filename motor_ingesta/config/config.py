import os
from dotenv import load_dotenv

# Asegúrate de cargar el .env
load_dotenv()

def get_paths(account_name):
    base_url = f"abfss://{{container}}@{account_name}.dfs.core.windows.net"
    return {
        "landing": base_url.format(container="landing"),
        "lakehouse": base_url.format(container="lakehouse"),
        "raw": f"{base_url.format(container='lakehouse')}/raw",
        "bronze": f"{base_url.format(container='lakehouse')}/bronze"
    }

# Configuración de las fuentes de datos
SOURCE_CONFIG = {
    "ventas_online": {"format": "parquet", "cols": ["order_id", "amount"]},
    "inventario": {"format": "csv", "cols": ["sku", "stock_level"]},
    "logistica": {"format": "parquet", "cols": ["shipment_id", "lead_time"]},
    "meteorologia": {"format": "json", "cols": ["forecast_date", "condition", "temperature", "humidity"]}
}

# Configuración de tópicos para la simulación y lectura
KAFKA_SOURCE_CONFIG = {
    "eventos_app": {
        "format": "json",
        "key_field": "session_id",
        "schema_ddl": "session_id STRING, action STRING, user_id STRING",
        "topic_name": "eventos_app"
    },
    "sensores_iot": {
        "format": "avro",
        "key_field": "sensor_id",
        "topic_name": "sensores_iot"
    }
}

# Configuración de Schema Registry
SCHEMA_REGISTRY_CONF = {
    'url': os.getenv("SCHEMA_REGISTRY_URL"),
    'basic.auth.user.info': os.getenv("SCHEMA_REGISTRY_AUTH")
}