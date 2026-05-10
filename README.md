# Motor de Ingesta FarmIA

El objetivo de esta carpeta es facilitar el desarrollo y la ejecución del motor de ingesta de FarmIA, cubriendo tanto procesos de carga por lotes (Batch) como flujos de datos en tiempo real (Streaming).

## Diseño de la arquitectura del data lakehouse

![til](./assets/arquitectura_medallion.png)

### Origenes de datos

En el siguiente diagrama se muestran los siguientes diagramas de origen:

- **logistica**:  Carga Batch en formato Parquet. Contiene la definición de envíos y tiempos de entrega (```shipment_id```, ```lead_time```).
- **meteorologia**: Carga Batch en formato JSON. Incluye predicciones climáticas y estado del tiempo (```forecast_date```, ```condition```, ```temperature```).
- **ventas_online**: Carga Batch en formato Parquet. Registra las transacciones comerciales (```order_id```, ```amount```).
- **inventario**: Carga Batch en formato CSV. Define los niveles de stock actuales por cada ```sku```.
- **sensores_iot**: Flujo en Streaming vía Kafka (Avro). Proporciona lecturas de humedad y niveles de pH en tiempo real.
- **eventos_app**: Flujo en Streaming vía Kafka (JSON). Captura la actividad del usuario (login, vistas, carritos).

### Capa Silver

En esta fase, a todos los DataFrames se les ha aplicado una limpieza de datos (estandarización de tipos, manejo de nulos y deduplicación). Y se generan las siguientes tablas de integración a partir de las limpiadas (```_cleaned```):

- **logistica_meoteorolia**: Unión de ```logistica_cleaned``` y ```meteorologia_cleaned```. Este DataFrame correlaciona los tiempos de transporte con las condiciones climáticas para analizar retrasos logísticos por causas ambientales.
- **sensores_inventario**: Unión de ```inventario_cleaned``` y ```sensores_iot_cleaned```. Este DataFrame vincula el stock físico con la humedad y el pH del entorno, permitiendo monitorizar la calidad de los productos almacenados.
- **app_funnel**: Transformación basada en ```eventos_app_cleaned```. Este DataFrame organiza los eventos de la aplicación en una secuencia lógica para entender el comportamiento del usuario antes de la conversión.

### Capa Gold

- **supply_risk**: Unión de ```logistica_meteorologia``` y ```sensores_inventario```. Este DataFrame identifica productos en riesgo crítico, combinando alertas de condiciones de almacenamiento inadecuadas con posibles retrasos en el reabastecimiento por clima.
- **app_ventas**: Unión de ```ventas_online_cleaned``` y ```app_funnel```. Este DataFrame cruza las ventas finales con la navegación previa del usuario, permitiendo medir la efectividad de la aplicación en la generación de ingresos.

## Implementación del Motor de Ingesta 

### 1. Organización

La carpeta se organiza en los siguientes directorios:

motor_ingesta/ \
├── core/                 # Lógica principal del motor (Clases) \
│   ├── __init__.py       # Convierte la carpeta en un paquete \
│   ├── generators.py     # Clase FarmIAGenerator y proveedores \
│   ├── lakehouse.py      # Clase LakehouseManager
│   ├── explorer.py       # Clase DataExplorer
│   └── kafka_manager.py  # Clase KafkaManager
├── config/               # Configuraciones y constantes
│   ├── __init__.py
│   ├── settings.py       # KAFKA_SOURCE_CONFIG y rutas base
│   └── credentials.py    # Sesión de Spark y accesos
├── utils/                # Herramientas transversales
│   ├── __init__.py
│   └── logger.py         # Configuración del logging
├── resources/            # Archivos no Python (esquemas JSON, SQL, etc.)
├── main.py               # Orquestador / Punto de entrada único
└── requirements.txt      # Librerías necesarias (pyspark, faker, etc.)


- **motor_ingesta**: contiene los módulos principales del motor (configuración, credentials y utils).
- **dist**: almacena el paquete distribuido (`.whl`) para la instalación de la librería en el clúster.
- **notebooks**: scripts de Databricks para las pruebas de ingesta Batch (`test_batch_ingestion_2.ipynb`) y Streaming (`test_streaming_ingestion.ipynb`).

## 2. Integración de Datos Batch

A continuación, se detalla el proceso de ejecución paso a paso basado en el notebook de pruebas ```test_batch_ingestion.ipynb```.

### 2.1 Preparación del Entorno

Antes de iniciar, el motor se distribuye como una librería de Python (```.whl```). Es necesario instalarla en el cluster para disponibilizar los módulos de configuración y lógica core.

```python
!pip install --force-reinstall ../dist/ingesta_tarea-0.1.0-py3-none-any.whl
```

### 2.2 Inicialización y Configuración de Rutas

El motor utiliza un módulo centralizado de configuración para evitar el uso de rutas estáticas (hardcoding). Se inicializa la sesión de Spark y se recuperan las rutas base del Data Lake.

```python
from motor_ingesta.config.config import get_paths, SOURCE_CONFIG
from motor_ingesta.config.credentials import get_spark_session

spark = get_spark_session()
paths = get_paths(spark.conf.get("adls.account.name"))
```

### 2.3. Simulación de Datos en Landing

Para validar el motor, se utiliza la clase ```LakehouseManager``` para generar datasets de origen (Ventas, Meteorología, etc.) a la capa de landing.

```python
from motor_ingesta.core.lakehouse import LakehouseManager

lm = LakehouseManager(spark, paths["landing"])
lm.run_simulation(SOURCE_CONFIG, num_ingestions=5)
```

Pintando en la shell los siguientes logs:

```shell
2026-05-09 18:25:47,421 - motor_ingesta.core.lakehouse - INFO - Iniciando simulación: 5 tareas planificadas.
2026-05-09 18:25:48,492 - motor_ingesta.core.lakehouse - INFO - Persistencia exitosa: meteorologia en abfss://landing@masterhms001sta.dfs.core.windows.net/meteorologia/batch_c1ba26
2026-05-09 18:25:49,635 - motor_ingesta.core.lakehouse - INFO - Persistencia exitosa: inventario en abfss://landing@masterhms001sta.dfs.core.windows.net/inventario/batch_dd7e81
2026-05-09 18:25:50,767 - motor_ingesta.core.lakehouse - INFO - Persistencia exitosa: ventas_online en abfss://landing@masterhms001sta.dfs.core.windows.net/ventas_online/batch_d024dd
2026-05-09 18:25:51,737 - motor_ingesta.core.lakehouse - INFO - Persistencia exitosa: inventario en abfss://landing@masterhms001sta.dfs.core.windows.net/inventario/batch_2b46c3
2026-05-09 18:25:52,665 - motor_ingesta.core.lakehouse - INFO - Persistencia exitosa: ventas_online en abfss://landing@masterhms001sta.dfs.core.windows.net/ventas_online/batch_82d3f3
2026-05-09 18:25:52,667 - motor_ingesta.core.lakehouse - INFO - Simulación finalizada. Tasa de éxito: 5/5
```

Y cargado datos en la capa landing:

![til](./assets/landing_datasets.jpg)

### 2.4 Ejecución de la Ingesta Batch (Landing a Bronze)

El proceso principal utiliza **Autoloader** para mover los datos. En este ejemplo, se procesa el dataset de ```meteorologia```, aplicando particionado por la columna ```condition```.

```python
source_name = "meteorologia"
format = "json"
partition_cols = "condition"

lm.ingest_to_bronze(source_name, format, partition_cols, paths["bronze"])
```

Podemos revisar los datos ingestados en el contenedor lakehouse capa bronze:

![til](./assets/lakehouse_meteorologia.jpg)

En la anterior imagen podemos observar que los datos se almacenan en formato ```delta```, y que estan particionados por el campo ```condition```.

### 2.5 Validación de Datos y Metadatos en Bronze

Tras la ingesta, se utiliza el ```DataExplorer``` para verificar que los datos se han persistido en formato Delta y que contienen las columnas de auditoría requeridas.

```python
from motor_ingesta.core.explorer import DataExplorer

de = DataExplorer(spark)
result_df = de.get_bronze_summary(f"{paths['bronze']}/meteorologia")
display(result_df)
```

En el resultado en cosola se pueden observar los metadatos añadidos (```_ingestion_timestamp```, ```_source_file```):

![til](./assets/console_metadata.jpg)

### 2.6 Pruebas de Evolución de Esquema

Una funcionalidad crítica es la evolución del esquema. El motor permite añadir nuevos campos en el origen y propagarlos automáticamente a la capa Bronze.

1. Simulación de cambio: Se añade un campo extra en los archivos de origen.
2. Re-ejecución: Se lanza de nuevo el proceso de ingesta.
3. Resultado: La tabla Delta actualiza su esquema sin interrumpir el servicio.

```python
spark.read.format("delta").load(f"{paths['bronze']}/meteorologia").printSchema()
```

Schema inicial:
![til](./assets/schema_v2.jpg)

Schema despues de la prueba:
![til](./assets/schema_v3.jpg)

## 3. Integración de Datos en Streaming

Esta sección documenta la capacidad del motor de ingesta para capturar eventos en tiempo real desde un clúster de Confluent Kafka y persistirlos de forma incremental en la capa Bronze del Data Lakehouse.

### 3.1 Configuración de Conectividad

El motor inicia estableciendo la conexión con el clúster de Kafka (en este caso, Confluent Cloud). Se cargan las credenciales y configuraciones de seguridad del fichero ```client_properties``` cargadas en FileStore.

```python
from motor_ingesta.core.kafka_manager import KafkaManager

# Inicializamos el gestor de Kafka y verificamos la conectividad
km = KafkaManager(spark)
conf = km.kafka_conf
print(conf)
```

### 3.2 Validación de Tópicos Disponibles

Utilizamos el ```AdminClient``` para inspeccionar los tópicos existentes en el clúster y asegurar que el motor tiene acceso a las fuentes de datos configuradas, como ```eventos_app``` y ```sensores_iot```.

```python
from confluent_kafka.admin import AdminClient

admin_client = AdminClient(conf)
topic_list = admin_client.list_topics().topics
print(topic_list)
```

Que muestra los siguientes topics:

![til](./assets/topics_kafka.jpg)

### 3.3 Simulación e Inyección de Eventos

Para validar la ingesta, el motor incluye una funcionalidad de simulación que inyecta mensajes en el clúster. Se utilizan serializadores específicos (```StringSerializer``` y ```AvroSerializer```).

```python
# Inyección de 5 mensajes de prueba para validar el flujo
km.run_kafka_simulation(producer, 5, string_serializer, avro_serializer)
```

Muestra los siguientes logs:

```shell
2026-05-10 12:36:23,259 - motor_ingesta.core.kafka_manager - INFO - Starting Kafka simulation: 5 messages planned.
2026-05-10 12:36:24,489 - motor_ingesta.core.kafka_manager - INFO - Message delivered to eventos_app [0]
2026-05-10 12:36:25,486 - motor_ingesta.core.kafka_manager - INFO - Message delivered to eventos_app [0]
2026-05-10 12:36:27,164 - motor_ingesta.core.kafka_manager - INFO - Message delivered to eventos_app [1]
2026-05-10 12:36:27,843 - motor_ingesta.core.kafka_manager - INFO - Message delivered to sensores_iot [0]
2026-05-10 12:36:29,150 - motor_ingesta.core.kafka_manager - INFO - Message delivered to sensores_iot [2]
2026-05-10 12:36:29,151 - motor_ingesta.core.kafka_manager - INFO - Simulation finished. Success rate: 5/5
```

Si comprobamos en la interfaz de Confluent Kafka podemos ver:

![til](./assets/eventos_app_messages.jpg)

### 3.4 Flujo ingesta Kafka a Bronze

El motor itera automáticamente sobre la configuración ```KAFKA_SOURCE_CONFIG``` y arranca una consulta de streaming independiente para cada tópico. Esto permite procesar simultáneamente datos de eventos_app (```JSON```) y sensores_iot (```Avro```).

```python
from motor_ingesta.config.config import KAFKA_SOURCE_CONFIG

for topic_name, items in KAFKA_SOURCE_CONFIG.items():
    query = km.ingest_kafka_to_bronze(topic_name, items, paths['bronze'])
    print(f"Started streaming for topic: {topic_name}") 
```

![til](./assets/bronze_eventos_app.jpg)

---
**Autor:** Humberto Marijuan Santamaria
*Proyecto desarrollado para el Módulo de Ingesta de Datos.*