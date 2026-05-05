# Motor de Ingesta FarmIA

El objetivo de esta carpeta es facilitar el desarrollo y la ejecución del motor de ingesta de FarmIA, cubriendo tanto procesos de carga por lotes (Batch) como flujos de datos en tiempo real (Streaming).

## Organización

La carpeta se organiza en los siguientes directorios:

- **motor_ingesta**: contiene los módulos principales del motor (configuración, credentials y utils).
- **dist**: almacena el paquete distribuido (`.whl`) para la instalación de la librería en el clúster.
- **notebooks**: scripts de Databricks para las pruebas de ingesta Batch (`test_batch_ingestion_2.ipynb`) y Streaming (`test_streaming_ingestion.ipynb`)[cite: 3, 4].

## Setup

El siguiente flujo automatiza la preparación del entorno en Databricks para ejecutar el motor:

1. **Instalación de la librería**: Carga el motor construido para habilitar las funciones de ingesta.
```python
!pip install --force-reinstall ../dist/ingesta_tarea-0.1.0-py3-none-any.whl
```