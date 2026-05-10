from setuptools import setup, find_packages

setup(
    name="ingesta-tarea",
    version="0.1.0",
    author="Humberto Marijuan Santamaría",
    author_email="humbertm@ucm.es",
    description="Ingesta y lagos de datos",
    long_description="Tarea para el curso de Ingesta y lago de datos",
    long_description_content_type="text/markdown",
    url="https://github.com/humbertoms99/BDDE_08_ingesta_tarea_final",
    python_requires=">=3.8",
    packages=find_packages(),
    package_data={"motor_ingesta": ["resources/*.csv"]}
)
