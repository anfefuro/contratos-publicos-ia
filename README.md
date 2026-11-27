# Contratos públicos + IA

Análisis de la contratación pública colombiana con datos abiertos de SECOP II, y una capa de IA para consultarlos y explicarlos.

## Fuente

- **SECOP II – Contratos Electrónicos** en datos.gov.co (dataset `jbjy-vk9h`), consultado mediante su API pública.
- **Alcance inicial:** sector "Salud y Protección Social", contratos firmados en 2024.

## Principios

- Los datos se descargan con el pipeline; no se guardan en el repositorio.
- Los datos personales (nombres y documentos de personas) no se publican.
- Un patrón inusual es una señal para revisar, no una prueba de irregularidad.

## Estructura

```
ingestion/   Descarga de datos desde la API
data/raw/    Datos crudos (fuera de Git)
dbt/         Transformaciones y pruebas de calidad
```

## Puesta en marcha

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cd dbt && dbt debug --profiles-dir .
```
