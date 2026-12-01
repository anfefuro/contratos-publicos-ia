# Contratos públicos + IA

Análisis de la contratación pública colombiana con datos abiertos de SECOP II, y una capa de IA para consultarlos y explicarlos.

## Fuente

- **SECOP II – Contratos Electrónicos** en datos.gov.co (dataset `jbjy-vk9h`), consultado mediante su API pública.
- **Alcance inicial:** sector "Salud y Protección Social", contratos firmados desde el 1 de enero de 2024.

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
python ingestion/ingestion.py              # año en curso
python ingestion/ingestion.py --year 2025  # otro año
cd dbt && dbt debug --profiles-dir .
```

## Decisiones

### Descarga completa por año en vez de carga incremental

Cada ejecución descarga todos los contratos del año y los guarda como un snapshot nuevo.

**Por qué:** una carga incremental necesita una columna confiable que diga qué cambió.
El dataset no la tiene:
- `ultima_actualizacion` está vacía en el 38% de los contratos de 2024.
- `:updated_at`, el campo interno de la API, se reescribe todos los días para todas
  las filas, porque el portal recarga el dataset completo.

**Descartado:** filtrar por `ultima_actualizacion`, que perdería los cambios en ese 38%.

**Costo:** se descargan unos 150.000 registros por año en cada ejecución, en vez de
solo los cambios. Es aceptable en volumen (≈50 MB por año en Parquet) y garantiza
que el snapshot sea fiel a la fuente.

### Columnas tipo string

Las 95 columnas se guardan como texto, el tipo se asignará en dbt staging

**Por qué:** La solicitud a la API devuelve texto plano, en la capa raw se mantiene de esta forma. Si una conversión falla, se corrige en dbt sin volver a descargar.

**Detalle Técnico:** Se usa "string" de pandas y no "str", porque "string" mantiene los nulos como nulos, "str" convierte los nulos en el texto "nan".

**Costo:** Es necesario tipar cada columna en staging.

### La frecuencia de la actualización de la base depende del año

El año en curso todos los días; los años cerrados, cada semana.

**Por qué:** Los años cerrados siguen cambiando, pero no con la misma frecuencia que cambia el año en curso, ej. 2025 pasó de 156.603 a 156.604 contratos entre dos descargas, y en octubre de 2026 se modificaron 1.641 contratos de 2024.

**Descartado:** Descargar todos los contratos de todos los años anteriores en cada ejecución diaria.

**Costo:** En el peor de los casos un año cerrado puede quedar desactualizado hasta una semana.
