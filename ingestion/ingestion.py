"""
    Descarga los contratos de salud de un año desde SECOP II (datos.gov.co, dataset jbjy-vk9h)
    y los guarda como un snapshot en Parquet.

    Uso:
        python ingestion/ingestion.py [--year YYYY]

    Salida:
        data/raw/contratos/anio=<YYYY>/fecha_extraccion=<YYYY-MM-DD>/contratos.parquet
        Cada ejecución descarga todo el año. Los snapshots anteriores no se modifican.

    Cómo funciona:
        El objetivo de este Script es hacer solicitudes a la base del SECOP sobre datos de Contratos de Salud en determinado año.
        
        Se piden páginas de 1000 registros (valor elegido; la API acepta más). Si una página falla, solo se repite esa página. Paramos cuando la solicitud reciba menos de 1000 registros
        Esto significa que es la última página. Una primera solicitud (query) nos dice cuantos registros deberíamos esperar y al final validamos que
        sí tengamos esa cantidad de registros, si no los tenemos se notifica, pero aun así se cargan.

        Las solicitudes tienen dos niveles de reintento para que un error temporal no tumbe una descarga de varios minutos (ver build_session y fetch_page).

        Al final las paginas descargadas terminan en un Dataframe que se extrae como un archivo tipo parquet y se almacena en una carpeta que más
        adelante será el insumo para dbt.

"""

import os
import time
import requests
import argparse
import datetime
import pandas as pd
from pathlib import Path
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

def build_session() -> requests.Session:
    """
    Configura una sesión de requests con retries.
    """
    retry = Retry(
        total=3,                                                # hasta 3 reintentos por petición
        backoff_factor=2,                                       # espera creciente entre intentos
        status_forcelist=[429, 500, 502, 503, 504],             # errores del servidor que vale la pena reintentar
        allowed_methods=["GET"],
    )
    session = requests.Session()                                # sesión para reutilizar conexiones
    session.mount("https://", HTTPAdapter(max_retries=retry))   # configurar retries para https
    return session

def fetch_page(session, params) -> list[dict]:
    """
    Hace una solicitud con hasta MAX_ATTEMPTS intentos y espera creciente entre ellos.
    Si todos fallan, el error se propaga.

    Retry (en build_session) reintenta antes de recibir la respuesta: conexión o códigos 429/5xx.
    Este ciclo cubre lo que Retry no ve: cortes a mitad de la lectura del cuerpo
    (ChunkedEncodingError, como el que pasó en la página 135).
    """
    MAX_ATTEMPTS = 5
    URL = "https://www.datos.gov.co/resource/jbjy-vk9h.json"
    
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = session.get(URL, params=params, timeout=60)
            response.raise_for_status()
            return response.json()
        except (requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as error:
            if attempt == MAX_ATTEMPTS:
                raise
            wait = 2 ** attempt                                                                 # 2, 4, 8, 16 segundos
            print(f"Intento {attempt} falló ({type(error).__name__}). Reintento en {wait}s")
            time.sleep(wait)

def count_records(session, where) -> int:
    validation_params = {
        "$select": "COUNT(*) AS records",
        "$where": where
    }
    return int(fetch_page(session, validation_params)[0]["records"])

def fetch_all(session, where) -> pd.DataFrame:

    PAGE_SIZE = 1000 
    total_records = 0
    offset = 0
    base = []
    validation_records = count_records(session, where)

    while True:

        # Mientras haya 1000 registros por iteración, se obtienen y se agregan a la base de datos.
        # Cuando haya menos de 1000, significa que es la última página, se agregan los registros y termina el ciclo.

        params = {
            "$where": where,
            "$order": ":id",                                # sin un orden fijo, la API no garantiza que el offset devuelva páginas consecutivas: se repetirían o saltarían filas
            "$offset": offset,                              # inicio de la página, actualiza su valor de 1000 en 1000 en cada iteración
            "$limit": PAGE_SIZE,                            # obtener 1000 registros por iteración
        }

        page = fetch_page(session, params)                  # solicitud a la API con reintentos
        records_in_page = len(page)                         # cantidad de registros en la página

        if page:
            base.append(pd.DataFrame(page))
            total_records += records_in_page
            print(f"{total_records} Registros cargados")
        
        if records_in_page < PAGE_SIZE:
            break

        offset += PAGE_SIZE

    if total_records != validation_records:
        print(f"Aviso: Se esperaban {validation_records} registros, pero se cargaron {total_records} registros")

    if base:
        concat_base = pd.concat(base, ignore_index=True)

        concat_base["urlproceso"] = concat_base["urlproceso"].apply(
            lambda x: x.get("url") if isinstance(x, dict) else None
        )                                                                   # la API entrega urlproceso como objeto {"url": ...}; nos quedamos solo con el texto para que la columna sea plana como las demás
        return concat_base.astype("string")                                 # Los datos se convierten a strings para que los nulos se mantengan nulos

def save_snapshot(df, folder):
    
    folder.mkdir(parents=True, exist_ok=True)                           # crear directorio si no existe
    
    final_path = folder / "contratos.parquet"                           # ruta final de la extracción
    tmp_path = final_path.with_name(final_path.name + ".tmp")           # ruta temporal de la extracción

    df.to_parquet(tmp_path, index=False)                                # se crea el archivo temporal
    os.replace(tmp_path, final_path)                                    # se reemplaza el archivo temporal por el archivo final

    return final_path

def main():
    
    parser = argparse.ArgumentParser(description="Descarga los contratos de salud de un año desde SECOP II (datos.gov.co, dataset jbjy-vk9h)")
    parser.add_argument("--year", type=int, default=datetime.date.today().year, help="Año a descargar")
    args = parser.parse_args()

    year = args.year
    TODAY = pd.Timestamp.now().strftime("%Y-%m-%d")
    WHERE = f"""                                               
        sector='Salud y Protección Social'
        AND fecha_de_firma >= '{year}-01-01T00:00:00'
        AND fecha_de_firma <'{year+1}-01-01T00:00:00'
        """

    PROJECT_DIR = Path(__file__).resolve().parent.parent                                                    # directorio del proyecto
    folder = PROJECT_DIR / "data" / "raw" / "contratos" / f"anio={year}" / f"fecha_extraccion={TODAY}"      # directorio de extracción
    
    session = build_session()
    df = fetch_all(session, WHERE)
    if df is None:
        print("No se encontraron registros")
        return
    save_snapshot(df, folder)

if __name__ == "__main__":
    main()
