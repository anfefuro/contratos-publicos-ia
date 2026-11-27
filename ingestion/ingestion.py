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
        
        Estas solicitudes se ejecutan de a 1000 registros, por lineaminetos de la API, paramos cuando la solicitud reciba menos de 1000 registros
        esto significa que es la ultima pagina. Una primera solicitud (query) nos dice cuantos registros deberiamos esperar y al final validamos que
        sí tengamos esa cantidad de registros, si no los tenemos se notifica, pero aun así se cargan.

        Hay una serie de configuraciones para reintentar las solicitudes, unas son las propias de request que se configuran con Session,
        otras son configuradas a mano e imitan a las primeras, para en caso de recibir errores no romper todo el proceso, esto porque no es
        un proceso de extracción tan rapido, vale la pena intentar que no falle si se puede.

        Al final las paginas descargas terminan en un Dataframe que se extrae como un archivo tipo parquet y se almacena en una carpeta que más
        adelante sera el insumo para dbt.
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
    ## Configurar retries dentro de request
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
    Para cada solicitud en caso de error, se reintenta 5 veces, cada intento con una espera creciente entre intentos.
    Si todos los intentos fallan, se rinde: el error se propaga.
    """
    MAX_ATTEMPTS = 5
    URL = "https://www.datos.gov.co/resource/jbjy-vk9h.json"    # URL de la API
    
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = session.get(URL, params=params, timeout=60)
            response.raise_for_status()
            return response.json()          # aquí se lee el cuerpo completo
        except (requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as error:
            if attempt == MAX_ATTEMPTS:
                raise                       # se rinde: el error se propaga
            wait = 2 ** attempt             # 2, 4, 8, 16 segundos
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
        # Cuando haya menos de 1000, significa que es la ultima pagina, se agregan los registros y termina el ciclo.

        params = {
            "$where": where,
            "$order": ":id",                                # ordenar por id (este id no viene de los datos del SECOP, es un id de la API)
            "$offset": offset,                              # inicio de la página
            "$limit": PAGE_SIZE,                            # obtener 1000 registros por iteración
        }

        page = fetch_page(session, params)                  # solicitud a la API con reintentos
        records_in_page = len(page)                         # cantidad de registros en la página

        if page:
            """
            Si hay registros en la página
            """
            base.append(pd.DataFrame(page))                 # el DataFrame se agrega a un listado de DataFrames
            total_records += records_in_page                # actualizar cantidad total de registros cargados
            print(f"{total_records} Registros cargados")    # imprimir cantidad de registros cargados
        
        if records_in_page < PAGE_SIZE:
            break

        offset += PAGE_SIZE                                 # se actualiza para arrancar desde ahí en la siguiente iteración

    if total_records != validation_records:
        # Si la cantidad total de registros cargados no coincide con la cantidad de registros en la base de datos:
        #     Se notifica más no se rompe el proceso.
        print(f"Aviso: Se esperaban {validation_records} registros, pero se cargaron {total_records} registros")

    if base:
        # Si hay registros en la lista de DataFrames:
        concat_base = pd.concat(base, ignore_index=True)                    # concatenar todos los DataFrames (paginas) en uno solo

        concat_base["urlproceso"] = concat_base["urlproceso"].apply(
            lambda x: x.get("url") if isinstance(x, dict) else None
        )                                                                   # para la columna urlproceso, extraer la url si es un diccionario, sino None
        return concat_base.astype("string")                                 # convertir todos los datos a strings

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
