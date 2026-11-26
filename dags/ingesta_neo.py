"""
Ingesta NASA NeoWs -> capa bronze (Delta Lake sobre MinIO) · Grupo 10.

Un solo lugar con la lógica de ingesta. Lo usan:
  - el NB02 (corrida manual, modo "incremental por watermark");
  - el DAG de Airflow (corrida programada o backfill, modo "rango recibido").

Ideas centrales
---------------
1. La función principal NO mira el reloj: recibe `inicio` y `fin` desde afuera.
   Quien llama decide qué período procesar (el notebook con el watermark,
   Airflow con el intervalo de la corrida). Eso es lo que hace posible el backfill.
2. Pedirle a la API solo lo que falta: en modo incremental, `inicio` sale del
   watermark (máxima fecha ya presente en bronze).
3. Escritura idempotente con MERGE por la clave natural (id, fecha): si la fila
   no está, se inserta; si ya está, se actualiza con la versión nueva de la NASA.
   Reprocesar un período nunca duplica.
4. Errores clasificados:
     - ErrorTransitorio: puede resolverse solo (timeout, caída, 5xx, 429).
       Se reintenta unas pocas veces con espera creciente.
     - ErrorPermanente: reintentar no sirve (clave inválida, pedido mal armado,
       respuesta con forma inesperada). Se corta en el acto.
"""
from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, datetime, timedelta, timezone


log = logging.getLogger("ingesta_neo")

# ---------------------------------------------------------------------------
# Configuración (todo por variables de entorno: nada de claves en el código)
# ---------------------------------------------------------------------------
FEED_URL = "https://api.nasa.gov/neo/rest/v1/feed"
MAX_DIAS_POR_PEDIDO = 7      # límite del endpoint /feed
TIMEOUT_S = 30               # cuánto esperamos una respuesta antes de rendirnos
REINTENTOS = 3               # intentos totales ante fallas transitorias
ESPERA_BASE_S = 2            # 2 s, 4 s, 8 s ... (backoff exponencial)

COLUMNAS = ["fecha", "id", "nombre", "es_peligroso", "diametro_min_km",
            "diametro_max_km", "velocidad_km_s", "distancia_km", "raw", "ingestado_en"]
CLAVE = ["id", "fecha"]

# Controles de forma (regla "frenar o seguir", ver entregas/E1_ingesta.md)
OBLIGATORIAS = ["fecha", "id", "nombre", "es_peligroso", "diametro_min_km",
                "diametro_max_km", "velocidad_km_s", "distancia_km"]
NUMERICAS = ["diametro_min_km", "diametro_max_km", "velocidad_km_s", "distancia_km"]
UMBRAL_RECHAZO = 0.10   # si se apartan más del 10 % de las filas de una ventana, se frena

# Modo demo / defensa: archivos JSON con el MISMO formato que la respuesta de la API.
DEMO_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "demo")
MARCA_DEMO = "_origen"   # se agrega a cada objeto leído de archivo (queda en raw)


def _esquema():
    """Esquema fijo de bronze. Si una corrida infiriera otro tipo (por ejemplo,
    una columna toda nula), la escritura en Delta fallaría por esquema distinto."""
    import pyarrow as pa
    return pa.schema([
        ("fecha", pa.string()), ("id", pa.string()), ("nombre", pa.string()),
        ("es_peligroso", pa.bool_()),
        ("diametro_min_km", pa.float64()), ("diametro_max_km", pa.float64()),
        ("velocidad_km_s", pa.float64()), ("distancia_km", pa.float64()),
        ("raw", pa.string()), ("ingestado_en", pa.string()),
    ])


def bronze_path() -> str:
    bucket = os.environ.get("MINIO_BUCKET", "lake")
    return os.environ.get("BRONZE_NEO_PATH", f"s3://{bucket}/bronze/neo_feed")


def storage_options() -> dict:
    return {
        "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        "AWS_ENDPOINT_URL": os.environ.get("AWS_ENDPOINT_URL", "http://minio:9000"),
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def api_key() -> str:
    return os.environ.get("NASA_API_KEY", "DEMO_KEY")


# ---------------------------------------------------------------------------
# Errores
# ---------------------------------------------------------------------------
class ErrorTransitorio(Exception):
    """Falla que puede resolverse sola si esperamos: conviene reintentar."""


class ErrorPermanente(Exception):
    """Falla que no se arregla esperando: reintentar es perder tiempo."""


class ErrorDatos(ErrorPermanente):
    """El dato llegó con un problema de ESTRUCTURA: falta una columna, una columna
    entera no se puede convertir a su tipo, el conteo no cierra o hay demasiadas
    filas malas. Reintentar no sirve: se frena y se avisa la causa."""


# ---------------------------------------------------------------------------
# 1. Watermark
# ---------------------------------------------------------------------------
def leer_watermark(path: str | None = None) -> date | None:
    """Máxima `fecha` presente en bronze, o None si la tabla todavía no existe.

    Solo la ausencia de tabla significa "primera corrida". Cualquier otro error
    (permisos, red) se propaga: tratarlo como "tabla vacía" recargaría todo.
    """
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    try:
        dt = DeltaTable(path or bronze_path(), storage_options=storage_options())
    except TableNotFoundError:
        return None
    fechas = dt.to_pandas(columns=["fecha"])["fecha"]
    return None if fechas.empty else date.fromisoformat(str(fechas.max()))


# ---------------------------------------------------------------------------
# 2. Extracción
# ---------------------------------------------------------------------------
def _pedir_ventana(inicio: date, fin: date, session=None) -> dict:
    """Un pedido al /feed (máximo 7 días). Devuelve {fecha: [objetos]}.

    Verifica el estado HTTP ANTES de parsear, y la forma del JSON después.
    """
    import requests

    session = session or requests
    params = {"start_date": inicio.isoformat(), "end_date": fin.isoformat(),
              "api_key": api_key()}
    try:
        r = session.get(FEED_URL, params=params, timeout=TIMEOUT_S)
    except (requests.Timeout, requests.ConnectionError) as e:
        raise ErrorTransitorio(f"La API no respondió ({type(e).__name__}).") from e

    if r.status_code == 429:
        # Límite de pedidos: se libera con el tiempo (por hora / por día).
        raise ErrorTransitorio("Límite de pedidos alcanzado (429).")
    if r.status_code >= 500:
        raise ErrorTransitorio(f"Error del servidor de la NASA ({r.status_code}).")
    if r.status_code in (401, 403):
        raise ErrorPermanente(f"API key inválida o sin permiso ({r.status_code}). "
                              "Revisar la variable NASA_API_KEY.")
    if r.status_code != 200:
        raise ErrorPermanente(f"Pedido rechazado ({r.status_code}): {r.text[:200]}")

    try:
        cuerpo = r.json()
    except ValueError as e:
        raise ErrorPermanente("La API respondió 200 pero el cuerpo no es JSON.") from e
    return _validar_cuerpo(cuerpo, inicio, fin)


def _validar_cuerpo(cuerpo, inicio: date, fin: date) -> dict:
    """Controles de forma sobre el cuerpo de la respuesta (de la API o de un archivo):
    que tenga near_earth_objects y que el conteo coincida con element_count."""
    por_fecha = cuerpo.get("near_earth_objects") if isinstance(cuerpo, dict) else None
    if not isinstance(por_fecha, dict):
        raise ErrorPermanente("Respuesta sin 'near_earth_objects': cambió el formato de la API.")

    # ¿Llegaron todas las filas? La API informa cuántos objetos manda.
    esperado = cuerpo.get("element_count")
    recibido = sum(len(v or []) for v in por_fecha.values())
    if isinstance(esperado, int) and esperado != recibido:
        raise ErrorDatos(f"Conteo: la API informa element_count={esperado} pero llegaron "
                         f"{recibido} objetos ({inicio}..{fin}). Respuesta incompleta.")
    return por_fecha


def _pedir_con_reintentos(inicio: date, fin: date, session=None, dormir=time.sleep) -> dict:
    """Reintenta SOLO las fallas transitorias, con espera creciente y tope."""
    for intento in range(1, REINTENTOS + 1):
        try:
            return _pedir_ventana(inicio, fin, session)
        except ErrorTransitorio as e:
            if intento == REINTENTOS:
                raise
            espera = ESPERA_BASE_S * 2 ** (intento - 1)
            log.warning("Intento %d/%d falló: %s Reintento en %ds.", intento, REINTENTOS, e, espera)
            dormir(espera)
        # ErrorPermanente no se atrapa: sale directo.


def _aplanar(fecha: str, neo: dict, ts: str) -> dict:
    """Un objeto de la API -> una fila. Guarda el JSON completo en `raw`."""
    acerc = next((a for a in neo.get("close_approach_data") or []
                  if a.get("close_approach_date") == fecha), None) or {}
    km = (neo.get("estimated_diameter") or {}).get("kilometers") or {}
    return {
        "fecha": fecha,
        "id": None if neo.get("id") is None else str(neo["id"]),
        "nombre": neo.get("name"),
        "es_peligroso": neo.get("is_potentially_hazardous_asteroid"),
        "diametro_min_km": km.get("estimated_diameter_min"),
        "diametro_max_km": km.get("estimated_diameter_max"),
        "velocidad_km_s": (acerc.get("relative_velocity") or {}).get("kilometers_per_second"),
        "distancia_km": (acerc.get("miss_distance") or {}).get("kilometers"),
        "raw": json.dumps(neo, ensure_ascii=False),
        "ingestado_en": ts,
    }


def _es_bool(v) -> bool:
    import numpy as np
    return isinstance(v, (bool, np.bool_))


def _chequear_columna(df, col, malos, tipo):
    """Si fallan TODOS los valores no nulos de una columna, no son filas sueltas:
    es la columna entera (otro formato, o columnas invertidas). Se frena."""
    validos = df[col].notna()
    n = int(validos.sum())
    if n and bool(malos[validos].all()):
        ej = df.loc[validos, col].iloc[0]
        raise ErrorDatos(f"La columna '{col}' no se puede convertir a {tipo}: fallan los {n} "
                         f"valores (ej: {ej!r}). Problema de estructura: ¿columnas invertidas "
                         "o cambió el formato del origen?")


def _chequear_obligatorias(df):
    """Una columna obligatoria que llega vacía en todas las filas = la columna falta."""
    for c in OBLIGATORIAS:
        if c not in df.columns or bool(df[c].isna().all()):
            raise ErrorDatos(f"Falta la columna obligatoria '{c}': vino vacía en las "
                             f"{len(df)} filas. ¿Cambió el formato del origen?")


def _a_tipos(df):
    """Convierte cada columna a su tipo SIN esconder errores.

    Antes se usaba pd.to_numeric(errors="coerce"), que convertía en silencio un
    texto en NaN. Ahora: si falla la columna entera -> ErrorDatos con el nombre
    de la columna; si fallan filas sueltas -> se marcan con el motivo.
    Devuelve (df_convertido, motivo) con motivo == "" en las filas buenas.
    """
    import pandas as pd

    out = df.copy()
    motivo = pd.Series("", index=df.index, dtype="object")

    def marcar(mask, texto):
        nonlocal motivo
        motivo = motivo.where(~(mask & (motivo == "")), texto)

    marcar(out["id"].isna() | out["fecha"].isna(), "sin clave (id o fecha)")

    # id: el de la NASA es un número escrito como texto (ej. "3542519")
    malos = out["id"].notna() & ~out["id"].astype(str).str.fullmatch(r"\d+")
    _chequear_columna(out, "id", malos, "identificador numérico")
    marcar(malos, "id no es numérico")

    f = pd.to_datetime(out["fecha"], format="%Y-%m-%d", errors="coerce")
    malos = out["fecha"].notna() & f.isna()
    _chequear_columna(out, "fecha", malos, "fecha AAAA-MM-DD")
    marcar(malos, "fecha con formato inválido")

    for c in NUMERICAS:
        conv = pd.to_numeric(out[c].where(~out[c].map(_es_bool)), errors="coerce")
        malos = out[c].notna() & conv.isna()   # un booleano tampoco es un número
        _chequear_columna(out, c, malos, "número")
        marcar(malos, f"{c} no es número")
        out[c] = conv.astype("float64")

    b = out["es_peligroso"]
    malos = b.notna() & ~b.map(_es_bool)
    _chequear_columna(out, "es_peligroso", malos, "booleano")
    marcar(malos, "es_peligroso no es booleano")
    out["es_peligroso"] = b.map(lambda v: bool(v) if _es_bool(v) else None).astype("object")

    return out[COLUMNAS], motivo


def extraer(inicio: date, fin: date, session=None, dormir=time.sleep, archivo=None) -> "pd.DataFrame":
    """Trae de la API los acercamientos con fecha en [inicio, fin], en ventanas de 7 días.

    Si una ventana falla (después de los reintentos), la excepción se propaga:
    quien llama decide qué hacer. No se saltean ventanas, porque eso dejaría
    un hueco silencioso.
    """
    import pandas as pd

    if fin < inicio:
        return pd.DataFrame(columns=COLUMNAS)
    ts = datetime.now(timezone.utc).isoformat()   # solo auditoría: no decide qué traer
    filas, desde = [], inicio
    if archivo is not None:
        # Modo demo: mismo camino que la API (validación de cuerpo, aplanado, controles
        # de forma, MERGE), pero el origen es un archivo. Cada objeto queda marcado en raw.
        por_fecha = leer_archivo(archivo, inicio, fin)
        origen = "archivo:" + os.path.basename(archivo)
        for f, neos in por_fecha.items():
            if inicio.isoformat() <= f <= fin.isoformat():
                filas += [_aplanar(f, {**neo, MARCA_DEMO: origen}, ts) for neo in neos]
        log.info("Archivo %s, %s..%s: %d acercamientos", os.path.basename(archivo), inicio, fin, len(filas))
        return pd.DataFrame(filas, columns=COLUMNAS)
    while desde <= fin:
        hasta = min(desde + timedelta(days=MAX_DIAS_POR_PEDIDO - 1), fin)
        por_fecha = _pedir_con_reintentos(desde, hasta, session, dormir)
        n = 0
        for f, neos in por_fecha.items():
            # La API a veces agrega días fuera del rango pedido: los ignoramos.
            if inicio.isoformat() <= f <= fin.isoformat():
                filas += [_aplanar(f, neo, ts) for neo in neos]
                n += len(neos)
        log.info("Ventana %s..%s: %d acercamientos", desde, hasta, n)
        desde = hasta + timedelta(days=1)
    return pd.DataFrame(filas, columns=COLUMNAS)   # crudo: los tipos se validan después


# ---------------------------------------------------------------------------
# 3. Validación ("datos raros")
# ---------------------------------------------------------------------------
def ruta_demo(nombre: str) -> str:
    """Valida el nombre de un archivo de demo: solo un .json dentro de dags/demo/."""
    if not nombre or os.path.basename(nombre) != nombre or not nombre.endswith(".json"):
        raise ErrorPermanente(f"Archivo de demo inválido: {nombre!r}. Tiene que ser el nombre de un "
                              ".json dentro de dags/demo/ (sin carpetas).")
    ruta = os.path.join(DEMO_DIR, nombre)
    if not os.path.isfile(ruta):
        raise ErrorPermanente(f"No existe dags/demo/{nombre}.")
    return ruta


def leer_archivo(ruta: str, inicio: date, fin: date) -> dict:
    """Lee un JSON con el formato de la respuesta de /feed y le aplica los mismos
    controles que a la API."""
    try:
        with open(ruta, encoding="utf-8") as f:
            cuerpo = json.load(f)
    except (OSError, ValueError) as e:
        raise ErrorDatos(f"El archivo {os.path.basename(ruta)} no se puede leer como JSON: {e}") from e
    return _validar_cuerpo(cuerpo, inicio, fin)


def limpiar_demo(path: str | None = None) -> dict:
    """Borra de bronze (y de rechazos) lo que entró por archivo de demo.

    Devuelve las fechas afectadas: si un objeto de demo PISÓ un acercamiento real
    (mismo id y fecha), hay que volver a ingerir esas fechas desde la API.
    """
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    pred = f"raw LIKE '%\"{MARCA_DEMO}\": \"archivo:%'"
    res = {"borradas_bronze": 0, "borradas_rechazos": 0, "fechas": []}
    for clave, p in (("borradas_bronze", path or bronze_path()), ("borradas_rechazos", rechazos_path(path))):
        try:
            dt = DeltaTable(p, storage_options=storage_options())
        except TableNotFoundError:
            continue
        df = dt.to_pandas(columns=["fecha", "raw"])
        marcadas = df[df["raw"].fillna("").str.contains(f'"{MARCA_DEMO}": "archivo:', regex=False)]
        if len(marcadas):
            dt.delete(pred)
            res[clave] = len(marcadas)
            res["fechas"] = sorted(set(res["fechas"]) | set(marcadas["fecha"].dropna()))
    log.info("Limpieza de demo: %s", res)
    return res


def separar_invalidas(df):
    """Regla "frenar o seguir" (antes de escribir en bronze):

    - Problema de ESTRUCTURA -> frena con ErrorDatos y dice la causa:
      columna obligatoria vacía, o una columna entera que no se convierte a su tipo.
    - Filas sueltas con problemas -> se apartan (con el motivo) y se sigue.
    - Si las apartadas superan UMBRAL_RECHAZO (10 %) -> también frena.

    Las rarezas de NEGOCIO con tipos válidos (distancias <= 0, columnas del mismo
    tipo invertidas) no se ven acá: las detectan los tests de dbt en silver.
    Devuelve (buenas, apartadas); las apartadas traen la columna "motivo".
    """
    import pandas as pd

    if len(df) == 0:
        return df, df.assign(motivo=pd.Series(dtype="object"))
    _chequear_obligatorias(df)
    conv, motivo = _a_tipos(df)
    malas = motivo != ""
    if malas.mean() > UMBRAL_RECHAZO:
        raise ErrorDatos(f"Se apartarían {int(malas.sum())} de {len(df)} filas ({malas.mean():.0%}), "
                         f"más que el tope de {UMBRAL_RECHAZO:.0%}: no son filas sueltas. "
                         f"Motivos: {motivo[malas].value_counts().to_dict()}")
    apartadas = df[malas].copy()
    apartadas["motivo"] = motivo[malas]
    return conv[~malas], apartadas


def rechazos_path(path: str | None = None) -> str:
    return (path or bronze_path()).rstrip("/") + "_rechazos"


def escribir_rechazos(apartadas, path: str | None = None) -> int:
    """Guarda las filas apartadas, con el motivo, en una tabla Delta aparte
    (bronze/neo_feed_rechazos). Es un registro de auditoría: se agrega, no se pisa.

    Las filas apartadas NO se borran de bronze: escribir_bronze hace MERGE que solo
    inserta y actualiza (no hay when_not_matched_by_source_delete). Si una versión
    anterior buena de esa fila ya estaba en bronze, queda como estaba.
    """
    import pandas as pd
    import pyarrow as pa
    from deltalake import write_deltalake

    if len(apartadas) == 0:
        return 0
    cols = COLUMNAS + ["motivo"]
    txt = lambda v: None if (not isinstance(v, (list, dict)) and pd.isna(v)) else str(v)  # noqa: E731
    datos = {c: [txt(v) for v in apartadas[c]] for c in cols}
    tabla = pa.table(datos, schema=pa.schema([(c, pa.string()) for c in cols]))
    write_deltalake(rechazos_path(path), tabla, mode="append", storage_options=storage_options())
    return len(apartadas)


# ---------------------------------------------------------------------------
# 4. Escritura idempotente
# ---------------------------------------------------------------------------
def escribir_bronze(df, path: str | None = None) -> dict:
    """MERGE por (id, fecha): inserta lo que falta y actualiza lo que ya estaba."""
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    from deltalake.exceptions import TableNotFoundError

    path = path or bronze_path()
    df, motivo = _a_tipos(df)   # defensa: nunca se escribe un tipo sin validar
    if (motivo != "").any():
        raise ErrorDatos("escribir_bronze recibió filas inválidas: pasarlas antes por separar_invalidas().")
    df = df.drop_duplicates(CLAVE, keep="last")
    tabla = pa.Table.from_pandas(df[COLUMNAS], schema=_esquema(), preserve_index=False)
    try:
        dt = DeltaTable(path, storage_options=storage_options())
    except TableNotFoundError:
        write_deltalake(path, tabla, mode="append", storage_options=storage_options())
        return {"insertadas": len(df), "actualizadas": 0}

    m = (dt.merge(source=tabla,
                  predicate="t.id = s.id AND t.fecha = s.fecha",
                  source_alias="s", target_alias="t")
           .when_matched_update_all()
           .when_not_matched_insert_all()
           .execute())
    return {"insertadas": m.get("num_target_rows_inserted", 0),
            "actualizadas": m.get("num_target_rows_updated", 0)}


# ---------------------------------------------------------------------------
# 5. Orquestación de los pasos
# ---------------------------------------------------------------------------
def ingerir_rango(inicio: date, fin: date, path: str | None = None, **kw) -> dict:
    """Procesa exactamente [inicio, fin]. Es lo que llama Airflow (corrida o backfill).

    Va de a una ventana de 7 días y ESCRIBE cada ventana antes de pedir la
    siguiente. Si la ventana 3 falla, las ventanas 1 y 2 ya quedaron guardadas:
    el watermark avanzó hasta ahí y la próxima corrida retoma desde la 3.
    """
    tot = {"inicio": str(inicio), "fin": str(fin), "extraidas": 0,
           "descartadas": 0, "insertadas": 0, "actualizadas": 0}
    desde = inicio
    while desde <= fin:
        hasta = min(desde + timedelta(days=MAX_DIAS_POR_PEDIDO - 1), fin)
        buenas, malas = separar_invalidas(extraer(desde, hasta, **kw))
        if len(malas):
            escribir_rechazos(malas, path)
            log.warning("Ventana %s..%s: %d filas APARTADAS en %s. Motivos: %s",
                        desde, hasta, len(malas), rechazos_path(path),
                        malas["motivo"].value_counts().to_dict())
        tot["descartadas"] += len(malas)
        if len(buenas):
            res = escribir_bronze(buenas, path)
            tot["extraidas"] += len(buenas)
            tot["insertadas"] += res["insertadas"]
            tot["actualizadas"] += res["actualizadas"]
        desde = hasta + timedelta(days=1)
    log.info("Bronze: %s", tot)
    return tot


def ingerir_incremental(hasta: date, inicio_historico: date, path: str | None = None, **kw) -> dict:
    """Modo notebook: arranca el día después del watermark y llega hasta `hasta`.

    `hasta` lo decide quien llama (por ejemplo, "ayer"): esta función no mira el reloj.
    """
    wm = leer_watermark(path)
    inicio = wm + timedelta(days=1) if wm else inicio_historico
    if inicio > hasta:
        log.info("Nada para traer: watermark=%s, hasta=%s.", wm, hasta)
        return {"watermark": str(wm), "inicio": str(inicio), "fin": str(hasta),
                "extraidas": 0, "descartadas": 0, "insertadas": 0, "actualizadas": 0}
    res = ingerir_rango(inicio, hasta, path, **kw)
    res["watermark"] = str(wm)
    return res


# ---------------------------------------------------------------------------
# 6. Qué período procesar en una corrida orquestada
# ---------------------------------------------------------------------------
MAX_DIAS_REPROCESO_MANUAL = 31   # tope para no agotar el cupo de la API con un pedido manual


def rango_desde_contexto(data_interval_start, data_interval_end, conf: dict | None = None) -> tuple[date, date]:
    """Traduce el intervalo de una corrida del orquestador a (inicio, fin) inclusivos.

    - Corrida programada o backfill: el intervalo [start, end) que asigna el orquestador.
      Para un DAG diario, start = 18/10 00:00 y end = 19/10 00:00 -> procesa el 18/10.
    - Corrida manual con configuración {"inicio": "AAAA-MM-DD", "fin": "AAAA-MM-DD"}:
      reprocesa ese período (con un tope de días, para cuidar el límite de la API).

    Nunca consulta el reloj: todo sale de lo que recibe. No usa pandas ni requests,
    así se puede importar desde el Python de Airflow (que no los tiene).
    """
    conf = conf or {}
    if conf.get("inicio") or conf.get("fin"):
        try:
            inicio = date.fromisoformat(str(conf["inicio"]))
            fin = date.fromisoformat(str(conf["fin"]))
        except (KeyError, ValueError) as e:
            raise ErrorPermanente('La configuración debe ser {"inicio": "AAAA-MM-DD", "fin": "AAAA-MM-DD"}.') from e
        if fin < inicio:
            raise ErrorPermanente(f"'fin' ({fin}) es anterior a 'inicio' ({inicio}).")
        if (fin - inicio).days + 1 > MAX_DIAS_REPROCESO_MANUAL:
            raise ErrorPermanente(f"Máximo {MAX_DIAS_REPROCESO_MANUAL} días por corrida manual: partir el período.")
        return inicio, fin
    inicio = data_interval_start.date()
    fin = (data_interval_end - timedelta(days=1)).date()
    return date.fromordinal(inicio.toordinal()), date.fromordinal(fin.toordinal())


# ---------------------------------------------------------------------------
# 7. Uso desde la línea de comandos (así lo llama el DAG, con el python del venv)
#    python ingesta_neo.py --inicio 2026-09-10 --fin 2026-09-12
#    Códigos de salida: 0 = ok · 1 = falla transitoria · 3 = falla permanente
# ---------------------------------------------------------------------------
SALIDA_TRANSITORIA, SALIDA_PERMANENTE = 1, 3

if __name__ == "__main__":
    import argparse
    import sys

    p = argparse.ArgumentParser(description="Ingesta NASA NeoWs -> bronze para un rango de fechas")
    p.add_argument("--inicio", required=True)
    p.add_argument("--fin", required=True)
    p.add_argument("--archivo", default=None,
                   help="Modo demo: nombre de un .json en dags/demo/ (formato de la API) en vez de la API")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s · %(message)s")
    try:
        kw = {"archivo": ruta_demo(a.archivo)} if a.archivo else {}
        res = ingerir_rango(date.fromisoformat(a.inicio), date.fromisoformat(a.fin), **kw)
        print("RESULTADO", json.dumps(res))
    except ErrorPermanente as e:
        log.error("Falla PERMANENTE: %s", e)
        sys.exit(SALIDA_PERMANENTE)
    except ErrorTransitorio as e:
        log.error("Falla transitoria: %s", e)
        sys.exit(SALIDA_TRANSITORIA)
