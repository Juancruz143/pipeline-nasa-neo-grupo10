"""Controles de forma de la ingesta: regla "frenar o seguir".

- Estructura (columna faltante, columna entera con otro tipo, conteo que no cierra) -> frena.
- Filas sueltas -> se apartan a bronze/neo_feed_rechazos y se sigue.
- Más del 10 % apartado -> frena.
Datos sintéticos: no usa la API ni MinIO.
"""
import os
import sys
from datetime import date

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))
import ingesta_neo as ing  # noqa: E402
from test_ingesta import APIFalsa, Resp, bronze, neo, sin_esperar  # noqa: E402,F401

DIA = "2026-10-01"
TS = "2026-10-02T00:00:00+00:00"


def lote(n=20, cambiar=None):
    """n filas como las arma la ingesta. cambiar(i, objeto) modifica el objeto i de la API."""
    filas = []
    for i in range(n):
        o = neo(1000 + i, DIA)
        if cambiar:
            cambiar(i, o)
        filas.append(ing._aplanar(DIA, o, TS))
    return pd.DataFrame(filas, columns=ing.COLUMNAS)


def acerc(o):
    return o["close_approach_data"][0]


# --- Sigue: datos buenos y filas sueltas -------------------------------------
def test_datos_buenos_pasan_con_sus_tipos():
    buenas, apartadas = ing.separar_invalidas(lote())
    assert len(buenas) == 20 and len(apartadas) == 0
    assert buenas["distancia_km"].dtype == "float64"
    assert buenas["es_peligroso"].map(type).eq(bool).all()


def test_fila_suelta_con_texto_se_aparta_y_sigue():
    def malo(i, o):
        if i == 0:
            acerc(o)["miss_distance"]["kilometers"] = "lejos"
    buenas, apartadas = ing.separar_invalidas(lote(cambiar=malo))
    assert len(buenas) == 19 and len(apartadas) == 1
    assert apartadas["motivo"].iloc[0] == "distancia_km no es número"


def test_fila_sin_clave_se_aparta():
    def malo(i, o):
        if i == 3:
            o["id"] = None
    _, apartadas = ing.separar_invalidas(lote(cambiar=malo))
    assert apartadas["motivo"].tolist() == ["sin clave (id o fecha)"]


def test_columna_extra_no_afecta():
    def extra(i, o):
        o["columna_nueva"] = "x"
    buenas, apartadas = ing.separar_invalidas(lote(cambiar=extra))
    assert len(buenas) == 20 and len(apartadas) == 0


# --- Frena: estructura ---------------------------------------------------------
def test_columna_entera_con_texto_frena_y_dice_cual():
    def malo(i, o):
        acerc(o)["relative_velocity"]["kilometers_per_second"] = "rápido"
    with pytest.raises(ing.ErrorDatos, match="velocidad_km_s"):
        ing.separar_invalidas(lote(cambiar=malo))


def test_columnas_invertidas_de_distinto_tipo_frena():
    # es_peligroso (booleano) <-> distancia (número): un booleano no es un número.
    def invertir(i, o):
        a = acerc(o)
        o["is_potentially_hazardous_asteroid"], a["miss_distance"]["kilometers"] = (
            a["miss_distance"]["kilometers"], o["is_potentially_hazardous_asteroid"])
    with pytest.raises(ing.ErrorDatos, match="no se puede convertir"):
        ing.separar_invalidas(lote(cambiar=invertir))


def test_id_y_nombre_invertidos_frena():
    def invertir(i, o):
        o["id"], o["name"] = o["name"], o["id"]
    with pytest.raises(ing.ErrorDatos, match="'id'"):
        ing.separar_invalidas(lote(cambiar=invertir))


def test_columna_faltante_frena():
    def sacar(i, o):
        del o["is_potentially_hazardous_asteroid"]
    with pytest.raises(ing.ErrorDatos, match="Falta la columna obligatoria 'es_peligroso'"):
        ing.separar_invalidas(lote(cambiar=sacar))


def test_mas_del_10_por_ciento_apartado_frena():
    def malo(i, o):
        if i < 3:   # 3 de 20 = 15 %
            acerc(o)["miss_distance"]["kilometers"] = "s/d"
    with pytest.raises(ing.ErrorDatos, match="tope de 10%"):
        ing.separar_invalidas(lote(cambiar=malo))


def test_justo_10_por_ciento_sigue():
    def malo(i, o):
        if i < 2:   # 2 de 20 = 10 %: no supera el tope
            acerc(o)["miss_distance"]["kilometers"] = "s/d"
    buenas, apartadas = ing.separar_invalidas(lote(cambiar=malo))
    assert len(apartadas) == 2


def test_conteo_distinto_al_que_informa_la_api_frena():
    d = date(2026, 10, 1)
    incompleta = Resp(200, {"element_count": 5, "near_earth_objects": {DIA: [neo(1, DIA), neo(2, DIA)]}})
    with pytest.raises(ing.ErrorDatos, match="element_count=5"):
        ing._pedir_ventana(d, d, APIFalsa({d: incompleta}))


def test_conteo_que_coincide_pasa():
    d = date(2026, 10, 1)
    ok = Resp(200, {"element_count": 2, "near_earth_objects": {DIA: [neo(1, DIA), neo(2, DIA)]}})
    assert len(ing._pedir_ventana(d, d, APIFalsa({d: ok}))[DIA]) == 2


def test_escribir_bronze_no_acepta_filas_sin_validar(bronze):
    def malo(i, o):
        if i == 0:
            acerc(o)["miss_distance"]["kilometers"] = "lejos"
    with pytest.raises(ing.ErrorDatos):
        ing.escribir_bronze(lote(cambiar=malo), bronze)


def test_error_de_datos_es_permanente():
    # Así el DAG lo trata como permanente (sale con código 3 y no reintenta).
    assert issubclass(ing.ErrorDatos, ing.ErrorPermanente)


# --- Las apartadas van a rechazos y NO se borran de bronze ----------------------
def test_apartadas_van_a_rechazos_y_no_se_borran_de_bronze(bronze):
    from deltalake import DeltaTable

    d = date(2026, 10, 1)
    # 1) Corrida normal: 3 filas buenas en bronze.
    ing.ingerir_rango(d, d, bronze, session=APIFalsa(), dormir=sin_esperar)
    antes = DeltaTable(bronze).to_pandas()
    assert len(antes) == 3

    # 2) Reproceso del mismo día: 20 objetos, uno de ellos (que ya estaba) llega roto.
    objetos = [neo(d.toordinal() * 10 + k, DIA) for k in range(3)] + \
              [neo(5000 + k, DIA) for k in range(17)]
    roto = objetos[0]["id"]
    objetos[0]["close_approach_data"][0]["miss_distance"]["kilometers"] = "lejos"
    api = APIFalsa({d: Resp(200, {"element_count": 20, "near_earth_objects": {DIA: objetos}})})
    res = ing.ingerir_rango(d, d, bronze, session=api, dormir=sin_esperar)

    assert res["descartadas"] == 1
    rech = DeltaTable(ing.rechazos_path(bronze)).to_pandas()
    assert rech["id"].tolist() == [roto]
    assert rech["motivo"].tolist() == ["distancia_km no es número"]

    despues = DeltaTable(bronze).to_pandas()
    assert len(despues) == 20                 # 3 de antes + 17 nuevas
    fila = despues[despues["id"] == roto]
    assert len(fila) == 1                     # la apartada sigue en bronze...
    assert fila["distancia_km"].iloc[0] == 4000000.0   # ...con su versión buena anterior
