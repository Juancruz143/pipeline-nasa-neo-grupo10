"""Modo demo / defensa: la ingesta lee un JSON con el formato de la API.
Pasa por los mismos controles que la API y lo que entra queda marcado para poder limpiarlo."""
import json
import os
import sys
from datetime import date

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))
import ingesta_neo as ing  # noqa: E402
from test_ingesta import APIFalsa, bronze, neo, sin_esperar  # noqa: E402,F401

DIA = "2026-10-01"
D = date(2026, 10, 1)


def archivo(tmp_path, objetos, element_count=None, nombre="dato_nuevo.json"):
    cuerpo = {"element_count": len(objetos) if element_count is None else element_count,
              "near_earth_objects": {DIA: objetos}}
    p = tmp_path / nombre
    p.write_text(json.dumps(cuerpo), encoding="utf-8")
    return str(p)


def test_archivo_valido_entra_marcado(tmp_path, bronze):
    from deltalake import DeltaTable
    ruta = archivo(tmp_path, [neo(9000001, DIA), neo(9000002, DIA)])
    res = ing.ingerir_rango(D, D, bronze, archivo=ruta)
    assert res["insertadas"] == 2
    df = DeltaTable(bronze).to_pandas()
    assert df["raw"].str.contains('"_origen": "archivo:dato_nuevo.json"', regex=False).all()


def test_archivo_pasa_por_los_mismos_controles(tmp_path, bronze):
    def roto(i):
        o = neo(9000000 + i, DIA)
        o["close_approach_data"][0]["relative_velocity"]["kilometers_per_second"] = "rápido"
        return o
    ruta = archivo(tmp_path, [roto(i) for i in range(5)])
    with pytest.raises(ing.ErrorDatos, match="velocidad_km_s"):
        ing.ingerir_rango(D, D, bronze, archivo=ruta)


def test_archivo_con_conteo_que_no_cierra_frena(tmp_path, bronze):
    ruta = archivo(tmp_path, [neo(9000001, DIA)], element_count=3)
    with pytest.raises(ing.ErrorDatos, match="element_count=3"):
        ing.ingerir_rango(D, D, bronze, archivo=ruta)


def test_archivo_que_no_es_json_frena(tmp_path, bronze):
    p = tmp_path / "malo.json"
    p.write_text("fecha;id;nombre\n2026-10-01;1;x", encoding="utf-8")
    with pytest.raises(ing.ErrorDatos, match="JSON"):
        ing.ingerir_rango(D, D, bronze, archivo=str(p))


@pytest.mark.parametrize("nombre", ["../.env", "sub/x.json", "x.csv", "", "no_existe.json"])
def test_ruta_demo_solo_acepta_json_de_la_carpeta_demo(tmp_path, monkeypatch, nombre):
    monkeypatch.setattr(ing, "DEMO_DIR", str(tmp_path))
    with pytest.raises(ing.ErrorPermanente):
        ing.ruta_demo(nombre)


def test_ruta_demo_acepta_un_json_existente(tmp_path, monkeypatch):
    monkeypatch.setattr(ing, "DEMO_DIR", str(tmp_path))
    ruta = archivo(tmp_path, [neo(9000001, DIA)])
    assert ing.ruta_demo("dato_nuevo.json") == ruta


def test_limpiar_demo_borra_solo_lo_del_archivo(tmp_path, bronze):
    from deltalake import DeltaTable
    ing.ingerir_rango(D, D, bronze, session=APIFalsa(), dormir=sin_esperar)   # 3 reales
    ing.ingerir_rango(D, D, bronze, archivo=archivo(tmp_path, [neo(9000001, DIA)]))   # 1 demo
    assert len(DeltaTable(bronze).to_pandas()) == 4
    res = ing.limpiar_demo(bronze)
    assert res["borradas_bronze"] == 1 and res["fechas"] == [DIA]
    queda = DeltaTable(bronze).to_pandas()
    assert len(queda) == 3 and "9000001" not in set(queda["id"])
