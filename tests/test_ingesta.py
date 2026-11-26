"""
Tests de la ingesta (corren en el CI, sin red y sin lake).

La API de la NASA se reemplaza por una simulada y bronze se escribe en una carpeta
temporal. Se prueba lo que piden las rúbricas: carga incremental, idempotencia,
reproceso sin duplicados y manejo de errores (transitorios vs. permanentes).
"""
import os
import sys
from datetime import date, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))
import ingesta_neo as ing  # noqa: E402


class Resp:
    def __init__(self, status, cuerpo=None):
        self.status_code, self._cuerpo, self.text = status, cuerpo, str(cuerpo)

    def json(self):
        if isinstance(self._cuerpo, Exception):
            raise self._cuerpo
        return self._cuerpo


def neo(i, fecha):
    return {"id": str(i), "name": f"({i})", "is_potentially_hazardous_asteroid": False,
            "estimated_diameter": {"kilometers": {"estimated_diameter_min": 0.1, "estimated_diameter_max": 0.2}},
            "close_approach_data": [{"close_approach_date": fecha,
                                     "relative_velocity": {"kilometers_per_second": "12.5"},
                                     "miss_distance": {"kilometers": "4000000"}}]}


class APIFalsa:
    """Responde 3 acercamientos por día. `fallas` = {fecha_inicio_ventana: respuesta o excepción}."""

    def __init__(self, fallas=None):
        self.pedidos, self.fallas = [], fallas or {}

    def get(self, url, params, timeout):
        a, b = date.fromisoformat(params["start_date"]), date.fromisoformat(params["end_date"])
        self.pedidos.append((a, b))
        falla = self.fallas.get(a)
        if falla is not None:
            r = falla.pop(0) if isinstance(falla, list) else falla
            if isinstance(r, Exception):
                raise r
            if r is not None:
                return r
        datos, d = {}, a
        while d <= b:
            datos[d.isoformat()] = [neo(d.toordinal() * 10 + k, d.isoformat()) for k in range(3)]
            d += timedelta(days=1)
        return Resp(200, {"near_earth_objects": datos})


sin_esperar = lambda s: None  # noqa: E731


@pytest.fixture
def bronze(tmp_path, monkeypatch):
    monkeypatch.setattr(ing, "storage_options", lambda: {})
    return str(tmp_path / "bronze")


def filas(path):
    from deltalake import DeltaTable
    return DeltaTable(path).to_pandas()


def test_incremental_e_idempotente(bronze):
    api = APIFalsa()
    ing.ingerir_incremental(date(2026, 9, 20), date(2026, 9, 1), bronze, session=api, dormir=sin_esperar)
    assert len(filas(bronze)) == 60 and len(api.pedidos) == 3      # 20 días en ventanas de 7
    api2 = APIFalsa()
    r = ing.ingerir_incremental(date(2026, 9, 20), date(2026, 9, 1), bronze, session=api2, dormir=sin_esperar)
    assert api2.pedidos == [] and r["insertadas"] == 0 and len(filas(bronze)) == 60


def test_reproceso_no_duplica(bronze):
    ing.ingerir_rango(date(2026, 9, 1), date(2026, 9, 10), bronze, session=APIFalsa(), dormir=sin_esperar)
    for _ in range(2):
        r = ing.ingerir_rango(date(2026, 9, 5), date(2026, 9, 7), bronze, session=APIFalsa(), dormir=sin_esperar)
    df = filas(bronze)
    assert r["insertadas"] == 0 and r["actualizadas"] == 9
    assert len(df) == 30 and not df.duplicated(["id", "fecha"]).any()


def test_transitorio_se_reintenta(bronze):
    import requests
    api = APIFalsa({date(2026, 9, 1): [requests.Timeout(), Resp(503, {}), None]})
    ing.ingerir_rango(date(2026, 9, 1), date(2026, 9, 1), bronze, session=api, dormir=sin_esperar)
    assert len(api.pedidos) == 3 and len(filas(bronze)) == 3


def test_falla_a_mitad_conserva_lo_anterior(bronze):
    api = APIFalsa({date(2026, 9, 8): Resp(500, {})})
    with pytest.raises(ing.ErrorTransitorio):
        ing.ingerir_incremental(date(2026, 9, 20), date(2026, 9, 1), bronze, session=api, dormir=sin_esperar)
    assert str(ing.leer_watermark(bronze)) == "2026-09-07"        # la 1ra ventana quedó guardada


@pytest.mark.parametrize("respuesta", [Resp(403, {}), Resp(400, {}), Resp(200, ValueError()), Resp(200, {"otra": 1})])
def test_permanente_corta_al_primer_intento(bronze, respuesta):
    api = APIFalsa({date(2026, 9, 1): respuesta})
    with pytest.raises(ing.ErrorPermanente):
        ing.ingerir_rango(date(2026, 9, 1), date(2026, 9, 1), bronze, session=api, dormir=sin_esperar)
    assert len(api.pedidos) == 1


def test_rango_sale_del_contexto_no_del_reloj():
    from datetime import datetime, timezone
    ini = datetime(2026, 9, 10, 3, tzinfo=timezone.utc)
    assert ing.rango_desde_contexto(ini, ini + timedelta(days=1)) == (date(2026, 9, 10), date(2026, 9, 10))
    assert ing.rango_desde_contexto(ini, ini, {"inicio": "2026-09-01", "fin": "2026-09-03"}) == \
        (date(2026, 9, 1), date(2026, 9, 3))
    with pytest.raises(ing.ErrorPermanente):
        ing.rango_desde_contexto(ini, ini, {"inicio": "2024-01-01", "fin": "2026-01-01"})
