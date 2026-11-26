"""
Arma una muestra SINTÉTICA de bronze para el CI (GitHub Actions no tiene acceso al lake).

Usa las mismas funciones de la ingesta real (ingesta_neo._aplanar y el esquema de bronze),
así la muestra tiene exactamente las columnas y tipos que dbt espera. Los valores son
inventados pero físicamente razonables, y fijos (semilla), así el CI da siempre lo mismo.
Incluye a propósito una fila re-ingerida (mismo id y fecha) para que silver deduplique.

Uso:  python ci/generar_bronze_muestra.py   ->  ci/bronze_muestra.parquet
"""
import os
import random
import sys
from datetime import date, timedelta

AQUI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(AQUI, "..", "dags"))
import ingesta_neo as ing  # noqa: E402


def objeto_neo(i: int, fecha: str, r: random.Random) -> dict:
    """Un objeto como los de la API, con las MISMAS relaciones que los datos reales
    (verificadas en bronze), para que los tests de coherencia de dbt tengan sentido:
      - diámetro máx = 1329 / raíz(0,05) × 10^(-H/5) km;  mín = máx / 2,2360680
      - peligroso solo si H <= 22
      - distancia en km, lunares (÷ 384.570,36) y UA (÷ 149.597.870,7)
      - velocidad en km/s y km/h (× 3600)
      - epoch del acercamiento dentro del día de la fecha (UTC)
    """
    from datetime import datetime, timezone
    h = round(r.uniform(18, 29), 1)
    dmax = 1329 / 0.05 ** 0.5 * 10 ** (-h / 5)
    km = r.uniform(4e5, 7.4e7)
    v = r.uniform(2, 35)
    instante = datetime.fromisoformat(fecha).replace(tzinfo=timezone.utc).timestamp() + r.uniform(0, 86399)
    return {
        "id": str(3000000 + i), "name": f"(2020 CI{i})",
        "absolute_magnitude_h": h,
        "is_potentially_hazardous_asteroid": h <= 22 and r.random() < 0.3,
        "is_sentry_object": r.random() < 0.03,
        "nasa_jpl_url": f"https://ssd.jpl.nasa.gov/tools/sbdb_lookup.html#/?sstr={3000000 + i}",
        "estimated_diameter": {"kilometers": {"estimated_diameter_min": dmax / 2.2360680,
                                              "estimated_diameter_max": dmax}},
        "close_approach_data": [{
            "close_approach_date": fecha, "orbiting_body": "Earth",
            "epoch_date_close_approach": int(instante * 1000),
            "relative_velocity": {"kilometers_per_second": str(v), "kilometers_per_hour": str(v * 3600)},
            "miss_distance": {"kilometers": str(km), "lunar": str(km / 384570.36),
                              "astronomical": str(km / 149597870.7)},
        }],
    }


def main() -> None:
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    r = random.Random(42)
    filas, i = [], 0
    for d in range(42):                                   # 6 semanas completas
        fecha = (date(2026, 9, 7) + timedelta(days=d)).isoformat()
        for _ in range(r.randint(2, 9)):
            i += 1
            filas.append(ing._aplanar(fecha, objeto_neo(i, fecha, r), "2026-10-20T03:00:00+00:00"))
    # Re-ingesta de la primera fila (backfill): silver tiene que quedarse con UNA sola.
    filas.append({**filas[0], "ingestado_en": "2026-10-21T03:00:00+00:00"})

    # Mismo control que la ingesta real: si la muestra no pasa, el CI frena acá.
    df, apartadas = ing.separar_invalidas(pd.DataFrame(filas, columns=ing.COLUMNAS))
    assert len(apartadas) == 0, f"la muestra sintética tiene filas inválidas: {apartadas['motivo'].tolist()}"
    salida = os.path.join(AQUI, "bronze_muestra.parquet")
    pq.write_table(pa.Table.from_pandas(df, schema=ing._esquema(), preserve_index=False), salida)
    print(f"Muestra de bronze: {len(df)} filas -> {salida}")


if __name__ == "__main__":
    main()
