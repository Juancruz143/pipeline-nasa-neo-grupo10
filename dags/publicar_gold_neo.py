"""
Publica la capa gold (calculada por dbt en DuckDB) en PostgreSQL, el warehouse
de serving que consume Metabase · Grupo 10.

Idempotente: reemplaza el CONTENIDO de la tabla dentro de una transacción
(TRUNCATE + INSERT). Correrlo dos veces deja exactamente lo mismo, y quien
consulta nunca ve la tabla vacía a mitad de camino (si algo falla, se deshace todo).
"""
from __future__ import annotations

import os

TABLAS = ["fct_neo_semanal"]   # tablas gold que se publican


def pg_url():
    """Conexión a PostgreSQL armada con las variables PG* (las del grupo, desde el .env)."""
    from sqlalchemy.engine import URL
    return URL.create("postgresql+psycopg2",
                      username=os.environ.get("PGUSER", "airflow"),
                      password=os.environ.get("PGPASSWORD", "airflow"),   # URL.create escapa caracteres raros
                      host=os.environ.get("PGHOST", "postgres"),
                      port=int(os.environ.get("PGPORT", "5432")),
                      database=os.environ.get("PGDATABASE", "gold"))


def publicar(duckdb_path: str, url: str | None = None) -> dict:
    import duckdb
    from sqlalchemy import create_engine, inspect, text

    con = duckdb.connect(duckdb_path, read_only=True)   # solo lectura: no bloquea a dbt
    try:
        datos = {t: con.sql(f"SELECT * FROM {t}").df() for t in TABLAS}
    finally:
        con.close()

    engine = create_engine(url or pg_url())
    resultado = {}
    with engine.begin() as pg:                           # una sola transacción para todo
        for tabla, df in datos.items():
            insp = inspect(pg)
            mismas_columnas = (insp.has_table(tabla) and
                               [c["name"] for c in insp.get_columns(tabla)] == list(df.columns))
            if mismas_columnas:
                # Caso normal: vaciar y volver a llenar (conserva permisos y vistas encima de la tabla).
                pg.execute(text(f'TRUNCATE TABLE "{tabla}"'))
                df.to_sql(tabla, pg, if_exists="append", index=False)
            else:
                # Primera vez, o gold cambió de columnas en dbt: se recrea la tabla.
                df.to_sql(tabla, pg, if_exists="replace", index=False)
            resultado[tabla] = len(df)
    return resultado


if __name__ == "__main__":
    # python publicar_gold_neo.py  (lee la ruta de DuckDB de la variable DUCKDB_PATH)
    print("Publicado en PostgreSQL:", publicar(os.environ.get("DUCKDB_PATH", "warehouse.duckdb")))
