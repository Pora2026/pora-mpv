"""Correcciones de datos que corren una sola vez al iniciar PORÁ.

La marca de "ya se hizo" va en una tabla propia creada con SQL directo, fuera
de los modelos, para no cambiar el formato de los respaldos.
"""
from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import text

from app.extensions import db
from app.models import BusinessDay

MARK_TABLE = "pora_data_repairs"

# 27/12/2026: CAJA mandó su caja inicial (el fondo de cambio, ~$1.300) como
# "saldo inicial" de PORÁ al resincronizar del 07/12 en adelante. El saldo
# inicial de PORÁ es la plata contada al cierre del día anterior.
OPENING_FIX = "opening_from_previous_real_2026_12"
OPENING_FIX_FROM = date(2026, 12, 6)
OPENING_FIX_TO = date(2026, 12, 27)


def _ensure_mark_table(connection) -> None:
    connection.execute(text(
        f"CREATE TABLE IF NOT EXISTS {MARK_TABLE} (name VARCHAR(80) PRIMARY KEY, done_at VARCHAR(40))"
    ))


def _done(connection, name: str) -> bool:
    row = connection.execute(text(f"SELECT name FROM {MARK_TABLE} WHERE name = :n"), {"n": name}).first()
    return row is not None


def fix_opening_balances(day_totals) -> int:
    """Rehace el saldo inicial del 06/12 al 27/12 con la plata contada del día anterior.

    Devuelve cuántos días cambió. Corre una sola vez.
    """
    from app.routes.days import _recalculate_cash_fields

    with db.engine.begin() as connection:
        _ensure_mark_table(connection)
        if _done(connection, OPENING_FIX):
            return 0

    days = (
        BusinessDay.query
        .filter(BusinessDay.day >= OPENING_FIX_FROM, BusinessDay.day <= OPENING_FIX_TO)
        .order_by(BusinessDay.day.asc())
        .all()
    )
    changed = 0
    for bday in days:
        prev = (
            BusinessDay.query.filter(BusinessDay.day < bday.day)
            .order_by(BusinessDay.day.desc()).first()
        )
        new = (
            float(prev.actual_cash_balance)
            if prev is not None and prev.actual_cash_balance is not None else None
        )
        if bday.opening_cash_balance != new:
            bday.opening_cash_balance = new
            changed += 1
        _recalculate_cash_fields(bday, day_totals)
    db.session.commit()

    try:
        with db.engine.begin() as connection:
            connection.execute(
                text(f"INSERT INTO {MARK_TABLE} (name, done_at) VALUES (:n, :t)"),
                {"n": OPENING_FIX, "t": datetime.utcnow().isoformat(timespec="seconds")},
            )
    except Exception:  # noqa: BLE001 - otro proceso la marcó a la vez; el arreglo es el mismo
        pass
    return changed
