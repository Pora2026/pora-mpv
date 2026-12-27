"""Carga manual del día desde el celular (PORA Mobile -> API v2).

Hace lo mismo que la pantalla del día en la PC (``days.save_day`` y los
gastos), pero recibe JSON. Los campos que manda CAJA por la API v1 no se
tocan acá: ingresos de turnos, apps pendientes, Mercado Pago, ventas BNA,
efectivo retirado y caja operativa.
"""
from __future__ import annotations

from datetime import date, datetime
from math import isfinite

from app.extensions import db
from app.models import BusinessDay, ExpenseCategory, ExpenseEntry


ADMIN_CONTRACT_VERSION = 2

# Campo del JSON -> columna de BusinessDay. Todos admiten null (= vacío).
MANUAL_FIELDS = {
    "real_cash_profit": "real_cash_profit",
    "real_digital_profit": "real_digital_profit",
    "real_apps_collected": "real_apps_collected",
    "daily_bna_accredited": "daily_bna_accredited",
    "reserved_funds_balance": "reserved_funds_balance",
    "cash_real_balance": "actual_cash_balance",
}
NON_NEGATIVE = {"daily_bna_accredited", "reserved_funds_balance"}

# Lo que manda CAJA: se muestra en el celular, pero no se edita.
# Campo del JSON -> columna de BusinessDay.
CAJA_FIELDS = {
    "real_apps_pending": "real_apps_pending",
    "daily_mercadopago": "daily_mercadopago",
    "daily_bna": "daily_bna",
    "daily_cash_withdrawn": "daily_cash_withdrawn",
    "operating_cash_balance": "operating_cash_balance",
}
# El saldo inicial NO viene de CAJA: es la liquidez real contada al cierre
# del día anterior (efectivo + MP + bancos), igual que en la pantalla de la PC.
# La caja inicial de CAJA es el fondo de cambio y no sirve para esto.


# "Día sin gastos": se guarda como un gasto de $0 en esta categoría. Así no
# cambia el esquema de la base ni el formato de los respaldos.
NO_EXPENSES_CATEGORY = "Sin gastos"
NO_EXPENSES_KIND = "variable"


class AdminDayError(ValueError):
    """Dato inválido enviado desde el celular."""


def _owners():
    from app_owners import day_totals, ensure_shifts, recalc_day_status

    return ensure_shifts, recalc_day_status, day_totals


def _days_helpers():
    from app.routes.days import _recalculate_cash_fields, _reserved_funds_before

    return _recalculate_cash_fields, _reserved_funds_before


def parse_day(value: str) -> date:
    try:
        d = date.fromisoformat(str(value))
    except (TypeError, ValueError) as exc:
        raise AdminDayError("Fecha inválida; se espera AAAA-MM-DD.") from exc
    if d.weekday() == 6:
        raise AdminDayError("Domingo: no se trabaja.")
    return d


def _number(value, name: str, *, allow_none=True):
    if value is None or value == "":
        if allow_none:
            return None
        raise AdminDayError(f"{name} es obligatorio.")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise AdminDayError(f"{name} debe ser numérico.")
    result = float(value)
    if not isfinite(result):
        raise AdminDayError(f"{name} debe ser finito.")
    return result


def _get_or_create(d: date) -> BusinessDay:
    bday = BusinessDay.query.filter_by(day=d).first()
    if bday is None:
        ensure_shifts, _, _ = _owners()
        bday = BusinessDay(day=d, note="", status="draft")
        db.session.add(bday)
        db.session.flush()
        ensure_shifts(bday)
        db.session.flush()
    return bday


def _f(v):
    return None if v is None else float(v)


def day_view(day: str) -> dict:
    """Todo lo que necesita el celular para mostrar y cargar un día."""
    d = parse_day(day)
    bday = BusinessDay.query.filter_by(day=d).first()
    _, reserved_before = _days_helpers()

    shifts = {"MORNING": None, "AFTERNOON": None}
    manual = {k: None for k in MANUAL_FIELDS}
    caja = {k: None for k in CAJA_FIELDS}
    expenses = []
    note = ""
    status = "missing"
    expected = difference = None
    no_expenses = False

    if bday is not None:
        status = bday.status or "draft"
        note = bday.note or ""
        for s in bday.shifts:
            code = "MORNING" if s.shift.startswith("Ma") else "AFTERNOON"
            shifts[code] = _f(s.income)
        for key, col in MANUAL_FIELDS.items():
            manual[key] = _f(getattr(bday, col, None))
        for key, col in CAJA_FIELDS.items():
            caja[key] = _f(getattr(bday, col, None))
        expected = _f(getattr(bday, "expected_cash_balance", None))
        difference = _f(getattr(bday, "cash_difference", None))
        for e in sorted(bday.expenses, key=lambda x: (x.kind, x.id)):
            if _is_marker(e):
                no_expenses = True
                continue
            expenses.append({
                "id": e.id,
                "kind": e.kind,
                "category_id": e.category_id,
                "category": e.category.name if e.category else "",
                "amount": float(e.amount or 0),
                "note": e.note or "",
            })

    reconciliation = None
    opening_from_previous = False
    opening = None
    if bday is not None:
        reconciliation, opening_from_previous = _reconciliation(bday)
        opening = _f(bday.opening_cash_balance)
        expected = reconciliation["expected_cash"]
        difference = reconciliation["unexplained"]

    categories = {"variable": [], "fixed": []}
    for c in ExpenseCategory.query.order_by(ExpenseCategory.name.asc()).all():
        if c.kind == NO_EXPENSES_KIND and c.name == NO_EXPENSES_CATEGORY:
            continue
        if c.kind in categories:
            categories[c.kind].append({"id": c.id, "name": c.name})

    return {
        "ok": True,
        "contract_version": ADMIN_CONTRACT_VERSION,
        "day": d.isoformat(),
        "status": status,
        "note": note,
        "from_caja": {"shifts": shifts, **caja},
        "manual": manual,
        "reserved_funds_previous": float(reserved_before(d)),
        "expected_cash_balance": expected,
        "cash_difference": difference,
        "opening_balance": opening,
        "opening_from_previous": opening_from_previous,
        "no_expenses": no_expenses,
        "reconciliation": reconciliation,
        "expenses": expenses,
        "categories": categories,
    }


def fill_opening_from_previous(bday: BusinessDay) -> bool:
    """Si falta el saldo inicial, toma la plata contada del día anterior.

    Es lo mismo que precarga la pantalla del día en la PC.
    """
    if bday.opening_cash_balance is not None:
        return False
    prev = (
        BusinessDay.query.filter(BusinessDay.day < bday.day)
        .order_by(BusinessDay.day.desc()).first()
    )
    if prev is None or prev.actual_cash_balance is None:
        return False
    bday.opening_cash_balance = float(prev.actual_cash_balance)
    return True


def _reconciliation(bday: BusinessDay):
    """Mismos números que la pantalla del día en la PC (sólo lectura).

    Igual que la PC: si falta el saldo inicial, usa la plata contada del día
    anterior. No se guarda: el GET hace rollback.
    """
    ensure_shifts, recalc_day_status, day_totals = _owners()
    from app.routes.days import _day_reconciliation

    opening_from_previous = fill_opening_from_previous(bday)

    rc = _day_reconciliation(bday, day_totals, ensure_shifts, recalc_day_status)
    gap = rc["daily_reconciliation"]
    expected = rc["expected_cash"]
    unexplained = rc["unexplained_cash_difference"]
    pct = (
        abs(unexplained) / expected * 100.0
        if unexplained is not None and expected and expected > 0 else None
    )
    if pct is None:
        status = "Sin referencia"
    elif pct <= 1.0:
        status = "Aceptable"
    elif pct <= 5.0:
        status = "Atencion"
    else:
        status = "Critico"
    return {
        "explained_gap": _f(gap.get("explained_gap")),
        "apps_effect": _f(gap.get("apps_effect")),
        "operating_cash_change": _f(gap.get("operating_cash_change")),
        "reserve_change": _f(gap.get("reserve_change")),
        "bna_effect": _f(gap.get("bna_effect")),
        "expected_cash": _f(expected),
        "real_balance": _f(bday.actual_cash_balance),
        "unexplained": _f(unexplained),
        "unexplained_pct": pct,
        "unexplained_status": status,
    }, opening_from_previous


def _refresh(bday: BusinessDay) -> None:
    _, recalc_day_status, day_totals = _owners()
    recalc_cash, _ = _days_helpers()
    # Igual que al guardar en la PC: el saldo inicial queda fijado.
    fill_opening_from_previous(bday)
    if (
        bday.real_cash_profit is not None
        or bday.real_digital_profit is not None
        or bday.real_apps_collected is not None
    ):
        bday.real_profit = (
            float(bday.real_cash_profit or 0.0)
            + float(bday.real_digital_profit or 0.0)
            + float(bday.real_apps_collected or 0.0)
        )
    else:
        t = day_totals(bday)
        bday.real_profit = float(t.get("profit_adjusted", t["profit"]))
    db.session.flush()
    db.session.expire(bday, ["expenses"])
    recalc_cash(bday, day_totals)
    recalc_day_status(bday)


def save_manual(day: str, payload: dict) -> dict:
    """Guarda los campos manuales que vengan en el JSON.

    Un campo ausente no se toca. Un campo en null queda vacío, igual que
    borrar la casilla en la PC.
    """
    if not isinstance(payload, dict):
        raise AdminDayError("El cuerpo JSON debe ser un objeto.")
    d = parse_day(day)

    values = {}
    for key in MANUAL_FIELDS:
        if key in payload:
            v = _number(payload[key], key)
            if v is not None and key in NON_NEGATIVE and v < 0:
                raise AdminDayError(f"{key} no puede ser negativo.")
            values[key] = v
    note = payload.get("note")
    if note is not None and not isinstance(note, str):
        raise AdminDayError("note debe ser texto.")

    bday = _get_or_create(d)
    for key, v in values.items():
        col = MANUAL_FIELDS[key]
        if key == "reserved_funds_balance":
            old = getattr(bday, col, None)
            setattr(bday, col, v)
            if v is None:
                bday.reserved_funds_changed_at = None
            elif old is None or abs(float(old) - v) > 1e-9 or bday.reserved_funds_changed_at is None:
                bday.reserved_funds_changed_at = datetime.utcnow()
        else:
            setattr(bday, col, v)
    if note is not None:
        bday.note = note.strip()[:2000]

    _refresh(bday)
    return {"day": d.isoformat(), "updated": sorted(values) + (["note"] if note is not None else [])}


def add_expense(day: str, payload: dict) -> dict:
    if not isinstance(payload, dict):
        raise AdminDayError("El cuerpo JSON debe ser un objeto.")
    d = parse_day(day)
    kind = str(payload.get("kind") or "").strip().lower()
    if kind not in ("fixed", "variable"):
        raise AdminDayError("Tipo de gasto inválido.")
    try:
        cat_id = int(payload.get("category_id"))
    except (TypeError, ValueError) as exc:
        raise AdminDayError("Elegí una categoría.") from exc
    amount = _number(payload.get("amount"), "amount", allow_none=False)
    if amount <= 0:
        raise AdminDayError("El monto debe ser mayor a 0.")
    note = payload.get("note") or ""
    if not isinstance(note, str):
        raise AdminDayError("note debe ser texto.")

    cat = db.session.get(ExpenseCategory, cat_id)
    if cat is None or cat.kind != kind:
        raise AdminDayError("Categoría inválida.")

    if cat.name == NO_EXPENSES_CATEGORY and cat.kind == NO_EXPENSES_KIND:
        raise AdminDayError("Usá la casilla 'Sin gastos'.")

    bday = _get_or_create(d)
    # Un gasto real anula la marca de "sin gastos".
    for e in list(bday.expenses):
        if _is_marker(e):
            db.session.delete(e)
    entry = ExpenseEntry(business_day_id=bday.id, kind=kind, category_id=cat.id,
                         amount=amount, note=note.strip()[:500])
    db.session.add(entry)
    db.session.flush()
    _refresh(bday)
    return {"day": d.isoformat(), "id": entry.id}


def _is_marker(entry) -> bool:
    cat = entry.category
    return bool(cat and cat.kind == NO_EXPENSES_KIND and cat.name == NO_EXPENSES_CATEGORY
                and not float(entry.amount or 0))


def set_no_expenses(day: str, payload: dict) -> dict:
    """Marca o desmarca "hoy no hubo gastos"."""
    if not isinstance(payload, dict) or not isinstance(payload.get("value"), bool):
        raise AdminDayError("value debe ser true o false.")
    d = parse_day(day)
    bday = _get_or_create(d)
    markers = [e for e in bday.expenses if _is_marker(e)]
    real = [e for e in bday.expenses if not _is_marker(e)]
    if payload["value"]:
        if real:
            raise AdminDayError("Este día ya tiene gastos cargados. Borralos antes de marcar 'Sin gastos'.")
        if not markers:
            cat = ExpenseCategory.query.filter_by(kind=NO_EXPENSES_KIND, name=NO_EXPENSES_CATEGORY).first()
            if cat is None:
                cat = ExpenseCategory(kind=NO_EXPENSES_KIND, name=NO_EXPENSES_CATEGORY)
                db.session.add(cat)
                db.session.flush()
            db.session.add(ExpenseEntry(business_day_id=bday.id, kind=NO_EXPENSES_KIND,
                                        category_id=cat.id, amount=0.0, note="Día sin gastos"))
    else:
        for e in markers:
            db.session.delete(e)
    db.session.flush()
    _refresh(bday)
    return {"day": d.isoformat(), "no_expenses": payload["value"]}


def delete_expense(day: str, expense_id: int) -> dict:
    d = parse_day(day)
    entry = db.session.get(ExpenseEntry, int(expense_id))
    bday = BusinessDay.query.filter_by(day=d).first()
    if entry is None or bday is None or entry.business_day_id != bday.id:
        raise LookupError("Gasto no encontrado en ese día.")
    db.session.delete(entry)
    db.session.flush()
    _refresh(bday)
    return {"day": d.isoformat(), "deleted": int(expense_id)}
