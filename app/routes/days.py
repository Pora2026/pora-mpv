from datetime import datetime

from flask import Blueprint, request, redirect, url_for, flash
from flask_login import login_required
from sqlalchemy import func

from app.extensions import db
from app.models import BusinessDay, ShiftRecord, ExpenseCategory, ExpenseEntry
from app.utils.money import safe_float, ars
from app.utils.dates import is_sunday, parse_ymd, fmt_date_ar
from app.services.finance_service import (
    compute_expected_cash_balance,
    compute_cash_difference,
    compute_available_liquidity_change,
    compute_reserved_funds_change,
    resolve_reserved_funds_balance,
    compute_calc_liquid_reconciliation,
    compute_reconciliation_status,
)


days_bp = Blueprint("days_bp", __name__)


def _owners():
    from app_owners import render_page, ensure_shifts, recalc_day_status, day_totals, margin_bucket
    return render_page, ensure_shifts, recalc_day_status, day_totals, margin_bucket


def _money_input(v):
    return "" if v is None else str(float(v))


def _daily_liquidity(bday):
    """Liquidez ingresada durante el día, antes de gastos y reservas."""
    return (
        float(getattr(bday, "daily_mercadopago", 0.0) or 0.0)
        + float(getattr(bday, "daily_cash_withdrawn", 0.0) or 0.0)
        + float(getattr(bday, "real_apps_collected", 0.0) or 0.0)
        + float(getattr(bday, "daily_bna_accredited", 0.0) or 0.0)
    )


def _last_reserved_change_before(day):
    return (
        BusinessDay.query
        .filter(BusinessDay.day < day)
        .filter(BusinessDay.reserved_funds_balance.isnot(None))
        .order_by(BusinessDay.day.desc())
        .first()
    )


def _reserved_funds_before(day):
    previous_change = _last_reserved_change_before(day)
    if previous_change is None:
        return 0.0
    return max(
        float(getattr(previous_change, "reserved_funds_balance", 0.0) or 0.0),
        0.0,
    )


def _reserved_funds_context(bday):
    previous_reserved = _reserved_funds_before(bday.day)
    explicit_reserved = getattr(bday, "reserved_funds_balance", None)
    effective_reserved = resolve_reserved_funds_balance(
        previous_reserved,
        explicit_reserved,
    )
    reserve_change = compute_reserved_funds_change(
        previous_reserved,
        effective_reserved,
    )
    return previous_reserved, effective_reserved, reserve_change


def _operating_cash_context(bday):
    """Caja operativa al cierre anterior y al cierre del día actual."""

    previous_day = (
        BusinessDay.query
        .filter(BusinessDay.day < bday.day)
        .order_by(BusinessDay.day.desc())
        .first()
    )
    previous_balance = (
        getattr(previous_day, "operating_cash_balance", None)
        if previous_day is not None
        else None
    )
    current_balance = getattr(bday, "operating_cash_balance", None)
    return previous_balance, current_balance


def _recalculate_cash_fields(bday, day_totals_fn):
    """
    Recalcula los campos persistidos de caja con los datos vigentes del día.

    Debe ejecutarse después de guardar la liquidez y también después de
    agregar o eliminar gastos, para evitar saldos esperados desactualizados.
    """
    totals = day_totals_fn(bday)
    _, _, reserve_change = _reserved_funds_context(bday)
    expected_cash = compute_expected_cash_balance(
        opening_balance=getattr(bday, "opening_cash_balance", None),
        cash_income=_daily_liquidity(bday),
        paid_expenses=totals["expense_total"],
        reserved_funds_change=reserve_change,
    )

    bday.expected_cash_balance = expected_cash

    if getattr(bday, "actual_cash_balance", None) is not None:
        bday.cash_difference = compute_cash_difference(
            expected_balance=expected_cash,
            actual_balance=bday.actual_cash_balance,
        )
    else:
        bday.cash_difference = None

    return expected_cash


@days_bp.get("/days/go")
@login_required
def days_go():
    day = (request.args.get("day") or "").strip()
    if not day:
        return redirect(url_for("dashboard_bp.dashboard_finanzas"))
    return redirect(url_for("days_bp.edit_day", day=day))


@days_bp.get("/days")
@login_required
def list_days():
    render_page, ensure_shifts, recalc_day_status, day_totals, margin_bucket = _owners()

    days = BusinessDay.query.order_by(BusinessDay.day.desc()).limit(180).all()

    trs = ""
    for d in days:
        if is_sunday(d.day):
            continue
        ensure_shifts(d)
        recalc_day_status(d)
        totals = day_totals(d)

        status_pill = "<span class='pill ok'>complete</span>" if d.status == "complete" else "<span class='pill warn'>draft</span>"
        adjusted_profit = float(
            totals.get("profit_adjusted", totals["profit"]) or 0.0
        )
        profit_cls = "neg" if adjusted_profit < 0 else ""

        m = (
            adjusted_profit / totals["income"] * 100.0
            if totals["income"]
            else None
        )
        mlabel, mclass = margin_bucket(m)

        trs += (
            f"<tr>"
            f"<td><a href='/days/{d.day}'>{fmt_date_ar(d.day)}</a></td>"
            f"<td class='num'>{ars(totals['income'])}</td>"
            f"<td class='num'>{ars(totals['expense_total'])}</td>"
            f"<td class='num {profit_cls}'>{ars(adjusted_profit)}</td>"
            f"<td>{status_pill}</td>"
            f"<td><span class='{mclass}'>{mlabel}</span></td>"
            f"</tr>"
        )

    if not trs:
        trs = "<tr><td colspan='6' class='muted'>Todavía no cargaste ningún día.</td></tr>"

    body = f"""
    <h1>Días</h1>

    <div class="card">
      <h3>Listado de días cargados</h3>
      <table>
        <thead>
          <tr>
            <th>Fecha</th>
            <th class="num">Ingresos</th>
            <th class="num">Gastos</th>
            <th class="num">Ganancia</th>
            <th>Estado</th>
            <th>Estado del día</th>
          </tr>
        </thead>
        <tbody>{trs}</tbody>
      </table>
    </div>
    """
    db.session.commit()
    return render_page(body, show_nav=True)


def _day_reconciliation(bday, day_totals, ensure_shifts, recalc_day_status):
    """Liquidez, saldo esperado, brecha explicada y diferencia sin explicar.

    Lo usan la pantalla del día (PC) y la API v2 del celular, para que
    los dos muestren exactamente los mismos números.
    """
    totals = day_totals(bday)
    daily_liquidity = _daily_liquidity(bday)

    previous_reserved_funds, fondos_reservados_disponibles, reserve_change = (
        _reserved_funds_context(bday)
    )

    net_daily_liquidity = compute_available_liquidity_change(
        cash_income=daily_liquidity,
        paid_expenses=totals["expense_total"],
        previous_reserved_funds=previous_reserved_funds,
        current_reserved_funds=fondos_reservados_disponibles,
    )

    previous_operating_cash, current_operating_cash = _operating_cash_context(bday)

    expected_cash = compute_expected_cash_balance(
        opening_balance=getattr(bday, "opening_cash_balance", None),
        cash_income=daily_liquidity,
        paid_expenses=totals["expense_total"],
        reserved_funds_change=reserve_change,
    )

    real_cash_difference = compute_cash_difference(
        expected_balance=expected_cash,
        actual_balance=getattr(bday, "actual_cash_balance", None),
    )

    cash_difference_percent = 0.0

    if expected_cash > 0:
        cash_difference_percent = (
            abs(real_cash_difference) / expected_cash
        ) * 100
    
    cash_status_class = (
        "income"
        if cash_difference_percent <= 2
        else "profit"
        if cash_difference_percent <= 10
        else "expense"
    )

    # Saldos acumulados del mes. Deben coincidir exactamente con las tres
    # curvas acumuladas del dashboard: todas parten de la misma base real
    # disponible al cierre del mes anterior.
    month_start = bday.day.replace(day=1)

    period_days = (
        BusinessDay.query
        .filter(BusinessDay.day >= month_start)
        .filter(BusinessDay.day <= bday.day)
        .order_by(BusinessDay.day.asc())
        .all()
    )

    previous_month_close = (
        BusinessDay.query
        .filter(BusinessDay.day < month_start)
        .filter(BusinessDay.actual_cash_balance.isnot(None))
        .order_by(BusinessDay.day.desc())
        .first()
    )

    if previous_month_close is not None:
        base_real_mes = float(previous_month_close.actual_cash_balance or 0.0)
    elif period_days:
        base_real_mes = float(
            getattr(period_days[0], "opening_cash_balance", 0.0) or 0.0
        )
    else:
        base_real_mes = 0.0

    calc_result_running = 0.0
    liquid_result_running = 0.0
    ganancia_calculada_acumulada = base_real_mes
    ganancia_liquida_acumulada = base_real_mes

    # La conciliación acumulada debe usar componentes acumulados del mismo
    # período. Si se compara una brecha acumulada contra explicaciones sólo
    # del día seleccionado, se mezclan magnitudes de distinto alcance.
    month_open_reserved_funds = _reserved_funds_before(month_start)
    running_reserved_funds = month_open_reserved_funds

    previous_month_day = (
        BusinessDay.query
        .filter(BusinessDay.day < month_start)
        .order_by(BusinessDay.day.desc())
        .first()
    )
    month_open_operating_cash = (
        getattr(previous_month_day, "operating_cash_balance", None)
        if previous_month_day is not None
        else None
    )

    apps_gross_acumulado = 0.0
    apps_collected_acumulado = 0.0
    bna_sales_acumulado = 0.0
    bna_accredited_acumulado = 0.0

    for dia_periodo in period_days:
        if is_sunday(dia_periodo.day):
            continue

        ensure_shifts(dia_periodo)
        recalc_day_status(dia_periodo)
        totales_periodo = day_totals(dia_periodo)

        expense_periodo = float(totales_periodo["expense_total"] or 0.0)

        apps_gross_acumulado += float(
            getattr(dia_periodo, "real_apps_pending", 0.0) or 0.0
        )
        apps_collected_acumulado += float(
            getattr(dia_periodo, "real_apps_collected", 0.0) or 0.0
        )
        bna_sales_acumulado += float(getattr(dia_periodo, "daily_bna", 0.0) or 0.0)
        bna_accredited_acumulado += float(getattr(dia_periodo, "daily_bna_accredited", 0.0) or 0.0)

        has_calc_data = (
            abs(float(totales_periodo["income"] or 0.0)) > 1e-9
            or abs(expense_periodo) > 1e-9
            or getattr(dia_periodo, "real_apps_pending", None) is not None
        )

        if has_calc_data:
            ganancia_calculada_dia = float(
                totales_periodo.get(
                    "profit_adjusted",
                    totales_periodo["profit"],
                )
                or 0.0
            )
            calc_result_running += ganancia_calculada_dia
            ganancia_calculada_acumulada = (
                base_real_mes + calc_result_running
            )

        liquidez_diaria_periodo = (
            float(getattr(dia_periodo, "daily_mercadopago", 0.0) or 0.0)
            + float(getattr(dia_periodo, "daily_cash_withdrawn", 0.0) or 0.0)
            + float(getattr(dia_periodo, "real_apps_collected", 0.0) or 0.0)
            + float(getattr(dia_periodo, "daily_bna_accredited", 0.0) or 0.0)
        )

        explicit_reserved = getattr(
            dia_periodo,
            "reserved_funds_balance",
            None,
        )
        current_reserved_funds = resolve_reserved_funds_balance(
            running_reserved_funds,
            explicit_reserved,
        )

        has_liquid_activity = (
            getattr(dia_periodo, "daily_mercadopago", None) is not None
            or getattr(dia_periodo, "daily_cash_withdrawn", None) is not None
            or getattr(dia_periodo, "real_apps_collected", None) is not None
            or getattr(dia_periodo, "daily_bna_accredited", None) is not None
            or explicit_reserved is not None
            or abs(expense_periodo) > 1e-9
        )

        if has_liquid_activity:
            ganancia_liquida_dia_periodo = compute_available_liquidity_change(
                cash_income=liquidez_diaria_periodo,
                paid_expenses=expense_periodo,
                previous_reserved_funds=running_reserved_funds,
                current_reserved_funds=current_reserved_funds,
            )

            # Igual que en el dashboard, la acumulada violeta parte de la base
            # real del cierre anterior y luego suma únicamente movimientos de
            # liquidez. No toma como nueva base los saldos reales intermedios.
            liquid_result_running += ganancia_liquida_dia_periodo
            ganancia_liquida_acumulada = (
                base_real_mes + liquid_result_running
            )

        running_reserved_funds = current_reserved_funds

    fondos_reservados_disponibles = running_reserved_funds

    # Conciliación acumulada al día seleccionado. La brecha Calculado vs
    # Líquido y sus tres explicaciones (Apps, caja operativa y reservas) se
    # calculan sobre exactamente el mismo período: desde el inicio del mes
    # hasta el día seleccionado. De esta manera el residual puede ser cero,
    # pero sólo cuando la brecha realmente queda explicada.
    daily_reconciliation = compute_calc_liquid_reconciliation(
        calculated_profit=ganancia_calculada_acumulada,
        liquid_profit=ganancia_liquida_acumulada,
        apps_gross=apps_gross_acumulado,
        apps_collected=apps_collected_acumulado,
        bna_sales=bna_sales_acumulado,
        bna_accredited=bna_accredited_acumulado,
        previous_operating_cash=month_open_operating_cash,
        current_operating_cash=current_operating_cash,
        previous_reserved_funds=month_open_reserved_funds,
        current_reserved_funds=fondos_reservados_disponibles,
    )
    # Control independiente: el residuo calculada vs. liquida puede
    # ser casi cero por construccion y no representa un arqueo real.
    has_independent_balance = (
        getattr(bday, "opening_cash_balance", None) is not None
        and getattr(bday, "actual_cash_balance", None) is not None
    )
    unexplained_cash_difference = (
        real_cash_difference if has_independent_balance else None
    )

    # Semaforo sobre la magnitud de la diferencia, relativa al saldo esperado.
    # Si la base es cero o negativa no se asigna color para evitar falsas alertas.
    unexplained_pct = (
        abs(unexplained_cash_difference) / expected_cash * 100.0
        if unexplained_cash_difference is not None and expected_cash > 0
        else None
    )
    if unexplained_pct is None:
        unexplained_card_style = "background:rgba(107,114,128,.08); border:1px solid rgba(107,114,128,.20);"
        unexplained_status = "Sin referencia"
    elif unexplained_pct <= 1.0:
        unexplained_card_style = "background:rgba(22,163,74,.10); border:1px solid rgba(22,163,74,.24);"
        unexplained_status = "Aceptable"
    elif unexplained_pct <= 5.0:
        unexplained_card_style = "background:rgba(245,158,11,.12); border:1px solid rgba(245,158,11,.30);"
        unexplained_status = "Atencion"
    else:
        unexplained_card_style = "background:rgba(220,38,38,.14); border:1px solid rgba(220,38,38,.45);"
        unexplained_status = "Critico"
    unexplained_status_text = (
        f"{unexplained_status} · {unexplained_pct:.2f}% del saldo esperado"
        if unexplained_pct is not None else unexplained_status
    )
    return {
        "daily_liquidity": daily_liquidity,
        "daily_reconciliation": daily_reconciliation,
        "expected_cash": expected_cash,
        "fondos_reservados_disponibles": fondos_reservados_disponibles,
        "ganancia_calculada_acumulada": ganancia_calculada_acumulada,
        "ganancia_liquida_acumulada": ganancia_liquida_acumulada,
        "has_independent_balance": has_independent_balance,
        "net_daily_liquidity": net_daily_liquidity,
        "previous_reserved_funds": previous_reserved_funds,
        "unexplained_card_style": unexplained_card_style,
        "unexplained_cash_difference": unexplained_cash_difference,
        "unexplained_status_text": unexplained_status_text,
    }


@days_bp.get("/days/<day>")
@login_required
def edit_day(day):
    render_page, ensure_shifts, recalc_day_status, day_totals, _ = _owners()

    try:
        d = parse_ymd(day)
    except ValueError:
        flash("Fecha inválida.", "error")
        return redirect(url_for("days_bp.list_days"))

    if is_sunday(d):
        flash("Domingo: no se trabaja. No se crea día.", "error")
        return redirect(url_for("dashboard_bp.dashboard_finanzas"))

    bday = BusinessDay.query.filter_by(day=d).first()
    if not bday:
        bday = BusinessDay(day=d, note="", status="draft")
        db.session.add(bday)
        db.session.flush()
        ensure_shifts(bday)
        db.session.commit()

    ensure_shifts(bday)
    recalc_day_status(bday)
    db.session.commit()
    
    if bday.opening_cash_balance is None:
        prev_day = (
            BusinessDay.query
            .filter(BusinessDay.day < bday.day)
            .order_by(BusinessDay.day.desc())
            .first()
        )

        if prev_day and prev_day.actual_cash_balance is not None:
            bday.opening_cash_balance = float(prev_day.actual_cash_balance)

    var_cats = ExpenseCategory.query.filter_by(kind="variable").order_by(ExpenseCategory.name.asc()).all()
    fix_cats = ExpenseCategory.query.filter_by(kind="fixed").order_by(ExpenseCategory.name.asc()).all()

    var_options = "".join(f"<option value='{c.id}'>{c.name}</option>" for c in var_cats) or "<option value='' disabled selected>Sin categorías</option>"
    fix_options = "".join(f"<option value='{c.id}'>{c.name}</option>" for c in fix_cats) or "<option value='' disabled selected>Sin categorías</option>"

    var_rows = ""
    fix_rows = ""
    for e in sorted(bday.expenses, key=lambda x: x.created_at, reverse=True):
        row = (
            "<tr>"
            f"<td>{e.category.name}</td>"
            f"<td class='num'>{ars(e.amount)}</td>"
            f"<td>{(e.note or '')}</td>"
            f"<td class='num'><form method='post' action='/days/{bday.day}/expense/{e.id}/delete' style='margin:0;'><button class='btn' type='submit'>Borrar</button></form></td>"
            "</tr>"
        )
        if e.kind == "variable":
            var_rows += row
        else:
            fix_rows += row

    if not var_rows:
        var_rows = "<tr><td colspan='4' class='muted'>Todavía no cargaste gastos variables.</td></tr>"
    if not fix_rows:
        fix_rows = "<tr><td colspan='4' class='muted'>Todavía no cargaste gastos fijos.</td></tr>"

    shifts = {s.shift: s for s in bday.shifts}
    totals = day_totals(bday)

    def v(sh, field):
        s = shifts.get(sh)
        return str(getattr(s, field) or 0) if s else "0"

    def n(sh):
        s = shifts.get(sh)
        return (s.note or "") if s else ""

    real_cash = getattr(bday, "real_cash_profit", None)
    real_digital = getattr(bday, "real_digital_profit", None)
    real_apps = getattr(bday, "real_apps_pending", None)

    if real_cash is None and getattr(bday, "real_profit", None) is not None:
        real_cash = float(bday.real_profit)
    if real_digital is None:
        real_digital = 0.0 if getattr(bday, "real_profit", None) is not None else None

    _rc = _day_reconciliation(bday, day_totals, ensure_shifts, recalc_day_status)
    daily_liquidity = _rc["daily_liquidity"]
    daily_reconciliation = _rc["daily_reconciliation"]
    expected_cash = _rc["expected_cash"]
    fondos_reservados_disponibles = _rc["fondos_reservados_disponibles"]
    ganancia_calculada_acumulada = _rc["ganancia_calculada_acumulada"]
    ganancia_liquida_acumulada = _rc["ganancia_liquida_acumulada"]
    has_independent_balance = _rc["has_independent_balance"]
    net_daily_liquidity = _rc["net_daily_liquidity"]
    previous_reserved_funds = _rc["previous_reserved_funds"]
    unexplained_card_style = _rc["unexplained_card_style"]
    unexplained_cash_difference = _rc["unexplained_cash_difference"]
    unexplained_status_text = _rc["unexplained_status_text"]

    # La curva verde acumulada representa directamente la liquidez real
    # disponible contada al cierre del día.
    ganancia_real_acumulada_mes = (
        float(bday.actual_cash_balance)
        if getattr(bday, "actual_cash_balance", None) is not None
        else None
    )

    reserve_explicit_value = getattr(bday, "reserved_funds_balance", None)
    reserve_placeholder_value = ars(previous_reserved_funds)
    reserve_changed_at = getattr(bday, "reserved_funds_changed_at", None)
    if reserve_explicit_value is None:
        reserve_help = (
            f"Sin cambio hoy: se mantienen {ars(fondos_reservados_disponibles)}. "
            "Cargá el saldo total si cambia; escribí 0 para liberar todo."
        )
    elif reserve_changed_at is not None:
        reserve_help = (
            f"Modificación explícita registrada el "
            f"{reserve_changed_at.strftime('%d/%m/%Y %H:%M')}."
        )
    else:
        reserve_help = "Modificación explícita del saldo total reservado para este día."

    body = f"""
    <h1>Editar día {fmt_date_ar(bday.day)}</h1>

    <div class="card">
      <h3>Bloque 1 · Datos generales del día</h3>
      <form method="post" action="/days/{bday.day}/save">
        <label>Nota del día</label>
        <textarea name="note">{bday.note or ""}</textarea>

        <div class="grid" style="margin-top:12px;">
          <div class="card">
            <h3>Turno Mañana</h3>
           
            <label>Ingreso</label>
            <input name="Mañana_income" value="{v("Mañana","income")}" />
            <div style="height:10px;"></div>

            <label>Nota turno</label>
            <textarea name="Mañana_note">{n("Mañana")}</textarea>
          </div>

          <div class="card">
            <h3>Turno Tarde</h3>

            <label>Ingreso</label>
            <input name="Tarde_income" value="{v("Tarde","income")}" />
            <div style="height:10px;"></div>

            <label>Nota turno</label>
            <textarea name="Tarde_note">{n("Tarde")}</textarea>
          </div>
        </div>

        <div class="card" style="margin:12px 0 0;">
          <h3>Bloque 2 · Ganancia real y desfase explicado</h3>
          <p class="muted" style="margin-top:0;">
            La ganancia real representa lo efectivamente cobrado. “Apps pendientes” sirve para explicar parte del desfase contra la calculada, sin sumarlo a caja real.
          </p>

        <div class="grid3">
            <div>
              <label>Ganancia en efectivo</label>
              <input name="real_cash_profit" value="{_money_input(real_cash)}" placeholder="Ej: 250000" />
            </div>

            <div>
              <label>Ganancia digital</label>
              <input name="real_digital_profit" value="{_money_input(real_digital)}" placeholder="Ej: 180000" />
            </div>

            <div>
              <label>Apps pendientes (PY + Rappi)</label>
              <input name="real_apps_pending" value="{_money_input(real_apps)}" placeholder="Ej: 95000" />
            </div>

            <div>
              <label>Apps cobradas</label>
              <input name="real_apps_collected" value="{_money_input(getattr(bday, 'real_apps_collected', None))}" placeholder="Ej: 120000" />
            </div>
            
            <div>
              <label>Ventas BNA (informadas por CAJA)</label>
              <input value="{_money_input(getattr(bday, 'daily_bna', None))}" readonly
                     style="background:#f3f4f6;" placeholder="Pendiente de sincronización" />
              <div class="muted">Incluidas en ingresos de turnos; no se suman nuevamente.</div>
            </div>

            <div>
              <label>Acreditación BNA confirmada (fecha de este día)</label>
              <input name="daily_bna_accredited" type="number" step="0.01" min="0"
                     value="{_money_input(getattr(bday, 'daily_bna_accredited', None))}"
                     placeholder="Ej: 150000" />
              <div class="muted">Sólo depósitos verificados en el banco; no usar fechas previstas.</div>
            </div>

            <div>
              <label>Mercado Pago diario</label>
              <input name="daily_mercadopago"
                     value="{_money_input(getattr(bday, 'daily_mercadopago', None))}"
                     placeholder="Ej: 250000" />
            </div>

            <div>
              <label>Efectivo retirado</label>
              <input name="daily_cash_withdrawn"
                     value="{_money_input(getattr(bday, 'daily_cash_withdrawn', None))}"
                     placeholder="Ej: 180000" />
            </div>

            <div>
              <label>Saldo inicial caja</label>
              <input name="cash_opening_balance" value="{_money_input(getattr(bday, 'opening_cash_balance', None))}" placeholder="Ej: 50000" />
            </div>

            <div>
              <label>Fondos reservados (saldo vigente)</label>
              <input name="reserved_funds_balance"
                     value="{_money_input(reserve_explicit_value)}"
                     placeholder="{reserve_placeholder_value}" />
              <div class="muted">{reserve_help}</div>
            </div>

            <div>
              <label>Caja operativa al cierre</label>
              <input name="operating_cash_balance"
                     value="{_money_input(getattr(bday, 'operating_cash_balance', None))}"
                     placeholder="Ej: 23670" />
              <div class="muted">Fondo de cambio del local. Existe, pero no se considera liquidez disponible.</div>
            </div>

            <div>
              <label>Liquidez real disponible (plata contada)</label>
              <input name="cash_real_balance" value="{_money_input(getattr(bday, 'actual_cash_balance', None))}" placeholder="Ej: 145000" />
            </div>
        </div>

        <div style="height:12px;"></div>
        <button class="btn primary" type="submit">Guardar</button>
      </form>
    </div>

    <div class="grid">
      <div class="card">
        <h3>Bloque 3 · Gastos variables</h3>
        <div style="display:flex; justify-content:space-between; align-items:center; gap:10px; flex-wrap:wrap;">
          <a class="btn" href="/categories/manage?kind=variable&day={bday.day}">Administrar / editar categorías</a>
        </div>

        <form method="post" action="/categories/add" class="inline" style="margin-bottom:10px;">
          <input type="hidden" name="day" value="{bday.day}" />
          <input type="hidden" name="kind" value="variable" />
          <div class="field">
            <label>Nueva categoría (variable)</label>
            <input name="name" placeholder="Ej: Cangiano, Verdulería, Harina..." />
          </div>
          <div style="min-width:180px;">
            <label>&nbsp;</label>
            <button class="btn" type="submit" style="width:100%;">Agregar categoría</button>
          </div>
        </form>

        <form method="post" action="/days/{bday.day}/expense/add" class="inline">
          <input type="hidden" name="kind" value="variable" />
          <div class="field">
            <label>Categoría</label>
            <select name="category_id" {"disabled" if not var_cats else ""}>
              {var_options}
            </select>
          </div>
          <div class="field">
            <label>Monto</label>
            <input name="amount" placeholder="Ej: 250000" />
          </div>
          <div class="field">
            <label>Nota (opcional)</label>
            <input name="note" placeholder="Ej: Factura 0001-..." />
          </div>
          <div style="min-width:180px;">
            <label>&nbsp;</label>
            <button class="btn primary" type="submit" style="width:100%;" {"disabled" if not var_cats else ""}>Agregar gasto</button>
          </div>
        </form>

        <div style="height:10px;"></div>
        <table>
          <thead><tr><th>Categoría</th><th class="num">Monto</th><th>Nota</th><th class="num">Acción</th></tr></thead>
          <tbody>{var_rows}</tbody>
        </table>
      </div>

      <div class="card">
        <h3>Bloque 4 · Gastos fijos</h3>
        <div style="display:flex; justify-content:space-between; align-items:center; gap:10px; flex-wrap:wrap;">
          <a class="btn" href="/categories/manage?kind=fixed&day={bday.day}">Administrar / editar categorías</a>
        </div>

        <form method="post" action="/categories/add" class="inline" style="margin-bottom:10px;">
          <input type="hidden" name="day" value="{bday.day}" />
          <input type="hidden" name="kind" value="fixed" />
          <div class="field">
            <label>Nueva categoría (fijo)</label>
            <input name="name" placeholder="Ej: Alquiler, Sueldo Paula, Impuestos..." />
          </div>
          <div style="min-width:180px;">
            <label>&nbsp;</label>
            <button class="btn" type="submit" style="width:100%;">Agregar categoría</button>
          </div>
        </form>

        <form method="post" action="/days/{bday.day}/expense/add" class="inline">
          <input type="hidden" name="kind" value="fixed" />
          <div class="field">
            <label>Categoría</label>
            <select name="category_id" {"disabled" if not fix_cats else ""}>
              {fix_options}
            </select>
          </div>
          <div class="field">
            <label>Monto</label>
            <input name="amount" placeholder="Ej: 500000" />
          </div>
          <div class="field">
            <label>Nota (opcional)</label>
            <input name="note" placeholder="Ej: Mes Febrero" />
          </div>
          <div style="min-width:180px;">
            <label>&nbsp;</label>
            <button class="btn primary" type="submit" style="width:100%;" {"disabled" if not fix_cats else ""}>Agregar gasto</button>
          </div>
        </form>

        <div style="height:10px;"></div>
        <table>
          <thead><tr><th>Categoría</th><th class="num">Monto</th><th>Nota</th><th class="num">Acción</th></tr></thead>
          <tbody>{fix_rows}</tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3>Bloque 5 · Totales del día</h3>
      <div class="grid4">

      <div class="kpi blue" style="padding:14px;">
        <div class="label">Ingresos</div>
        <div class="value">{ars(totals["income"])}</div>
      </div>
      
      <div class="kpi expense" style="padding:14px; grid-row: span 2;">
        <div class="label">Gasto total</div>
        <div class="value">{ars(totals["expense_total"])}</div>
        <div class="muted">
          Variable: {ars(totals["variable_expense"])}
          · Fijo: {ars(totals["fixed_expense"])}
        </div>
      </div>       
      
      <div class="kpi blue" style="padding:14px;">
        <div class="label">Ganancia calculada ajustada</div>
        <div class="value">{ars(totals.get("profit_adjusted", totals["profit"]))}</div>
        <div class="muted">
          Descuenta {ars(totals.get("apps_retention_estimate", 0.0))}
          estimados de comisiones, impuestos y cargos de apps
        </div>
      </div>

    <div class="kpi blue" style="padding:14px;">
        <div class="label">Ganancia calculada acumulada</div>

        <div class="value">{ars(ganancia_calculada_acumulada)}</div>

        <div class="muted">
          Saldo calculado proyectado desde la base real de apertura del mes
        </div>       
    </div>        
      
      <div class="kpi blue" style="padding:14px;">
        <div class="label">Liquidez diaria</div>
        <div class="value">{ars(daily_liquidity)}</div>
      </div>

      <div class="kpi profit" style="padding:14px;">
        <div class="label">Ganancia líquida</div>
        <div class="value">{ars(net_daily_liquidity)}</div>
        <div class="muted">Incluye altas o liberaciones de fondos reservados</div>
      </div>

    <div class="kpi profit" style="padding:14px;">

        <div class="label">Liquidez acumulada</div>

        <div class="value">
            {ars(ganancia_liquida_acumulada)}
        </div>

        <div class="muted">
          Base real de apertura + suma de ganancias líquidas diarias del mes
        </div>

      </div>

      <div class="kpi income" style="padding:14px;">
        <div class="label">Ganancia real acumulada</div>
        <div class="value">
          {ars(ganancia_real_acumulada_mes) if ganancia_real_acumulada_mes is not None else "—"}
        </div>
        <div class="muted">
          Liquidez real disponible contada al cierre del día
        </div>
      </div>

      <div class="kpi" style="padding:14px;">
        <div class="label">Fondos reservados disponibles</div>
        <div class="value">{ars(fondos_reservados_disponibles)}</div>
        <div class="muted">
          Saldo persistente; solo cambia cuando lo modificás explícitamente
        </div>
      </div>

      <div class="kpi" style="padding:14px; background:rgba(107,114,128,.08); border:1px solid rgba(107,114,128,.20);">
        <div class="label">Brecha explicada</div>
        <div class="value">{ars(daily_reconciliation["explained_gap"]) if daily_reconciliation["explained_gap"] is not None else "—"}</div>
        <div class="muted">
          Apps: {ars(daily_reconciliation["apps_effect"])} ·
          Caja: {ars(daily_reconciliation["operating_cash_change"]) if daily_reconciliation["operating_cash_change"] is not None else "—"} ·
          Reservas: {ars(daily_reconciliation["reserve_change"])} ·
          BNA: {ars(daily_reconciliation["bna_effect"]) if daily_reconciliation["bna_effect"] is not None else "—"}
        </div>
      </div>

      <div class="kpi" style="padding:14px; {unexplained_card_style}">
        <div class="label">Diferencia sin explicar</div>
        <div class="value">{ars(unexplained_cash_difference) if unexplained_cash_difference is not None else "Sin datos"}</div>
        <div class="muted" style="font-weight:700;">{unexplained_status_text}</div>
        <div class="muted">
          {f"Esperado: {ars(expected_cash)} · Real: {ars(bday.actual_cash_balance)}" if has_independent_balance else "Falta saldo de apertura o saldo real declarado"}
        </div>
      </div>
    </div>
    """
    return render_page(body, show_nav=True)


@days_bp.post("/days/<day>/save")
@login_required
def save_day(day):
    _, ensure_shifts, recalc_day_status, day_totals, _ = _owners()

    d = parse_ymd(day)
    if is_sunday(d):
        flash("Domingo: no se trabaja. No se guarda día.", "error")
        return redirect(url_for("dashboard_bp.dashboard_finanzas"))

    bday = BusinessDay.query.filter_by(day=d).first()
    if not bday:
        flash("Día no encontrado.", "error")
        return redirect(url_for("days_bp.list_days"))

    # Validar antes de modificar el día; evitar depósitos ficticios o duplicados.
    credit_raw = (request.form.get("daily_bna_accredited") or "").strip()
    from math import isfinite
    try:
        credit = None if not credit_raw else float(credit_raw.replace(",", "."))
        if credit is not None and (not isfinite(credit) or credit < 0):
            raise ValueError
    except ValueError:
        flash("La acreditación BNA debe ser un importe válido no negativo.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))
    bday.daily_bna_accredited = credit
    bday.note = (request.form.get("note") or "").strip()
    ensure_shifts(bday)

    for sh in ("Mañana", "Tarde"):
        sr = ShiftRecord.query.filter_by(business_day_id=bday.id, shift=sh).first()
        if not sr:
            sr = ShiftRecord(business_day=bday, shift=sh)
            db.session.add(sr)

        sr.income = safe_float(request.form.get(f"{sh}_income"))
        sr.note = (request.form.get(f"{sh}_note") or "").strip()
        sr.is_closed = bool(sr.income and sr.income > 0)

    cash_raw = (request.form.get("real_cash_profit") or "").strip()
    digital_raw = (request.form.get("real_digital_profit") or "").strip()
    apps_raw = (request.form.get("real_apps_pending") or "").strip()
    apps_collected_raw = (request.form.get("real_apps_collected") or "").strip()
    mercadopago_raw = (request.form.get("daily_mercadopago") or "").strip()
    withdrawn_raw = (request.form.get("daily_cash_withdrawn") or "").strip()
    opening_raw = (request.form.get("cash_opening_balance") or "").strip()
    reserved_funds_raw = (request.form.get("reserved_funds_balance") or "").strip()
    operating_cash_raw = (request.form.get("operating_cash_balance") or "").strip()
    real_balance_raw = (request.form.get("cash_real_balance") or "").strip()
    bday.real_apps_collected = None if apps_collected_raw == "" else safe_float(apps_collected_raw)
    bday.daily_mercadopago = None if mercadopago_raw == "" else safe_float(mercadopago_raw)
    bday.daily_cash_withdrawn = None if withdrawn_raw == "" else safe_float(withdrawn_raw)

    bday.real_cash_profit = None if cash_raw == "" else safe_float(cash_raw)
    bday.real_digital_profit = None if digital_raw == "" else safe_float(digital_raw)
    bday.real_apps_pending = None if apps_raw == "" else safe_float(apps_raw)
    bday.opening_cash_balance = None if opening_raw == "" else safe_float(opening_raw)
    bday.operating_cash_balance = (
        None if operating_cash_raw == "" else safe_float(operating_cash_raw)
    )
    if bday.operating_cash_balance is not None and bday.operating_cash_balance < 0:
        flash("La caja operativa no puede ser negativa.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))

    old_reserved_explicit = getattr(bday, "reserved_funds_balance", None)
    new_reserved_explicit = (
        None
        if reserved_funds_raw == ""
        else safe_float(reserved_funds_raw)
    )
    if new_reserved_explicit is not None and new_reserved_explicit < 0:
        flash("Los fondos reservados no pueden ser negativos.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))

    if new_reserved_explicit is None:
        # Vacío significa que ese día no modifica el estado del fondo.
        bday.reserved_funds_balance = None
        bday.reserved_funds_changed_at = None
    else:
        changed = (
            old_reserved_explicit is None
            or abs(float(old_reserved_explicit) - float(new_reserved_explicit)) > 1e-9
        )
        bday.reserved_funds_balance = new_reserved_explicit
        if changed or getattr(bday, "reserved_funds_changed_at", None) is None:
            bday.reserved_funds_changed_at = datetime.utcnow()

    # ``safe_box_transfer`` queda intacto como dato legacy.
    bday.actual_cash_balance = None if real_balance_raw == "" else safe_float(real_balance_raw)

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

    # Primero persistimos los cambios del formulario para que los totales
    # se calculen con los ingresos y gastos vigentes.
    db.session.flush()
    _recalculate_cash_fields(bday, day_totals)

    recalc_day_status(bday)
    db.session.commit()

    flash("Guardado.", "ok")
    return redirect(url_for("days_bp.edit_day", day=day))


@days_bp.post("/categories/add")
@login_required
def add_category():
    kind = (request.form.get("kind") or "").strip().lower()
    name = (request.form.get("name") or "").strip()
    day = (request.form.get("day") or "").strip()

    if kind not in ("fixed", "variable"):
        flash("Tipo de categoría inválido.", "error")
        return redirect(url_for("dashboard_bp.dashboard_finanzas"))

    if not name:
        flash("Poné un nombre de categoría.", "error")
        return redirect(url_for("days_bp.edit_day", day=day)) if day else redirect(url_for("dashboard_bp.dashboard_finanzas"))

    clean = " ".join(name.split())

    existing = ExpenseCategory.query.filter_by(kind=kind, name=clean).first()
    if existing:
        flash("Esa categoría ya existe.", "error")
    else:
        db.session.add(ExpenseCategory(kind=kind, name=clean))
        db.session.commit()
        flash("Categoría agregada.", "ok")

    if day:
        return redirect(url_for("days_bp.edit_day", day=day))
    return redirect(url_for("dashboard_bp.dashboard_finanzas"))


@days_bp.get("/categories/manage")
@login_required
def manage_categories():
    render_page, _, _, _, _ = _owners()

    kind = (request.args.get("kind") or "").strip().lower()
    day = (request.args.get("day") or "").strip()

    if kind not in ("fixed", "variable"):
        flash("Tipo de categoría inválido.", "error")
        return redirect(url_for("dashboard_bp.dashboard_finanzas"))

    cats = ExpenseCategory.query.filter_by(kind=kind).order_by(ExpenseCategory.name.asc()).all()

    counts = dict(
        db.session.query(ExpenseEntry.category_id, func.count(ExpenseEntry.id))
        .group_by(ExpenseEntry.category_id)
        .all()
    )

    kind_label = "Fijas" if kind == "fixed" else "Variables"

    rows = ""
    for c in cats:
        used = int(counts.get(c.id, 0))
        disabled = "disabled" if used > 0 else ""
        disabled_class = "disabled" if used > 0 else ""

        merge_options = "".join(
            f"<option value='{other.id}'>{other.name}</option>"
            for other in cats
            if other.id != c.id
        )
        merge_disabled = "disabled" if not merge_options else ""

        rows += f"""
        <tr>
          <td style="vertical-align:top; width:34%;">
            <form method="post" action="/categories/{c.id}/rename" class="inline" style="margin:0;">
              <input type="hidden" name="kind" value="{kind}" />
              <input type="hidden" name="day" value="{day}" />
              <div class="field" style="min-width:260px;">
                <input name="name" value="{c.name}" />
              </div>
              <div style="min-width:140px;">
                <button class="btn" type="submit" style="width:100%;">Guardar nombre</button>
              </div>
            </form>
          </td>

          <td class="num" style="vertical-align:top; width:8%;">{used}</td>

          <td style="vertical-align:top; width:38%;">
            <form method="post" action="/categories/{c.id}/merge" class="inline" style="margin:0;">
              <input type="hidden" name="kind" value="{kind}" />
              <input type="hidden" name="day" value="{day}" />
              <div class="field" style="min-width:220px;">
                <select name="target_id" {merge_disabled}>
                  <option value="" disabled selected>Fusionar en...</option>
                  {merge_options}
                </select>
              </div>
              <div style="min-width:150px;">
                <button class="btn" type="submit" style="width:100%;" {merge_disabled}>Fusionar</button>
              </div>
            </form>
          </td>

          <td class="num" style="vertical-align:top; width:20%;">
            <form method="post" action="/categories/{c.id}/delete" style="margin:0;">
              <input type="hidden" name="kind" value="{kind}" />
              <input type="hidden" name="day" value="{day}" />
              <button class="btn {disabled_class}" type="submit" {disabled}>Borrar</button>
            </form>
          </td>
        </tr>
        """

    if not rows:
        rows = "<tr><td colspan='4' class='muted'>No hay categorías cargadas.</td></tr>"

    back_url = url_for("days_bp.edit_day", day=day) if day else url_for("dashboard_bp.dashboard_finanzas")

    body = f"""
    <h1>Categorías {kind_label}</h1>
    <p class="muted">
      Podés renombrar, fusionar y borrar. Borrar solo si no tiene gastos asociados (Uso = 0).
      Si una categoría está mal escrita y ya tiene movimientos, usá <b>Fusionar</b>.
    </p>

    <div class="card">
      <a class="btn" href="{back_url}">Volver</a>
    </div>

    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Nombre</th>
            <th class="num">Uso</th>
            <th>Fusionar en</th>
            <th class="num">Acción</th>
          </tr>
        </thead>
        <tbody>{rows}</tbody>
      </table>
    </div>
    """
    return render_page(body, show_nav=True)


@days_bp.post("/categories/<int:cid>/rename")
@login_required
def rename_category(cid):
    day = (request.form.get("day") or "").strip()
    name = (request.form.get("name") or "").strip()

    c = db.session.get(ExpenseCategory, cid)
    if not c:
        flash("Categoría no encontrada.", "error")
        return redirect(url_for("days_bp.manage_categories", kind="fixed", day=day))

    if not name:
        flash("El nombre no puede estar vacío.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=c.kind, day=day))

    clean = " ".join(name.split())

    exists = ExpenseCategory.query.filter_by(kind=c.kind, name=clean).first()
    if exists and exists.id != c.id:
        flash("Ya existe una categoría con ese nombre. Usá Fusionar para unificarlas.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=c.kind, day=day))

    c.name = clean
    db.session.commit()
    flash("Categoría actualizada.", "ok")
    return redirect(url_for("days_bp.manage_categories", kind=c.kind, day=day))


@days_bp.post("/categories/<int:cid>/merge")
@login_required
def merge_category(cid):
    kind = (request.form.get("kind") or "").strip().lower()
    day = (request.form.get("day") or "").strip()
    target_id_raw = (request.form.get("target_id") or "").strip()

    src = db.session.get(ExpenseCategory, cid)
    if not src:
        flash("Categoría origen no encontrada.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=kind, day=day))

    if not target_id_raw:
        flash("Elegí la categoría destino para fusionar.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=src.kind, day=day))

    try:
        target_id = int(target_id_raw)
    except ValueError:
        flash("Destino inválido.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=src.kind, day=day))

    if target_id == src.id:
        flash("No podés fusionar una categoría consigo misma.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=src.kind, day=day))

    target = db.session.get(ExpenseCategory, target_id)
    if not target:
        flash("Categoría destino no encontrada.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=src.kind, day=day))

    if src.kind != target.kind:
        flash("Solo se pueden fusionar categorías del mismo tipo.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=src.kind, day=day))

    db.session.query(ExpenseEntry).filter(ExpenseEntry.category_id == src.id).update(
        {ExpenseEntry.category_id: target.id},
        synchronize_session=False,
    )

    db.session.delete(src)
    db.session.commit()

    flash(f"Categoría fusionada en '{target.name}'.", "ok")
    return redirect(url_for("days_bp.manage_categories", kind=target.kind, day=day))


@days_bp.post("/categories/<int:cid>/delete")
@login_required
def delete_category(cid):
    kind = (request.form.get("kind") or "").strip().lower()
    day = (request.form.get("day") or "").strip()

    c = db.session.get(ExpenseCategory, cid)
    if not c:
        flash("Categoría no encontrada.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=kind, day=day))

    used = db.session.query(func.count(ExpenseEntry.id)).filter(ExpenseEntry.category_id == c.id).scalar() or 0
    if used > 0:
        flash("No se puede borrar: la categoría tiene gastos asociados. Usá Fusionar si querés unificarla con otra.", "error")
        return redirect(url_for("days_bp.manage_categories", kind=c.kind, day=day))

    db.session.delete(c)
    db.session.commit()
    flash("Categoría borrada.", "ok")
    return redirect(url_for("days_bp.manage_categories", kind=c.kind, day=day))


@days_bp.post("/days/<day>/expense/add")
@login_required
def add_expense(day):
    _, ensure_shifts, _, day_totals, _ = _owners()

    d = parse_ymd(day)
    if is_sunday(d):
        flash("Domingo: no se trabaja.", "error")
        return redirect(url_for("dashboard_bp.dashboard_finanzas"))

    bday = BusinessDay.query.filter_by(day=d).first()
    if not bday:
        bday = BusinessDay(day=d, note="", status="draft")
        db.session.add(bday)
        db.session.flush()
        ensure_shifts(bday)
        db.session.commit()

    kind = (request.form.get("kind") or "").strip().lower()
    cat_id = (request.form.get("category_id") or "").strip()
    amt = (request.form.get("amount") or "").strip()
    note = (request.form.get("note") or "").strip()

    if kind not in ("fixed", "variable"):
        flash("Tipo de gasto inválido.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))

    if not cat_id:
        flash("Elegí una categoría.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))

    amount = safe_float(amt) if amt else 0.0
    if amount <= 0:
        flash("El monto debe ser mayor a 0.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))

    cat = db.session.get(ExpenseCategory, int(cat_id))
    if not cat or cat.kind != kind:
        flash("Categoría inválida.", "error")
        return redirect(url_for("days_bp.edit_day", day=day))

    db.session.add(
        ExpenseEntry(
            business_day_id=bday.id,
            kind=kind,
            category_id=cat.id,
            amount=amount,
            note=note,
        )
    )
    db.session.flush()

    # Actualizamos la relación para recalcular con el gasto recién agregado.
    db.session.expire(bday, ["expenses"])
    _recalculate_cash_fields(bday, day_totals)
    db.session.commit()

    flash("Gasto agregado.", "ok")
    return redirect(url_for("days_bp.edit_day", day=day))


@days_bp.post("/days/<day>/expense/<int:eid>/delete")
@login_required
def delete_expense(day, eid):
    _, _, _, day_totals, _ = _owners()

    e = db.session.get(ExpenseEntry, eid)
    if e:
        bday = db.session.get(BusinessDay, e.business_day_id)

        db.session.delete(e)
        db.session.flush()

        if bday:
            db.session.expire(bday, ["expenses"])
            _recalculate_cash_fields(bday, day_totals)

        db.session.commit()
        flash("Gasto borrado.", "ok")

    return redirect(url_for("days_bp.edit_day", day=day))