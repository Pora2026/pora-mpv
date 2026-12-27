"""Cálculo de los KPIs de salud del negocio por mes.

Las funciones puras (sin base de datos) van arriba para poder probarlas.
``build_month_kpis`` lee la base y arma todo lo que muestra /kpis.
"""
import unicodedata
from calendar import monthrange
from collections import defaultdict
from datetime import date

from app.services import kpi_config as cfg

# ---------------------------------------------------------------------------
# Funciones puras
# ---------------------------------------------------------------------------


def normalize_name(name):
    text = unicodedata.normalize("NFKD", str(name or "")).encode("ascii", "ignore").decode()
    return " ".join(text.lower().split())


def category_group(name, kind):
    """Rubro de una categoría. Sin regla: 'otros_var' u 'otros_fijos' según su tipo."""
    key = normalize_name(name)
    if key in cfg.CATEGORY_GROUPS:
        return cfg.CATEGORY_GROUPS[key], True
    best = None
    for prefix, group in cfg.CATEGORY_GROUPS.items():
        if key.startswith(prefix) and (best is None or len(prefix) > len(best[0])):
            best = (prefix, group)
    if best:
        return best[1], True
    return ("otros_var" if kind == "variable" else "otros_fijos"), False


def annuity_payment(principal, monthly_rate, n):
    if monthly_rate <= 0:
        return principal / n
    return principal * monthly_rate / (1 - (1 + monthly_rate) ** -n)


def implied_monthly_rate(principal, cuota, n):
    """Tasa mensual que hace que la cuota pague el préstamo (búsqueda binaria)."""
    if cuota * n <= principal:
        return 0.0
    lo, hi = 0.0, 1.0
    for _ in range(100):
        mid = (lo + hi) / 2
        if annuity_payment(principal, mid, n) > cuota:
            hi = mid
        else:
            lo = mid
    return (lo + hi) / 2


def _add_months(d, k):
    y, m = divmod(d.month - 1 + k, 12)
    return date(d.year + y, m + 1, 1)


def loan_schedule(loan):
    """Cuotas del préstamo: [{n, due, cuota, interest, capital, balance}]."""
    principal = float(loan["principal"])
    n = int(loan["installments"])
    if loan.get("cuota"):
        cuota = float(loan["cuota"])
        rate = implied_monthly_rate(principal, cuota, n)
    else:
        rate = float(loan["tna"]) / 12
        cuota = annuity_payment(principal, rate, n)
    balance = principal
    rows = []
    for k in range(1, n + 1):
        interest = balance * rate
        capital = cuota - interest
        balance = max(balance - capital, 0.0)
        rows.append({
            "n": k,
            "due": _add_months(loan["first_due"], k - 1),
            "cuota": cuota,
            "interest": interest,
            "capital": capital,
            "balance": balance,
        })
    return rows


def loans_for_month(loans, month_start):
    """Cuota, interés y estado de cada préstamo en un mes."""
    out = []
    for loan in loans:
        sched = loan_schedule(loan)
        due = next((r for r in sched if r["due"] == month_start), None)
        paid_before = [r for r in sched if r["due"] < month_start]
        balance_before = paid_before[-1]["balance"] if paid_before else float(loan["principal"])
        out.append({
            "name": loan["name"],
            "purpose": loan.get("purpose", ""),
            "tna": loan.get("tna"),
            "cuota": sched[0]["cuota"],
            "installments": len(sched),
            "current_n": due["n"] if due else None,
            "remaining": len([r for r in sched if r["due"] > month_start]),
            "balance_after": due["balance"] if due else balance_before,
            "interest": due["interest"] if due else 0.0,
            "capital": due["capital"] if due else 0.0,
            "payment": due["cuota"] if due else 0.0,
            "ends": sched[-1]["due"],
        })
    return out


def wacc(sources):
    total = sum(s["amount"] for s in sources)
    if total <= 0:
        return 0.0
    return sum(s["amount"] / total * s["annual_cost"] for s in sources)


def safe_div(a, b):
    if a is None or b is None or abs(b) < 1e-9:
        return None
    return a / b


def light(value, green, red, higher_is_better=True):
    """'ok', 'warn' o 'bad'. green/red son los límites del verde y del rojo."""
    if value is None:
        return "none"
    if higher_is_better:
        if value >= green:
            return "ok"
        if value < red:
            return "bad"
        return "warn"
    if value <= green:
        return "ok"
    if value > red:
        return "bad"
    return "warn"


SCORE = {"ok": 100, "warn": 50, "bad": 0}


def health_score(lights):
    vals = [SCORE[x] for x in lights if x in SCORE]
    if not vals:
        return None
    return round(sum(vals) / len(vals))


def compute_month(sales, apps_gross, groups, daily_sales, loans_month, ceo_salary=None,
                  apps_commission=None):
    """KPIs de resultado de un mes a partir de totales ya sumados.

    sales: venta bruta. apps_gross: vendido por apps. groups: {rubro: monto}.
    daily_sales: lista de (fecha, venta) en orden. loans_month: salida de loans_for_month.
    """
    ceo_salary = cfg.CEO_MONTHLY_SALARY if ceo_salary is None else ceo_salary
    apps_commission = cfg.APPS_COMMISSION if apps_commission is None else apps_commission
    g = defaultdict(float, groups)

    ceo_paid = g["ceo"]
    ceo_cost = min(ceo_paid, ceo_salary)
    withdrawals = max(ceo_paid - ceo_salary, 0.0)

    commission = apps_gross * apps_commission
    net_sales = sales - commission
    cmv = g["insumos"] + g["reventa"]
    variable = cmv + g["descartables"] + g["otros_var"] + commission
    labor = g["personal"] + ceo_cost
    fixed = g["personal"] + ceo_cost + g["alquiler"] + g["servicios"] + g["otros_fijos"]

    ebitda = sales - variable - fixed
    ebitdar = ebitda + g["alquiler"]
    interest = sum(x["interest"] for x in loans_month)
    debt_service = sum(x["payment"] for x in loans_month)
    taxes = g["impuestos"]
    net_result = ebitda - taxes - interest

    contribution = safe_div(sales - variable, sales)
    breakeven = safe_div(fixed, contribution) if contribution and contribution > 0 else None
    safety = safe_div(sales - breakeven, sales) if breakeven is not None else None

    covered_day = None
    covered_frac = None
    if contribution and contribution > 0:
        acc = 0.0
        for i, (d, v) in enumerate(daily_sales):
            acc += v * contribution
            if acc >= fixed:
                covered_day = d
                covered_frac = (i + 1) / len(daily_sales)
                break

    cash_for_debt = ebitda - taxes
    return {
        "sales": sales,
        "apps_gross": apps_gross,
        "apps_commission": commission,
        "net_sales": net_sales,
        "cmv": cmv,
        "descartables": g["descartables"],
        "otros_var": g["otros_var"],
        "personal": g["personal"],
        "ceo_paid": ceo_paid,
        "ceo_cost": ceo_cost,
        "withdrawals": withdrawals,
        "labor": labor,
        "rent": g["alquiler"],
        "services": g["servicios"],
        "otros_fijos": g["otros_fijos"],
        "taxes": taxes,
        "financing_paid": g["financiacion"],
        "variable": variable,
        "fixed": fixed,
        "ebitda": ebitda,
        "ebitdar": ebitdar,
        "interest": interest,
        "debt_service": debt_service,
        "net_result": net_result,
        "free_cash_owner": cash_for_debt - debt_service,
        "food_cost_pct": safe_div(cmv, net_sales),
        "labor_pct": safe_div(labor, net_sales),
        "personal_pct": safe_div(g["personal"], net_sales),
        "ceo_pct": safe_div(ceo_cost, net_sales),
        "prime_cost_pct": safe_div(cmv + labor, net_sales),
        "rent_pct": safe_div(g["alquiler"], net_sales),
        "operating_margin_pct": safe_div(ebitda, net_sales),
        "net_margin_pct": safe_div(net_result, net_sales),
        "contribution_pct": contribution,
        "breakeven": breakeven,
        "safety_pct": safety,
        "covered_day": covered_day,
        "covered_frac": covered_frac,
        "withdrawals_ratio": (
            safe_div(withdrawals, net_result) if net_result > 0 else (None if withdrawals == 0 else float("inf"))
        ),
        "debt_coverage": safe_div(cash_for_debt, debt_service),
    }


# ---------------------------------------------------------------------------
# Lectura de la base (una sola consulta por pedido)
# ---------------------------------------------------------------------------

INCOMPLETE_GAP_DAYS = 3
WINDOW_MONTHS = 12


def _month_bounds(year, month):
    return date(year, month, 1), date(year, month, monthrange(year, month)[1])


def _prev_months(year, month, n):
    out = []
    y, m = year, month
    for _ in range(n):
        m -= 1
        if m == 0:
            y, m = y - 1, 12
        out.append((y, m))
    return out


def _window(year, month, n=WINDOW_MONTHS):
    """Los n meses que terminan en (year, month), del más viejo al más nuevo."""
    return list(reversed([(year, month)] + _prev_months(year, month, n - 1)))


def _empty_raw():
    return {
        "daily": [], "sales": 0.0, "apps": 0.0, "bna": 0.0, "bna_accredited": 0.0,
        "groups": defaultdict(float), "unmapped": defaultdict(float),
        "ceo_by_month": [], "last_expense_day": None,
    }


def raw_from_days(days):
    """Agrupa días (ya ordenados) por mes con totales por rubro."""
    months = {}
    for b in days:
        key = (b.day.year, b.day.month)
        r = months.setdefault(key, _empty_raw())
        income = sum(float(s.income or 0) for s in b.shifts)
        r["sales"] += income
        r["daily"].append((b.day, income))
        r["apps"] += float(b.real_apps_pending or 0)
        r["bna"] += float(getattr(b, "daily_bna", 0) or 0)
        r["bna_accredited"] += float(getattr(b, "daily_bna_accredited", 0) or 0)
        if b.expenses:
            r["last_expense_day"] = b.day
        for e in b.expenses:
            name = e.category.name if e.category else ""
            grp, known = category_group(name, e.kind)
            r["groups"][grp] += float(e.amount or 0)
            if not known:
                r["unmapped"][name] += float(e.amount or 0)
    for r in months.values():
        r["ceo_by_month"] = [r["groups"].get("ceo", 0.0)]
    return months


def is_incomplete(raw):
    """Hay ventas cargadas varios días después del último gasto cargado."""
    if not raw["daily"]:
        return False
    last_exp = raw["last_expense_day"]
    if last_exp is None:
        return True
    return (raw["daily"][-1][0] - last_exp).days > INCOMPLETE_GAP_DAYS


def merge_raws(raws):
    out = _empty_raw()
    for r in raws:
        out["daily"].extend(r["daily"])
        for f in ("sales", "apps", "bna", "bna_accredited"):
            out[f] += r[f]
        for g, v in r["groups"].items():
            out["groups"][g] += v
        for g, v in r["unmapped"].items():
            out["unmapped"][g] += v
        out["ceo_by_month"].extend(r["ceo_by_month"])
        out["last_expense_day"] = r["last_expense_day"] or out["last_expense_day"]
    return out


def sum_loans(loans_by_month):
    """Suma interés y cuotas de varios meses, préstamo por préstamo."""
    return [
        {"interest": sum(x["interest"] for x in month), "payment": sum(x["payment"] for x in month)}
        for month in loans_by_month
    ]


def _last_value(days, field, until):
    for b in reversed(days):
        if b.day <= until and getattr(b, field, None) is not None:
            return b.day, float(getattr(b, field))
    return None, None


def _lights(k):
    pct = lambda v: None if v is None else v * 100  # noqa: E731
    wr = k["withdrawals_ratio"]
    lights = {
        "rentabilidad": light(pct(k["operating_margin_pct"]), 15, 8),
        "riesgo": light(pct(k["safety_pct"]), 20, 10),
        "liquidez": light(k["cash_days"], 30, 15),
        "eficiencia": light(pct(k["prime_cost_pct"]), 60, 65, higher_is_better=False),
        "tendencia": light(pct(k["trend_pct"]), 0, -5),
        "retiros": light(None if wr is None else min(pct(wr), 1e9), 70, 100, higher_is_better=False),
        "deuda": light(k["debt_coverage"], 1.5, 1.0) if k["debt_service"] > 0 else "none",
    }
    # Liquidez queda fuera de la nota: el arqueo solo tiene efectivo, no MP ni bancos.
    score = health_score(v for key, v in lights.items() if key != "liquidez")
    return lights, score


def _daily_avg(raw):
    return raw["sales"] / len(raw["daily"]) if raw["daily"] else None


class KpiData:
    """Todos los días cargados una vez, agrupados por mes."""

    def __init__(self, days):
        self.days = days
        self.months = raw_from_days(days)

    @classmethod
    def load(cls):
        from sqlalchemy.orm import selectinload
        from app.models import BusinessDay, ExpenseEntry
        days = (
            BusinessDay.query.options(
                selectinload(BusinessDay.shifts),
                selectinload(BusinessDay.expenses).selectinload(ExpenseEntry.category),
            ).order_by(BusinessDay.day).all()
        )
        return cls(days)

    def available_months(self):
        return sorted(self.months.keys(), reverse=True)

    def default_month(self):
        """Último mes con gastos completos; si no hay, el último con datos."""
        for key in self.available_months():
            if not is_incomplete(self.months[key]):
                return key
        months = self.available_months()
        return months[0] if months else (date.today().year, date.today().month)

    def raw(self, y, m):
        return self.months.get((y, m), _empty_raw())

    def complete_window(self, y, m, n=WINDOW_MONTHS):
        return [(yy, mm) for (yy, mm) in _window(y, m, n)
                if (yy, mm) in self.months and not is_incomplete(self.months[(yy, mm)])]

    # -- cálculo ----------------------------------------------------------

    def _period(self, months_list, end_date, trend_raw, trend_base):
        raw = merge_raws(self.raw(y, m) for (y, m) in months_list)
        loans = sum_loans(loans_for_month(cfg.LOANS, date(y, m, 1)) for (y, m) in months_list)
        ceo_cap = sum(min(v, cfg.CEO_MONTHLY_SALARY) for v in raw["ceo_by_month"])
        k = compute_month(raw["sales"], raw["apps"], dict(raw["groups"]), raw["daily"], loans,
                          ceo_salary=ceo_cap)
        k["n_months"] = len(months_list)
        k["months_list"] = months_list
        k["groups"] = dict(raw["groups"])
        k["unmapped"] = dict(raw["unmapped"])
        k["bna"] = raw["bna"]
        k["bna_pending"] = max(raw["bna"] - raw["bna_accredited"], 0.0)
        k["ceo_agreed"] = cfg.CEO_MONTHLY_SALARY * max(len(raw["ceo_by_month"]), 1)
        k["daily_avg_sales"] = _daily_avg(raw)
        k["breakeven_month"] = safe_div(k["breakeven"], len(months_list)) if k["breakeven"] else None

        cur, base = _daily_avg(trend_raw), _daily_avg(trend_base)
        k["trend_pct"] = safe_div(cur - base, base) if (cur is not None and base) else None

        k["cash_day"], k["cash"] = _last_value(self.days, "actual_cash_balance", end_date)
        _, k["reserved"] = _last_value(self.days, "reserved_funds_balance", end_date)
        n_days = len(raw["daily"]) or 1
        k["daily_spend"] = (k["variable"] - k["apps_commission"] + k["fixed"] + k["taxes"]
                            + k["debt_service"]) / n_days
        k["cash_days"] = safe_div(k["cash"], k["daily_spend"]) if k["cash"] is not None else None
        k["lights"], k["score"] = _lights(k)
        return k

    def month(self, y, m):
        d1, d2 = _month_bounds(y, m)
        raw = self.raw(y, m)
        base = merge_raws(self.raw(yy, mm) for (yy, mm) in _prev_months(y, m, 3))
        k = self._period([(y, m)], d2, raw, base)
        k["loans"] = loans_for_month(cfg.LOANS, d1)
        last_day = raw["daily"][-1][0] if raw["daily"] else None
        k["last_day"] = last_day
        k["last_expense_day"] = raw["last_expense_day"]
        k["partial"] = bool(last_day and last_day < d2)
        k["incomplete"] = is_incomplete(raw)
        return k

    def year(self, y, m):
        """Últimos 12 meses completos que terminan en (y, m)."""
        months_list = self.complete_window(y, m)
        if not months_list:
            return None
        end = _month_bounds(*months_list[-1])[1]
        recent = merge_raws(self.raw(yy, mm) for (yy, mm) in months_list[-3:])
        whole = merge_raws(self.raw(yy, mm) for (yy, mm) in months_list)
        k = self._period(months_list, end, recent, whole)
        k["loans"] = loans_for_month(cfg.LOANS, date(*months_list[-1], 1))
        k["incomplete"] = False
        k["partial"] = False
        return k

    def returns(self, y, m):
        """ROE, EVA y WACC sobre los últimos 12 meses completos, llevados a 12."""
        months_list = self.complete_window(y, m)
        invested = sum(s["amount"] for s in cfg.CAPITAL_SOURCES)
        w = wacc(cfg.CAPITAL_SOURCES)
        out = {"annual_months": len(months_list), "invested": invested, "wacc": w,
               "capital_charge": invested * w, "ke": cfg.KE, "roe": None, "eva": None, "roic": None,
               "net_annual": None}
        if not months_list:
            return out
        ebitda = net = taxes = 0.0
        for (yy, mm) in months_list:
            r = self.raw(yy, mm)
            mk = compute_month(r["sales"], r["apps"], dict(r["groups"]), r["daily"],
                               loans_for_month(cfg.LOANS, date(yy, mm, 1)))
            ebitda += mk["ebitda"]
            net += mk["net_result"]
            taxes += mk["taxes"]
        f = 12 / len(months_list)
        out["net_annual"] = net * f
        out["eva"] = (ebitda - taxes) * f - out["capital_charge"]
        out["roe"] = safe_div(out["net_annual"], cfg.OWN_CAPITAL)
        out["roic"] = safe_div((ebitda - taxes) * f, invested)
        return out

    def series(self, y, m):
        """Datos por mes para los gráficos (12 meses que terminan en y, m)."""
        rows = []
        for (yy, mm) in _window(y, m):
            if (yy, mm) not in self.months:
                continue
            k = self.month(yy, mm)
            rows.append({
                "label": f"{mm:02d}/{str(yy)[2:]}",
                "incomplete": k["incomplete"],
                "sales": round(k["sales"]),
                "net_sales": round(k["net_sales"]),
                "ebitda": round(k["ebitda"]),
                "breakeven": round(k["breakeven"]) if k["breakeven"] else None,
                "op_margin": _r(k["operating_margin_pct"]),
                "food": _r(k["food_cost_pct"]),
                "labor": _r(k["labor_pct"]),
                "prime": _r(k["prime_cost_pct"]),
                "score": k["score"],
            })
        return rows


def _r(v):
    return None if v is None else round(v * 100, 1)


def waterfall(k):
    """Escalones de la venta al resultado neto: [(nombre, desde, hasta)]."""
    steps = [
        ("Venta bruta", 0, k["sales"]),
        ("Comisión apps", -k["apps_commission"]),
        ("Mercadería", -k["cmv"]),
        ("Descartables y varios", -(k["descartables"] + k["otros_var"])),
        ("Personal", -k["personal"]),
        ("Sueldo CEO", -k["ceo_cost"]),
        ("Alquiler", -k["rent"]),
        ("Servicios y otros", -(k["services"] + k["otros_fijos"])),
        ("Impuestos", -k["taxes"]),
        ("Intereses", -k["interest"]),
    ]
    out = [steps[0]]
    level = k["sales"]
    for name, delta in steps[1:]:
        out.append((name, level, level + delta))
        level += delta
    out.append(("Resultado neto", 0, level))
    return [{"name": n, "from": round(a), "to": round(b)} for (n, a, b) in out]
