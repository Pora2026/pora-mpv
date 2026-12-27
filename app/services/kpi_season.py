"""Temporada: qué meses y qué días se vende más, y qué esperar.

Los montos se llevan a pesos del último mes con una inflación mensual
estimada (kpi_config.INFLATION_MONTHLY), para que la suba de precios no
parezca una suba de ventas.
"""
from calendar import monthrange
from datetime import date

from app.services import kpi_config as cfg
from app.services.kpi_service import is_incomplete, safe_div

MONTHS_SHORT = ["", "Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]
WEEKDAYS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
HIGH, LOW = 1.08, 0.92


def _months_between(a, b):
    return (b[0] - a[0]) * 12 + (b[1] - a[1])


def season_label(index):
    if index is None:
        return "none"
    if index >= HIGH:
        return "alta"
    if index <= LOW:
        return "baja"
    return "media"


def _add_month(y, m, k=1):
    t = y * 12 + (m - 1) + k
    return t // 12, t % 12 + 1


def seasonality(data, inflation=None):
    inflation = cfg.INFLATION_MONTHLY if inflation is None else inflation
    keys = sorted(k for k, r in data.months.items() if r["daily"])
    if not keys:
        return None
    ref = keys[-1]

    def deflate(key):
        return (1 + inflation) ** _months_between(key, ref)

    rows = []
    for key in keys:
        raw = data.months[key]
        avg = raw["sales"] / len(raw["daily"])
        rows.append({"key": key, "open_days": len(raw["daily"]),
                     "daily_real": avg * deflate(key), "complete": not is_incomplete(raw)})
    mean = sum(r["daily_real"] for r in rows) / len(rows)
    for r in rows:
        r["index"] = safe_div(r["daily_real"], mean)
        r["season"] = season_label(r["index"])
        r["label"] = f"{MONTHS_SHORT[r['key'][1]]} {str(r['key'][0])[2:]}"
        if r["complete"]:
            k = data.month(*r["key"])
            r.update({"op_margin": k["operating_margin_pct"], "labor_pct": k["labor_pct"],
                      "personal_real": k["personal"] * deflate(r["key"]),
                      "ebitda": k["ebitda"], "prime": k["prime_cost_pct"]})
        else:
            r.update({"op_margin": None, "labor_pct": None, "personal_real": None,
                      "ebitda": None, "prime": None})

    # Días de la semana (pesos de hoy).
    wd_sum, wd_n = [0.0] * 7, [0] * 7
    for key in keys:
        f = deflate(key)
        for d, v in data.months[key]["daily"]:
            if v > 0:
                wd_sum[d.weekday()] += v * f
                wd_n[d.weekday()] += 1
    wd_avg = [safe_div(s, n) for s, n in zip(wd_sum, wd_n)]
    valid = [v for v in wd_avg if v]
    wd_mean = sum(valid) / len(valid) if valid else None
    weekdays = [{"name": WEEKDAYS[i], "avg": wd_avg[i], "index": safe_div(wd_avg[i], wd_mean),
                 "n": wd_n[i]} for i in range(7) if wd_n[i]]

    # Nivel sin temporada (últimos 3 meses) y pronóstico de los próximos 3.
    last3 = rows[-3:]
    level = sum(r["daily_real"] / r["index"] for r in last3 if r["index"]) / len(last3)
    by_month = {}
    for r in rows:
        by_month.setdefault(r["key"][1], []).append(r)
    complete = [r for r in rows if r["complete"]]
    year = None
    if complete:
        last_c = complete[-1]["key"]
        year = data.year(*last_c)
    contrib = year["contribution_pct"] if year else None
    fixed_month = (year["fixed"] / year["n_months"]) if year else None
    forecast = []
    for i in range(1, 4):
        y, m = _add_month(*ref, i)
        same = by_month.get(m)
        if not same:
            continue
        idx = same[-1]["index"]
        days = max(same[-1]["open_days"], round(_open_days(y, m) * 0.9))
        sales = level * idx * days
        result = sales * contrib - fixed_month if contrib is not None else None
        forecast.append({"label": f"{MONTHS_SHORT[m]} {str(y)[2:]}", "index": idx,
                         "season": season_label(idx), "sales": sales, "result": result})

    high = [r for r in rows if r["season"] == "alta"]
    low = [r for r in rows if r["season"] == "baja"]
    high_c = [r for r in high if r["complete"]]
    low_c = [r for r in low if r["complete"]]

    # Lo que falta en los meses flojos para cubrir los fijos (pesos de hoy).
    low_gap = 0.0
    if contrib is not None:
        for r in low:
            s = r["daily_real"] * r["open_days"]
            low_gap += max(fixed_month - s * contrib, 0.0)
    high_sales = sum(r["daily_real"] * r["open_days"] for r in high)
    save_pct = safe_div(low_gap, high_sales) if low_gap > 0 else 0.0

    def avg(lst, f):
        vals = [r[f] for r in lst if r[f] is not None]
        return sum(vals) / len(vals) if vals else None

    return {
        "rows": rows, "weekdays": weekdays, "forecast": forecast, "inflation": inflation,
        "n_months": len(rows), "ref": ref, "level": level,
        "high": [r["label"] for r in high], "low": [r["label"] for r in low],
        "swing": safe_div(max(r["index"] for r in rows) - min(r["index"] for r in rows), 1),
        "best": max(rows, key=lambda r: r["index"]), "worst": min(rows, key=lambda r: r["index"]),
        "low_gap": low_gap, "save_pct": save_pct, "fixed_month": fixed_month,
        "labor_high": avg(high_c, "labor_pct"), "labor_low": avg(low_c, "labor_pct"),
        "personal_high": avg(high_c, "personal_real"), "personal_low": avg(low_c, "personal_real"),
        "margin_high": avg(high_c, "op_margin"), "margin_low": avg(low_c, "op_margin"),
        # El sábado es media jornada: no se compara con los días completos.
        "best_day": max(weekdays, key=lambda w: w["index"] or 0) if weekdays else None,
        "worst_day": min((w for w in weekdays if w["name"] != "Sábado"),
                         key=lambda w: w["index"] or 9, default=None),
    }


def _open_days(y, m):
    return sum(1 for d in range(1, monthrange(y, m)[1] + 1) if date(y, m, d).weekday() != 6)


def season_advice(se):
    """Hallazgos y acciones por temporada: (bien, mejorar, acciones)."""
    from app.utils.money import ars

    def p(v, d=0):
        return "-" if v is None else f"{v * 100:.{d}f}%".replace(".", ",")

    good, bad, actions = [], [], []
    if not se or se["n_months"] < 6:
        return good, bad, actions
    f0 = se.get("focus")
    if f0:
        name = {"alta": "temporada alta", "media": "temporada media", "baja": "temporada baja"}[f0["season"]]
        text = (f"{f0['label']} es {name}: vende {p(abs(f0['index'] - 1))} "
                f"{'más' if f0['index'] >= 1 else 'menos'} que un mes normal.")
        if f0["season"] == "baja":
            bad.append(("Este mes", text + " Un mes flojo es esperable: la meta es no perder plata."))
        elif f0["season"] == "alta" and (f0["op_margin"] or 0) < 0.15:
            bad.append(("Este mes", text + f" Aun así el margen fue {p(f0['op_margin'], 1)}: "
                        "en temporada alta debería pasar de 15%."))
        else:
            good.append(("Este mes", text))
    b, w = se["best"], se["worst"]
    good.append(("Temporada", f"El mejor mes fue {b['label']} ({p(b['index'] - 1)} sobre el promedio). "
                 f"El peor, {w['label']} ({p(w['index'] - 1)})."))
    if se["low_gap"] > 0:
        bad.append(("Temporada baja", f"En los meses flojos ({', '.join(se['low'])}) faltaron "
                    f"{ars(se['low_gap'])} para cubrir los fijos."))
        actions.append(f"En temporada alta, separar {p(se['save_pct'], 1)} de cada venta para la temporada baja.")
    if se["personal_high"] and se["personal_low"]:
        ratio = se["personal_low"] / se["personal_high"]
        sales_ratio = (sum(r["index"] for r in se["rows"] if r["season"] == "baja") /
                       max(len(se["low"]), 1)) / (sum(r["index"] for r in se["rows"] if r["season"] == "alta") /
                                                  max(len(se["high"]), 1)) if se["low"] and se["high"] else None
        if sales_ratio and ratio > sales_ratio + 0.1:
            verb = "no baja: es" if ratio >= 1 else "solo baja a"
            bad.append(("Personal", f"En temporada baja la venta cae a {p(sales_ratio)} de la alta, "
                        f"pero el gasto en personal {verb} {p(ratio)} del de temporada alta. "
                        "Pesan el aguinaldo y las vacaciones de diciembre y enero."))
            actions.append("Armar horarios por temporada: menos horas en los meses flojos, "
                           "y vacaciones del personal en esos meses.")
    weak = [f for f in se["forecast"] if f["season"] == "baja"]
    if weak:
        detail = "; ".join(f"{f['label']}: venta {ars(f['sales'])}, resultado {ars(f['result'])}"
                           for f in weak if f["result"] is not None)
        actions.append(f"Vienen meses flojos ({detail}). Ajustar compras, producción y horarios a esa venta.")
    strong = [f for f in se["forecast"] if f["season"] == "alta"]
    if strong:
        actions.append(f"{strong[0]['label']} arranca la temporada alta: tener personal y stock listos "
                       "desde la última semana del mes anterior.")
    if se["best_day"] and se["worst_day"] and se["worst_day"]["index"]:
        bd, wd = se["best_day"], se["worst_day"]
        actions.append(f"El {wd['name'].lower()} se vende {p(1 - wd['index'])} menos que el promedio. "
                       f"Probar una promo ese día. El {bd['name'].lower()} es el más fuerte: más producción.")
    return good, bad, actions
