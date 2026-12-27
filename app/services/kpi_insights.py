"""Semáforo de cada indicador y diagnóstico en palabras.

Lo usan la página /kpis y el informe PDF, así los dos dicen lo mismo.
"""
from app.services import kpi_config as cfg
from app.services.kpi_service import light, safe_div
from app.utils.money import ars


def _p(v):
    return None if v is None else v * 100


def levels(k, r):
    """Estado ('ok', 'warn', 'bad', 'none') de cada tarjeta del tablero."""
    L = dict(k["lights"])
    n = max(k["n_months"], 1)
    fixed_month = k["fixed"] / n
    net = k["net_sales"]

    ebitdar_m = safe_div(k["ebitdar"], net)
    apps_share = safe_div(k["apps_commission"], k["sales"])
    desc_share = safe_div(k["descartables"], net)
    reserves_cov = safe_div(k["reserved"], fixed_month) if k["reserved"] is not None else None
    net_share = safe_div(net, k["sales"])

    if k["covered_frac"] is None:
        covered = "bad"
    else:
        covered = light(k["covered_frac"], 0.67, 1.0, higher_is_better=False)

    ceo_ratio = safe_div(k["ceo_paid"], k["ceo_agreed"])
    if k["bna"] > 0 and k["bna_pending"] >= k["bna"] - 0.5:
        bna = "none"  # nunca se cargó una acreditación
    else:
        bna = "ok" if k["bna_pending"] < 1 else "warn"

    fcf = k["free_cash_owner"]
    roe, roic = r.get("roe"), r.get("roic")
    if roe is None:
        roe_state = "none"
    elif roe >= r["ke"]:
        roe_state = "ok"
    elif roe >= cfg.PLAZO_FIJO_TNA:
        roe_state = "warn"
    else:
        roe_state = "bad"

    L.update({
        "venta_bruta": L["tendencia"],
        "venta_neta": light(_p(net_share), 95, 90),
        "res_operativo": L["rentabilidad"],
        "ebitdar": light(_p(ebitdar_m), 25, 15),
        "res_neto": light(_p(k["net_margin_pct"]), 10, 5),
        "margen_neto": light(_p(k["net_margin_pct"]), 10, 5),
        "equilibrio": L["riesgo"],
        "cubiertos": covered,
        "food": light(_p(k["food_cost_pct"]), 35, 38, higher_is_better=False),
        "laboral": light(_p(k["labor_pct"]), 35, 40, higher_is_better=False),
        "apps": light(_p(apps_share), 5, 10, higher_is_better=False),
        "alquiler": light(_p(k["rent_pct"]), 10, 12, higher_is_better=False),
        "descartables": light(_p(desc_share), 5, 8, higher_is_better=False),
        "ceo": light(_p(ceo_ratio), 100, 110, higher_is_better=False),
        "efectivo": L["liquidez"],
        "reservas": light(reserves_cov, 1.0, 0.5),
        "bna": bna,
        "flujo": "ok" if fcf >= k["withdrawals"] and fcf >= 0 else ("warn" if fcf >= 0 else "bad"),
        "retiros_monto": "ok" if k["withdrawals"] <= max(fcf, 0) else "bad",
        "roe": roe_state,
        "eva": "none" if r.get("eva") is None else ("ok" if r["eva"] > 0 else "bad"),
        "wacc": "none" if roic is None else ("ok" if roic > r["wacc"] else "bad"),
    })
    extra = {
        "fixed_month": fixed_month, "ebitdar_margin": ebitdar_m, "apps_share": apps_share,
        "desc_share": desc_share, "reserves_cov": reserves_cov, "net_share": net_share,
        "ceo_ratio": ceo_ratio,
    }
    return L, extra


def _pct(v, d=1):
    return "-" if v is None else f"{v * 100:.{d}f}%".replace(".", ",")


def diagnose(k, r, L, extra, season=None):
    """Lo que está bien, lo que hay que mejorar y acciones, con números."""
    from app.services.kpi_season import season_advice
    good, bad, actions = [], [], []
    s_good, s_bad, s_actions = season_advice(season)
    n = max(k["n_months"], 1)
    per_month = (lambda v: v / n)
    net = k["net_sales"]

    # Rentabilidad
    m = k["operating_margin_pct"]
    if L["rentabilidad"] == "ok":
        good.append(("Rentabilidad", f"El margen operativo es {_pct(m)}. Supera la meta de 15%."))
    elif m is not None:
        bad.append(("Rentabilidad", f"El margen operativo es {_pct(m)}. La meta es 15% o más."))

    # Prime cost y sus partes
    pc, fc, lc = k["prime_cost_pct"], k["food_cost_pct"], k["labor_pct"]
    if L["eficiencia"] == "ok":
        good.append(("Costos", f"El prime cost es {_pct(pc)}. Está dentro de la meta de 60%."))
    elif pc is not None:
        part = []
        if L["food"] != "ok":
            part.append(f"mercadería {_pct(fc)}")
        if L["laboral"] != "ok":
            part.append(f"personal y CEO {_pct(lc)}")
        bad.append(("Costos", f"El prime cost es {_pct(pc)}. La meta es 60% o menos."
                    + (f" Pesan más: {', '.join(part)}." if part else "")))
        excess = (pc - 0.60) * net
        actions.append(f"Bajar costos en {ars(per_month(excess))} por mes lleva el prime cost a 60%.")
        if L["food"] != "ok" and fc:
            raise_pct = fc / 0.35 - 1
            actions.append(
                f"Revisar precios y recetas. Subir los precios {_pct(raise_pct, 0)} deja la mercadería en 35%."
            )
        if L["laboral"] != "ok":
            actions.append("Revisar cuánta gente hay en cada turno. Cruzarlo con las ventas por hora de CAJA.")

    # Riesgo
    s = k["safety_pct"]
    if L["riesgo"] == "ok":
        good.append(("Riesgo", f"Las ventas pueden caer {_pct(s)} antes de perder plata."))
    elif k["breakeven"]:
        bad.append(("Riesgo", f"El margen de seguridad es {_pct(s)}. La meta es 20% o más."))
        need = k["breakeven"] / 0.8 - k["sales"]
        if need > 0:
            actions.append(f"Vender {ars(per_month(need))} más por mes da un margen de seguridad de 20%.")

    # Tendencia
    t = k["trend_pct"]
    if t is not None:
        if L["tendencia"] == "ok":
            good.append(("Ventas", f"La venta diaria va {_pct(t)} contra el promedio. Está en pesos."))
        else:
            bad.append(("Ventas", f"La venta diaria cae {_pct(abs(t))} contra el promedio."))

    # Retiros y CEO
    if k["withdrawals"] > 0:
        if L["retiros"] == "ok":
            good.append(("Retiros", f"Los retiros ({ars(k['withdrawals'])}) son {_pct(k['withdrawals_ratio'], 0)} del resultado."))
        else:
            bad.append(("Retiros", f"Se retiró {ars(k['withdrawals'])}, más de lo sano para el resultado."))
        if k["free_cash_owner"] > 0:
            actions.append(
                f"Fijar el tope de retiros en {ars(per_month(max(k['free_cash_owner'], 0)))} por mes: es el flujo libre."
            )
    elif k["ceo_paid"] > 0:
        good.append(("Sueldo CEO", f"La CEO cobró dentro de lo pactado ({ars(cfg.CEO_MONTHLY_SALARY)} por mes)."))

    # Deuda
    dc = k["debt_coverage"]
    if k["debt_service"] > 0 and dc is not None:
        if L["deuda"] == "ok":
            good.append(("Deuda", f"Lo que deja el negocio cubre {dc:.1f} veces las cuotas.".replace(".", ",", 1)))
            actions.append("Si sobra plata, cancelar antes el ICBC (66% TNA). Es la deuda más cara.")
        else:
            bad.append(("Deuda", f"Lo que deja el negocio cubre {dc:.1f} veces las cuotas. La meta es 1,5.".replace(".", ",", 1)))

    # Reservas
    if L["reservas"] != "ok" and extra["reserves_cov"] is not None:
        bad.append(("Reservas", f"Lo reservado cubre {_pct(extra['reserves_cov'], 0)} de un mes de gastos fijos."))
        if not (season and season.get("low_gap")):
            actions.append(
                f"Juntar un fondo de temporada baja: 3 meses de fijos son {ars(extra['fixed_month'] * 3)}."
            )
        else:
            actions.append(
                f"Llegar a diciembre con al menos {ars(season['low_gap'])} guardados: "
                "es lo que faltó en los meses flojos."
            )
    elif L["reservas"] == "ok":
        good.append(("Reservas", "Lo reservado cubre al menos un mes de gastos fijos."))

    # Rendimiento
    if r.get("eva") is not None:
        if r["eva"] > 0:
            good.append(("Rendimiento", f"El negocio crea valor: {ars(r['eva'])} por año sobre el costo de la plata."))
        else:
            bad.append(("Rendimiento", f"El negocio rinde menos que su costo: {ars(r['eva'])} por año."))

    # Datos
    data_gaps = ["Saldo de Mercado Pago y bancos a fin de mes (días de caja)",
                 "Conteo de stock a fin de mes (CMV real)",
                 "Ventas por producto y horas trabajadas desde CAJA"]
    if L["bna"] == "none":
        data_gaps.append("Acreditaciones de BNA")

    good += s_good
    bad += s_bad
    # Las de temporada van primero: son las que cambian el plan del año.
    actions = s_actions + actions

    score = k["score"]
    state = "sin datos" if score is None else ("sano" if score >= 70 else ("en observación" if score >= 40 else "en riesgo"))
    summary = (f"La nota de salud es {score if score is not None else '-'} de 100: el negocio está {state}. "
               f"Hay {len(good)} puntos bien y {len(bad)} a mejorar.")
    return {"summary": summary, "good": good, "bad": bad, "actions": actions[:9], "gaps": data_gaps}
