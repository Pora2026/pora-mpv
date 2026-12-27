"""Tablero de KPIs: salud del negocio, vista mensual y anual."""
import json
from html import escape

from flask import Blueprint, request, send_file, url_for
from flask_login import login_required

from app.services import kpi_config as cfg
from app.services.kpi_insights import diagnose, levels
from app.services.kpi_season import seasonality
from app.services.kpi_service import KpiData, waterfall
from app.utils.money import ars

kpis_bp = Blueprint("kpis_bp", __name__)

MONTHS_ES = ["", "Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio",
             "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"]


def _render_page(*args, **kwargs):
    from app_owners import render_page
    return render_page(*args, **kwargs)


def _pct(v, digits=1):
    if v is None:
        return "—"
    if v == float("inf"):
        return "∞"
    return f"{v * 100:.{digits}f}%".replace(".", ",")


def _money(v):
    return "—" if v is None else ars(v)


def _num(v, digits=1):
    return "—" if v is None else f"{v:.{digits}f}".replace(".", ",")


def _date(d):
    return "—" if d is None else d.strftime("%d/%m/%Y")


def _card(name, value, note, tip, state="none", origin="pora"):
    badges = {
        "existe": '<span class="kb e">Ya existía</span>',
        "pora": '<span class="kb p">PORÁ</span>',
        "caja": '<span class="kb a">CAJA</span>',
        "config": '<span class="kb c">Parámetro</span>',
    }
    return (
        f'<div class="kc {state}"><div class="kl"><span>{escape(name)}</span>'
        f'<span class="ki" tabindex="0" data-tip="{escape(tip)}">ⓘ</span></div>'
        f'<div class="kv">{value}</div><div class="km">{note}</div>{badges.get(origin, "")}</div>'
    )


CSS = """
<style>
.kh{display:flex;gap:12px;align-items:center;flex-wrap:wrap;justify-content:space-between}
.ksec{margin:22px 0 8px;font-weight:800;font-size:17px;display:flex;gap:8px;align-items:baseline}
.ksec small{font-weight:400;color:var(--muted);font-size:12px}
.kg{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:10px}
.kc{background:#fff;border:1px solid var(--border);border-left:5px solid #cbd5e1;border-radius:12px;padding:10px 12px;box-shadow:var(--shadow2)}
.kc.ok{border-left-color:var(--green)}.kc.warn{border-left-color:var(--amber)}.kc.bad{border-left-color:var(--red)}
.kl{display:flex;justify-content:space-between;gap:6px;color:var(--muted);font-size:12px}
.kv{font-size:21px;font-weight:800;margin-top:3px;font-variant-numeric:tabular-nums}
.km{font-size:11.5px;color:var(--muted);margin-top:2px;min-height:14px}
.kb{display:inline-block;font-size:10px;padding:1px 7px;border-radius:9px;margin-top:6px;border:1px solid var(--border)}
.kb.e{background:#eef2ff}.kb.a{background:#dcfce7}.kb.p{background:#fef3c7}.kb.c{background:#f1f5f9}
.ki{cursor:help;color:var(--blue);font-weight:800;position:relative}
.ki:hover::after,.ki:focus::after{content:attr(data-tip);position:absolute;right:0;top:130%;z-index:30;width:250px;background:#111827;color:#fff;padding:8px 9px;border-radius:8px;font-size:12px;font-weight:400;line-height:1.35;white-space:pre-line;box-shadow:0 6px 18px rgba(0,0,0,.25)}
.khero{display:grid;grid-template-columns:170px 1fr;gap:12px}
@media(max-width:640px){.khero{grid-template-columns:1fr}}
.kscore{background:#fff;border:1px solid var(--border);border-radius:14px;display:flex;flex-direction:column;align-items:center;justify-content:center;padding:12px;box-shadow:var(--shadow2)}
.kscore .n{font-size:44px;font-weight:900}
.kscore .n.ok{color:var(--green)}.kscore .n.warn{color:#b45309}.kscore .n.bad{color:var(--red)}
.kleg{display:flex;flex-wrap:wrap;gap:12px;font-size:12px;color:var(--muted);align-items:center}
.kdot{display:inline-block;width:11px;height:11px;border-radius:3px;margin-right:4px;vertical-align:-1px}
.kwarn{background:#fef3c7;border:1px solid #fcd34d;border-radius:12px;padding:10px 12px;margin:10px 0;font-size:13px}
.kt td,.kt th{padding:7px 9px;font-size:13px}
.kt thead th{position:sticky;top:0;background:#fff}
details.ksd{background:transparent;border:none;box-shadow:none;padding:0;margin:18px 0 6px}
details.ksd>summary{list-style:none;display:flex;gap:8px;align-items:baseline;font-weight:800;font-size:17px;padding:6px 0;border-bottom:1px solid var(--border);margin-bottom:10px}
details.ksd>summary::-webkit-details-marker{display:none}
details.ksd>summary::before{content:"▸";color:var(--muted);font-size:14px;transition:transform .15s}
details.ksd[open]>summary::before{transform:rotate(90deg)}
details.ksd>summary small{font-weight:400;color:var(--muted);font-size:12px}
.ktabs{display:flex;gap:6px;margin:6px 0 4px;border-bottom:2px solid var(--border)}
.ktabs a{padding:9px 16px;border-radius:10px 10px 0 0;text-decoration:none;color:var(--muted);font-weight:700;margin-bottom:-2px;border:2px solid transparent}
.ktabs a.on{color:var(--text);background:#fff;border-color:var(--border);border-bottom-color:#fff}
.kperiod{font-size:13px;color:var(--muted);margin:8px 0}
.kcharts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}
@media(max-width:900px){.kcharts{grid-template-columns:1fr}}
.kcharts .card{margin:0}
.kcharts .chartbox{height:280px}
</style>
"""


def _sec(title, sub, inner):
    return (f'<details class="ksd" open><summary>{title} <small>{sub}</small></summary>'
            f"{inner}</details>")


def _legend():
    return (
        '<div class="kleg">'
        '<span><span class="kdot" style="background:var(--green)"></span>Bien</span>'
        '<span><span class="kdot" style="background:var(--amber)"></span>Observar</span>'
        '<span><span class="kdot" style="background:var(--red)"></span>Alerta</span>'
        '<span><span class="kdot" style="background:#cbd5e1"></span>Sin semáforo o sin datos</span>'
        '<span><span class="kb e">Ya existía</span> con otro nombre</span>'
        '<span><span class="kb p">PORÁ</span> sale de la carga en PORÁ</span>'
        '<span><span class="kb a">CAJA</span> llega por API</span>'
        '<span><span class="kb c">Parámetro</span> dato fijo del negocio</span>'
        '<span>Pasá el mouse por la <b>ⓘ</b> para ver qué mide</span>'
        "</div>"
    )


def _tip(origin, what, good, bad, extra=""):
    """Texto de la ⓘ: de dónde sale, qué indica y cuándo es bueno o malo."""
    t = f"{origin}\nQué indica: {what}\n🟢 Bueno: {good}\n🔴 Malo: {bad}"
    return t + (f"\n{extra}" if extra else "")


def _health(k, L):
    A = k["n_months"] > 1
    s = k["score"]
    s_state = "none" if s is None else ("ok" if s >= 70 else ("warn" if s >= 40 else "bad"))
    s_label = {"ok": "Sano", "warn": "En observación", "bad": "En riesgo", "none": "Sin datos"}[s_state]
    trend_note = "Venta diaria: 3 meses vs. 12" if A else "Venta diaria vs. 3 meses"
    trend_what = ("la venta por día de los últimos 3 meses contra el promedio de 12." if A
                  else "la venta por día contra el promedio de los 3 meses anteriores.")
    cards = [
        _card("Rentabilidad", _pct(k["operating_margin_pct"]), "Margen operativo · meta ≥15%",
              _tip("Nuevo.", "de cada $100 de venta neta, cuánto queda después de mercadería, "
                   "personal, sueldo CEO, alquiler y servicios.", "15% o más", "menos de 8%"),
              L["rentabilidad"]),
        _card("Riesgo", _pct(k["safety_pct"]), "Margen de seguridad · meta ≥20%",
              _tip("Nuevo.", "cuánto pueden caer las ventas antes de perder plata.",
                   "20% o más", "menos de 10%"), L["riesgo"]),
        _card("Eficiencia", _pct(k["prime_cost_pct"]), "Prime cost · meta ≤60%",
              _tip("Nuevo.", "mercadería + personal + sueldo CEO, sobre la venta neta. "
                   "Es el costo que más pesa.", "60% o menos", "más de 65%"), L["eficiencia"]),
        _card("Tendencia", _pct(k["trend_pct"]), trend_note,
              _tip("Nuevo.", trend_what, "0% o más", "cae más de 5%",
                   "Está en pesos: con inflación exagera la suba. Con kilos de CAJA será exacto."),
              L["tendencia"]),
        _card("Retiros", _pct(k["withdrawals_ratio"], 0), "Retiros ÷ resultado · meta ≤70%",
              _tip("Nuevo.", f"lo que cobró la CEO por encima de {ars(cfg.CEO_MONTHLY_SALARY)} por mes, "
                   "sobre el resultado neto.", "70% o menos", "más de 100%: se saca más de lo que se gana"),
              L["retiros"]),
        _card("Deuda", (_num(k["debt_coverage"], 2) + "x") if k["debt_coverage"] is not None else "—",
              f"Cobertura · cuotas {ars(k['debt_service'])}",
              _tip("Nuevo.", "cuántas veces lo que deja el negocio paga las cuotas de los préstamos.",
                   "1,5 veces o más", "menos de 1: no alcanza para las cuotas"), L["deuda"]),
        _card("Liquidez", (_num(k["cash_days"]) + " días") if k["cash_days"] is not None else "—",
              "Días de caja · no suma a la nota",
              _tip("Nuevo.", "cuántos días se pagan los gastos sin vender nada.",
                   "30 días o más", "menos de 15 días",
                   "Hoy usa solo el efectivo del arqueo. Falta MP y bancos: por eso no suma a la nota."),
              L["liquidez"]),
    ]
    inner = (
        '<div class="khero">'
        f'<div class="kscore"><div class="n {s_state}">{"—" if s is None else s}</div>'
        f'<div style="font-weight:800">{s_label}</div><div class="muted">de 100</div>'
        '<span class="ki" tabindex="0" style="margin-top:6px" data-tip="'
        + escape(_tip("Nuevo.", "el promedio de los semáforos de salud (sin Liquidez). "
                      "Verde vale 100, amarillo 50 y rojo 0.", "70 o más: sano",
                      "menos de 40: en riesgo", "Entre 40 y 69: en observación."))
        + '">ⓘ</span></div>'
        f'<div class="kg">{"".join(cards)}</div></div>'
    )
    return _sec("Salud del negocio", "la vista de 10 segundos", inner)


def _result(k, L, x):
    A = k["n_months"] > 1
    per = "del período" if A else "del mes"
    cd = k["covered_day"]
    be_note = (f"≈ {_money(k['breakeven_month'])} por mes" if A
               else f"Margen de contribución {_pct(k['contribution_pct'])}")
    cards = [
        _card("Venta bruta", _money(k["sales"]), f"Promedio diario {_money(k['daily_avg_sales'])}",
              _tip("Antes: Ingresos.", f"todo lo vendido {per}, por todos los canales.",
                   "la venta diaria crece contra el promedio", "cae más de 5%",
                   "El color sigue a Tendencia."), L["venta_bruta"], origin="existe"),
        _card("Venta neta", _money(k["net_sales"]),
              f"{_pct(x['net_share'])} de la bruta · apps {_money(k['apps_commission'])}",
              _tip("Nuevo.", f"la venta menos lo que se quedan las apps ({_pct(cfg.APPS_COMMISSION)} "
                   "estimado). Es la base de todos los %.", "queda 95% o más de la venta bruta",
                   "queda menos de 90%"), L["venta_neta"]),
        _card("Resultado operativo", _money(k["ebitda"]), "EBITDA · antes de impuestos y préstamos",
              _tip("Nuevo.", "venta − mercadería − descartables − personal − sueldo CEO − alquiler "
                   "− servicios. Muestra si la operación sola gana.",
                   "margen de 15% o más", "margen menor a 8%"), L["res_operativo"]),
        _card("EBITDAR", _money(k["ebitdar"]), f"{_pct(x['ebitdar_margin'])} de la venta neta",
              _tip("Nuevo (curso GTEC).", "el resultado si el local fuera propio (sin alquiler). "
                   "Sirve para comparar locales o decidir una mudanza.",
                   "25% o más de la venta neta", "menos de 15%"), L["ebitdar"]),
        _card("Resultado neto", _money(k["net_result"]),
              f"Impuestos {_money(k['taxes'])} · intereses {_money(k['interest'])}",
              _tip("Nuevo.", "resultado operativo − impuestos − intereses. Solo el interés es gasto: "
                   "el capital de la cuota es devolver deuda.",
                   "10% o más de la venta neta", "menos de 5%"), L["res_neto"]),
        _card("Margen neto", _pct(k["net_margin_pct"]), "Resultado neto ÷ venta neta",
              _tip("Antes: Margen calculado (otra fórmula).", "lo que queda de cada $100 vendidos, "
                   "después de todo. No cuenta retiros como gasto.", "10% o más", "menos de 5%"),
              L["margen_neto"]),
        _card("Punto de equilibrio", _money(k["breakeven"]), be_note,
              _tip("Nuevo.", f"la venta mínima {per} para no perder. Gastos fijos ÷ lo que deja "
                   "cada venta después de los costos variables.",
                   "vender 20% o más por encima", "vender menos de 10% por encima",
                   "El color sigue a Riesgo."), L["equilibrio"]),
        _card("Fijos cubiertos el día", _date(cd) if cd else "No se cubrieron",
              "desde ese día se gana",
              _tip("Nuevo.", f"el día en que lo vendido ya pagó todos los gastos fijos {per}.",
                   "antes de pasar 2/3 del período (día 20 en un mes)",
                   "no se cubren: el período pierde plata",
                   "Amarillo: se cubren, pero tarde."), L["cubiertos"]),
    ]
    return _sec("Resultado", "¿gano plata? · lo vendido, cobrado o no", f'<div class="kg">{"".join(cards)}</div>')


def _costs(k, L, x):
    A = k["n_months"] > 1
    cards = [
        _card("Food cost (CMV)", _pct(k["food_cost_pct"]), f"{_money(k['cmv'])} · meta 25-35%",
              _tip("Nuevo.", "insumos + productos de reventa ÷ venta neta.", "35% o menos",
                   "más de 38%", "Hoy usa las compras. Con stock de fin de mes será el CMV real."),
              L["food"]),
        _card("Costo laboral", _pct(k["labor_pct"]),
              f"Personal {_pct(k['personal_pct'])} + CEO {_pct(k['ceo_pct'])}",
              _tip("Nuevo.", "sueldos + adelantos + SAC + vacaciones + sueldo CEO (hasta el pactado), "
                   "÷ venta neta.", "35% o menos", "más de 40%"), L["laboral"]),
        _card("Prime cost", _pct(k["prime_cost_pct"]), "Food cost + costo laboral",
              _tip("Nuevo.", "el costo que más pesa y el que más se puede manejar.",
                   "60% o menos", "más de 65%"), L["eficiencia"]),
        _card("Comisión de apps", _money(k["apps_commission"]),
              f"{_pct(x['apps_share'])} de la venta · sobre {_money(k['apps_gross'])}",
              _tip(f"Ya existía dentro de la Ganancia calculada ({_pct(cfg.APPS_COMMISSION)} fijo).",
                   "lo que se quedan PedidosYa y Rappi, sobre toda la venta.",
                   "5% o menos de la venta", "más de 10%",
                   "Conviene calcularla con las liquidaciones reales."), L["apps"], origin="existe"),
        _card("Alquiler", _pct(k["rent_pct"]), f"{_money(k['rent'])} · meta ≤10%",
              _tip("Nuevo.", "alquiler ÷ venta neta.", "10% o menos", "más de 12%"), L["alquiler"]),
        _card("Descartables", _money(k["descartables"]), f"{_pct(x['desc_share'])} de la venta neta",
              _tip("Nuevo.", "Cangiano + Matías (descartables), sobre la venta neta. "
                   "Valentino va en insumos.", "5% o menos", "más de 8%"), L["descartables"]),
        _card("Sueldo CEO", _money(k["ceo_paid"]),
              f"Pactado {ars(k['ceo_agreed'])} · retiro {_money(k['withdrawals'])}",
              _tip("Antes: Sueldo Ximena.", f"lo cobrado por la CEO. Hasta {ars(cfg.CEO_MONTHLY_SALARY)} "
                   "por mes es costo; lo que pasa es retiro.", "igual o menos que lo pactado",
                   "más de 10% por encima de lo pactado",
                   "En la vista anual, el retiro se calcula mes por mes." if A else ""),
              L["ceo"], origin="existe"),
    ]
    return _sec("Costos", "¿dónde se va la plata?", f'<div class="kg">{"".join(cards)}</div>')


def _cash(k, L, x):
    A = k["n_months"] > 1
    bna_note = ("sin acreditaciones cargadas" if L["bna"] == "none"
                else f"vendido BNA {_money(k['bna'])}")
    cards = [
        _card("Efectivo del último arqueo", _money(k["cash"]), f"al {_date(k['cash_day'])}",
              _tip("Ya existía (arqueo de caja).", "el efectivo contado. No incluye MP ni bancos.",
                   "alcanza para 30 días de gastos", "alcanza para menos de 15 días",
                   "El color sigue a Liquidez."), L["efectivo"], origin="existe"),
        _card("Fondos reservados", _money(k["reserved"]),
              f"{_pct(x['reserves_cov'], 0)} de un mes de fijos",
              _tip("Ya existía: Fondos reservados disponibles.", "plata apartada que no se usa "
                   "para el día a día. Se compara con un mes de gastos fijos "
                   f"({ars(x['fixed_month'])}).", "cubre 1 mes de fijos o más",
                   "cubre menos de medio mes",
                   "Para la temporada baja conviene llegar a 3 meses."), L["reservas"], origin="existe"),
        _card("BNA por acreditar", _money(k["bna_pending"]), bna_note,
              _tip("Ya existía en la conciliación.", "lo vendido con BNA que todavía no se marcó "
                   "como acreditado.", "$0: todo acreditado", "ventas de más de 8 días hábiles sin acreditar",
                   "Sin color: nunca se cargó una acreditación."), L["bna"], origin="caja"),
        _card("Flujo libre para la dueña", _money(k["free_cash_owner"]), "después de impuestos y cuotas",
              _tip("Nuevo (curso GTEC: flujo de fondos al accionista).",
                   "resultado operativo − impuestos − cuotas completas de préstamos. "
                   "Es el tope sano de retiros.", "positivo y mayor que los retiros",
                   "negativo: no queda plata para la dueña", "Falta restar compras de equipos."),
              L["flujo"]),
        _card("Retiros" + (" del período" if A else " del mes"), _money(k["withdrawals"]),
              "sueldo CEO por encima del pactado",
              _tip("Nuevo.", "ganancia que sale del negocio. No es gasto.",
                   "menor que el flujo libre", "mayor que el flujo libre"), L["retiros_monto"]),
    ]
    return _sec("Plata", "¿tengo plata?", f'<div class="kg">{"".join(cards)}</div>')


def _debts(k):
    rows = []
    for x in k["loans"]:
        cur = f"{x['current_n']} de {x['installments']}" if x["current_n"] else "—"
        rows.append(
            f"<tr><td><b>{escape(x['name'])}</b><div class='muted small'>{escape(x['purpose'])}</div></td>"
            f"<td class='num'>{_pct(x['tna'], 0)}</td><td class='num'>{ars(x['cuota'])}</td>"
            f"<td class='num'>{cur}</td><td class='num'>{x['remaining']}</td>"
            f"<td class='num'>{ars(x['interest'])}</td><td class='num'>{ars(x['capital'])}</td>"
            f"<td class='num'>{ars(x['balance_after'])}</td><td class='num'>{x['ends'].strftime('%m/%Y')}</td></tr>"
        )
    fin = ""
    if k["financing_paid"]:
        fin = (f"<p class='muted small'>Cargado en PORÁ como préstamos: {ars(k['financing_paid'])}. "
               "No se cuenta como gasto: el interés sale del cronograma.</p>")
    inner = (
        '<div class="card" style="overflow-x:auto"><table class="kt"><thead><tr><th>Crédito</th><th class="num">TNA</th>'
        '<th class="num">Cuota</th><th class="num">Cuota del mes</th><th class="num">Faltan</th>'
        '<th class="num">Interés (gasto)</th><th class="num">Capital</th><th class="num">Saldo</th>'
        f'<th class="num">Termina</th></tr></thead><tbody>{"".join(rows)}</tbody></table>{fin}</div>'
    )
    return _sec("Deudas", "situación al último mes · el más caro se cancela primero", inner)


def _returns(r, L):
    n = r["annual_months"]
    cards = [
        _card("ROE", _pct(r["roe"], 0), f"Resultado neto anual ÷ {ars(cfg.OWN_CAPITAL)} propios",
              _tip("Nuevo (curso GTEC).", "cuánto rinde por año la plata propia que se puso.",
                   f"más que {_pct(r['ke'], 0)} (plazo fijo + riesgo)",
                   f"menos que un plazo fijo ({_pct(cfg.PLAZO_FIJO_TNA, 0)})",
                   f"Amarillo: entre los dos. Usa {n} meses llevados a 12. "
                   "Da muy alto porque la plata propia fue poca."), L["roe"], origin="config"),
        _card("EVA", _money(r["eva"]), f"Valor creado en el año · {n} meses",
              _tip("Nuevo (curso GTEC).", "lo que gana el negocio menos lo que cuesta la plata "
                   f"invertida ({ars(r['invested'])} × {_pct(r['wacc'])}).",
                   "positivo: rinde más que su costo", "negativo: convendría otra inversión"),
              L["eva"], origin="config"),
        _card("Costo de la plata (WACC)", _pct(r["wacc"]),
              f"El negocio rinde {_pct(r.get('roic'))} · mínimo {ars(r['capital_charge'])}/año",
              _tip("Nuevo (curso GTEC).", "el costo promedio de la plata que puso el local:\n"
                   + "\n".join(f"· {s['name']}: {ars(s['amount'])} al {_pct(s['annual_cost'], 0)}"
                               for s in cfg.CAPITAL_SOURCES),
                   "el negocio rinde más que este costo (ROIC)",
                   "el negocio rinde menos que este costo",
                   "ROIC = resultado operativo anual tras impuestos ÷ $10M invertidos. "
                   "El ICBC no cuenta: no puso el local."), L["wacc"], origin="config"),
    ]
    return _sec("Rendimiento", "¿vale la pena la plata puesta? · siempre anual",
                f'<div class="kg">{"".join(cards)}</div>')


def _charts(series, k):
    data = json.dumps({"s": series, "w": waterfall(k)})
    boxes = [
        ("cV", "Venta neta y margen operativo", "12 meses · las barras claras tienen gastos incompletos"),
        ("cW", "De la venta al resultado", "el período elegido, en escalones"),
        ("cC", "Costos sobre la venta neta", "la línea punteada es la meta de prime cost (60%)"),
        ("cE", "Venta vs. punto de equilibrio", "si la barra pasa la línea, el mes gana"),
        ("cS", "Nota de salud por mes", "verde ≥70 · amarillo 40-69 · rojo <40"),
    ]
    html = "".join(
        f'<div class="card"><h3>{t}</h3><div class="muted small">{sub}</div>'
        f'<div class="chartbox"><canvas id="{cid}"></canvas></div></div>'
        for cid, t, sub in boxes
    )
    js = """
<script>
(function(){
  if(typeof Chart==='undefined') return;
  const D=__DATA__, S=D.s, L=S.map(r=>r.label);
  const G='#16a34a', R='#dc2626', A='#f59e0b', B='#2563eb', M='#94a3b8';
  const money=v=>'$ '+Math.round(v).toLocaleString('es-AR');
  const mM=v=>'$'+(v/1e6).toLocaleString('es-AR',{maximumFractionDigits:1})+'M';
  const pc=v=>v+'%';
  const base={responsive:true,maintainAspectRatio:false,plugins:{legend:{position:'bottom'}}};
  new Chart(document.getElementById('cV'),{data:{labels:L,datasets:[
    {type:'bar',label:'Venta neta',data:S.map(r=>r.net_sales),yAxisID:'y',
     backgroundColor:S.map(r=>r.incomplete?'rgba(37,99,235,.25)':'rgba(37,99,235,.75)')},
    {type:'line',label:'Margen operativo %',data:S.map(r=>r.op_margin),yAxisID:'y1',borderColor:G,backgroundColor:G,tension:.3}
  ]},options:{...base,scales:{y:{ticks:{callback:mM}},y1:{position:'right',grid:{display:false},ticks:{callback:pc}}},
    plugins:{...base.plugins,tooltip:{callbacks:{label:c=>c.dataset.yAxisID==='y1'?c.dataset.label+': '+c.raw+'%':c.dataset.label+': '+money(c.raw)}}}}});
  const W=D.w;
  new Chart(document.getElementById('cW'),{type:'bar',data:{labels:W.map(x=>x.name),datasets:[{label:'Monto',
    data:W.map(x=>[x.from,x.to]),
    backgroundColor:W.map((x,i)=>(i===0||i===W.length-1)?(x.to>=0?B:R):'rgba(220,38,38,.7)')}]},
    options:{...base,plugins:{legend:{display:false},tooltip:{callbacks:{label:c=>{const x=W[c.dataIndex];return money(x.to-x.from)}}}},
    scales:{y:{ticks:{callback:mM}},x:{ticks:{autoSkip:false,maxRotation:60,minRotation:40}}}}});
  new Chart(document.getElementById('cC'),{type:'line',data:{labels:L,datasets:[
    {label:'Food cost %',data:S.map(r=>r.food),borderColor:A,backgroundColor:A,tension:.3},
    {label:'Costo laboral %',data:S.map(r=>r.labor),borderColor:B,backgroundColor:B,tension:.3},
    {label:'Prime cost %',data:S.map(r=>r.prime),borderColor:R,backgroundColor:R,borderWidth:3,tension:.3},
    {label:'Meta prime 60%',data:S.map(()=>60),borderColor:M,borderDash:[6,4],pointRadius:0}
  ]},options:{...base,scales:{y:{ticks:{callback:pc}}}}});
  new Chart(document.getElementById('cE'),{data:{labels:L,datasets:[
    {type:'bar',label:'Venta bruta',data:S.map(r=>r.sales),
     backgroundColor:S.map(r=>r.breakeven!==null&&r.sales>=r.breakeven?'rgba(22,163,74,.7)':'rgba(220,38,38,.7)')},
    {type:'line',label:'Punto de equilibrio',data:S.map(r=>r.breakeven),borderColor:'#111827',backgroundColor:'#111827',tension:.3}
  ]},options:{...base,scales:{y:{ticks:{callback:mM}}},plugins:{...base.plugins,tooltip:{callbacks:{label:c=>c.dataset.label+': '+money(c.raw)}}}}});
  new Chart(document.getElementById('cS'),{type:'bar',data:{labels:L,datasets:[{label:'Nota',
    data:S.map(r=>r.score),backgroundColor:S.map(r=>r.score===null?M:(r.score>=70?G:(r.score>=40?A:R)))}]},
    options:{...base,plugins:{legend:{display:false}},scales:{y:{min:0,max:100}}}});
})();
</script>
""".replace("__DATA__", data.replace("</", "<\\/"))
    return _sec("Gráficos", "12 meses que terminan en el mes elegido",
                f'<div class="kcharts">{html}</div>{js}')


SEASON_STYLE = {"alta": ("ok", "Alta"), "media": ("warn", "Media"), "baja": ("bad", "Baja"), "none": ("", "—")}


def _season_pill(s):
    cls, label = SEASON_STYLE.get(s, SEASON_STYLE["none"])
    return f"<span class='pill {cls}'>{label}</span>"


def _vs_avg(idx):
    if idx is None:
        return "—"
    v = (idx - 1) * 100
    return f"{'+' if v > 0 else ''}{v:.0f}%".replace(".", ",")


def _season(se):
    if not se:
        return ""
    rows = "".join(
        f"<tr><td>{r['label']}</td><td class='num'>{_vs_avg(r['index'])}</td><td>{_season_pill(r['season'])}</td>"
        f"<td class='num'>{ars(r['daily_real'])}</td><td class='num'>{r['open_days']}</td>"
        f"<td class='num'>{_pct(r['op_margin'])}</td><td class='num'>{_pct(r['labor_pct'])}</td></tr>"
        for r in se["rows"]
    )
    wd = "".join(
        f"<tr><td>{w['name']}{' <span class=muted>(media jornada)</span>' if w['name'] == 'Sábado' else ''}</td>"
        f"<td class='num'>{_vs_avg(w['index'])}</td><td class='num'>{ars(w['avg'])}</td></tr>"
        for w in se["weekdays"]
    )
    fc = "".join(
        f"<tr><td>{f['label']}</td><td>{_season_pill(f['season'])}</td><td class='num'>{ars(f['sales'])}</td>"
        f"<td class='num'>{_money(f['result'])}</td></tr>" for f in se["forecast"]
    )
    tip = _tip("Nuevo.", "si un mes vende más o menos que un mes normal. Compara la venta por día abierto, "
               f"llevada a pesos de hoy con {_pct(se['inflation'])} de inflación mensual estimada.",
               "temporada alta: 8% o más sobre el promedio", "temporada baja: 8% o más por debajo",
               "Con un solo año de datos es una estimación. Mejora cuando haya 2026 y 2027.")
    labels = json.dumps([r["label"] for r in se["rows"]])
    vals = json.dumps([round((r["index"] - 1) * 100, 1) for r in se["rows"]])
    cols = json.dumps([{"alta": "#16a34a", "media": "#f59e0b", "baja": "#dc2626"}.get(r["season"], "#94a3b8")
                       for r in se["rows"]])
    inner = f"""
<p class="muted small">Meses de temporada alta: <b>{', '.join(se['high']) or '—'}</b>.
Temporada baja: <b>{', '.join(se['low']) or '—'}</b>.
<span class="ki" tabindex="0" data-tip="{escape(tip)}">ⓘ</span></p>
<div class="kcharts">
 <div class="card"><h3>Venta por día vs. un mes normal</h3><div class="muted small">en pesos de hoy · verde alta, rojo baja</div>
  <div class="chartbox"><canvas id="cT"></canvas></div></div>
 <div class="card" style="overflow-x:auto"><h3>Mes por mes</h3><table class="kt"><thead><tr><th>Mes</th>
  <th class="num">vs. normal</th><th>Temporada</th><th class="num">Venta/día hoy</th><th class="num">Días</th>
  <th class="num">Margen op.</th><th class="num">Laboral</th></tr></thead><tbody>{rows}</tbody></table></div>
 <div class="card"><h3>Día de la semana</h3><div class="muted small">venta promedio por día, pesos de hoy</div>
  <table class="kt"><thead><tr><th>Día</th><th class="num">vs. promedio</th><th class="num">Venta</th></tr></thead>
  <tbody>{wd}</tbody></table></div>
 <div class="card"><h3>Próximos 3 meses (estimado)</h3><div class="muted small">nivel de los últimos 3 meses × temporada · pesos de hoy</div>
  <table class="kt"><thead><tr><th>Mes</th><th>Temporada</th><th class="num">Venta</th><th class="num">Resultado op.</th></tr></thead>
  <tbody>{fc}</tbody></table></div>
</div>
<script>
(function(){{ if(typeof Chart==='undefined') return;
 new Chart(document.getElementById('cT'),{{type:'bar',data:{{labels:{labels},datasets:[{{label:'% vs. mes normal',
  data:{vals},backgroundColor:{cols}}}]}},options:{{responsive:true,maintainAspectRatio:false,
  plugins:{{legend:{{display:false}}}},scales:{{y:{{ticks:{{callback:v=>v+'%'}}}}}}}}}});
}})();
</script>"""
    return _sec("Temporada", "qué meses y qué días se vende más", inner)


def _pending():
    items = [
        ("Tickets y ticket promedio", "cuánta gente compra y cuánto gasta cada uno.",
         "sube contra el mes anterior", "baja 2 meses seguidos", "ventas por ticket del punto de venta de CAJA"),
        ("Venta por hora-hombre", "cuánto se vende por cada hora trabajada.",
         "sube o se mantiene", "baja más de 10%", "horas de la asistencia de CAJA"),
        ("Kilos vendidos", "la venta en kilos, sin el efecto de la inflación.",
         "igual o más que el promedio de 3 meses", "cae más de 5%", "ventas por producto en gramos de CAJA"),
        ("Merma de horno y de mostrador", "lo que se tira: quemado o sobrante al cierre.",
         "horno menos de 2% · mostrador menos de 4%", "más de 5%", "pantalla de cierre en CAJA"),
        ("Rendimiento de masa", "kg horneados ÷ kg de masa, contra la receta.",
         "se desvía 3% o menos de la receta", "se desvía más de 5%", "kg de masa y horneados en CAJA"),
        ("CMV real", "lo que costó la mercadería usada, con el stock.",
         "35% o menos de la venta neta", "más de 38%", "conteo de stock de fin de mes"),
        ("Ingeniería de menú", "qué productos se venden mucho y dejan mucho.",
         "los más vendidos dejan buen margen", "productos que ni se venden ni dejan", "ventas por producto + recetas"),
        ("Días de caja completos", "cuántos días se pagan los gastos sin vender.",
         "30 días o más", "menos de 15 días", "saldo de MP y bancos a fin de mes"),
    ]
    cards = [_card(n, "Sin datos", "", _tip("Nuevo.", w, g, b, f"Necesita: {need}."), origin="caja")
             for n, w, g, b, need in items]
    return _sec("Próximamente", "se llenan cuando llegue el dato", f'<div class="kg">{"".join(cards)}</div>')


def _groups_table(k):
    rows = "".join(
        f"<tr><td>{escape(cfg.GROUP_LABELS.get(g, g))}</td><td class='num'>{ars(v)}</td></tr>"
        for g, v in sorted(k["groups"].items(), key=lambda x: -x[1])
    )
    unm = ""
    if k["unmapped"]:
        unm = ("<p class='kwarn'>Categorías sin rubro (van a Otros): "
               + ", ".join(escape(n) for n in k["unmapped"]) + ". Agregalas en kpi_config.py.</p>")
    inner = (f"{unm}<div class='card'><table class='kt'><thead><tr><th>Rubro</th><th class='num'>Monto</th></tr></thead>"
             f"<tbody>{rows}</tbody></table></div>")
    return _sec("Cómo se agruparon los gastos", "para revisar la clasificación", inner)


def _label(y, m):
    return f"{MONTHS_ES[m]} {y}"


def _select(data):
    """Lee vista y mes de la URL y arma todo lo que se muestra."""
    months = data.available_months()
    sel = (request.args.get("mes") or "").strip()
    view = "anual" if request.args.get("vista") == "anual" else "mensual"
    try:
        y, m = (int(x) for x in sel.split("-"))
        if (y, m) not in months:
            raise ValueError
    except ValueError:
        y, m = data.default_month()

    warn, period = "", ""
    if view == "anual":
        k = data.year(y, m)
        if k is None:
            k = data.month(y, m)
            warn = "No hay meses completos para la vista anual. Se muestra el mes."
        else:
            ml = k["months_list"]
            skipped = 12 - len(ml)
            period = (f"{_label(*ml[0])} a {_label(*ml[-1])} · {len(ml)} meses completos."
                      + ((" Falta 1 mes" if skipped == 1 else f" Faltan {skipped} meses") + ": sin datos o con gastos incompletos." if skipped else ""))
    else:
        k = data.month(y, m)
        period = _label(y, m)
        if k["incomplete"]:
            warn = (f"Mes con gastos incompletos. Hay ventas hasta el {_date(k['last_day'])}, "
                    f"pero gastos solo hasta el {_date(k['last_expense_day'])}. Los números salen inflados.")
        elif k["partial"]:
            warn = f"Mes en curso: datos hasta el {_date(k['last_day'])}."
    r = data.returns(y, m)
    L, x = levels(k, r)
    se = seasonality(data)
    if se:
        se["focus"] = next((row for row in se["rows"] if row["key"] == (y, m)), None) if view == "mensual" else None
    return {"view": view, "y": y, "m": m, "k": k, "r": r, "L": L, "x": x, "season": se,
            "warn": warn, "period": period, "months": months}


@kpis_bp.get("/kpis")
@login_required
def kpis_home():
    data = KpiData.load()
    ctx = _select(data)
    view, y, m, k, r, L, x = (ctx[n] for n in ("view", "y", "m", "k", "r", "L", "x"))

    opts = "".join(
        f'<option value="{yy}-{mm:02d}" {"selected" if (yy, mm) == (y, m) else ""}>{_label(yy, mm)}</option>'
        for (yy, mm) in ctx["months"]
    )
    mes = f"{y}-{m:02d}"
    tabs = (
        '<div class="ktabs">'
        f'<a href="?vista=mensual&mes={mes}" class="{"on" if view == "mensual" else ""}">Mensual</a>'
        f'<a href="?vista=anual&mes={mes}" class="{"on" if view == "anual" else ""}">Anual · últimos 12 meses</a>'
        "</div>"
    )
    period = (f'<div class="kperiod">Período: <b>{escape(ctx["period"])}</b>'
              + (" Los montos son la suma del período." if view == "anual" else "") + "</div>")
    warn = f'<div class="kwarn">{escape(ctx["warn"])}</div>' if ctx["warn"] else ""
    pdf_url = url_for("kpis_bp.kpis_pdf")
    pdf_btn = (f'<a class="btn primary" href="{pdf_url}?vista=mensual&mes={mes}">📄 Informe PDF del mes</a>'
               f'<a class="btn" href="{pdf_url}?vista=anual&mes={mes}">📄 Informe PDF anual</a>')
    body = (
        CSS
        + '<div class="kh"><h1>Salud y KPIs</h1><div class="inline">' + pdf_btn
        + '<form method="get" class="inline"><input type="hidden" name="vista" value="' + view + '">'
        + '<div class="field" style="min-width:200px">'
        + f'<select name="mes" onchange="this.form.submit()">{opts}</select></div></form></div></div>'
        + tabs + _legend() + period + warn
        + _health(k, L) + _result(k, L, x) + _costs(k, L, x) + _cash(k, L, x) + _debts(k)
        + _returns(r, L) + _charts(data.series(y, m), k) + _season(ctx["season"]) + _pending() + _groups_table(k)
    )
    return _render_page(body, show_nav=True, title="Salud y KPIs")


@kpis_bp.get("/kpis/informe.pdf")
@login_required
def kpis_pdf():
    from app.services.kpi_report_pdf import build_kpi_pdf

    data = KpiData.load()
    ctx = _select(data)
    ctx["series"] = data.series(ctx["y"], ctx["m"])
    ctx["insights"] = diagnose(ctx["k"], ctx["r"], ctx["L"], ctx["x"], ctx["season"])
    stream = build_kpi_pdf(ctx)
    name = f"PORA_Salud_{ctx['view']}_{ctx['y']}-{ctx['m']:02d}.pdf"
    return send_file(stream, mimetype="application/pdf", as_attachment=True, download_name=name)
