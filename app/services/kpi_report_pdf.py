"""Informe gerencial PDF del tablero Salud y KPIs."""
from datetime import datetime
from io import BytesIO

from reportlab.graphics.charts.barcharts import VerticalBarChart
from reportlab.graphics.charts.linecharts import HorizontalLineChart
from reportlab.graphics.shapes import Drawing, Line, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import (
    KeepTogether,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

from app.services import kpi_config as cfg
from app.utils.money import ars

NAVY = colors.HexColor("#123F79")
BLUE = colors.HexColor("#1769C2")
INK = colors.HexColor("#14213D")
MUTED = colors.HexColor("#61718A")
BORDER = colors.HexColor("#D9E4F2")
PANEL = colors.HexColor("#F6F9FD")
STATE = {
    "ok": (colors.HexColor("#159447"), colors.HexColor("#E9F8F0"), "Bien"),
    "warn": (colors.HexColor("#B57405"), colors.HexColor("#FFF4DC"), "Observar"),
    "bad": (colors.HexColor("#D22A2A"), colors.HexColor("#FFEDED"), "Alerta"),
    "none": (MUTED, colors.HexColor("#F1F4F8"), "Sin dato"),
}

W, H = A4
MARGIN = 16 * mm
CW = W - 2 * MARGIN


def _st(name, size=9.5, leading=None, color=INK, bold=False, align=0, space=0):
    return ParagraphStyle(name, fontName="Helvetica-Bold" if bold else "Helvetica", fontSize=size,
                          leading=leading or size * 1.32, textColor=color, alignment=align, spaceAfter=space)


S_BODY = _st("b")
S_SMALL = _st("s", 8, color=MUTED)
S_H1 = _st("h1", 20, bold=True, color=NAVY)
S_H2 = _st("h2", 13, bold=True, color=NAVY, space=4)
S_CELL = _st("c", 8.6)
S_CELLB = _st("cb", 8.6, bold=True)
S_CELLW = _st("cw", 8.6, bold=True, color=colors.white, align=TA_CENTER)


def _pct(v, d=1):
    if v is None:
        return "-"
    if v == float("inf"):
        return "sin resultado"
    return f"{v * 100:.{d}f}%".replace(".", ",")


def _money(v):
    return "-" if v is None else ars(v)


def _esc(t):
    return str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _pill(state):
    fg, _bg, label = STATE.get(state, STATE["none"])
    return Paragraph(f'<font color="{fg.hexval().replace("0x", "#")}"><b>{label}</b></font>', S_CELL)


def _section(title, sub=None):
    items = [Spacer(1, 4 * mm), Paragraph(title, S_H2)]
    if sub:
        items.append(Paragraph(sub, S_SMALL))
    items.append(Spacer(1, 2 * mm))
    return items


def _grid(rows, widths, header=True, states_col=None, states=None):
    t = Table(rows, colWidths=widths, repeatRows=1 if header else 0)
    style = [
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("FONTSIZE", (0, 0), (-1, -1), 8.6),
        ("LINEBELOW", (0, 0), (-1, -1), 0.4, BORDER),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]
    if header:
        style += [("BACKGROUND", (0, 0), (-1, 0), NAVY), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                  ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold")]
    if states_col is not None and states:
        for i, s in enumerate(states, start=1 if header else 0):
            fg, bg, _ = STATE.get(s, STATE["none"])
            style += [("BACKGROUND", (states_col, i), (states_col, i), bg),
                      ("LINEBEFORE", (0, i), (0, i), 3, fg)]
    t.setStyle(TableStyle(style))
    return t


def _box(title, items, state, numbered=False):
    fg, bg, _ = STATE[state]
    content = [Paragraph(f'<font color="{fg.hexval().replace("0x", "#")}"><b>{title}</b></font>', _st("bt", 11))]
    if not items:
        content.append(Paragraph("Nada para marcar.", S_SMALL))
    for i, it in enumerate(items, 1):
        if isinstance(it, tuple):
            text = f"<b>{_esc(it[0])}.</b> {_esc(it[1])}"
        else:
            text = _esc(it)
        bullet = f"{i}." if numbered else "•"
        content.append(Paragraph(f"{bullet} {text}", _st("bi", 9)))
    t = Table([[c] for c in content], colWidths=[CW])
    t.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), bg),
        ("LINEBEFORE", (0, 0), (0, -1), 4, fg),
        ("LEFTPADDING", (0, 0), (-1, -1), 9),
        ("TOPPADDING", (0, 0), (-1, -1), 2.5),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5),
    ]))
    return KeepTogether([t, Spacer(1, 3 * mm)])


# ---------------------------------------------------------------- gráficos

def _axis_money(v):
    return f"${v / 1e6:.0f}M"


def _chart_sales(series):
    d = Drawing(CW, 62 * mm)
    d.add(String(0, 58 * mm, "Venta neta por mes", fontName="Helvetica-Bold", fontSize=9.5, fillColor=INK))
    c = VerticalBarChart()
    c.x, c.y, c.width, c.height = 14 * mm, 10 * mm, CW - 18 * mm, 44 * mm
    c.data = [[r["net_sales"] for r in series]]
    c.categoryAxis.categoryNames = [r["label"] for r in series]
    c.categoryAxis.labels.fontSize = 7
    c.valueAxis.labels.fontSize = 7
    c.valueAxis.labelTextFormat = _axis_money
    c.valueAxis.valueMin = 0
    c.bars[0].fillColor = BLUE
    c.bars[0].strokeColor = None
    for i, r in enumerate(series):
        if r["incomplete"]:
            c.bars[(0, i)].fillColor = colors.HexColor("#B9D3F0")
    d.add(c)
    d.add(String(14 * mm, 2 * mm, "Barras claras: meses con gastos incompletos.", fontName="Helvetica", fontSize=7, fillColor=MUTED))
    return d


def _chart_costs(series):
    d = Drawing(CW, 62 * mm)
    d.add(String(0, 58 * mm, "Costos sobre la venta neta (%)", fontName="Helvetica-Bold", fontSize=9.5, fillColor=INK))
    c = HorizontalLineChart()
    c.x, c.y, c.width, c.height = 14 * mm, 12 * mm, CW - 18 * mm, 42 * mm
    rows = [[(r[k] if r[k] is not None else 0) for r in series] for k in ("food", "labor", "prime")]
    rows.append([60] * len(series))
    c.data = rows
    c.categoryAxis.categoryNames = [r["label"] for r in series]
    c.categoryAxis.labels.fontSize = 7
    c.valueAxis.labels.fontSize = 7
    c.valueAxis.valueMin = 0
    cols = [colors.HexColor("#F59E0B"), BLUE, colors.HexColor("#D22A2A"), MUTED]
    for i, col in enumerate(cols):
        c.lines[i].strokeColor = col
        c.lines[i].strokeWidth = 2.2 if i == 2 else 1.4
    c.lines[3].strokeDashArray = [4, 3]
    d.add(c)
    x = 14 * mm
    for label, col in zip(("Food cost", "Costo laboral", "Prime cost", "Meta prime 60%"), cols):
        d.add(Line(x, 4 * mm, x + 6 * mm, 4 * mm, strokeColor=col, strokeWidth=2))
        d.add(String(x + 7.5 * mm, 3 * mm, label, fontName="Helvetica", fontSize=7.5, fillColor=INK))
        x += 36 * mm
    return d


def _chart_score(series):
    d = Drawing(CW, 50 * mm)
    d.add(String(0, 46 * mm, "Nota de salud por mes (0 a 100)", fontName="Helvetica-Bold", fontSize=9.5, fillColor=INK))
    c = VerticalBarChart()
    c.x, c.y, c.width, c.height = 14 * mm, 6 * mm, CW - 18 * mm, 36 * mm
    c.data = [[r["score"] or 0 for r in series]]
    c.categoryAxis.categoryNames = [r["label"] for r in series]
    c.categoryAxis.labels.fontSize = 7
    c.valueAxis.labels.fontSize = 7
    c.valueAxis.valueMin, c.valueAxis.valueMax, c.valueAxis.valueStep = 0, 100, 20
    c.bars[0].strokeColor = None
    for i, r in enumerate(series):
        s = r["score"]
        st = "none" if s is None else ("ok" if s >= 70 else ("warn" if s >= 40 else "bad"))
        c.bars[(0, i)].fillColor = STATE[st][0]
    d.add(c)
    return d


# ---------------------------------------------------------------- páginas

def _decorate(ctx):
    view = "Vista anual · últimos 12 meses" if ctx["view"] == "anual" else "Vista mensual"

    def draw(canvas, doc):
        canvas.saveState()
        canvas.setFillColor(NAVY)
        canvas.rect(0, H - 16 * mm, W, 16 * mm, fill=1, stroke=0)
        canvas.setFillColor(colors.white)
        canvas.setFont("Helvetica-Bold", 14)
        canvas.drawString(MARGIN, H - 10.5 * mm, "PORÁ")
        canvas.setFont("Helvetica", 8.5)
        canvas.drawString(MARGIN + 17 * mm, H - 10.3 * mm, "Chipacería artesanal · Informe gerencial de salud")
        canvas.drawRightString(W - MARGIN, H - 10.3 * mm, view)
        canvas.setFillColor(MUTED)
        canvas.setFont("Helvetica", 7.5)
        canvas.drawString(MARGIN, 9 * mm, f"Generado el {datetime.now().strftime('%d/%m/%Y %H:%M')} desde Salud y KPIs.")
        canvas.drawRightString(W - MARGIN, 9 * mm, f"Página {doc.page}")
        canvas.restoreState()
    return draw


def _score_panel(k, ins):
    s = k["score"]
    st = "none" if s is None else ("ok" if s >= 70 else ("warn" if s >= 40 else "bad"))
    fg, bg, _ = STATE[st]
    label = {"ok": "Sano", "warn": "En observación", "bad": "En riesgo", "none": "Sin datos"}[st]
    big = [Paragraph(f'<font color="{fg.hexval().replace("0x", "#")}"><b>{"-" if s is None else s}</b></font>',
                     _st("scn", 34, 38, align=TA_CENTER)),
           Paragraph(f"<b>{label}</b>", _st("scl", 10, align=TA_CENTER)),
           Paragraph("de 100", _st("scd", 7.5, color=MUTED, align=TA_CENTER))]
    legend = ("<b>Cómo se lee la nota.</b> Cada semáforo vale 100 si está en verde, 50 en amarillo y 0 en rojo. "
              "La nota es el promedio. <font color='#159447'><b>70 o más: sano</b></font>. "
              "<font color='#B57405'><b>40 a 69: en observación</b></font>. "
              "<font color='#D22A2A'><b>Menos de 40: en riesgo</b></font>.")
    right = [Paragraph(_esc(ins["summary"]), _st("sum", 11, bold=True)), Spacer(1, 2 * mm),
             Paragraph(legend, _st("leg", 8.5, color=INK))]
    t = Table([[big, right]], colWidths=[42 * mm, CW - 42 * mm])
    t.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (0, 0), bg), ("BACKGROUND", (1, 0), (1, 0), PANEL),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("BOX", (0, 0), (-1, -1), 0.5, BORDER),
        ("TOPPADDING", (0, 0), (-1, -1), 8), ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
        ("LEFTPADDING", (1, 0), (1, 0), 10),
    ]))
    return t


def _health_table(k, L):
    rows_def = [
        ("Rentabilidad", "Margen operativo", _pct(k["operating_margin_pct"]), "15% o más", "rentabilidad",
         "Cuánto queda de cada $100 tras los costos del local."),
        ("Riesgo", "Margen de seguridad", _pct(k["safety_pct"]), "20% o más", "riesgo",
         "Cuánto pueden caer las ventas sin perder."),
        ("Eficiencia", "Prime cost", _pct(k["prime_cost_pct"]), "60% o menos", "eficiencia",
         "Mercadería + personal + CEO sobre la venta."),
        ("Tendencia", "Venta diaria vs. promedio", _pct(k["trend_pct"]), "0% o más", "tendencia",
         "Si la venta crece o se achica (en pesos)."),
        ("Retiros", "Retiros ÷ resultado", _pct(k["withdrawals_ratio"], 0), "70% o menos", "retiros",
         "Cuánto de lo ganado sale del negocio."),
        ("Deuda", "Cobertura de cuotas",
         "-" if k["debt_coverage"] is None else f"{k['debt_coverage']:.2f}x".replace(".", ","),
         "1,5 o más", "deuda", "Cuántas veces se pagan las cuotas."),
        ("Liquidez", "Días de caja",
         "-" if k["cash_days"] is None else f"{k['cash_days']:.1f} días".replace(".", ","),
         "30 días o más", "liquidez", "Solo efectivo: no suma a la nota."),
    ]
    rows = [["Pregunta", "Indicador", "Valor", "Meta", "Estado", "Qué indica"]]
    states = []
    for q, name, val, goal, key, what in rows_def:
        rows.append([Paragraph(f"<b>{q}</b>", S_CELL), Paragraph(name, S_CELL), val, goal,
                     _pill(L[key]), Paragraph(what, S_CELL)])
        states.append(L[key])
    return _grid(rows, [25 * mm, 32 * mm, 19 * mm, 22 * mm, 18 * mm, CW - 116 * mm], states_col=4, states=states)


def _cascade(k):
    net = k["net_sales"] or 1
    lines = [
        ("Venta bruta", k["sales"], False),
        ("- Comisión de apps", -k["apps_commission"], False),
        ("= Venta neta", k["net_sales"], True),
        ("- Mercadería (insumos y reventa)", -k["cmv"], False),
        ("- Descartables y varios", -(k["descartables"] + k["otros_var"]), False),
        ("- Personal", -k["personal"], False),
        ("- Sueldo CEO (hasta lo pactado)", -k["ceo_cost"], False),
        ("- Alquiler", -k["rent"], False),
        ("- Servicios y otros fijos", -(k["services"] + k["otros_fijos"]), False),
        ("= Resultado operativo (EBITDA)", k["ebitda"], True),
        ("- Impuestos", -k["taxes"], False),
        ("- Intereses de préstamos", -k["interest"], False),
        ("= Resultado neto", k["net_result"], True),
        ("Retiros de la dueña (no es gasto)", k["withdrawals"], False),
    ]
    rows = [["Concepto", "Monto", "% venta neta"]]
    for name, v, strong in lines:
        st = S_CELLB if strong else S_CELL
        rows.append([Paragraph(_esc(name), st), Paragraph(_money(v), st), Paragraph(_pct(v / net), st)])
    t = _grid(rows, [CW - 70 * mm, 40 * mm, 30 * mm])
    extra = [("BACKGROUND", (0, i), (-1, i), PANEL) for i, (_, _, s) in enumerate(lines, 1) if s]
    t.setStyle(TableStyle(extra + [("ALIGN", (1, 1), (-1, -1), "RIGHT")]))
    return t


def _costs_table(k, L, x):
    rows_def = [
        ("Food cost (mercadería)", _pct(k["food_cost_pct"]), "35% o menos", "food"),
        ("Costo laboral (personal + CEO)", _pct(k["labor_pct"]), "35% o menos", "laboral"),
        ("Prime cost", _pct(k["prime_cost_pct"]), "60% o menos", "eficiencia"),
        ("Alquiler", _pct(k["rent_pct"]), "10% o menos", "alquiler"),
        ("Descartables", _pct(x["desc_share"]), "5% o menos", "descartables"),
        ("Comisión de apps (sobre venta)", _pct(x["apps_share"]), "5% o menos", "apps"),
        ("Sueldo CEO vs. pactado", _pct(x["ceo_ratio"], 0), "100% o menos", "ceo"),
    ]
    rows = [["Costo", "Valor", "Meta", "Estado"]]
    states = []
    for name, val, goal, key in rows_def:
        rows.append([Paragraph(name, S_CELL), val, goal, _pill(L[key])])
        states.append(L[key])
    return _grid(rows, [CW - 84 * mm, 28 * mm, 32 * mm, 24 * mm], states_col=3, states=states)


def _money_table(k, L, x, r):
    rows_def = [
        ("Efectivo del último arqueo", _money(k["cash"]), "efectivo"),
        ("Fondos reservados", f"{_money(k['reserved'])} ({_pct(x['reserves_cov'], 0)} de un mes de fijos)", "reservas"),
        ("BNA por acreditar", _money(k["bna_pending"]), "bna"),
        ("Flujo libre para la dueña", _money(k["free_cash_owner"]), "flujo"),
        ("Retiros", _money(k["withdrawals"]), "retiros_monto"),
        ("ROE (rinde la plata propia, anual)", _pct(r["roe"], 0), "roe"),
        ("ROIC (rinde el negocio, anual)", _pct(r.get("roic")), "wacc"),
        ("Costo de la plata (WACC)", _pct(r["wacc"]), "wacc"),
        ("EVA (valor creado por año)", _money(r["eva"]), "eva"),
    ]
    rows = [["Indicador", "Valor", "Estado"]]
    states = []
    for name, val, key in rows_def:
        rows.append([Paragraph(name, S_CELL), Paragraph(val, S_CELL), _pill(L[key])])
        states.append(L[key])
    return _grid(rows, [CW - 94 * mm, 70 * mm, 24 * mm], states_col=2, states=states)


def _loans_table(k):
    rows = [["Crédito", "TNA", "Cuota", "Cuota del mes", "Interés", "Saldo", "Termina"]]
    for x in k["loans"]:
        cur = f"{x['current_n']} de {x['installments']}" if x["current_n"] else "-"
        rows.append([Paragraph(f"<b>{_esc(x['name'])}</b>", S_CELL), _pct(x["tna"], 0), ars(x["cuota"]), cur,
                     ars(x["interest"]), ars(x["balance_after"]), x["ends"].strftime("%m/%Y")])
    t = _grid(rows, [34 * mm, 14 * mm, 26 * mm, 26 * mm, 24 * mm, 28 * mm, CW - 152 * mm])
    t.setStyle(TableStyle([("ALIGN", (1, 1), (-1, -1), "RIGHT")]))
    return t


SEASON_STATE = {"alta": "ok", "media": "warn", "baja": "bad"}
SEASON_NAME = {"alta": "Alta", "media": "Media", "baja": "Baja"}


def _vs(idx):
    if idx is None:
        return "-"
    v = (idx - 1) * 100
    return f"{'+' if v > 0 else ''}{v:.0f}%"


def _chart_season(se):
    rows = se["rows"]
    d = Drawing(CW, 52 * mm)
    d.add(String(0, 48 * mm, "Venta por día vs. un mes normal (%, pesos de hoy)",
                 fontName="Helvetica-Bold", fontSize=9.5, fillColor=INK))
    c = VerticalBarChart()
    c.x, c.y, c.width, c.height = 14 * mm, 6 * mm, CW - 18 * mm, 38 * mm
    c.data = [[round((r["index"] - 1) * 100, 1) for r in rows]]
    c.categoryAxis.categoryNames = [r["label"] for r in rows]
    c.categoryAxis.labels.fontSize = 7
    c.categoryAxis.labels.fontName = "Helvetica"
    c.categoryAxis.labelAxisMode = "low"
    c.valueAxis.labels.fontSize = 7
    c.valueAxis.labels.fontName = "Helvetica"
    c.bars[0].strokeColor = None
    for i, r in enumerate(rows):
        c.bars[(0, i)].fillColor = STATE[SEASON_STATE.get(r["season"], "none")][0]
    d.add(c)
    return d


def _season_block(se):
    out = _section("Temporada",
                   f"Venta por día abierto, en pesos de hoy ({_pct(se['inflation'])} de inflación mensual "
                   "estimada). Alta: 8% o más sobre un mes normal. Baja: 8% o más por debajo. "
                   "Con un solo año de datos es una estimación.")
    out.append(KeepTogether([_chart_season(se)]))
    rows = [["Mes", "vs. normal", "Temporada", "Venta por día", "Margen op.", "Laboral"]]
    states = []
    for r in se["rows"]:
        rows.append([r["label"], _vs(r["index"]), SEASON_NAME.get(r["season"], "-"), ars(r["daily_real"]),
                     _pct(r["op_margin"]), _pct(r["labor_pct"])])
        states.append(SEASON_STATE.get(r["season"], "none"))
    t = _grid(rows, [24 * mm, 24 * mm, 24 * mm, 36 * mm, 28 * mm, CW - 136 * mm], states_col=2, states=states)
    t.setStyle(TableStyle([("ALIGN", (1, 1), (1, -1), "RIGHT"), ("ALIGN", (3, 1), (-1, -1), "RIGHT")]))
    out += [Spacer(1, 2 * mm), t]

    wd = [["Día", "vs. promedio", "Venta promedio"]]
    for w in se["weekdays"]:
        name = w["name"] + (" (media jornada)" if w["name"] == "Sábado" else "")
        wd.append([name, _vs(w["index"]), ars(w["avg"])])
    fc = [["Mes", "Temporada", "Venta estim.", "Resultado"]]
    for f in se["forecast"]:
        fc.append([f["label"], SEASON_NAME.get(f["season"], "-"), ars(f["sales"]), _money(f["result"])])
    half = (CW - 6 * mm) / 2
    t1 = _grid(wd, [half * .45, half * .25, half * .30])
    t2 = _grid(fc, [half * .25, half * .22, half * .28, half * .25])
    for t_ in (t1, t2):
        t_.setStyle(TableStyle([("ALIGN", (1, 1), (-1, -1), "RIGHT")]))
    both = Table([[t1, t2]], colWidths=[half + 3 * mm, half + 3 * mm])
    both.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"), ("LEFTPADDING", (0, 0), (-1, -1), 0)]))
    out += [Spacer(1, 3 * mm), KeepTogether([both]),
            Paragraph("El estimado toma el nivel de venta de los últimos 3 meses y le aplica la temporada "
                      "del mismo mes del año anterior. El resultado usa el margen de contribución y los "
                      "fijos promedio de los últimos 12 meses.", S_SMALL)]
    return out


def build_kpi_pdf(ctx):
    k, r, L, x, ins = ctx["k"], ctx["r"], ctx["L"], ctx["x"], ctx["insights"]
    buf = BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN,
                            topMargin=24 * mm, bottomMargin=16 * mm,
                            title="PORÁ - Informe gerencial de salud", author="PORÁ Admin")
    story = [Paragraph("Informe gerencial de salud", S_H1),
             Paragraph(f"Período: <b>{_esc(ctx['period'])}</b>", _st("per", 10, color=MUTED)),
             Spacer(1, 4 * mm)]
    if ctx["warn"]:
        story.append(_box("Atención con los datos", [ctx["warn"]], "warn"))
    story += [_score_panel(k, ins)]
    story += _section("Semáforo de salud", "Las seis preguntas que dicen si el negocio anda bien.")
    story.append(_health_table(k, L))
    story += _section("Diagnóstico")
    story.append(_box("Lo que está bien", ins["good"], "ok"))
    story.append(_box("Lo que hay que mejorar", ins["bad"], "bad"))
    story.append(_box("Acciones sugeridas", ins["actions"], "warn", numbered=True))

    story += _section("De la venta al resultado",
                      "Cada fila resta un costo. El % es sobre la venta neta.")
    story.append(_cascade(k))
    story += _section("Costos contra la meta")
    story.append(_costs_table(k, L, x))
    if ctx.get("series"):
        story += [KeepTogether(_section("La temporada en 12 meses") + [_chart_sales(ctx["series"])]),
                  Spacer(1, 2 * mm),
                  KeepTogether([_chart_costs(ctx["series"])]), Spacer(1, 2 * mm),
                  KeepTogether([_chart_score(ctx["series"])])]
    story += _section("Plata y rendimiento",
                      f"ROE, ROIC, WACC y EVA son siempre anuales ({r['annual_months']} meses llevados a 12).")
    story.append(_money_table(k, L, x, r))
    story.append(Paragraph(
        f"La plata invertida fue {ars(r['invested'])}: {', '.join(s['name'] + ' ' + ars(s['amount']) for s in cfg.CAPITAL_SOURCES)}. "
        f"El negocio vale la pena si rinde más que el WACC. El ROE sale muy alto porque la plata propia "
        f"fue solo {ars(cfg.OWN_CAPITAL)}.", S_SMALL))
    story += _section("Deudas", "Situación al último mes del período. Conviene cancelar primero la más cara.")
    story.append(_loans_table(k))
    se = ctx.get("season")
    if se:
        story += _season_block(se)
    story += _section("Datos que faltan para un informe completo")
    story.append(_box("Para cargar", ins["gaps"], "none"))
    story.append(Paragraph(
        "<b>Colores.</b> <font color='#159447'><b>Verde</b></font>: dentro de la meta. "
        "<font color='#B57405'><b>Amarillo</b></font>: cerca del límite, hay que mirarlo. "
        "<font color='#D22A2A'><b>Rojo</b></font>: fuera de la meta, hay que actuar. "
        "<font color='#61718A'><b>Gris</b></font>: falta el dato.", S_SMALL))

    doc.build(story, onFirstPage=_decorate(ctx), onLaterPages=_decorate(ctx))
    buf.seek(0)
    return buf
