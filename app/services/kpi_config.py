"""Parámetros del negocio que usa el tablero de KPIs.

Son datos que no salen de la carga diaria: sueldo pactado de la CEO,
cómo se armó el capital, créditos y a qué rubro va cada categoría.
Se editan acá hasta que exista una pantalla para hacerlo.
"""
from datetime import date

# Sueldo mensual pactado de la CEO (Ximena). Lo que cobre por encima es retiro.
CEO_CATEGORY = "sueldo ximena"
CEO_MONTHLY_SALARY = 4_000_000.0

# Comisión estimada de apps (misma que usa el Panel Central).
APPS_COMMISSION = 0.414

# Plazo fijo de referencia (Banco Nación, TNA al 23/12/2026) y prima por riesgo.
PLAZO_FIJO_TNA = 0.2025
EQUITY_RISK_PREMIUM = 0.15
KE = PLAZO_FIJO_TNA + EQUITY_RISK_PREMIUM

# Inflación mensual estimada. Sirve para comparar meses en pesos de hoy (temporada).
INFLATION_MONTHLY = 0.02

# Cómo se pagó la puesta en marcha del local.
CAPITAL_SOURCES = [
    {"name": "Plata propia", "amount": 2_000_000.0, "annual_cost": KE},
    {"name": "Mi Próximo Paso", "amount": 3_000_000.0, "annual_cost": 0.37},
    {"name": "Tarjeta (maquinaria)", "amount": 5_000_000.0, "annual_cost": 0.0},
]
OWN_CAPITAL = 2_000_000.0

# Créditos vigentes. first_due = mes de la cuota 1.
# cuota=None: se calcula con la TNA (sistema francés).
LOANS = [
    {
        "name": "ICBC",
        "principal": 3_000_000.0,
        "installments": 12,
        "tna": 0.66,
        "cuota": None,
        "first_due": date(2026, 8, 1),
        "purpose": "Pagar deudas (luz, contadora, impuestos)",
    },
    {
        "name": "Mi Próximo Paso",
        "principal": 3_000_000.0,
        "installments": 30,
        "tna": 0.37,
        "cuota": 137_000.0,
        "first_due": date(2025, 2, 1),
        "purpose": "Poner el local",
    },
]

# Rubro de cada categoría (nombre en minúsculas, sin acentos).
# Se busca primero el nombre exacto y después el prefijo.
GROUP_LABELS = {
    "insumos": "Insumos (materia prima)",
    "reventa": "Productos de reventa",
    "descartables": "Descartables",
    "otros_var": "Otros variables",
    "personal": "Personal",
    "ceo": "Sueldo CEO",
    "alquiler": "Alquiler",
    "servicios": "Servicios",
    "impuestos": "Impuestos",
    "financiacion": "Préstamos y créditos",
    "otros_fijos": "Otros fijos",
}

CATEGORY_GROUPS = {
    # Insumos
    "lorsani": "insumos",
    "la nueva cabana": "insumos",
    "angeleri": "insumos",
    "valentino": "insumos",
    "avicola (huevos)": "insumos",
    "huevos avicola": "insumos",
    # Reventa
    "giovanna": "reventa",
    "ailin": "reventa",
    "valeria": "reventa",
    "tu postre": "reventa",
    "matias (sandwichs)": "reventa",
    "matias (churros)": "reventa",
    "la pana": "reventa",
    "coca cola": "reventa",
    # Descartables
    "cangiano": "descartables",
    "matias (descartables)": "descartables",
    # Otros variables
    "varios": "otros_var",
    "gastos de representacion": "otros_var",
    # Personal (los adelantos son parte del sueldo: "Sueldos" es el saldo)
    "adelanto": "personal",
    "sueldos": "personal",
    "ana": "personal",
    "andrea": "personal",
    "personal": "personal",
    # CEO
    "sueldo ximena": "ceo",
    # Ocupación y servicios
    "alquiler": "alquiler",
    "luz": "servicios",
    "gas": "servicios",
    "seguro": "servicios",
    "desinfeccion": "servicios",
    "veronica (contadora)": "servicios",
    "san luis a 1000": "servicios",
    # Impuestos
    "impuestos": "impuestos",
    "arca": "impuestos",
    # Financiación (no es gasto operativo)
    "prestamo icbc": "financiacion",
    "credito pedidos ya": "financiacion",
}

VARIABLE_GROUPS = ("insumos", "reventa", "descartables", "otros_var")
FIXED_GROUPS = ("personal", "ceo", "alquiler", "servicios", "otros_fijos")
