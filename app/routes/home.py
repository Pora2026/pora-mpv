from flask import Blueprint, redirect, url_for
from flask_login import login_required

home_bp = Blueprint("home_bp", __name__)


def _render_page(*args, **kwargs):
    from app_owners import render_page
    return render_page(*args, **kwargs)


@home_bp.get("/")
@login_required
def root():
    return redirect(url_for("home_bp.home"))


@home_bp.get("/home")
@login_required
def home():
    body = """
    <h1>Panel</h1>
    <p class="muted">Elegí un módulo.</p>

    <div class="grid3">
      <div class="card">
        <h3>Panel Central</h3>
        <p class="muted">Dashboard + gráficos + alertas + ganancia real.</p>
        <a class="btn primary" href="/finanzas">Entrar</a>
      </div>

      <div class="card">
        <h3>Salud y KPIs</h3>
        <p class="muted">Nota de salud, resultado, costos, deudas y rendimiento por mes.</p>
        <a class="btn primary" href="/kpis">Entrar</a>
      </div>

      <div class="card">
        <h3>Gestión Ingresos y Gastos</h3>
        <p class="muted">Promedios, comparativas, ranking de categorías, trazabilidad.</p>
        <a class="btn primary" href="/io">Entrar</a>
      </div>

      <div class="card">
        <h3>Backup completo</h3>
        <p class="muted">Descargar un respaldo completo y versionado de todos los datos.</p>
        <a class="btn primary" href="/backup">Entrar</a>
      </div>

      <div class="card">
        <h3>Informe Gerencial</h3>
        <p class="muted">Generá informes ejecutivos por mes completo o período personalizado.</p>
        <a class="btn primary" href="/informes/">Entrar</a>
      </div>

      <div class="card">
        <h3>Arandú</h3>
        <p class="muted">CFO virtual consultivo, compartido y auditable.</p>
        <a class="btn primary" href="/arandu/">Entrar</a>
      </div>
    </div>
    """
    return _render_page(body, show_nav=True)
