import unittest
from datetime import date

from app.services import kpi_config as cfg
from app.services.kpi_service import (
    annuity_payment,
    category_group,
    compute_month,
    health_score,
    implied_monthly_rate,
    light,
    loan_schedule,
    loans_for_month,
    wacc,
)


class CategoryGroupTest(unittest.TestCase):
    def test_known_and_prefix(self):
        self.assertEqual(category_group("Lorsani", "variable"), ("insumos", True))
        self.assertEqual(category_group("Adelanto Pato", "fixed"), ("personal", True))
        self.assertEqual(category_group("Matías (Descartables)", "variable"), ("descartables", True))
        self.assertEqual(category_group("Matías (Sandwichs)", "variable"), ("reventa", True))
        self.assertEqual(category_group("LUZ (EDESAL)", "fixed"), ("servicios", True))
        self.assertEqual(category_group("Crédito Pedidos Ya", "variable"), ("financiacion", True))
        self.assertEqual(category_group("Angeleri", "variable"), ("insumos", True))

    def test_unknown_goes_to_others_by_kind(self):
        self.assertEqual(category_group("Proveedor nuevo", "variable"), ("otros_var", False))
        self.assertEqual(category_group("Algo fijo", "fixed"), ("otros_fijos", False))


class LoanTest(unittest.TestCase):
    def test_icbc_cuota_and_balance(self):
        icbc = next(x for x in cfg.LOANS if x["name"] == "ICBC")
        s = loan_schedule(icbc)
        self.assertAlmostEqual(s[0]["cuota"], 348_100, delta=100)
        self.assertEqual(s[4]["due"], date(2026, 12, 1))
        self.assertAlmostEqual(s[4]["interest"], 121_270, delta=100)
        self.assertAlmostEqual(s[4]["balance"], 1_978_100, delta=200)
        self.assertAlmostEqual(s[-1]["balance"], 0, delta=1)

    def test_mi_proximo_paso_uses_real_cuota(self):
        mpp = next(x for x in cfg.LOANS if x["name"] == "Mi Próximo Paso")
        s = loan_schedule(mpp)
        self.assertAlmostEqual(s[0]["cuota"], 137_000, delta=1)
        self.assertEqual(s[22]["due"], date(2026, 12, 1))
        self.assertAlmostEqual(s[-1]["balance"], 0, delta=1)

    def test_rate_roundtrip(self):
        r = implied_monthly_rate(1000, annuity_payment(1000, 0.03, 12), 12)
        self.assertAlmostEqual(r, 0.03, places=6)

    def test_no_payment_outside_schedule(self):
        rows = loans_for_month(cfg.LOANS, date(2028, 1, 1))
        self.assertTrue(all(x["payment"] == 0 for x in rows))


class ComputeMonthTest(unittest.TestCase):
    def test_ceo_excess_is_withdrawal_not_cost(self):
        k = compute_month(
            sales=10_000_000, apps_gross=0,
            groups={"insumos": 3_000_000, "personal": 1_000_000, "ceo": 5_000_000},
            daily_sales=[(date(2026, 11, d), 400_000) for d in range(1, 26)],
            loans_month=[], ceo_salary=4_000_000, apps_commission=0.4,
        )
        self.assertEqual(k["ceo_cost"], 4_000_000)
        self.assertEqual(k["withdrawals"], 1_000_000)
        self.assertEqual(k["ebitda"], 2_000_000)
        self.assertAlmostEqual(k["prime_cost_pct"], 0.8)
        self.assertAlmostEqual(k["withdrawals_ratio"], 0.5)

    def test_breakeven_and_apps_commission(self):
        k = compute_month(
            sales=1000, apps_gross=100,
            groups={"insumos": 260, "alquiler": 300},
            daily_sales=[(date(2026, 1, 1), 500), (date(2026, 1, 2), 500)],
            loans_month=[], ceo_salary=0, apps_commission=0.4,
        )
        # variables = 260 + 40 de comisión -> contribución 70%
        self.assertAlmostEqual(k["contribution_pct"], 0.7)
        self.assertAlmostEqual(k["breakeven"], 300 / 0.7)
        self.assertEqual(k["covered_day"], date(2026, 1, 1))
        self.assertAlmostEqual(k["ebitdar"], k["ebitda"] + 300)

    def test_financing_is_not_operating_cost(self):
        k = compute_month(1000, 0, {"financiacion": 500}, [], [], ceo_salary=0, apps_commission=0)
        self.assertEqual(k["ebitda"], 1000)


class _Obj:
    def __init__(self, **kw):
        self.__dict__.update(kw)


def _day(d, income, expenses=()):
    cats = [(_Obj(name=n), kind, amt) for (n, kind, amt) in expenses]
    return _Obj(
        day=d, shifts=[_Obj(income=income)],
        expenses=[_Obj(category=c, kind=k, amount=a) for (c, k, a) in cats],
        real_apps_pending=0, daily_bna=0, daily_bna_accredited=0,
        actual_cash_balance=None, reserved_funds_balance=None,
    )


class PeriodTest(unittest.TestCase):
    def test_annual_withdrawal_is_monthly_excess(self):
        from app.services.kpi_service import KpiData
        days = [
            _day(date(2026, 1, 10), 10_000_000, [("Sueldo Ximena", "fixed", 3_000_000)]),
            _day(date(2026, 2, 10), 10_000_000, [("Sueldo Ximena", "fixed", 6_000_000)]),
        ]
        data = KpiData(days)
        k = data.year(2026, 2)
        self.assertEqual(k["n_months"], 2)
        # enero no compensa febrero: retiro = 6M - 4M
        self.assertEqual(k["withdrawals"], 2_000_000)
        self.assertEqual(k["ceo_cost"], 7_000_000)

    def test_incomplete_month_is_skipped_in_annual(self):
        from app.services.kpi_service import KpiData
        days = [
            _day(date(2026, 1, 10), 1000, [("Lorsani", "variable", 100)]),
            _day(date(2026, 2, 1), 1000, [("Lorsani", "variable", 100)]),
            _day(date(2026, 2, 20), 1000),
        ]
        data = KpiData(days)
        self.assertTrue(data.month(2026, 2)["incomplete"])
        self.assertEqual(data.year(2026, 2)["months_list"], [(2026, 1)])
        self.assertEqual(data.default_month(), (2026, 1))

    def test_waterfall_ends_in_net_result(self):
        from app.services.kpi_service import waterfall
        k = compute_month(1000, 0, {"insumos": 300, "alquiler": 100, "impuestos": 50}, [], [],
                          ceo_salary=0, apps_commission=0)
        w = waterfall(k)
        self.assertEqual(w[-1]["to"], round(k["net_result"]))
        self.assertEqual(w[-2]["to"], w[-1]["to"])


class SeasonTest(unittest.TestCase):
    def test_index_deflates_and_labels(self):
        from app.services.kpi_service import KpiData
        from app.services.kpi_season import seasonality
        days = []
        for m, v in ((1, 600), (2, 1000), (3, 1400)):
            for d in (5, 6, 7):
                days.append(_day(date(2026, m, d), v, [("Lorsani", "variable", 10)]))
        se = seasonality(KpiData(days), inflation=0.0)
        idx = [r["index"] for r in se["rows"]]
        self.assertAlmostEqual(sum(idx) / 3, 1.0)
        self.assertEqual([r["season"] for r in se["rows"]], ["baja", "media", "alta"])
        se2 = seasonality(KpiData(days), inflation=0.10)
        # con inflación, el mes viejo vale más en pesos de hoy
        self.assertGreater(se2["rows"][0]["index"], se["rows"][0]["index"])


class LightsTest(unittest.TestCase):
    def test_lights_and_score(self):
        self.assertEqual(light(16, 15, 8), "ok")
        self.assertEqual(light(10, 15, 8), "warn")
        self.assertEqual(light(5, 15, 8), "bad")
        self.assertEqual(light(66, 60, 65, higher_is_better=False), "bad")
        self.assertEqual(light(None, 1, 0), "none")
        self.assertEqual(health_score(["ok", "warn", "bad", "none"]), 50)
        self.assertIsNone(health_score(["none"]))

    def test_wacc(self):
        self.assertAlmostEqual(wacc(cfg.CAPITAL_SOURCES), 0.2 * cfg.KE + 0.3 * 0.37, places=6)


if __name__ == "__main__":
    unittest.main()
