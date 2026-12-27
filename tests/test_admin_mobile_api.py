"""API v2: carga manual del día desde PORA Mobile."""
import unittest
from unittest import mock

from flask import Flask

from app.extensions import db
from app.models import BusinessDay, ExpenseCategory, ShiftRecord
from app.routes.caja_api import caja_api_bp
from app.services import admin_day_service


TOKEN = "test-caja-sync-token"


def _ensure_shifts(bday):
    have = {s.shift for s in bday.shifts}
    for sh in ("Mañana", "Tarde"):
        if sh not in have:
            db.session.add(ShiftRecord(business_day=bday, shift=sh))


def _recalc(bday):
    bday.status = "complete" if any(s.is_closed for s in bday.shifts) else "draft"


def _totals(bday):
    income = sum(s.income or 0 for s in bday.shifts)
    exp = sum(e.amount or 0 for e in bday.expenses)
    return {"income": income, "expense_total": exp, "profit": income - exp}


class AdminMobileApiTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config.update(
            TESTING=True,
            SQLALCHEMY_DATABASE_URI="sqlite:///:memory:",
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            CAJA_SYNC_TOKEN=TOKEN,
            CAJA_SYNC_START_DATE="2026-08-13",
        )
        db.init_app(self.app)
        self.app.register_blueprint(caja_api_bp)
        self.patch = mock.patch.object(
            admin_day_service, "_owners", return_value=(_ensure_shifts, _recalc, _totals)
        )
        self.patch.start()
        with self.app.app_context():
            db.create_all()
            db.session.add_all([
                ExpenseCategory(kind="variable", name="Lorsani"),
                ExpenseCategory(kind="fixed", name="Alquiler"),
            ])
            db.session.commit()
        self.client = self.app.test_client()
        self.h = {"Authorization": f"Bearer {TOKEN}"}

    def tearDown(self):
        self.patch.stop()
        with self.app.app_context():
            db.session.remove()
            db.drop_all()

    def _v1(self, day="2026-12-22"):
        return self.client.put(f"/api/v1/caja/days/{day}", headers=self.h, json={
            "contract_version": 1, "source": "caja", "day": day,
            "shifts": {"MORNING": {"income": 185217}, "AFTERNOON": {"income": 317319}},
            "real_apps_pending": 31350, "daily_mercadopago": 413386, "daily_bna": 0,
            "daily_cash_withdrawn": 58000, "operating_cash_balance": 1300,
            "cash_opening_balance": 40208,
        })

    def test_requires_token(self):
        r = self.client.get("/api/v2/admin/days/2026-12-22")
        self.assertEqual(r.status_code, 401)
        r = self.client.put("/api/v2/admin/days/2026-12-22", json={})
        self.assertEqual(r.status_code, 401)

    def test_view_of_missing_day_lists_categories(self):
        r = self.client.get("/api/v2/admin/days/2026-12-22", headers=self.h)
        self.assertEqual(r.status_code, 200)
        j = r.get_json()
        self.assertEqual(j["status"], "missing")
        self.assertEqual([c["name"] for c in j["categories"]["variable"]], ["Lorsani"])
        self.assertEqual([c["name"] for c in j["categories"]["fixed"]], ["Alquiler"])

    def test_sunday_rejected(self):
        r = self.client.get("/api/v2/admin/days/2026-12-27", headers=self.h)
        self.assertEqual(r.status_code, 400)

    def test_manual_save_keeps_caja_fields(self):
        self.assertIn(self._v1().status_code, (200, 201))
        r = self.client.put("/api/v2/admin/days/2026-12-22", headers=self.h, json={
            "real_cash_profit": 250000, "real_digital_profit": 180000, "real_apps_collected": None,
            "daily_bna_accredited": 15000, "cash_opening_balance": 1,
            "reserved_funds_balance": 80000, "cash_real_balance": 145000, "note": " ok ",
        })
        self.assertEqual(r.status_code, 200, r.get_json())
        j = self.client.get("/api/v2/admin/days/2026-12-22", headers=self.h).get_json()
        self.assertEqual(j["from_caja"]["daily_mercadopago"], 413386)
        self.assertEqual(j["from_caja"]["shifts"]["MORNING"], 185217)
        self.assertEqual(j["manual"]["real_cash_profit"], 250000)
        # El saldo inicial lo manda CAJA: el celular no lo pisa.
        self.assertNotIn("cash_opening_balance", j["manual"])
        rc = j["reconciliation"]
        self.assertEqual(rc["real_balance"], 145000)
        self.assertIsNotNone(rc["expected_cash"])
        self.assertAlmostEqual(rc["unexplained"], 145000 - rc["expected_cash"])
        self.assertIn(rc["unexplained_status"], ("Aceptable", "Atencion", "Critico", "Sin referencia"))
        self.assertIn("explained_gap", rc)
        self.assertEqual(j["from_caja"]["cash_opening_balance"], 40208)
        self.assertEqual(j["note"], "ok")
        with self.app.app_context():
            b = BusinessDay.query.one()
            self.assertEqual(b.real_profit, 430000)
            self.assertIsNotNone(b.reserved_funds_changed_at)
            self.assertIsNotNone(b.expected_cash_balance)
            self.assertIsNotNone(b.cash_difference)

        # Un campo ausente no se borra; uno en null sí.
        self.client.put("/api/v2/admin/days/2026-12-22", headers=self.h,
                        json={"cash_real_balance": None})
        with self.app.app_context():
            b = BusinessDay.query.one()
            self.assertIsNone(b.actual_cash_balance)
            self.assertEqual(b.real_cash_profit, 250000)

    def test_v1_old_sender_keeps_opening_balance(self):
        self._v1()
        old = self.client.put("/api/v1/caja/days/2026-12-22", headers=self.h, json={
            "contract_version": 1, "source": "caja", "day": "2026-12-22",
            "shifts": {"MORNING": {"income": 1}, "AFTERNOON": {"income": 2}},
            "real_apps_pending": 0, "daily_mercadopago": 0,
            "daily_cash_withdrawn": 0, "operating_cash_balance": 0,
        })
        self.assertEqual(old.status_code, 200)
        with self.app.app_context():
            self.assertEqual(BusinessDay.query.one().opening_cash_balance, 40208)

    def test_no_expenses_flag(self):
        self._v1()
        url = "/api/v2/admin/days/2026-12-22"
        r = self.client.put(url + "/no-expenses", headers=self.h, json={"value": True})
        self.assertEqual(r.status_code, 200, r.get_json())
        j = self.client.get(url, headers=self.h).get_json()
        self.assertTrue(j["no_expenses"])
        self.assertEqual(j["expenses"], [])
        self.assertNotIn("Sin gastos", [c["name"] for c in j["categories"]["variable"]])
        # Dos veces no duplica.
        self.client.put(url + "/no-expenses", headers=self.h, json={"value": True})
        with self.app.app_context():
            from app.models import ExpenseEntry
            self.assertEqual(ExpenseEntry.query.count(), 1)
            var_id = ExpenseCategory.query.filter_by(kind="variable", name="Lorsani").one().id
        # Un gasto real anula la marca.
        self.client.post(url + "/expenses", headers=self.h,
                         json={"kind": "variable", "category_id": var_id, "amount": 500})
        j = self.client.get(url, headers=self.h).get_json()
        self.assertFalse(j["no_expenses"])
        self.assertEqual(len(j["expenses"]), 1)
        # Con gastos no se puede marcar.
        r = self.client.put(url + "/no-expenses", headers=self.h, json={"value": True})
        self.assertEqual(r.status_code, 400)
        # Desmarcar.
        self.client.delete(f"{url}/expenses/{j['expenses'][0]['id']}", headers=self.h)
        self.client.put(url + "/no-expenses", headers=self.h, json={"value": True})
        self.client.put(url + "/no-expenses", headers=self.h, json={"value": False})
        self.assertFalse(self.client.get(url, headers=self.h).get_json()["no_expenses"])
        r = self.client.put(url + "/no-expenses", headers=self.h, json={"value": "si"})
        self.assertEqual(r.status_code, 400)

    def test_rejects_bad_values_without_writing(self):
        for body in ({"daily_bna_accredited": -1}, {"real_cash_profit": "mil"}, []):
            r = self.client.put("/api/v2/admin/days/2026-12-22", headers=self.h, json=body)
            self.assertEqual(r.status_code, 400)
        with self.app.app_context():
            self.assertEqual(BusinessDay.query.count(), 0)

    def test_expenses_add_and_delete(self):
        self._v1()
        with self.app.app_context():
            var_id = ExpenseCategory.query.filter_by(kind="variable").one().id
            fix_id = ExpenseCategory.query.filter_by(kind="fixed").one().id
        r = self.client.post("/api/v2/admin/days/2026-12-22/expenses", headers=self.h,
                             json={"kind": "variable", "category_id": var_id, "amount": 25000, "note": "F 1"})
        self.assertEqual(r.status_code, 200, r.get_json())
        eid = r.get_json()["id"]
        # Categoría de otro tipo: no.
        r = self.client.post("/api/v2/admin/days/2026-12-22/expenses", headers=self.h,
                             json={"kind": "variable", "category_id": fix_id, "amount": 10})
        self.assertEqual(r.status_code, 400)
        r = self.client.post("/api/v2/admin/days/2026-12-22/expenses", headers=self.h,
                             json={"kind": "fixed", "category_id": fix_id, "amount": 0})
        self.assertEqual(r.status_code, 400)
        j = self.client.get("/api/v2/admin/days/2026-12-22", headers=self.h).get_json()
        self.assertEqual([(e["category"], e["amount"]) for e in j["expenses"]], [("Lorsani", 25000)])
        # Borrar desde otro día: no se encuentra.
        r = self.client.delete(f"/api/v2/admin/days/2026-12-21/expenses/{eid}", headers=self.h)
        self.assertEqual(r.status_code, 404)
        r = self.client.delete(f"/api/v2/admin/days/2026-12-22/expenses/{eid}", headers=self.h)
        self.assertEqual(r.status_code, 200)
        j = self.client.get("/api/v2/admin/days/2026-12-22", headers=self.h).get_json()
        self.assertEqual(j["expenses"], [])


if __name__ == "__main__":
    unittest.main()
