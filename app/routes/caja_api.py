from __future__ import annotations

import hmac

from flask import Blueprint, current_app, jsonify, request

from app.extensions import db
from app.services.caja_sync_service import (
    CONTRACT_VERSION,
    CajaSyncValidationError,
    apply_day_snapshot,
)


caja_api_bp = Blueprint("caja_api_bp", __name__)


def _configured_token() -> str:
    return str(current_app.config.get("CAJA_SYNC_TOKEN") or "").strip()


def _is_authorized() -> bool:
    expected = _configured_token()
    if not expected:
        return False

    header = (request.headers.get("Authorization") or "").strip()
    prefix = "Bearer "
    if not header.startswith(prefix):
        return False

    supplied = header[len(prefix):].strip()
    return bool(supplied) and hmac.compare_digest(supplied, expected)


def _auth_error():
    if not _configured_token():
        return jsonify(ok=False, error="receiver_not_configured"), 503
    return jsonify(ok=False, error="unauthorized"), 401


@caja_api_bp.get("/api/v1/caja/health")
def caja_api_health():
    if not _is_authorized():
        return _auth_error()
    return jsonify(
        ok=True,
        receiver="pora",
        contract_version=CONTRACT_VERSION,
        sync_start_date=current_app.config.get("CAJA_SYNC_START_DATE"),
    )


@caja_api_bp.put("/api/v1/caja/days/<day>")
def caja_api_upsert_day(day):
    if not _is_authorized():
        return _auth_error()

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify(ok=False, error="invalid_json"), 400

    try:
        result = apply_day_snapshot(
            day,
            payload,
            start_date=current_app.config.get("CAJA_SYNC_START_DATE", "2026-08-13"),
        )
        db.session.commit()
    except CajaSyncValidationError as exc:
        db.session.rollback()
        return jsonify(ok=False, error="invalid_payload", detail=str(exc)), 400
    except Exception:
        db.session.rollback()
        current_app.logger.exception("Error aplicando sincronización CAJA -> PORÁ")
        return jsonify(ok=False, error="internal_error"), 500

    action = "created" if result["created"] else "updated"
    status_code = 201 if result["created"] else 200
    return jsonify(ok=True, action=action, day=result["day"]), status_code


# ------------------------------------------------------------------
# API v2: carga manual del día desde PORA Mobile (sólo admins de CAJA).
# Usa el mismo token que v1. CAJA controla quién es admin.
# ------------------------------------------------------------------
def _admin_call(fn, *args):
    from app.services.admin_day_service import AdminDayError

    if not _is_authorized():
        return _auth_error()
    try:
        result = fn(*args)
        db.session.commit()
    except AdminDayError as exc:
        db.session.rollback()
        return jsonify(ok=False, error="invalid_payload", detail=str(exc)), 400
    except LookupError as exc:
        db.session.rollback()
        return jsonify(ok=False, error="not_found", detail=str(exc)), 404
    except Exception:
        db.session.rollback()
        current_app.logger.exception("Error en la carga manual desde PORA Mobile")
        return jsonify(ok=False, error="internal_error"), 500
    return jsonify(ok=True, **result), 200


@caja_api_bp.get("/api/v2/admin/days/<day>")
def admin_api_get_day(day):
    from app.services.admin_day_service import day_view

    if not _is_authorized():
        return _auth_error()
    from app.services.admin_day_service import AdminDayError

    try:
        return jsonify(day_view(day))
    except AdminDayError as exc:
        return jsonify(ok=False, error="invalid_payload", detail=str(exc)), 400
    finally:
        # La vista sólo lee: descartar el saldo inicial prestado y los recálculos.
        db.session.rollback()


@caja_api_bp.put("/api/v2/admin/days/<day>")
def admin_api_save_day(day):
    from app.services.admin_day_service import save_manual

    return _admin_call(save_manual, day, request.get_json(silent=True))


@caja_api_bp.post("/api/v2/admin/days/<day>/expenses")
def admin_api_add_expense(day):
    from app.services.admin_day_service import add_expense

    return _admin_call(add_expense, day, request.get_json(silent=True))


@caja_api_bp.put("/api/v2/admin/days/<day>/no-expenses")
def admin_api_no_expenses(day):
    from app.services.admin_day_service import set_no_expenses

    return _admin_call(set_no_expenses, day, request.get_json(silent=True))


@caja_api_bp.delete("/api/v2/admin/days/<day>/expenses/<int:expense_id>")
def admin_api_delete_expense(day, expense_id):
    from app.services.admin_day_service import delete_expense

    return _admin_call(delete_expense, day, expense_id)
