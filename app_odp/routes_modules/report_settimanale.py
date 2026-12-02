from __future__ import annotations

from datetime import date, timedelta
from zoneinfo import ZoneInfo

from flask import abort, jsonify, render_template, request, send_file
from app_odp.phase_labels import get_phase_labels
from app_odp.operator_session import (
    active_policy,
    active_user,
    active_token,
    operator_or_login_required,
)
from app_odp.routes_blueprint import main_bp
from app_odp.services.report_settimanale_service import (
    build_report_settimanale_for_user,
    get_report_users,
)
from app_odp.services.report_tempi_produzione_service import (
    ADVANCE_COLUMNS,
    export_report_tempi_produzione,
    load_report_tempi_produzione,
)

ROME_TZ = ZoneInfo("Europe/Rome")


def _now_rome():
    from datetime import datetime

    return datetime.now(ROME_TZ)


def _last_7_days_range():
    end_dt = _now_rome().replace(hour=0, minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=7)
    return start_dt, end_dt


def _report_permissions():
    policy = active_policy()

    can_self = policy.can("report_settimanale_view")
    can_tot = policy.can("report_settimanale_view_tot")

    if not can_self and not can_tot:
        abort(403)

    return can_self, can_tot


@main_bp.get("/report-settimanale")
@operator_or_login_required
def report_settimanale_page():
    _can_self, can_tot = _report_permissions()

    user = active_user()

    if user is None or not getattr(user, "is_authenticated", False):
        abort(403)

    start_dt, end_dt = _last_7_days_range()

    tab_session = active_token() or request.args.get("tab_session")

    return render_template(
        "report_settimanale.j2",
        can_select_user=can_tot,
        default_user_id=user.id,
        period_start=start_dt.strftime("%d/%m/%Y"),
        period_end=(end_dt - timedelta(days=1)).strftime("%d/%m/%Y"),
        tab_session=tab_session,
    )


@main_bp.get("/report-tempi-produzione")
@operator_or_login_required
def report_tempi_produzione_page():
    if not active_policy().can("report_settimanale_view_tot"):
        abort(403)

    today = _now_rome().date()
    start = request.args.get("dal", (today - timedelta(days=6)).isoformat())
    end = request.args.get("al", today.isoformat())
    report = None
    error = None
    try:
        start_date, end_date = date.fromisoformat(start), date.fromisoformat(end)
        if start_date > end_date or start_date.isoformat() != start or end_date.isoformat() != end:
            raise ValueError
        end_exclusive = end_date + timedelta(days=1)
    except (ValueError, OverflowError):
        error = "Indica un periodo valido. La data iniziale deve precedere o coincidere con quella finale."
    else:
        report = load_report_tempi_produzione(
            start_date, end_exclusive, get_phase_labels(active_user()),
        )
        if request.args.get("formato") == "xlsx":
            return send_file(
                export_report_tempi_produzione(report),
                as_attachment=True,
                mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                download_name=f"tempi_produzione_{start}_{end}.xlsx",
            )

    return render_template(
        "report_tempi_produzione.j2",
        start=start,
        end=end,
        report=report,
        error=error,
        advance_columns=ADVANCE_COLUMNS,
    ), 400 if error else 200


@main_bp.get("/api/report-settimanale/bridge")
@operator_or_login_required
def api_report_settimanale_bridge():
    _can_self, can_tot = _report_permissions()

    user = active_user()

    if user is None or not getattr(user, "is_authenticated", False):
        abort(403)

    requested_user_id = request.args.get("user_id", type=int)

    if can_tot:
        selected_user_id = requested_user_id or user.id
    else:
        selected_user_id = user.id

    start_dt, end_dt = _last_7_days_range()

    users = get_report_users() if can_tot else []

    result = build_report_settimanale_for_user(
        selected_user_id=selected_user_id,
        start_dt=start_dt,
        end_dt=end_dt,
        can_select_user=can_tot,
        users=users,
    )

    status_code = 200 if result.get("ok") else 400

    return jsonify(result), status_code

