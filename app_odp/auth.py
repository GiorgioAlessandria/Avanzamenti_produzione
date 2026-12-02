# auth.py
import hashlib
from secrets import token_urlsafe

from flask import Blueprint, render_template, request, redirect, session, url_for
from flask_login import login_user, logout_user, current_user
from app_odp.policy.policy import RbacPolicy
from app_odp.policy.serbatoi import SERBATOI_OPERATIVI, SERBATOI_QUALITA
from app_odp.models import User
from app_odp.operator_session import (
    create_operator_session,
    resolve_operator_session,
    revoke_operator_sessions_for_user,
)


auth_bp = Blueprint("auth", __name__)

LOGIN_START_PAGES = {
    "serbatoi": ("Serbatoi", "main.serbatoi_page", SERBATOI_OPERATIVI),
    "cq_serbatoi": ("Controllo qualità Serbatoi", "main.serbatoi_qualita",
                    SERBATOI_QUALITA),
    "produzione": ("Produzione", "main.home", ("home",)),
    "acquisti": ("Acquisti", "main.home_acquisti", ("home_acquisti",)),
    "vendite_ordini": (
        "Vendite — Ordini cliente",
        "main.vendite_assegnazioni_page",
        ("vendite",),
    ),
    "vendite_macchine": (
        "Vendite — Macchine",
        "main.vendite_page",
        ("vendite",),
    ),
    "logistica": (
        "Carichi e scarichi",
        "main.logistica_page",
        ("carica", "ricezione"),
    ),
    "rifiuti": (
        "Rifiuti",
        "main.rifiuti_page",
        ("rifiuti_carica", "rifiuti_elimina"),
    ),
    "manutenzioni": (
        "Manutenzioni",
        "main.manutenzioni_home",
        ("manutenzioni_visualizza", "manutenzioni_amministrazione"),
    ),
    "tarature": ("Tarature", "main.tarature_home", ("tarature",)),
    "dashboard": (
        "Dashboard produzione",
        "main.dashboard_produzione",
        ("dashboard_produzione", "kpi_produzione"),
    ),
    "priorita": ("Priorità", "main.priorita", ("priorita_view",)),
    "impostazioni": (
        "Impostazioni",
        "main.impostazioni",
        ("impostazioni_utente",),
    ),
    "etichette_scorta": (
        "Stampa etichette di scorta",
        "main.stampa_etichette_scorta",
        ("stampa_etichette_scorta",),
    ),
}


def load_active_user(user_id):
    try:
        user_id = int(user_id)
    except (TypeError, ValueError):
        return None
    return User.query.filter_by(id=user_id, active=True).first()


def login_start_page_options(user):
    if not getattr(user, "active", False):
        return {}
    policy = RbacPolicy(user)
    return {
        key: label
        for key, (label, endpoint, permissions) in LOGIN_START_PAGES.items()
        if any(policy.can(permission) for permission in permissions)
    }


def _configured_login_redirect(user, *, authenticate=False):
    if not getattr(user, "active", False):
        return None
    preferences = getattr(user, "preferences", {})
    if not isinstance(preferences, dict):
        return None

    selected = preferences.get("login_start_page")
    if not isinstance(selected, str):
        return None

    page = LOGIN_START_PAGES.get(selected)
    if page is None:
        return None

    label, endpoint, permissions = page
    policy = RbacPolicy(user)
    if not any(policy.can(permission) for permission in permissions):
        return None

    if authenticate and endpoint in {
        "main.home_acquisti",
        "main.rifiuti_page",
        "main.manutenzioni_home",
        "main.tarature_home",
        "main.serbatoi_page",
        "main.serbatoi_qualita",
    }:
        login_user(user)

    token = create_operator_session(user)
    return url_for(endpoint, tab_session=token)


def _get_post_login_redirect(user):
    configured = _configured_login_redirect(user)
    if configured:
        return configured
    policy = RbacPolicy(user)

    has_acquisti = policy.can("home_acquisti")
    has_produzione = policy.can("home")
    has_vendite = policy.can("vendite")
    has_rifiuti = policy.can("rifiuti_carica") or policy.can("rifiuti_elimina")
    has_manutenzioni = policy.can("manutenzioni_visualizza") or policy.can(
        "manutenzioni_amministrazione"
    )
    has_tarature = policy.can("tarature")
    has_carica = policy.can("carica")
    has_ricezione = policy.can("ricezione")

    if has_carica:
        return url_for("main.logistica_page")

    if has_acquisti and has_produzione:
        token = create_operator_session(user)
        return url_for("main.home_acquisti", tab_session=token)

    if has_acquisti:
        return url_for("main.home_acquisti")

    if has_produzione:
        token = create_operator_session(user)
        return url_for("main.home", tab_session=token)

    if has_ricezione:
        return url_for("main.logistica_page")

    if has_rifiuti:
        return url_for("main.rifiuti_page")

    if has_manutenzioni:
        token = create_operator_session(user)
        return url_for("main.manutenzioni_home", tab_session=token)

    if has_tarature:
        token = create_operator_session(user)
        return url_for("main.tarature_home", tab_session=token)

    if has_vendite:
        token = create_operator_session(user)
        return url_for("main.vendite_assegnazioni_page", tab_session=token)

    if any(policy.can(code) for code in SERBATOI_OPERATIVI):
        token = create_operator_session(user)
        return url_for("main.serbatoi_page", tab_session=token)

    if policy.can("fresa_serbatoi"):
        return url_for("main.serbatoi_qualita", tab_session=create_operator_session(user))

    if policy.can("stampa_etichette_scorta"):
        return url_for("main.stampa_etichette_scorta", tab_session=create_operator_session(user))

    return None


@auth_bp.route("/login", methods=["GET", "POST"])
def login():
    if current_user.is_authenticated:
        target = _get_post_login_redirect(current_user)
        return redirect(target or url_for("auth.login"))

    if request.method == "POST":
        login_code = (request.form.get("login_code") or "").strip().upper()

        if not login_code:
            return render_template(
                "login.j2",
                error="Inserisci il codice di accesso.",
            ), 400

        lookup = hashlib.sha256(login_code.encode("utf-8")).hexdigest()

        user = User.query.filter_by(
            login_code_lookup=lookup,
            active=True,
        ).first()

        if user is None or not user.check_login_code(login_code):
            return render_template(
                "login.j2",
                error="Codice di accesso non valido.",
            ), 401
        session["tarature_alert_scope"] = token_urlsafe(16)
        configured = _configured_login_redirect(user, authenticate=True)
        if configured:
            return redirect(configured)
        policy = RbacPolicy(user)

        # Login normale: acquisti / amministrazione
        has_acquisti = policy.can("home_acquisti")
        has_produzione = policy.can("home")
        has_vendite = policy.can("vendite")
        has_rifiuti = policy.can("rifiuti_carica") or policy.can("rifiuti_elimina")
        has_manutenzioni = policy.can("manutenzioni_visualizza") or policy.can(
            "manutenzioni_amministrazione"
        )
        has_tarature = policy.can("tarature")
        has_carica = policy.can("carica")
        has_ricezione = policy.can("ricezione")

        if has_carica:
            token = create_operator_session(user)
            return redirect(url_for("main.logistica_page", tab_session=token))

        if has_acquisti and has_produzione:
            login_user(user)
            token = create_operator_session(user)
            return redirect(url_for("main.home_acquisti", tab_session=token))

        if has_acquisti:
            login_user(user)
            return redirect(url_for("main.home_acquisti"))

        if has_produzione:
            token = create_operator_session(user)
            return redirect(url_for("main.home", tab_session=token))

        if has_ricezione:
            token = create_operator_session(user)
            return redirect(url_for("main.logistica_page", tab_session=token))

        if has_rifiuti:
            login_user(user)
            return redirect(url_for("main.rifiuti_page"))

        if has_manutenzioni:
            login_user(user)
            token = create_operator_session(user)
            return redirect(url_for("main.manutenzioni_home", tab_session=token))

        if has_tarature:
            login_user(user)
            token = create_operator_session(user)
            return redirect(url_for("main.tarature_home", tab_session=token))

        if has_vendite:
            token = create_operator_session(user)
            return redirect(
                url_for("main.vendite_assegnazioni_page", tab_session=token)
            )

        if any(policy.can(code) for code in SERBATOI_OPERATIVI):
            login_user(user)
            token = create_operator_session(user)
            return redirect(url_for("main.serbatoi_page", tab_session=token))

        if policy.can("fresa_serbatoi"):
            login_user(user)
            return redirect(url_for("main.serbatoi_qualita", tab_session=create_operator_session(user)))

        if policy.can("stampa_etichette_scorta"):
            return redirect(url_for("main.stampa_etichette_scorta", tab_session=create_operator_session(user)))

        return render_template(
            "login.j2",
            error="Utente senza permessi di accesso.",
        ), 403

    return render_template("login.j2")


@auth_bp.route("/logout")
def logout():
    row = resolve_operator_session()
    if row is not None:
        revoke_operator_sessions_for_user(row.user_id)
    session.pop("tarature_alert_scope", None)
    logout_user()
    return redirect(url_for("auth.login"))


@auth_bp.route("/operator-logout")
def operator_logout():
    return logout()
