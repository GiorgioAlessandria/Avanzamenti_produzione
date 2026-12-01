from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from secrets import compare_digest, token_urlsafe

from flask import abort, redirect, render_template, request, session, url_for
from sqlalchemy import func, text
from sqlalchemy.dialects.sqlite import insert

from app_odp.models import InputOdp, OdpPianificazione, OdpWorkGroup, User, db, user_roles
from app_odp.operator_session import active_policy, active_token, active_user, operator_or_login_required
from app_odp.policy.policy import RbacPolicy
from app_odp.routes_blueprint import main_bp
from app_odp.services.dashboard_service import (
    _dashboard_data_fine_prevista,
    _dashboard_fase_attiva,
    _dashboard_is_chiusa,
    _dashboard_order_label,
    _dashboard_reparto_attivo,
    _dashboard_reparti_label_map,
    _dashboard_stato_norm,
    _dashboard_today,
)
from app_odp.services.kpi_service import _kpi_jsonish_list
from app_odp.services.home_service import _home_reparto_code, _home_reparto_configs_query, _policy_can_access_home_config
from app_odp.services.order_helpers import _fase_to_int, _norm_text, _parse_phase_list, _parse_qty_decimal
from app_odp.services.ordini_gruppi_service import (
    GROUP_STATUS_ATTIVO, GROUP_STATUS_SOSPESO, GROUP_TYPE_MASCHERATO,
    ROLE_MASKED, _members_for_closure,
)
from app_odp.services.ordini_query_service import _base_odp_query


def _minuti_produzione(ordine):
    phase = _fase_to_int(_dashboard_fase_attiva(ordine))
    phases = _parse_phase_list(ordine.NumFase)
    if phase is None or (phases and str(phase) not in phases):
        return Decimal(0)
    values = _kpi_jsonish_list(ordine.TempoPrevistoLavoraz)
    if phases and len(values) != len(phases):
        return Decimal(0)
    index = phases.index(str(phase)) if phases else phase - 1
    if not 0 <= index < len(values):
        return Decimal(0)
    try:
        unit = _parse_qty_decimal(values[index])
        remaining = _parse_qty_decimal(ordine.QtyDaLavorare)
    except ValueError:
        return Decimal(0)
    if not (unit.is_finite() and remaining.is_finite() and unit > 0 and remaining > 0):
        return Decimal(0)
    return unit * remaining


def _gestiti(policy, reparto):
    users = User.query.with_entities(User.id, User.username).filter(
        User.active.is_(True), func.trim(User.RepartoPrinc) == reparto,
    )
    if not policy.has_direct_admin_role:
        roles = policy.descendant_manageable_role_ids
        compatible = db.session.query(user_roles.c.user_id).filter(user_roles.c.role_id.in_(roles))
        incompatible = db.session.query(user_roles.c.user_id).filter(~user_roles.c.role_id.in_(roles))
        users = users.filter(User.id != policy.user.id, User.id.in_(compatible), ~User.id.in_(incompatible))
    return {user_id: name for user_id, name in users.order_by(func.lower(User.username), User.id)}


def _chiavi_fasi(orders, key, members):
    if not members:
        return [(*key, _dashboard_fase_attiva(orders[key]))]
    keys = []
    for member in members:
        member_key = (member.IdDocumento, member.IdRiga)
        ordine = orders.get(member_key)
        if ordine is None:
            return []
        phase = _dashboard_fase_attiva(ordine)
        if member.Fase and _norm_text(member.Fase) != phase:
            return []
        keys.append((*member_key, phase))
    return keys


@main_bp.route("/pianificazione-produzione", methods=["GET", "POST"])
@operator_or_login_required
def pianificazione_produzione():
    policy = active_policy()
    if not policy.can("pianificazione_produzione"):
        abort(403)

    labels = _dashboard_reparti_label_map()
    codes = policy.allowed_reparti
    if policy.has_direct_admin_role:
        codes = set(labels)
    elif not codes:
        codes = {_norm_text(active_user().RepartoPrinc)} - {""}

    departments = sorted(((code, labels.get(code, code)) for code in codes), key=lambda item: item[1].casefold())
    reparto = request.args.get("reparto") or (departments[0][0] if departments else "")
    if reparto and reparto not in codes:
        abort(403)

    operators = _gestiti(policy, reparto) if reparto else {}
    selected_operator = request.args.get("operatore", type=int)
    if request.args.get("operatore") and selected_operator not in operators:
        abort(403)
    operator_id = selected_operator or next(iter(operators), None)

    today = _dashboard_today()
    try:
        selected = date.fromisoformat(request.args["settimana"]) if "settimana" in request.args else today
    except ValueError:
        abort(400, description="Settimana non valida.")
    monday = selected - timedelta(days=selected.weekday())
    ordinal = monday.toordinal()
    last_day = date.max.toordinal()
    sunday = date.fromordinal(min(ordinal + 6, last_day))
    previous_week = date.fromordinal(ordinal - 7) if ordinal > 7 else None
    next_week = date.fromordinal(ordinal + 7) if ordinal + 7 <= last_day else None

    if request.method == "POST":
        if operator_id is None:
            abort(403)
        token = session.get("pianificazione_csrf")
        if not token or not compare_digest(token.encode(), request.form.get("csrf_token", "").encode()):
            abort(400, description="Ricarica la pagina prima di salvare.")
        db.session.execute(text("BEGIN IMMEDIATE"))

    orders = {}
    groups_by_order = {}
    plans = {}
    active_assignees = set()
    if operator_id is not None:
        configs = [
            config for config in _home_reparto_configs_query().all()
            if _home_reparto_code(config) == reparto
        ]
        accessible = None
        if configs:
            target = RbacPolicy(db.session.get(User, operator_id))
            accessible = {
                (doc, row)
                for config in configs if _policy_can_access_home_config(target, config)
                for doc, row in target.filter_input_odp_for_home_config(InputOdp.query, config)
                .with_entities(InputOdp.IdDocumento, InputOdp.IdRiga)
            }
        orders = {
            (ordine.IdDocumento, ordine.IdRiga): ordine
            for ordine in policy.filter_input_odp(_base_odp_query()).all()
            if not _dashboard_is_chiusa(ordine) and _dashboard_reparto_attivo(ordine) == reparto
            and (accessible is None or (ordine.IdDocumento, ordine.IdRiga) in accessible)
        }
        groups = OdpWorkGroup.query.filter(OdpWorkGroup.Status.in_((GROUP_STATUS_ATTIVO, GROUP_STATUS_SOSPESO))).all()
        for group in groups:
            members = _members_for_closure(group)
            for member in members:
                key = (member.IdDocumento, member.IdRiga)
                if key in orders:
                    groups_by_order[key] = (group, members)
        plans = {(row.IdDocumento, row.IdRiga, row.Fase): row for row in OdpPianificazione.query.all()}
        active_assignees = set(db.session.scalars(
            db.select(User.id).join(OdpPianificazione, User.id == OdpPianificazione.operatore_id)
            .where(User.active.is_(True)).distinct()
        ))

    if request.method == "POST":
        key = (request.form.get("documento", ""), request.form.get("riga", ""))
        ordine = orders.get(key)
        if ordine is None:
            abort(404)
        group, members = groups_by_order.get(key, (None, ()))
        if (group.GroupUid if group else "") != request.form.get("gruppo", ""):
            abort(409, description="Il raggruppamento è cambiato. Ricarica il calendario.")
        keys = _chiavi_fasi(orders, key, members)
        if not keys or request.form.get("fase") != _dashboard_fase_attiva(ordine):
            abort(409, description="Le fasi del gruppo sono cambiate o non sono tutte disponibili.")
        existing = [plans[k] for k in keys if k in plans]
        assigned = {plan.operatore_id for plan in existing} & active_assignees
        if not assigned <= operators.keys():
            abort(403)
        giorno = None
        if request.form.get("rimuovi") == "1":
            if not existing or assigned - {operator_id}:
                abort(409, description="L’assegnazione è cambiata. Ricarica il calendario.")
            for plan in existing:
                db.session.delete(plan)
        else:
            try:
                giorno = date.fromisoformat(request.form.get("giorno", ""))
            except ValueError:
                abort(400, description="Data di pianificazione non valida.")
            for doc, row, phase in keys:
                runtime = orders[(doc, row)].runtime_row
                if runtime and _norm_text(runtime.Stato_odp).casefold() == "attivo":
                    owner = _norm_text(runtime.Utente_operazione)
                    if owner and owner != operators[operator_id]:
                        abort(409, description="Sospendi la lavorazione attiva prima di cambiare operatore.")
            if group and group.Status == GROUP_STATUS_ATTIVO and group.OperatoreId not in (None, operator_id):
                abort(409, description="Sospendi il gruppo attivo prima di cambiare operatore.")
            statement = insert(OdpPianificazione).values([
                dict(IdDocumento=doc, IdRiga=row, Fase=phase, giorno=giorno, operatore_id=operator_id)
                for doc, row, phase in keys
            ])
            db.session.execute(statement.on_conflict_do_update(
                index_elements=["IdDocumento", "IdRiga", "Fase"],
                set_={"giorno": statement.excluded.giorno, "operatore_id": statement.excluded.operatore_id},
            ))
        db.session.commit()
        return redirect(url_for(
            "main.pianificazione_produzione",
            settimana=(giorno or monday).isoformat(),
            reparto=reparto,
            operatore=operator_id,
            tab_session=active_token() or None,
        ), code=303)

    if not session.get("pianificazione_csrf"):
        session["pianificazione_csrf"] = token_urlsafe(32)
    calendar = defaultdict(list)
    backlog = []
    seen = set()
    for key, ordine in orders.items():
        group, members = groups_by_order.get(key, (None, ()))
        if group:
            if group.GroupUid in seen:
                continue
            seen.add(group.GroupUid)
        keys = _chiavi_fasi(orders, key, members)
        if not keys:
            continue
        existing = [plans[k] for k in keys if k in plans]
        assigned = {plan.operatore_id for plan in existing} & active_assignees
        dates = {plan.giorno for plan in existing}
        if assigned and (operator_id not in assigned or not assigned <= operators.keys()):
            continue
        scheduled = assigned and len(dates) == 1 and len(existing) == len(keys) and all(
            plan.operatore_id == operator_id for plan in existing
        )
        giorno = next(iter(dates)) if len(dates) == 1 else None
        if scheduled and not monday <= giorno <= sunday:
            continue
        dettagli = [
            (orders[(doc, row)], phase, _minuti_produzione(orders[(doc, row)]))
            for doc, row, phase in keys
        ]
        due_dates = [value for order, _, _ in dettagli if (value := _dashboard_data_fine_prevista(order))]
        tipo = ""
        if group:
            if group.GroupType == GROUP_TYPE_MASCHERATO:
                tipo = "Mascherato"
            elif group.Note == "MISTO" or any(member.Role == ROLE_MASKED for member in members):
                tipo = "Misto"
            else:
                tipo = "Multiplo"
        row = {
            "ordine": ordine,
            "riferimento": tipo or _dashboard_order_label(ordine),
            "dettagli": [
                (_dashboard_order_label(order), order.IdRiga, order.CodArt, order.DesArt, phase, minuti)
                for order, phase, minuti in dettagli
            ],
            "gruppo": group.GroupUid if group else "",
            "fase": _dashboard_fase_attiva(ordine),
            "stato": group.Status if group else _dashboard_stato_norm(ordine),
            "scadenza": min(due_dates, default=None),
            "giorno": giorno,
            "ha_piano": bool(existing),
            "piano_parziale": bool(assigned and not scheduled),
            "minuti": max(minuti for _, _, minuti in dettagli),
            "zero_count": sum(minuti == 0 for _, _, minuti in dettagli),
        }
        if scheduled:
            calendar[giorno].append(row)
        else:
            backlog.append(row)

    for rows in calendar.values():
        rows.sort(key=lambda row: row["riferimento"])
    backlog.sort(key=lambda row: (row["scadenza"] or date.max, row["riferimento"]))
    return render_template(
        "pianificazione_produzione.j2",
        calendar=calendar,
        days=[date.fromordinal(day) for day in range(ordinal, sunday.toordinal() + 1)],
        backlog=backlog,
        zero_count=sum(row["zero_count"] for row in backlog)
        + sum(row["zero_count"] for rows in calendar.values() for row in rows),
        operators=operators,
        operator_filter=operator_id,
        departments=departments,
        reparto=reparto,
        monday=monday,
        sunday=sunday,
        previous_week=previous_week,
        next_week=next_week,
        csrf_token=session["pianificazione_csrf"],
    )
