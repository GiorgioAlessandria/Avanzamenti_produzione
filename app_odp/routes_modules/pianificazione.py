from collections import defaultdict
from datetime import date, time, timedelta
from decimal import Decimal
from math import ceil
from secrets import compare_digest, token_urlsafe

from flask import abort, redirect, render_template, request, session, url_for
from sqlalchemy import func, text
from sqlalchemy.dialects.sqlite import insert

from app_odp.models import InputOdp, OdpOrarioEccezione, OdpPianificazione, OdpWorkGroup, Risorse, User, db, user_roles
from app_odp.operator_session import active_policy, active_token, active_user, operator_or_login_required
from app_odp.policy.policy import RbacPolicy
from app_odp.routes_blueprint import main_bp
from app_odp.services.dashboard_service import (
    _dashboard_data_fine_prevista,
    _dashboard_fase_attiva,
    _dashboard_is_chiusa,
    _dashboard_model_label_map,
    _dashboard_order_label,
    _dashboard_reparto_attivo,
    _dashboard_reparti_label_map,
    _dashboard_risorsa_attiva,
    _dashboard_stato_norm,
    _dashboard_today,
)
from app_odp.services.kpi_service import _kpi_jsonish_list
from app_odp.services.giorni_lavorativi_service import giorni_non_lavorativi_nel_periodo, motivo_non_lavorativo
from app_odp.services.home_service import _home_reparto_code, _home_reparto_configs_query, _policy_can_access_home_config
from app_odp.services.order_helpers import _fase_to_int, _norm_text, _parse_phase_list, _parse_qty_decimal
from app_odp.services.ordini_gruppi_service import (
    GROUP_STATUS_ATTIVO, GROUP_STATUS_SOSPESO, GROUP_TYPE_MASCHERATO,
    ROLE_MASKED, _members_for_closure,
)
from app_odp.services.ordini_query_service import _base_odp_query

INIZIO_CALENDARIO = 7 * 60
FINE_CALENDARIO = 18 * 60 + 30
PASSO_CALENDARIO = 30
ORARIO_STANDARD = (8 * 60, 17 * 60 + 30)
ORARIO_VENERDI = (8 * 60, 12 * 60)


def _orario(minuti):
    ore, minuti = divmod(minuti, 60)
    return f"{ore:02d}:{minuti:02d}"


def _minuto(orario):
    if len(orario) != 5:
        raise ValueError
    valore = time.fromisoformat(orario)
    minuto = valore.hour * 60 + valore.minute
    if not INIZIO_CALENDARIO <= minuto <= FINE_CALENDARIO or minuto % PASSO_CALENDARIO:
        raise ValueError
    return minuto


def _turno(giorno, eccezioni, chiusure):
    if giorno.weekday() >= 5:
        return None
    if giorno in eccezioni:
        return eccezioni[giorno]
    if giorno in chiusure:
        return None
    return ORARIO_VENERDI if giorno.weekday() == 4 else ORARIO_STANDARD


def _segmenti(row, primo_giorno, ultimo_giorno, eccezioni, chiusure):
    giorno = row["giorno"]
    start = row["minuto_inizio"]
    residuo = row["minuti"]
    continuazione = False
    while giorno <= ultimo_giorno:
        turno = _turno(giorno, eccezioni, chiusure)
        if turno is not None:
            apertura, chiusura = turno
            start = max(start, apertura)
            if start < chiusura:
                durata = min(residuo, chiusura - start)
                residuo -= durata
                if giorno >= primo_giorno:
                    yield giorno, {
                        "row": row, "start": start, "chiusura": chiusura, "minuti": durata,
                        "ripresa": continuazione, "prosegue": residuo > 0,
                    }
                if residuo == 0:
                    return
                continuazione = True
        if giorno == ultimo_giorno:
            return
        giorno += timedelta(days=1)
        start = INIZIO_CALENDARIO


def _timeline(segments):
    corsie = []
    events = []
    for segment in sorted(segments, key=lambda item: (item["start"], item["row"]["riferimento"])):
        start = segment["start"]
        end = start + ceil(segment["minuti"])
        rendered_end = min(max(end, start + PASSO_CALENDARIO), segment["chiusura"])
        lane = next((index for index, boundary in enumerate(corsie) if boundary <= start), len(corsie))
        if lane == len(corsie):
            corsie.append(rendered_end)
        else:
            corsie[lane] = rendered_end
        duration = FINE_CALENDARIO - INIZIO_CALENDARIO
        events.append({
            **segment,
            "lane": lane,
            "top": (start - INIZIO_CALENDARIO) / duration * 100,
            "height": (rendered_end - start) / duration * 100,
            "inizio": _orario(start),
            "end": _orario(end),
        })
    return events, len(corsie) or 1


def _salva_eccezione(operatore_id):
    try:
        giorno = date.fromisoformat(request.form.get("giorno", ""))
        if giorno.weekday() >= 5:
            raise ValueError
        key = {"operatore_id": operatore_id, "giorno": giorno}
        if request.form.get("rimuovi") == "1":
            OdpOrarioEccezione.query.filter_by(**key).delete()
        else:
            inizio = _minuto(request.form.get("ora_inizio", ""))
            fine = _minuto(request.form.get("ora_fine", ""))
            if inizio >= fine:
                raise ValueError
            statement = insert(OdpOrarioEccezione).values(**key, inizio=inizio, fine=fine)
            db.session.execute(statement.on_conflict_do_update(
                index_elements=["operatore_id", "giorno"], set_={"inizio": inizio, "fine": fine},
            ))
    except ValueError:
        abort(400, description="Scegli un giorno feriale e un intervallo valido tra le 07:00 e le 18:30.")
    db.session.commit()
    return giorno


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


def _assegnazione_completa(piani, numero_fasi, operatore_id):
    return (
        len(piani) == numero_fasi
        and all(piano.operatore_id == operatore_id for piano in piani)
        and len({(piano.giorno, piano.minuto_inizio) for piano in piani}) == 1
    )


def _in_lavorazione(gruppo, ordini):
    stato_attivo = GROUP_STATUS_ATTIVO.casefold()
    return (
        gruppo is not None and _norm_text(gruppo.Status).casefold() == stato_attivo
    ) or any(_dashboard_stato_norm(ordine).casefold() == stato_attivo for ordine in ordini)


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

    requested_department = request.args.get("reparto", "")
    if requested_department and requested_department not in codes:
        abort(403)

    if request.method == "POST":
        token = session.get("pianificazione_csrf")
        if not token or not compare_digest(token.encode(), request.form.get("csrf_token", "").encode()):
            abort(400, description="Ricarica la pagina prima di salvare.")
        db.session.execute(text("BEGIN IMMEDIATE"))

    orders_by_department = defaultdict(dict)
    if codes:
        for ordine in policy.filter_input_odp(_base_odp_query()).all():
            if _dashboard_is_chiusa(ordine):
                continue
            code = _dashboard_reparto_attivo(ordine)
            if code in codes:
                orders_by_department[code][ordine.IdDocumento, ordine.IdRiga] = ordine
    departments = sorted(
        ((code, labels.get(code, code)) for code in orders_by_department),
        key=lambda item: item[1].casefold(),
    )
    department_available = requested_department in orders_by_department
    if requested_department and not department_available and request.method == "POST":
        abort(409, description="Il reparto non ha più ordini aperti. Ricarica il calendario.")
    reparto = requested_department if department_available else (departments[0][0] if departments else "")

    operators = _gestiti(policy, reparto) if reparto else {}
    selected_operator = request.args.get("operatore", type=int)
    if requested_department and not department_available:
        selected_operator = None
    elif request.args.get("operatore") and selected_operator not in operators:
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

    def redirect_to_week(giorno):
        return redirect(url_for(
            "main.pianificazione_produzione", settimana=giorno.isoformat(), reparto=reparto,
            operatore=operator_id, tab_session=active_token() or None,
        ), code=303)

    if request.method == "POST":
        if operator_id is None:
            abort(403)
        if request.form.get("azione") == "eccezione_orario":
            return redirect_to_week(_salva_eccezione(operator_id))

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
            key: ordine for key, ordine in orders_by_department[reparto].items()
            if accessible is None or key in accessible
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
            if not _assegnazione_completa(existing, len(keys), operator_id) and _in_lavorazione(
                group, (orders[doc, row] for doc, row, _ in keys)
            ):
                abort(409, description="La lavorazione è già attiva. Ricarica il calendario.")
            try:
                giorno = date.fromisoformat(request.form.get("giorno", ""))
            except ValueError:
                abort(400, description="Data di pianificazione non valida.")
            orari_esistenti = {plan.minuto_inizio for plan in existing}
            minuto_inizio = next(iter(orari_esistenti)) if len(orari_esistenti) == 1 else None
            if "ora_inizio" in request.form:
                try:
                    minuto_inizio = _minuto(request.form["ora_inizio"])
                except ValueError:
                    abort(400, description="Ora di inizio non valida.")
                exception = db.session.get(OdpOrarioEccezione, (operator_id, giorno))
                eccezioni_giorno = {giorno: (exception.inizio, exception.fine)} if exception else {}
                chiusure_giorno = {giorno} if not exception and motivo_non_lavorativo(giorno) else set()
                turno = _turno(giorno, eccezioni_giorno, chiusure_giorno)
                if turno is None or not turno[0] <= minuto_inizio < turno[1]:
                    abort(400, description="Scegli un’ora di inizio durante il turno di lavoro del giorno selezionato.")
            for doc, row, phase in keys:
                runtime = orders[(doc, row)].runtime_row
                if runtime and _norm_text(runtime.Stato_odp).casefold() == "attivo":
                    owner = _norm_text(runtime.Utente_operazione)
                    if owner and owner != operators[operator_id]:
                        abort(409, description="Sospendi la lavorazione attiva prima di cambiare operatore.")
            if group and group.Status == GROUP_STATUS_ATTIVO and group.OperatoreId not in (None, operator_id):
                abort(409, description="Sospendi il gruppo attivo prima di cambiare operatore.")
            statement = insert(OdpPianificazione).values([
                dict(IdDocumento=doc, IdRiga=row, Fase=phase, giorno=giorno,
                     operatore_id=operator_id, minuto_inizio=minuto_inizio)
                for doc, row, phase in keys
            ])
            db.session.execute(statement.on_conflict_do_update(
                index_elements=["IdDocumento", "IdRiga", "Fase"],
                set_={
                    "giorno": statement.excluded.giorno,
                    "operatore_id": statement.excluded.operatore_id,
                    "minuto_inizio": statement.excluded.minuto_inizio,
                },
            ))
        db.session.commit()
        return redirect_to_week(giorno or monday)

    if not session.get("pianificazione_csrf"):
        session["pianificazione_csrf"] = token_urlsafe(32)
    calendar = defaultdict(list)
    timed = []
    backlog = []
    seen = set()
    nomi_risorse = _dashboard_model_label_map(Risorse) if orders else {}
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
        start_times = {plan.minuto_inizio for plan in existing}
        if assigned and (operator_id not in assigned or not assigned <= operators.keys()):
            continue
        scheduled = _assegnazione_completa(existing, len(keys), operator_id)
        if not scheduled and _in_lavorazione(group, (orders[doc, row] for doc, row, _ in keys)):
            continue
        giorno = next(iter(dates)) if len(dates) == 1 else None
        minuto_inizio = next(iter(start_times)) if len(start_times) == 1 else None
        if scheduled and (giorno > sunday or (minuto_inizio is None and giorno < monday)):
            continue
        dettagli = [
            (orders[(doc, row)], phase, _minuti_produzione(orders[(doc, row)]))
            for doc, row, phase in keys
        ]
        due_dates = [value for order, _, _ in dettagli if (value := _dashboard_data_fine_prevista(order))]
        componenti = []
        for componente, fase, minuti in dettagli:
            risorsa = _dashboard_risorsa_attiva(componente)
            componenti.append((
                _dashboard_order_label(componente), componente.IdRiga, componente.CodArt,
                componente.DesArt, fase, minuti, nomi_risorse.get(risorsa, risorsa), risorsa,
            ))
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
            "dettagli": componenti,
            "gruppo": group.GroupUid if group else "",
            "fase": _dashboard_fase_attiva(ordine),
            "stato": group.Status if group else _dashboard_stato_norm(ordine),
            "scadenza": min(due_dates, default=None),
            "giorno": giorno,
            "minuto_inizio": minuto_inizio,
            "ora_inizio": _orario(minuto_inizio) if minuto_inizio is not None else "",
            "ha_piano": bool(existing),
            "piano_parziale": bool(assigned and not scheduled),
            "minuti": max(minuti for _, _, minuti in dettagli),
            "zero_count": sum(minuti == 0 for _, _, minuti in dettagli),
        }
        if scheduled and minuto_inizio is not None:
            timed.append(row)
        elif scheduled:
            calendar[giorno].append(row)
        else:
            backlog.append(row)

    primo_giorno = min((row["giorno"] for row in timed), default=monday)
    primo_giorno = min(monday, primo_giorno)
    eccezioni = {}
    chiusure = {}
    if operator_id is not None:
        eccezioni = {
            entry.giorno: (entry.inizio, entry.fine)
            for entry in OdpOrarioEccezione.query.filter_by(operatore_id=operator_id)
            .filter(OdpOrarioEccezione.giorno.between(primo_giorno, sunday))
        }
        chiusure = {
            date.fromisoformat(entry["data"]): entry["descrizione"]
            for entry in giorni_non_lavorativi_nel_periodo(primo_giorno, sunday)
        }
    giorni = [date.fromordinal(day) for day in range(ordinal, sunday.toordinal() + 1)]
    fasce_giorni = {day: _turno(day, eccezioni, chiusure) for day in giorni}
    segmenti = defaultdict(list)
    for row in timed:
        for day, segmento in _segmenti(row, monday, sunday, eccezioni, chiusure):
            segmenti[day].append(segmento)

    assegnazioni_visibili = {id(row): row for rows in calendar.values() for row in rows}
    for rows in segmenti.values():
        assegnazioni_visibili.update((id(segmento["row"]), segmento["row"]) for segmento in rows)

    for rows in calendar.values():
        rows.sort(key=lambda row: row["riferimento"])
    backlog.sort(key=lambda row: (row["scadenza"] or date.max, row["riferimento"]))
    return render_template(
        "pianificazione_produzione.j2",
        calendar=calendar,
        timeline={day: _timeline(rows) for day, rows in segmenti.items()},
        impiego_giorni={day: sum(segmento["minuti"] for segmento in rows) for day, rows in segmenti.items()},
        fasce_giorni={
            day: tuple(map(_orario, turno)) if turno else None
            for day, turno in fasce_giorni.items()
        },
        eccezioni=[
            (day, _orario(inizio), _orario(fine))
            for day, (inizio, fine) in sorted(eccezioni.items()) if monday <= day <= sunday
        ],
        chiusure=chiusure,
        fasce=[
            _orario(minute) for minute in range(INIZIO_CALENDARIO, FINE_CALENDARIO + 1, PASSO_CALENDARIO)
        ],
        days=giorni,
        backlog=backlog,
        ordini_assegnati=sum(len(row["dettagli"]) for row in assegnazioni_visibili.values()),
        zero_count=sum(row["zero_count"] for row in backlog)
        + sum(row["zero_count"] for row in assegnazioni_visibili.values()),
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
