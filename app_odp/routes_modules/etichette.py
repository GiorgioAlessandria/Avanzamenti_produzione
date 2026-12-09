# app_odp/routes_modules/etichette.py

import re
import secrets
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from flask import abort, current_app, jsonify, render_template, request, send_file, session, url_for
from sqlalchemy import func, tuple_

from app_odp.gen_etichette import gen_etichetta_componente_moca
from app_odp.models import (
    AcqArticoli, AcqArticoliLookup, AssociazioneEtichettaProduzione, GiacenzaMateriale, InputOdpLog,
    LottiGeneratiLog, db,
)
from app_odp.operator_session import (
    active_policy,
    active_token,
    get_operator_token,
    operator_or_login_required,
    operator_perm_required,
)
from app_odp.policy.decorator import require_active_perm

from app_odp.routes_blueprint import main_bp
from app_odp.services.acquisti_service import _parse_scorta_qrcode
from app_odp.services.etichette_scorta_pdf import FORMATI_ETICHETTE_SCORTA, genera_etichette_scorta_pdf
from app_odp.services.etichette_service import (
    _genera_etichetta_lotto,
    _print_label_png_to_windows_printer,
    _resolve_label_file_path,
)
from app_odp.services.order_helpers import (
    _decimal_to_text, _norm_text, _normalize_indice_articolo_search,
    _normalize_variante_articolo_search, _parse_qty_decimal,
)


def _seleziona_articoli_etichette(codici, modulo):
    riferimenti = {}
    for riferimento in dict.fromkeys(codici):
        if "|" in riferimento:
            codice, variante, _ = _parse_scorta_qrcode(riferimento)
            riferimenti[riferimento] = codice, variante
        else:
            variante = re.fullmatch(r"([A-Z]{2}[0-9]{2}-[0-9]{3}-[0-9]{4})([A-Z])", riferimento)
            if variante:
                codice, lettera = variante.groups()
                riferimenti[riferimento] = codice, _normalize_variante_articolo_search(lettera)
            else:
                riferimenti[riferimento] = riferimento, None

    codici_base = {codice for codice, _ in riferimenti.values()}
    revisioni = {
        codice: _normalize_indice_articolo_search(revisione)
        for codice, revisione in AcqArticoli.query.with_entities(
            AcqArticoli.CodArt, AcqArticoli.IndiceModifica,
        ).filter(AcqArticoli.CodArt.in_(codici_base))
    }
    opzioni = {}
    righe = AcqArticoliLookup.query.with_entities(
        AcqArticoliLookup.CodArt, AcqArticoliLookup.VarianteArt, AcqArticoliLookup.IndiceModifica,
    ).filter(AcqArticoliLookup.CodArt.in_(codici_base))
    for codice, variante, revisione in righe:
        disponibili = opzioni.setdefault(codice, {})
        if codice in revisioni and _normalize_indice_articolo_search(revisione) == revisioni[codice]:
            variante_normalizzata = _normalize_variante_articolo_search(variante)
            disponibili.setdefault(variante_normalizzata, []).append((codice, variante, revisione))

    selezionati = {}
    richieste = {}
    errori = []
    for riferimento, (codice, variante) in riferimenti.items():
        revisione = revisioni.get(codice, "")
        disponibili = opzioni.get(codice, {"": [None]})
        if not disponibili:
            errori.append(f"Nessuna variante verificabile per la revisione corrente di {riferimento}.")
            continue
        if variante is None:
            alternative = {
                f"{codice}|{lettera}": lettera for lettera in sorted(disponibili)
            }
            variante = next(iter(alternative.values()))
            if len(alternative) > 1 or variante:
                scelta = modulo.get(f"articolo_{riferimento}", "")
                richieste[riferimento] = alternative, scelta
                if not scelta:
                    continue
                if scelta not in alternative:
                    errori.append(f"Seleziona una variante disponibile per {riferimento}.")
                    continue
                variante = alternative[scelta]

        chiavi = disponibili.get(variante, [])
        if not chiavi:
            errori.append(f"Variante non disponibile per la revisione corrente di {riferimento}.")
        elif len(chiavi) > 1:
            errori.append(f"Variante ambigua in anagrafica per {riferimento}.")
        else:
            selezionati[riferimento] = (codice, variante, revisione), chiavi[0]
    return selezionati, richieste, " ".join(errori)


def _dati_etichette_scorta(selezionati):
    codici = {campi[0] for campi, _ in selezionati.values()}
    articoli = {riga.CodArt: riga for riga in AcqArticoli.query.filter(AcqArticoli.CodArt.in_(codici))}
    chiavi = {chiave for _, chiave in selezionati.values() if chiave is not None}
    righe = {}
    if chiavi:
        righe = {
            (riga.CodArt, riga.VarianteArt, riga.IndiceModifica): riga
            for riga in AcqArticoliLookup.query.filter(tuple_(
                AcqArticoliLookup.CodArt, AcqArticoliLookup.VarianteArt, AcqArticoliLookup.IndiceModifica,
            ).in_(chiavi))
        }
    dettagli = {}
    for riferimento, ((codice, _, revisione), chiave) in selezionati.items():
        articolo = articoli.get(codice)
        riga = righe.get(chiave) if chiave is not None else articolo
        if (chiave is not None and riga is None) or (
            _normalize_indice_articolo_search(getattr(articolo, "IndiceModifica", "")) != revisione
        ):
            raise ValueError(f"Anagrafica aggiornata per {riferimento}. Controlla la selezione e riprova.")
        descrizione = _norm_text(getattr(riga, "DesArt", "")) or _norm_text(getattr(articolo, "DesArt", ""))
        dettagli[riferimento] = riga, descrizione

    senza_descrizione = {
        campi[0] for riferimento, (campi, _) in selezionati.items() if not dettagli[riferimento][1]
    }
    giacenze = {}
    if senza_descrizione:
        for codice, descrizione in GiacenzaMateriale.query.with_entities(
            GiacenzaMateriale.CodArt, GiacenzaMateriale.DesArt,
        ).filter(GiacenzaMateriale.CodArt.in_(senza_descrizione)).order_by(GiacenzaMateriale.CodMag):
            if descrizione := _norm_text(descrizione):
                giacenze.setdefault(codice, descrizione)

    dati = {}
    for riferimento, ((codice, variante, revisione), _) in selezionati.items():
        riga, descrizione = dettagli[riferimento]
        descrizione = descrizione or giacenze.get(codice)
        if not descrizione:
            raise ValueError(f"Descrizione non disponibile per {riferimento}.")
        codice_stampato = f"{codice}{variante}" if re.fullmatch(r"[A-Z]", variante) else f"{codice} {variante}".strip()
        contenuto_qr = "|".join((codice, variante, revisione))
        quantita = getattr(riga, "PuntoRiordino", None)
        unita = _norm_text(getattr(riga, "MagUM", ""))
        dati[riferimento] = codice_stampato, descrizione, contenuto_qr, quantita, unita
    return dati


@main_bp.route("/stampa-etichette-scorta", methods=["GET", "POST"])
@require_active_perm("stampa_etichette_scorta")
def stampa_etichette_scorta():
    if get_operator_token() and get_operator_token() != active_token():
        abort(403)

    csrf = session.get("etichette_scorta_csrf")
    if not csrf:
        csrf = session["etichette_scorta_csrf"] = secrets.token_urlsafe(32)
    testo = ""
    formato = "100x70"
    errore = None
    richieste_scelta = {}
    richieste_scorta = {}
    if request.method == "POST":
        if not secrets.compare_digest(csrf.encode(), request.form.get("csrf_token", "").encode()):
            abort(400)
        testo = request.form.get("codici", "")
        formato = request.form.get("formato", formato)
        codici = [riga.strip() for riga in testo.splitlines() if riga.strip()]
        if formato not in FORMATI_ETICHETTE_SCORTA:
            errore = "Seleziona un formato di etichetta valido."
            formato = "100x70"
        elif not codici:
            errore = "Inserisci almeno un codice articolo."
        elif len(codici) > 100 or any(len(codice) > 200 for codice in codici):
            errore = "Inserisci al massimo 100 codici, con un massimo di 200 caratteri per codice."
        else:
            try:
                selezionati, richieste_scelta, errore = _seleziona_articoli_etichette(codici, request.form)
                if not errore and len(selezionati) == len(set(codici)):
                    dati = _dati_etichette_scorta(selezionati)
                    quantita_etichette = {}
                    if formato == "100x70":
                        for _, _, qr, quantita, unita in dati.values():
                            if qr in quantita_etichette or qr in richieste_scorta:
                                continue
                            if quantita is None:
                                quantita_etichette[qr] = "n.d."
                                continue
                            if quantita == 0:
                                campo = f"scorta_{qr}"
                                valore = request.form.get(campo, "").strip()
                                richieste_scorta[qr] = unita, valore
                                quantita = (
                                    _parse_qty_decimal(valore)
                                    if len(valore) <= 24 and re.fullmatch(r"[0-9]+(?:[.,][0-9]+)?", valore)
                                    else None
                                )
                                if quantita is None:
                                    if campo in request.form:
                                        errore = "Inserisci una quantità valida, pari o superiore a zero, per ogni articolo indicato."
                                    continue
                            quantita_etichette[qr] = f"{_decimal_to_text(quantita)} {unita}".strip()

                    if richieste_scorta.keys() <= quantita_etichette.keys():
                        pdf = genera_etichette_scorta_pdf(
                            (
                                (codice, descrizione, quantita_etichette.get(qr, ""), qr)
                                for codice, descrizione, qr, _, _ in (dati[voce] for voce in codici)
                            ),
                            formato=formato,
                        )
                        risposta = send_file(
                            pdf, mimetype="application/pdf", as_attachment=True,
                            download_name="etichette_di_scorta.pdf",
                        )
                        risposta.headers["Cache-Control"] = "no-store"
                        return risposta
            except ValueError as exc:
                errore = str(exc)

    stato = 400 if errore else 200
    return render_template(
        "etichette_scorta.j2", codici=testo, formato=formato, errore=errore, csrf=csrf,
        richieste_scelta=richieste_scelta, richieste_scorta=richieste_scorta,
    ), stato


def _descrizione_articolo(lotto_row) -> str:
    codice = _norm_text(lotto_row.CodArt)
    anagrafica_row = GiacenzaMateriale.query.filter_by(CodArt=codice).first()
    if anagrafica_row is not None:
        return _norm_text(anagrafica_row.DesArt)

    operation_group_id = _norm_text(lotto_row.OperationGroupId)
    if not operation_group_id:
        return ""

    input_row = (
        InputOdpLog.query.filter_by(OperationGroupId=operation_group_id)
        .order_by(InputOdpLog.log_id.desc())
        .first()
    )
    return _norm_text(input_row.DesArt) if input_row is not None else ""


def _genera_etichetta_da_log(lotto_row):
    return _genera_etichetta_lotto(
        codice=_norm_text(lotto_row.CodArt),
        descrizione=_descrizione_articolo(lotto_row),
        lotto=_norm_text(lotto_row.RifLottoAlfa),
        quantita=_norm_text(lotto_row.Quantita),
    )


def _associazione_moca(codice_produzione):
    return AssociazioneEtichettaProduzione.query.filter_by(
        codice_produzione=_norm_text(codice_produzione),
        modello=AssociazioneEtichettaProduzione.MODELLO_MOCA_COMPONENTE,
    ).first()


def _copie_etichetta(lotto_prodotto, associazione):
    if associazione is None or not associazione.una_per_componente:
        return 1
    errore = "La stampa per pezzo richiede una quantità conforme prodotta intera e positiva."
    try:
        quantita = _parse_qty_decimal(lotto_prodotto.Quantita)
    except ValueError as exc:
        raise ValueError(errore) from exc
    if not quantita.is_finite() or quantita <= 0 or quantita != quantita.to_integral_value():
        raise ValueError(errore)
    return int(quantita)


def _dati_stampa_moca(lotto_prodotto, associazione):
    if associazione is None:
        return {}
    try:
        copie = _copie_etichetta(lotto_prodotto, associazione)
    except ValueError:
        copie = None
    return {"unitaria": associazione.una_per_componente, "copie": copie}


def etichette_moca_per_avanzamento(lotto_prodotto):
    if lotto_prodotto is None:
        return []
    associazione = _associazione_moca(lotto_prodotto.CodArt)
    if associazione is None:
        return []
    return [{
        "lotto": _norm_text(lotto_prodotto.RifLottoAlfa),
        "codice": _norm_text(lotto_prodotto.CodArt),
        "riferimento": f"{lotto_prodotto.RifRegistraz or lotto_prodotto.IdDocumento}/{lotto_prodotto.IdRiga}",
        **_dati_stampa_moca(lotto_prodotto, associazione),
        "url": url_for("main.etichetta_lotto_png", log_id=lotto_prodotto.log_id, tab_session=active_token()),
    }]


def _genera_etichetta_prodotta(lotto_row, associazione):
    if associazione is None:
        return _genera_etichetta_da_log(lotto_row)
    return gen_etichetta_componente_moca(
        _norm_text(lotto_row.CodArt), _norm_text(lotto_row.RifLottoAlfa),
        current_app.config["DPI"], current_app.config["FONT_PATH"],
        ragione_sociale=associazione.ragione_sociale,
        indirizzo_produzione=associazione.indirizzo_produzione,
    )


@main_bp.get("/etichette/<path:filename>")
@operator_or_login_required
def etichetta_png(filename):
    file_path = _resolve_label_file_path(filename)

    if file_path is None or not file_path.is_file():
        abort(404)

    return send_file(
        file_path,
        mimetype="image/png",
        as_attachment=False,
        download_name=file_path.name,
    )


@main_bp.get("/etichette/log/<int:log_id>.png")
@operator_or_login_required
def etichetta_lotto_png(log_id):
    lotto_row = db.session.get(LottiGeneratiLog, log_id)
    if lotto_row is None:
        abort(404)

    associazione = _associazione_moca(lotto_row.CodArt)
    if associazione is not None and not active_policy().can("home"):
        abort(403)
    try:
        img = _genera_etichetta_prodotta(lotto_row, associazione)
    except ValueError as exc:
        abort(422, description=str(exc))
    output = BytesIO()
    img.save(output, format="PNG")
    output.seek(0)
    return send_file(
        output,
        mimetype="image/png",
        as_attachment=False,
        download_name=f"etichetta_{log_id}.png",
        max_age=0,
    )


@main_bp.get("/etichette/componente/<int:log_id>.png")
@operator_perm_required("home")
def etichetta_componente_moca_png(log_id):
    abort(410, description="Apri la ristampa etichette e cerca il nuovo lotto prodotto.")


@main_bp.post("/api/etichette/stampa")
@operator_perm_required("home")
def api_stampa_etichetta():
    data = request.get_json(silent=True) or {}
    if data.get("moca_log_id") not in (None, ""):
        return jsonify({"ok": False, "error": "Cerca il lotto prodotto dalla funzione Ristampa etichette."}), 410
    log_id = data.get("log_id")

    if log_id not in (None, ""):
        try:
            log_id = int(log_id)
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "Etichetta non valida."}), 400

        lotto_row = db.session.get(LottiGeneratiLog, log_id)
        if lotto_row is None:
            return jsonify({"ok": False, "error": "Etichetta non trovata."}), 404

        associazione = _associazione_moca(lotto_row.CodArt)
        try:
            copie = _copie_etichetta(lotto_row, associazione)
        except ValueError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 422

        try:
            img = _genera_etichetta_prodotta(lotto_row, associazione)
            with TemporaryDirectory() as temp_dir:
                file_path = Path(temp_dir) / f"etichetta_{log_id}.png"
                img.save(file_path, format="PNG")
                _print_label_png_to_windows_printer(file_path, copie=copie)
        except Exception as exc:
            current_app.logger.exception("Errore stampa etichetta %s", log_id)
            return (
                jsonify(
                    {
                        "ok": False,
                        "error": f"Errore durante la stampa dell'etichetta: {exc}",
                    }
                ),
                500,
            )

        return jsonify(
            {
                "ok": True,
                "message": f"{copie} etichette inviate in stampa." if copie > 1 else "Etichetta rigenerata e inviata in stampa.",
                "log_id": log_id,
                "copie": copie,
            }
        )
    else:
        filename = _norm_text(data.get("filename"))
        if not filename:
            return jsonify({"ok": False, "error": "Nome file etichetta mancante."}), 400

    file_path = _resolve_label_file_path(filename)
    if file_path is None or not file_path.is_file():
        return jsonify({"ok": False, "error": "Etichetta non trovata."}), 404

    try:
        _print_label_png_to_windows_printer(file_path)
    except Exception as exc:
        current_app.logger.exception("Errore stampa etichetta %s", filename)
        return (
            jsonify(
                {
                    "ok": False,
                    "error": f"Errore durante la stampa dell'etichetta: {exc}",
                }
            ),
            500,
        )

    return jsonify(
        {
            "ok": True,
            "message": "Etichetta inviata in stampa.",
            "filename": filename,
        }
    )


@main_bp.get("/api/etichette/ricerca")
@operator_perm_required("home")
def api_ricerca_etichette():
    cod_art = _norm_text(request.args.get("cod_art"))
    lotto = _norm_text(request.args.get("lotto"))

    if not cod_art and not lotto:
        return (
            jsonify(
                {
                    "ok": False,
                    "error": "Inserire almeno il codice articolo oppure il lotto.",
                }
            ),
            400,
        )

    q = LottiGeneratiLog.query

    if cod_art:
        q = q.filter(func.lower(LottiGeneratiLog.CodArt).like(f"%{cod_art.lower()}%"))

    if lotto:
        q = q.filter(
            func.lower(LottiGeneratiLog.RifLottoAlfa).like(f"%{lotto.lower()}%")
        )

    rows = q.order_by(LottiGeneratiLog.log_id.desc()).limit(100).all()

    codici = {_norm_text(row.CodArt) for row in rows if _norm_text(row.CodArt)}
    descrizioni_by_codart = {}
    associazioni_by_codart = {}
    if codici:
        associazioni_by_codart = {
            row.codice_produzione: row
            for row in AssociazioneEtichettaProduzione.query.filter(
                AssociazioneEtichettaProduzione.codice_produzione.in_(codici),
                AssociazioneEtichettaProduzione.modello == AssociazioneEtichettaProduzione.MODELLO_MOCA_COMPONENTE,
            ).all()
        }
        for articolo in GiacenzaMateriale.query.filter(
            GiacenzaMateriale.CodArt.in_(sorted(codici))
        ).all():
            codice = _norm_text(articolo.CodArt)
            if codice and codice not in descrizioni_by_codart:
                descrizioni_by_codart[codice] = _norm_text(articolo.DesArt)

    operation_group_ids = {
        row.OperationGroupId for row in rows if _norm_text(row.OperationGroupId)
    }

    descrizioni_by_operation = {}

    if operation_group_ids:
        log_rows = (
            InputOdpLog.query.filter(
                InputOdpLog.OperationGroupId.in_(sorted(operation_group_ids))
            )
            .order_by(InputOdpLog.log_id.desc())
            .all()
        )

        for log_row in log_rows:
            op_id = _norm_text(log_row.OperationGroupId)
            if op_id and op_id not in descrizioni_by_operation:
                descrizioni_by_operation[op_id] = _norm_text(log_row.DesArt)

    items = []

    for row in rows:
        codice = _norm_text(row.CodArt)
        associazione = associazioni_by_codart.get(codice)
        items.append(
            {
                "log_id": row.log_id,
                "closed_at": _norm_text(row.ClosedAt or row.logged_at),
                "cod_art": codice,
                "descrizione": descrizioni_by_codart.get(
                    codice,
                    descrizioni_by_operation.get(
                        _norm_text(row.OperationGroupId),
                        "",
                    ),
                ),
                "lotto": _norm_text(row.RifLottoAlfa),
                "quantita": _norm_text(row.Quantita),
                "modello_etichetta": associazione.modello if associazione else "standard",
                **(_dati_stampa_moca(row, associazione) if associazione else {"unitaria": False, "copie": 1}),
                "filename": "",
                "label_url": url_for(
                    "main.etichetta_lotto_png",
                    log_id=row.log_id,
                    tab_session=active_token(),
                ),
                "file_exists": True,
            }
        )

    response = jsonify(ok=True, items=items)
    response.cache_control.no_store = True
    return response
