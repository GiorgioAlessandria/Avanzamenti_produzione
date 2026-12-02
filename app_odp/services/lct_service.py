"""Adattamento della home LCT: nessuna modifica a runtime, gruppi o export."""
from collections import defaultdict
from datetime import date

from app_odp.models import db
from app_odp.services.order_helpers import _fase_to_int, _norm_text
from app_odp.services import serbatoi_service as serbatoi


def uses_lct_home(policy, config):
    return (
        config is not None
        and config.renderer == "standard"
        and any(_norm_text(role.name).lower() == "operatore_officina_lct"
                for role in getattr(policy, "direct_assigned_roles", ()))
        and policy.can("home_lct_multifase")
    )


def lct_home_rows(rows):
    """Mostra ogni ordine LCT con la propria identità, anche se il tempo è condiviso."""
    result = []
    for row in rows:
        if getattr(row, "IsWorkGroup", False):
            mascherati = {
                (item["id_documento"], item["id_riga"]): item["tempo_ciclo_teorico_minuti"]
                for item in row.DettaglioGruppoVisuale if item["ruolo"] == "MASKED"
            }
            for ordine in row.WorkGroupOrdini:
                key = (ordine.IdDocumento, ordine.IdRiga)
                ordine.LctMascherato = key in mascherati
                ordine.LctTempoCicloMinuti = mascherati.get(key)
                result.append(ordine)
        else:
            row.LctMascherato = False
            result.append(row)
    return result


def lct_sections(orders):
    sections = {"fresa_da_eseguire": [], "fresa_in_corso": [],
                "buratto_da_eseguire": [], "buratto_in_corso": []}
    for order in orders:
        phase = _fase_to_int(order.FaseAttiva)
        if phase not in (1, 2) or order.StatoOrdine == "Chiusa":
            continue
        kind = "fresa" if phase == 1 else "buratto"
        state = "da_eseguire" if order.StatoOrdine == "Pianificata" else "in_corso"
        sections[f"{kind}_{state}"].append(order)
    return sections


def consegne_lct():
    destinazioni = db.session.query(
        serbatoi.Impegno.produzione_id.label("produzione_id"),
        serbatoi.Impegno.cliente_id.label("cliente_id"),
    ).filter(
        serbatoi.Impegno.quantita > serbatoi.Impegno.realizzata,
    ).union(
        db.session.query(serbatoi.Lotto.produzione_id, serbatoi.Lotto.cliente_id).filter(
            serbatoi.Lotto.tipo == "Materiale", serbatoi.Lotto.quantita > 0,
            serbatoi.Lotto.stato.not_in(("Spedito", "Scarto", "Consumato")),
        )
    ).subquery()
    rows = db.session.query(serbatoi.Produzione.id_documento, serbatoi.Produzione.id_riga, serbatoi.Cliente.consegna).join(
        destinazioni, destinazioni.c.produzione_id == serbatoi.Produzione.id,
    ).join(serbatoi.Cliente, serbatoi.Cliente.id == destinazioni.c.cliente_id).filter(
        serbatoi.Cliente.archiviato.is_(False),
    )
    consegne = defaultdict(set)
    for documento, riga, consegna in rows:
        data = serbatoi.data_consegna_cliente(consegna)
        if data:
            consegne[(documento, riga)].add(data)
    return {key: min(date_cliente) for key, date_cliente in consegne.items()}


def lct_home_sections(orders, consegne):
    sections = lct_sections(orders)
    for rows in sections.values():
        for order in rows:
            order.LctConsegna = consegne.get((order.IdDocumento, order.IdRiga))
        rows.sort(key=lambda order: order.LctConsegna or date.max)
    return sections


def lct_fresa_busy(orders, username):
    return any(_fase_to_int(o.FaseAttiva) == 1 and o.StatoOrdine == "Attivo"
               and o.runtime_row and o.runtime_row.Utente_operazione == username for o in orders)
