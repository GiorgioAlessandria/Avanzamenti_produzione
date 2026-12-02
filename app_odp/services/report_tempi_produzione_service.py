import json
from decimal import Decimal, InvalidOperation
from io import BytesIO

from openpyxl import Workbook
from openpyxl.styles import Alignment
from openpyxl.utils import get_column_letter
from sqlalchemy import func, select

from app_odp.models import InputOdpLog, OdpRuntimeLog, db
from app_odp.phase_labels import phase_code
from app_odp.services.order_helpers import _norm_text
from app_odp.services.ordini_gruppi_service import ROLE_MASKED


TIME_COLUMNS = (
    ("misurate", "Ore misurate o attribuite"),
    ("manuali", "Ore inserite manualmente"),
    ("mascherate", "Ore teoriche mascherate"),
)
QUANTITY_COLUMNS = (
    ("quantita_conforme", "Quantità conforme"),
    ("quantita_non_conforme", "Quantità non conforme"),
    ("quantita_prodotta", "Quantità prodotta (totale)"),
)
PHASE_COLUMNS = (
    ("documento", "ID documento"),
    ("id_riga", "ID riga"),
    ("id_fase", "ID fase"),
    ("fase", "Fase"),
)
ARTICLE_COLUMNS = (
    ("codice", "Codice articolo"),
    ("descrizione", "Descrizione articolo"),
)
PHASE_SUMMARY_COLUMNS = PHASE_COLUMNS + ARTICLE_COLUMNS + (
    ("avanzamenti", "Avanzamenti"),
) + QUANTITY_COLUMNS + TIME_COLUMNS
ADVANCE_COLUMNS = PHASE_COLUMNS + (
    ("id_avanzamento", "ID avanzamento"),
    ("riga", "Riga ordine"),
) + ARTICLE_COLUMNS + (
    ("data", "Data e ora"),
    ("chiusura", "Tipo di chiusura"),
) + QUANTITY_COLUMNS + TIME_COLUMNS


def _nonnegative_decimal(value):
    try:
        number = Decimal(str(value).strip().replace(",", "."))
    except InvalidOperation:
        return None
    return number if number.is_finite() and number >= 0 else None


def _phase_sort_key(code):
    return (0, int(code)) if phase_code(code) is not None else (1, code.casefold())


def load_report_tempi_produzione(start_date, end_exclusive, phase_labels):
    closure = InputOdpLog
    runtime = OdpRuntimeLog
    runtime_id = (
        select(runtime.log_id)
        .where(
            runtime.OperationGroupId == closure.OperationGroupId,
            runtime.IdDocumento == closure.IdDocumento,
            runtime.IdRiga == closure.IdRiga,
            runtime.EventAt == closure.ClosedAt,
            runtime.Topic.like("fase_consuntivata%"),
        )
        .order_by(runtime.log_id.desc())
        .limit(1)
        .correlate(closure)
        .scalar_subquery()
    )
    # ClosedAt è un timestamp ISO salvato con l'orario locale di Roma.
    query = (
        select(
            closure.log_id,
            closure.RifRegistraz,
            closure.IdDocumento,
            closure.IdRiga,
            closure.CodArt,
            closure.DesArt,
            closure.ClosedAt,
            closure.FaseConsuntivata,
            closure.ChiusuraParziale,
            closure.GestioneMatricola,
            closure.QuantitaConforme,
            closure.QuantitaNonConforme,
            closure.TempoFunzionamentoFinale,
            runtime.PayloadJson,
            runtime.NumProgrRiga,
        )
        .select_from(closure)
        .outerjoin(runtime, runtime.log_id == runtime_id)
        .where(
            closure.ClosedAt >= start_date.isoformat(),
            closure.ClosedAt < end_exclusive.isoformat(),
            func.trim(closure.FaseConsuntivata) != "",
        )
        .order_by(closure.ClosedAt.desc(), closure.log_id.desc())
    )
    orders = {}
    phases = {}
    for row in db.session.execute(query):
        try:
            payload = json.loads(row.PayloadJson or "{}")
        except ValueError:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}

        measured = _nonnegative_decimal(row.TempoFunzionamentoFinale)
        masked = _norm_text(payload.get("member_role")).upper() == ROLE_MASKED
        manual = None
        if payload.get("tempo_avanzamento_forzato") is True:
            manual = _nonnegative_decimal(payload.get("tempo_avanzamento_ore"))
            if manual is None:
                minutes = _nonnegative_decimal(payload.get("tempo_avanzamento_minuti"))
                if minutes is not None:
                    manual = minutes / 60
        partial = _norm_text(row.ChiusuraParziale).lower() in {"true", "1"}
        if partial and _norm_text(row.GestioneMatricola).lower() == "si":
            # Le parziali macchina avanzano i componenti senza produrre la macchina finita.
            conforming = nonconforming = Decimal(0)
        else:
            conforming = _nonnegative_decimal(row.QuantitaConforme)
            nonconforming = _nonnegative_decimal(row.QuantitaNonConforme)
        produced = conforming + nonconforming if conforming is not None and nonconforming is not None else None

        raw_phase = _norm_text(row.FaseConsuntivata)
        phase = phase_code(raw_phase) or raw_phase
        if phase not in phases:
            label = phase_labels.get(phase)
            phases[phase] = f"Fase {phase} – {label}" if label else f"Fase {phase}"
        code = _norm_text(row.CodArt)
        description = _norm_text(row.DesArt)
        order = orders.setdefault(row.IdDocumento, {
            "ordine": "", "documento": row.IdDocumento, "righe_articolo": {},
            "dettaglio": [], "ore_per_fase": {},
        })
        if not order["ordine"]:
            order["ordine"] = _norm_text(row.RifRegistraz)
        line_key = (row.IdRiga, code)
        if not order["righe_articolo"].get(line_key):
            order["righe_articolo"][line_key] = description
        order["dettaglio"].append({
            "documento": row.IdDocumento,
            "id_riga": row.IdRiga,
            "id_fase": phase,
            "id_avanzamento": row.log_id,
            "riga": _norm_text(row.NumProgrRiga) or row.IdRiga,
            "codice": code,
            "descrizione": description,
            "data": row.ClosedAt,
            "fase": phases[phase],
            "chiusura": "Parziale" if partial else "Finale",
            "quantita_conforme": conforming,
            "quantita_non_conforme": nonconforming,
            "quantita_prodotta": produced,
            "misurate": None if masked else measured,
            "manuali": manual,
            "mascherate": measured if masked else None,
        })
        if not masked and measured is not None:
            hours_by_phase = order["ore_per_fase"]
            hours_by_phase[phase] = hours_by_phase.get(phase, Decimal(0)) + measured

    for order in orders.values():
        order["ordine"] = order["ordine"] or order["documento"]
        order["dettaglio"].sort(key=lambda event: _phase_sort_key(event["id_fase"]))
        order["avanzamenti"] = len(order["dettaglio"])
    return {
        "ordini": list(orders.values()),
        "fasi": [(code, phases[code]) for code in sorted(phases, key=_phase_sort_key)],
    }


def export_report_tempi_produzione(report):
    workbook = Workbook()
    phases_sheet = workbook.active
    phases_sheet.title = "Riepilogo per riga e fase"
    advances_sheet = workbook.create_sheet("Dettaglio avanzamenti")
    phases_headers = ["Ordine di produzione", *(label for _, label in PHASE_SUMMARY_COLUMNS)]
    advances_headers = ["Ordine di produzione", *(label for _, label in ADVANCE_COLUMNS)]
    phases_sheet.append(phases_headers)
    advances_sheet.append(advances_headers)

    for order in report["ordini"]:
        phases = {}
        for advance in order["dettaglio"]:
            advances_sheet.append([order["ordine"], *(advance[field] for field, _ in ADVANCE_COLUMNS)])
            key = (advance["id_riga"], advance["id_fase"])
            if key not in phases:
                phases[key] = {
                    **{field: advance[field] for field, _ in PHASE_COLUMNS + ARTICLE_COLUMNS},
                    "avanzamenti": 0,
                    **{field: Decimal(0) for field, _ in QUANTITY_COLUMNS},
                    **{field: None for field, _ in TIME_COLUMNS},
                }
            phase = phases[key]
            phase["avanzamenti"] += 1
            for field, _ in QUANTITY_COLUMNS:
                if phase[field] is None or advance[field] is None:
                    phase[field] = None
                else:
                    phase[field] += advance[field]
            for field, _ in TIME_COLUMNS:
                if advance[field] is not None:
                    phase[field] = (phase[field] or Decimal(0)) + advance[field]

        for phase in phases.values():
            phases_sheet.append([order["ordine"], *(phase[field] for field, _ in PHASE_SUMMARY_COLUMNS)])

    for sheet, headers in ((phases_sheet, phases_headers), (advances_sheet, advances_headers)):
        for row in sheet.iter_rows(min_row=2):
            for cell in row:
                if isinstance(cell.value, str):
                    cell.data_type = "s"
                    if "\n" in cell.value:
                        cell.alignment = Alignment(wrap_text=True, vertical="top")
                elif isinstance(cell.value, Decimal):
                    cell.number_format = "0.0000"
        sheet.freeze_panes = "C2"
        sheet.auto_filter.ref = sheet.dimensions
        for index, label in enumerate(headers, 1):
            sheet.column_dimensions[get_column_letter(index)].width = max(len(label) + 3, 28)
    output = BytesIO()
    workbook.save(output)
    output.seek(0)
    return output
