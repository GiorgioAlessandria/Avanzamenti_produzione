from sqlalchemy import func
from sqlalchemy.orm import selectinload

from app_odp.models import InputOdp, InputOdpRuntime, OdpPianificazione, User


def _base_odp_query():
    return InputOdp.query.options(
        selectinload(InputOdp.runtime_row),
    )


def _filter_ordini_assegnati(query, operatore_id):
    fase_runtime = (
        InputOdpRuntime.query.with_entities(InputOdpRuntime.FaseAttiva)
        .filter(
            InputOdpRuntime.IdDocumento == InputOdp.IdDocumento,
            InputOdpRuntime.IdRiga == InputOdp.IdRiga,
        )
        .correlate(InputOdp)
        .scalar_subquery()
    )
    assegnato_ad_altri = OdpPianificazione.query.join(
        User, User.id == OdpPianificazione.operatore_id,
    ).filter(
        OdpPianificazione.IdDocumento == InputOdp.IdDocumento,
        OdpPianificazione.IdRiga == InputOdp.IdRiga,
        OdpPianificazione.Fase == func.coalesce(func.nullif(func.trim(fase_runtime), ""), "1"),
        OdpPianificazione.operatore_id.is_not(None),
        OdpPianificazione.operatore_id != operatore_id,
        User.active.is_(True),
    ).correlate(InputOdp).exists()
    return query.filter(~assegnato_ad_altri)
