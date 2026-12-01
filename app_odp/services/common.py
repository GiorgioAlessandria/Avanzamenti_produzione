from hashlib import blake2s

from sqlalchemy import func

from app_odp.models import db, InputOdpLog, OdpPianificazione, OdpRuntimeLog, User


def _last_log_token() -> str:
    runtime_max = db.session.query(func.max(OdpRuntimeLog.log_id)).scalar() or 0
    input_max = db.session.query(func.max(InputOdpLog.log_id)).scalar() or 0
    assegnazioni = OdpPianificazione.query.with_entities(
        OdpPianificazione.IdDocumento, OdpPianificazione.IdRiga,
        OdpPianificazione.Fase, OdpPianificazione.operatore_id,
    ).join(User, User.id == OdpPianificazione.operatore_id).filter(User.active.is_(True)).order_by(
        OdpPianificazione.IdDocumento, OdpPianificazione.IdRiga, OdpPianificazione.Fase,
    ).all()
    token = blake2s(repr(assegnazioni).encode(), digest_size=12).hexdigest()
    return f"{input_max}:{runtime_max}:{token}"
