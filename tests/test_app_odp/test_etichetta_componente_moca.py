from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from flask import Flask, get_flashed_messages, render_template, session, url_for
from PIL import Image, ImageOps
from sqlalchemy.schema import CreateTable
from werkzeug.exceptions import BadRequest, Forbidden

from app_odp.app import _ensure_etichette_produzione_schema
from app_odp.gen_etichette import gen_etichetta_componente_moca, mm_to_px
from app_odp.models import AssociazioneEtichettaProduzione, InputOdpLog, LottiGeneratiLog, LottiUsatiLog, db
from app_odp.routes_modules import etichette, impostazioni
from app_odp.services import etichette_service


def test_etichetta_moca_ha_formato_fisico_e_simbolo_proporzionato():
    footer = {"ragione_sociale": "BERNARDI S.R.L.", "indirizzo_produzione": "Via Esempio 16, 12020 Comune (CN)"}
    image = gen_etichetta_componente_moca("COMP-012345", "LOT-261130A", 300, "", **footer)
    assert image.size == (945, 354)
    assert image.info["dpi"] == (300, 300)
    symbol = image.crop((mm_to_px(69, 300), 0, image.width, mm_to_px(16, 300)))
    left, top, right, bottom = ImageOps.invert(symbol).getbbox()
    assert bottom - top == mm_to_px(8, 300)
    assert abs((right - left) - (bottom - top)) <= 2
    for top_mm, bottom_mm in ((18, 22), (23, 28)):
        footer_line = image.crop((0, mm_to_px(top_mm, 300), image.width, mm_to_px(bottom_mm, 300)))
        assert ImageOps.invert(footer_line).getbbox() is not None
    with pytest.raises(ValueError, match="troppo lungo"):
        gen_etichetta_componente_moca("A" * 40, "LOT-1", 300, "", **footer)


def test_etichette_moca_usano_il_lotto_prodotto_e_la_sua_quantita(monkeypatch):
    app = Flask(__name__)
    app.config.update(
        SQLALCHEMY_DATABASE_URI="sqlite://",
        SQLALCHEMY_BINDS={"log": "sqlite://"},
        DPI=300,
        FONT_PATH="",
    )
    db.init_app(app)
    app.register_blueprint(etichette.main_bp)
    monkeypatch.setattr(etichette, "active_token", lambda: None)
    monkeypatch.setattr(etichette, "active_policy", lambda: SimpleNamespace(can=lambda _: True))
    renderer = MagicMock(wraps=gen_etichetta_componente_moca)
    monkeypatch.setattr(etichette, "gen_etichetta_componente_moca", renderer)
    printer = MagicMock()
    monkeypatch.setattr(etichette, "_print_label_png_to_windows_printer", printer)

    with app.test_request_context(query_string={"cod_art": "PROD-01"}):
        db.create_all(bind_key=None)
        with db.engines["log"].begin() as connection:
            for model in (InputOdpLog, LottiGeneratiLog, LottiUsatiLog):
                connection.execute(CreateTable(model.__table__))
        association = AssociazioneEtichettaProduzione(
            codice_produzione="PROD-01", _codice_componente_legacy="MATERIA-01",
            modello=AssociazioneEtichettaProduzione.MODELLO_MOCA_COMPONENTE,
            ragione_sociale="BERNARDI S.R.L.", indirizzo_produzione="Via Esempio 16",
        )
        generated = LottiGeneratiLog(
            OperationGroupId="close-1", IdDocumento="1", IdRiga="1",
            CodArt="PROD-01", RifLottoAlfa="NUOVO-01", Quantita="5",
        )
        fractional = LottiGeneratiLog(
            OperationGroupId="close-2", IdDocumento="1", IdRiga="1",
            CodArt="PROD-01", RifLottoAlfa="NUOVO-02", Quantita="0,5",
        )
        consumed = LottiUsatiLog(
            OperationGroupId="close-1", IdDocumento="1", IdRiga="1",
            CodArt="MATERIA-01", RifLottoAlfa="MATERIA-LOTTO", Quantita="99", Esito="ok",
        )
        other = LottiGeneratiLog(
            OperationGroupId="close-3", IdDocumento="2", IdRiga="1",
            CodArt="PROD-02", RifLottoAlfa="NUOVO-03", Quantita="7",
        )
        db.session.add_all([association, generated, fractional, consumed, other])
        db.session.commit()

        assert generated.log_id == consumed.log_id
        log_id, fractional_id = generated.log_id, fractional.log_id
        labels = etichette.etichette_moca_per_avanzamento(generated)
        assert [(label["codice"], label["lotto"], label["copie"], label["url"]) for label in labels] == [
            ("PROD-01", "NUOVO-01", 1, f"/etichette/log/{log_id}.png"),
        ]
        assert etichette.etichette_moca_per_avanzamento(other) == []
        assert etichette.etichette_moca_per_avanzamento(None) == []
        preview = etichette.etichetta_lotto_png.__wrapped__(log_id)
        preview.direct_passthrough = False
        assert Image.open(BytesIO(preview.data)).size == (945, 354)
        assert renderer.call_args.args[:2] == ("PROD-01", "NUOVO-01")

        search_response = etichette.api_ricerca_etichette.__wrapped__()
        assert search_response.cache_control.no_store
        assert all(
            row["modello_etichetta"] == "moca_componente" and not row["unitaria"] and row["copie"] == 1
            for row in search_response.json["items"]
        )

        association.una_per_componente = True
        db.session.commit()
        assert etichette.etichette_moca_per_avanzamento(generated)[0]["copie"] == 5
        search = etichette.api_ricerca_etichette.__wrapped__().json["items"]
        assert [(row["lotto"], row["copie"]) for row in search] == [("NUOVO-02", None), ("NUOVO-01", 5)]

    with app.test_request_context(json={"log_id": log_id, "copie": 999}):
        assert etichette.api_stampa_etichetta.__wrapped__().json["copie"] == 5
        assert renderer.call_args.args[:2] == ("PROD-01", "NUOVO-01")
    with app.test_request_context(json={"log_id": fractional_id}):
        assert etichette.api_stampa_etichetta.__wrapped__()[1] == 422
    with app.test_request_context(json={"moca_log_id": log_id}):
        assert etichette.api_stampa_etichetta.__wrapped__()[1] == 410
    assert printer.call_count == 1
    assert printer.call_args.kwargs == {"copie": 5}

    with app.test_request_context(json={"log_id": log_id}):
        etichette._associazione_moca("PROD-01").una_per_componente = False
        db.session.commit()
        assert etichette.api_stampa_etichetta.__wrapped__().json["copie"] == 1
    assert printer.call_args.kwargs == {"copie": 1}

    with app.test_request_context(query_string={"cod_art": "PROD-02"}):
        row, = etichette.api_ricerca_etichette.__wrapped__().json["items"]
        assert (row["modello_etichetta"], row["copie"]) == ("standard", 1)


def test_impostazioni_associazione_etichetta_crud(monkeypatch):
    app = Flask(__name__, template_folder=Path(impostazioni.main_bp.root_path) / "templates")
    app.jinja_env.globals["operator_url_for"] = url_for
    app.config.update(SQLALCHEMY_DATABASE_URI="sqlite://", SECRET_KEY="test", DPI=300, FONT_PATH="")
    db.init_app(app)
    app.register_blueprint(impostazioni.main_bp)
    policy = SimpleNamespace(has_direct_admin_role=True)
    monkeypatch.setattr(impostazioni, "active_policy", lambda: policy)
    monkeypatch.setattr(impostazioni, "active_token", lambda: None)
    form = {
        "modello": AssociazioneEtichettaProduzione.MODELLO_MOCA_COMPONENTE,
        "codice_produzione": "  PROD-01  ",
        "ragione_sociale": "BERNARDI S.R.L.", "indirizzo_produzione": "Via Esempio 16",
        "modalita_stampa": "totale",
    }

    def post(**fields):
        with app.test_request_context(data={**form, "azione": "salva", "csrf_token": "token", **fields}):
            session["etichette_produzione_csrf"] = "token"
            response = impostazioni.impostazioni_etichette_produzione.__wrapped__()
            assert response.status_code == 303 and response.location.endswith("#etichette-produzione")
            return get_flashed_messages(with_categories=True)[-1]

    with app.app_context():
        db.create_all(bind_key=None)
        assert post()[0] == "etichette-success"
        association = AssociazioneEtichettaProduzione.query.one()
        assert association.codice_produzione == "PROD-01"
        assert not association.una_per_componente
        assert association._codice_componente_legacy == ""
        assert post()[0] == "etichette-error"
        assert AssociazioneEtichettaProduzione.query.count() == 1
        assert post(id=association.id, modalita_stampa="invalid")[0] == "etichette-error"
        assert post(id=association.id, indirizzo_produzione="Via Esempio 18", modalita_stampa="unitaria")[0] == "etichette-success"
        assert etichette._associazione_moca("PROD-01").indirizzo_produzione == "Via Esempio 18"
        assert etichette._associazione_moca("PROD-01").una_per_componente
        with app.test_request_context():
            section = render_template(
                "partials/_impostazioni_etichette_produzione.j2",
                associazioni_etichette=[association], etichette_produzione_csrf="token",
                modelli_etichette_produzione=impostazioni.MODELLI_ETICHETTE_PRODUZIONE,
            )
            assert "MOCA componente" in section and "Via Esempio 18" in section
            assert 'action="/impostazioni/etichette-produzione"' in section
            assert 'value="rimuovi"' in section
            assert 'value="unitaria" selected' in section
            assert 'name="codice_componente"' not in section

        with pytest.raises(BadRequest):
            post(csrf_token="errato")
        policy.has_direct_admin_role = False
        with pytest.raises(Forbidden):
            post(azione="rimuovi", id=association.id)
        policy.has_direct_admin_role = True
        assert post(azione="rimuovi", id=association.id)[0] == "etichette-success"
        assert etichette._associazione_moca("PROD-01") is None


def test_migrazione_associazioni_esistenti_mantiene_la_stampa_totale():
    app = Flask(__name__)
    app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite://"
    db.init_app(app)
    with app.app_context():
        with db.engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE associazione_etichetta_produzione (id INTEGER PRIMARY KEY, codice_produzione TEXT)"
            )
            connection.exec_driver_sql(
                "INSERT INTO associazione_etichetta_produzione VALUES (1, 'PROD-01')"
            )
        _ensure_etichette_produzione_schema()
        _ensure_etichette_produzione_schema()
        with db.engine.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT codice_produzione, una_per_componente FROM associazione_etichetta_produzione"
            ).one() == ("PROD-01", 0)


def test_stampa_un_solo_documento_con_una_pagina_per_copia(monkeypatch, tmp_path):
    app = Flask(__name__)
    app.config.update(DIMENSIONI=[80, 30], DPI=300, LABEL_PRINTER_NAME="Test")
    image_path = tmp_path / "etichetta.png"
    Image.new("L", (945, 354), 255).save(image_path)
    printer = MagicMock()
    printer.GetDeviceCaps.side_effect = lambda cap: 945 if cap == etichette_service.win32con.HORZRES else 354
    monkeypatch.setattr(etichette_service, "_create_label_printer_dc", lambda *args: printer)
    dib = MagicMock()
    monkeypatch.setattr(etichette_service.ImageWin, "Dib", lambda image: dib)

    with app.app_context():
        etichette_service._print_label_png_to_windows_printer(image_path, copie=5)

    printer.StartDoc.assert_called_once_with("etichetta.png")
    printer.EndDoc.assert_called_once()
    assert printer.StartPage.call_count == printer.EndPage.call_count == dib.draw.call_count == 5
