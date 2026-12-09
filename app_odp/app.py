from flask import Flask, request, g, url_for
from flask_login import LoginManager
from .filters import register_filters
from app_odp.services.operator_identity import display_username
from app_odp.operator_session import active_user, active_policy, active_token
from app_odp.models import OdpOrarioEccezione, OdpPianificazione, db, Permissions, User
from app_odp import (
    logistica_models,
    serbatoi_models,
    manutenzioni_models,
    rifiuti_models,
    tarature_models,
    vendite_models,
)
from app_odp.auth import auth_bp, load_active_user
from app_odp.routes import main_bp
from app_odp.routes_modules import pianificazione
import tomllib
from flask_login import current_user
from app_odp.policy.policy import RbacPolicy
from pathlib import Path
from datetime import datetime
import logging
import os
from uuid import uuid4
from zoneinfo import ZoneInfo
from sqlalchemy import event, inspect, text
from sqlalchemy.engine import Engine, URL
from app_odp.production_sandbox import install_production_sandbox

CONFIG_PATH = Path("app_odp/static/config.toml")


def _apply_sqlite_pragmas(engine: Engine) -> None:
    @event.listens_for(engine, "connect")
    def _set_pragmas(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("PRAGMA busy_timeout=5000;")
            cursor.execute("PRAGMA journal_mode=WAL;")
            cursor.execute("PRAGMA foreign_keys=ON;")
        finally:
            cursor.close()


def _ensure_pianificazione_schema() -> None:
    with db.engine.begin() as connection:
        connection.execute(text("BEGIN IMMEDIATE"))
        OdpPianificazione.__table__.create(connection, checkfirst=True)
        OdpOrarioEccezione.__table__.create(connection, checkfirst=True)
        columns = {column["name"] for column in inspect(connection).get_columns("odp_pianificazione")}
        if "operatore_id" not in columns:
            connection.execute(text(
                "ALTER TABLE odp_pianificazione ADD COLUMN "
                "operatore_id INTEGER REFERENCES users(id) ON DELETE SET NULL"
            ))
        if "minuto_inizio" not in columns:
            connection.execute(text("ALTER TABLE odp_pianificazione ADD COLUMN minuto_inizio INTEGER"))


def _ensure_priorita_schema() -> None:
    """Migra la vecchia coda a fasce 1/2/3 nella sequenza univoca 1..N."""
    connection = db.engine.raw_connection()
    cursor = connection.cursor()
    try:
        table_row = cursor.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'odp_priorita'"
        ).fetchone()
        table_sql = table_row[0] if table_row else ""
        if (
            "Priorita IN (1, 2, 3)" not in table_sql
            and "uq_odp_priorita_operatore_numero" in table_sql
        ):
            return

        rows = cursor.execute(
            """
            SELECT id, operatore_id, IdDocumento, IdRiga, Fase,
                   Priorita, Posizione, created_at, updated_at, updated_by
            FROM odp_priorita
            ORDER BY operatore_id, Priorita, Posizione, id
            """
        ).fetchall()

        cursor.execute("PRAGMA foreign_keys=OFF")
        cursor.execute("BEGIN IMMEDIATE")
        cursor.execute("DROP TABLE IF EXISTS odp_priorita_migration")
        cursor.execute(
            """
            CREATE TABLE odp_priorita_migration (
                id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
                operatore_id INTEGER NOT NULL,
                IdDocumento TEXT NOT NULL,
                IdRiga TEXT NOT NULL,
                Fase TEXT NOT NULL,
                Priorita INTEGER NOT NULL,
                Posizione INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                updated_by TEXT,
                CONSTRAINT uq_odp_priorita_operatore_ordine_fase
                    UNIQUE (operatore_id, IdDocumento, IdRiga, Fase),
                CONSTRAINT uq_odp_priorita_operatore_numero
                    UNIQUE (operatore_id, Priorita),
                CONSTRAINT ck_odp_priorita_valore CHECK (Priorita >= 1),
                CONSTRAINT ck_odp_priorita_posizione CHECK (Posizione >= 0),
                FOREIGN KEY(operatore_id) REFERENCES users (id) ON DELETE CASCADE
            )
            """
        )

        last_operatore = None
        posizione = 0
        for row in rows:
            if row[1] != last_operatore:
                last_operatore = row[1]
                posizione = 0
            posizione += 1
            cursor.execute(
                """
                INSERT INTO odp_priorita_migration (
                    id, operatore_id, IdDocumento, IdRiga, Fase,
                    Priorita, Posizione, created_at, updated_at, updated_by
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (*row[:5], posizione, posizione, *row[7:]),
            )

        cursor.execute("DROP TABLE odp_priorita")
        cursor.execute("ALTER TABLE odp_priorita_migration RENAME TO odp_priorita")
        for column in ("operatore_id", "IdDocumento", "IdRiga", "Fase", "Priorita"):
            cursor.execute(
                f"CREATE INDEX ix_odp_priorita_{column} ON odp_priorita ({column})"
            )
        violations = cursor.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                "Migrazione priorità interrotta: riferimenti operatore non validi."
            )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()
        connection.close()


def _ensure_rifiuti_schema() -> None:
    engine = db.engines["rifiuti"]
    connection = engine.raw_connection()
    cursor = connection.cursor()
    try:
        indexes = cursor.execute("PRAGMA index_list('rifiuti_cer')").fetchall()
        unique_columns = set()
        for index in indexes:
            if not index[2]:
                continue
            index_name = str(index[1]).replace('"', '""')
            columns = cursor.execute(f'PRAGMA index_info("{index_name}")').fetchall()
            unique_columns.add(tuple(column[2] for column in columns))

        if ("codice",) not in unique_columns:
            return

        cursor.execute("PRAGMA foreign_keys=OFF")
        cursor.execute("BEGIN IMMEDIATE")
        cursor.execute("DROP TABLE IF EXISTS rifiuti_cer_migration")
        cursor.execute(
            """
            CREATE TABLE rifiuti_cer_migration (
                id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
                codice TEXT NOT NULL,
                descrizione TEXT NOT NULL,
                attivo BOOLEAN NOT NULL DEFAULT 1,
                creato_il TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                aggiornato_il TEXT,
                CONSTRAINT uq_rifiuti_cer_codice_descrizione
                    UNIQUE (codice, descrizione)
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO rifiuti_cer_migration (
                id, codice, descrizione, attivo, creato_il, aggiornato_il
            )
            SELECT id, codice, descrizione, attivo, creato_il, aggiornato_il
            FROM rifiuti_cer
            """
        )
        cursor.execute("DROP TABLE rifiuti_cer")
        cursor.execute("ALTER TABLE rifiuti_cer_migration RENAME TO rifiuti_cer")
        cursor.execute("CREATE INDEX ix_rifiuti_cer_codice ON rifiuti_cer (codice)")
        cursor.execute("CREATE INDEX ix_rifiuti_cer_attivo ON rifiuti_cer (attivo)")
        violations = cursor.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError("Migrazione CER interrotta: riferimenti non validi.")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()
        connection.close()


def _ensure_manutenzioni_schema() -> None:
    engine = db.engines["manutenzioni"]
    columns = {
        column["name"]
        for column in inspect(engine).get_columns("manutenzioni_ricorrenti")
    }

    if "archiviata" not in columns:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "ALTER TABLE manutenzioni_ricorrenti "
                "ADD COLUMN archiviata BOOLEAN NOT NULL DEFAULT 0"
            )

    straordinarie_columns = {
        column["name"]
        for column in inspect(engine).get_columns("manutenzioni_straordinarie")
    }

    with engine.begin() as connection:
        if "evento_manutenzione_id" not in straordinarie_columns:
            connection.exec_driver_sql(
                "ALTER TABLE manutenzioni_straordinarie "
                "ADD COLUMN evento_manutenzione_id INTEGER "
                "REFERENCES eventi_manutenzione(id) ON DELETE SET NULL"
            )

        connection.exec_driver_sql(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            "uq_manutenzioni_straordinarie_evento "
            "ON manutenzioni_straordinarie (evento_manutenzione_id) "
            "WHERE evento_manutenzione_id IS NOT NULL"
        )

    strumenti_columns = {
        column["name"] for column in inspect(engine).get_columns("strumenti_misura")
    }
    if "costruttore" not in strumenti_columns:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "ALTER TABLE strumenti_misura ADD COLUMN costruttore TEXT"
            )
    if "solo_verifica_interna" not in strumenti_columns:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "ALTER TABLE strumenti_misura ADD COLUMN "
                "solo_verifica_interna BOOLEAN NOT NULL DEFAULT 0"
            )

    tipologie_columns = {
        column["name"] for column in inspect(engine).get_columns("tipologie_strumento")
    }
    if "taratura_esterna_attiva" not in tipologie_columns:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "ALTER TABLE tipologie_strumento ADD COLUMN "
                "taratura_esterna_attiva BOOLEAN NOT NULL DEFAULT 1"
            )

    eventi_taratura_columns = {
        column["name"] for column in inspect(engine).get_columns("eventi_taratura")
    }
    with engine.begin() as connection:
        if "certificato_nome" not in eventi_taratura_columns:
            connection.exec_driver_sql(
                "ALTER TABLE eventi_taratura ADD COLUMN certificato_nome TEXT"
            )
        if "certificato_file" not in eventi_taratura_columns:
            connection.exec_driver_sql(
                "ALTER TABLE eventi_taratura ADD COLUMN certificato_file TEXT"
            )


def _ensure_logistica_schema() -> None:
    engine = db.engines.get("logistica")
    if engine is None:
        return

    tables = set(inspect(engine).get_table_names())
    additions = []
    if "packing_lists" in tables:
        columns = {
            column["name"] for column in inspect(engine).get_columns("packing_lists")
        }
        for name, column_type in (
            ("delivery_nome", "VARCHAR(160)"),
            ("delivery_indirizzo", "VARCHAR(300)"),
            ("delivery_provincia", "VARCHAR(100)"),
            ("delivery_paese", "VARCHAR(100)"),
            ("dimensions", "VARCHAR(500)"),
        ):
            if name not in columns:
                additions.append(
                    f"ALTER TABLE packing_lists ADD COLUMN {name} {column_type}"
                )

    if "movimenti" in tables:
        columns = {
            column["name"] for column in inspect(engine).get_columns("movimenti")
        }
        if "spedizione_macchine" not in columns:
            additions.append(
                "ALTER TABLE movimenti ADD COLUMN "
                "spedizione_macchine BOOLEAN NOT NULL DEFAULT 0"
            )

    if "movimenti_macchine" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("movimenti_macchine")
        }
        if "sensori_antiribaltamento" not in columns:
            additions.append(
                "ALTER TABLE movimenti_macchine ADD COLUMN "
                "sensori_antiribaltamento VARCHAR(1000)"
            )

    if "packing_list_righe" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("packing_list_righe")
        }
        if "numero_seriale" not in columns:
            additions.append(
                "ALTER TABLE packing_list_righe ADD COLUMN numero_seriale VARCHAR(200)"
            )

    if additions:
        with engine.begin() as connection:
            for statement in additions:
                connection.exec_driver_sql(statement)


def _ensure_order_log_schema() -> None:
    engine = db.engines["log"]
    with engine.begin() as connection:
        schema = inspect(connection)
        for table in ("input_odp_log", "odp_runtime_log", "lotti_usati_log", "lotti_generati_log"):
            if "ActorPublicId" not in {column["name"] for column in schema.get_columns(table)}:
                connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN ActorPublicId TEXT")


def _ensure_etichette_produzione_schema() -> None:
    with db.engine.begin() as connection:
        connection.exec_driver_sql("BEGIN IMMEDIATE")
        table = "associazione_etichetta_produzione"
        if "una_per_componente" not in {column["name"] for column in inspect(connection).get_columns(table)}:
            connection.exec_driver_sql(
                f"ALTER TABLE {table} ADD COLUMN una_per_componente BOOLEAN NOT NULL DEFAULT 0"
            )


def _ensure_acquisti_schema() -> None:
    engine = db.engines.get("acq")
    if engine is None:
        return

    table = "acq_ordini_fornitore_meta"
    if table not in inspect(engine).get_table_names():
        return

    columns = {column["name"] for column in inspect(engine).get_columns(table)}
    if "NumeroSolleciti" not in columns:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                f"ALTER TABLE {table} "
                "ADD COLUMN NumeroSolleciti INTEGER NOT NULL DEFAULT 0"
            )
            connection.exec_driver_sql(
                f"UPDATE {table} SET NumeroSolleciti = 1 WHERE Sollecitato = 1"
            )


def _ensure_serbatoi_schema() -> None:
    with db.engine.begin() as connection:
        connection.exec_driver_sql("BEGIN IMMEDIATE")
        columns = {column["name"] for column in inspect(connection).get_columns("serbatoi_lotti")}
        if "residuo_barra_mm" not in columns:
            connection.exec_driver_sql("ALTER TABLE serbatoi_lotti ADD COLUMN residuo_barra_mm INTEGER")
        for table, column, definition in (
            ("serbatoi_articoli", "codice_cliente", "VARCHAR(120) NOT NULL DEFAULT ''"),
            ("serbatoi_clienti_ordini", "archiviato", "BOOLEAN NOT NULL DEFAULT 0"),
            ("serbatoi_produzioni", "avviso_sgancio", "TEXT NOT NULL DEFAULT ''"),
        ):
            if column not in {c["name"] for c in inspect(connection).get_columns(table)}:
                connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _ensure_vendite_schema() -> None:
    engine = db.engine
    tables = set(inspect(engine).get_table_names())
    if "vendite_macchine_stock" in tables:
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP TABLE vendite_macchine_stock")
        tables.remove("vendite_macchine_stock")

    additions = []
    added_confirmation = False
    added_row_available_date = False
    order_has_available_date = False

    if "vendite_opzioni_macchina" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_opzioni_macchina")
        }
        if "nota" not in columns:
            additions.append(
                "ALTER TABLE vendite_opzioni_macchina ADD COLUMN nota VARCHAR(1000)"
            )

    if "vendite_clienti_geocodifica" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_clienti_geocodifica")
        }
        if "precisione" not in columns:
            additions.append(
                "ALTER TABLE vendite_clienti_geocodifica "
                "ADD COLUMN precisione VARCHAR(20)"
            )

    if "vendite_imballi_macchina" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_imballi_macchina")
        }
        if "sensori_antiribaltamento" not in columns:
            additions.append(
                "ALTER TABLE vendite_imballi_macchina ADD COLUMN "
                "sensori_antiribaltamento VARCHAR(1000)"
            )

    if "vendite_ordini_cliente" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_ordini_cliente")
        }
        if "confermato_il" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente ADD COLUMN confermato_il TEXT"
            )
            added_confirmation = True
        if "confermato_da_nome" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente "
                "ADD COLUMN confermato_da_nome VARCHAR(120)"
            )
        if "riferimento_interno" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente "
                "ADD COLUMN riferimento_interno VARCHAR(20) "
                "NOT NULL DEFAULT 'ITALIA'"
            )
        if "data_spedizione" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente ADD COLUMN data_spedizione DATE"
            )
        if "gestionale_cod_cliente" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente "
                "ADD COLUMN gestionale_cod_cliente VARCHAR(120)"
            )
        order_has_available_date = "data_disponibile" in columns

    if "vendite_ordini_cliente_righe" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_ordini_cliente_righe")
        }
        if "revisioni_lettura" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN revisioni_lettura JSON NOT NULL "
                "DEFAULT '{\"utente_produzione\": 1}'"
            )
        if "assegnazione_automatica" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN assegnazione_automatica BOOLEAN NOT NULL DEFAULT 0"
            )
        if "note_produzione" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN note_produzione VARCHAR(1000)"
            )
        if "note_commerciali" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN note_commerciali VARCHAR(1000)"
            )
        if "note_per_produzione" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN note_per_produzione VARCHAR(1000)"
            )
        if "note_spedizione" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN note_spedizione VARCHAR(1000)"
            )
        if "campi_modificati" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN campi_modificati JSON NOT NULL DEFAULT '[]'"
            )
        if "data_disponibile" not in columns:
            additions.append(
                "ALTER TABLE vendite_ordini_cliente_righe "
                "ADD COLUMN data_disponibile DATE"
            )
            added_row_available_date = True
        for name, column_type in (
            ("gestionale_id_documento", "TEXT"),
            ("gestionale_id_riga", "TEXT"),
            ("gestionale_unita", "INTEGER"),
        ):
            if name not in columns:
                additions.append(
                    "ALTER TABLE vendite_ordini_cliente_righe "
                    f"ADD COLUMN {name} {column_type}"
                )

    if "vendite_spedizioni_confermate" in tables:
        columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_spedizioni_confermate")
        }
        if "riferimento_interno" not in columns:
            additions.append(
                "ALTER TABLE vendite_spedizioni_confermate "
                "ADD COLUMN riferimento_interno VARCHAR(20) "
                "NOT NULL DEFAULT 'ITALIA'"
            )
        if "data_spedizione" not in columns:
            additions.append(
                "ALTER TABLE vendite_spedizioni_confermate "
                "ADD COLUMN data_spedizione DATE"
            )
        if "data_disponibile" not in columns:
            additions.append(
                "ALTER TABLE vendite_spedizioni_confermate "
                "ADD COLUMN data_disponibile DATE"
            )

    if additions:
        with engine.begin() as connection:
            for statement in additions:
                connection.exec_driver_sql(statement)
            if added_confirmation:
                connection.exec_driver_sql(
                    "UPDATE vendite_ordini_cliente "
                    "SET confermato_il = creato_il, "
                    "confermato_da_nome = 'Migrazione iniziale'"
                )
            if added_row_available_date:
                connection.exec_driver_sql(
                    "UPDATE vendite_ordini_cliente_righe "
                    "SET data_disponibile = "
                    + (
                        "COALESCE((SELECT ordine.data_disponibile "
                        "FROM vendite_ordini_cliente AS ordine "
                        "WHERE ordine.id = "
                        "vendite_ordini_cliente_righe.ordine_cliente_id), "
                        "data_consegna)"
                        if order_has_available_date
                        else "data_consegna"
                    )
                )
            connection.exec_driver_sql(
                "UPDATE vendite_ordini_cliente "
                "SET data_spedizione = ("
                "SELECT MIN(data_consegna) "
                "FROM vendite_ordini_cliente_righe "
                "WHERE ordine_cliente_id = vendite_ordini_cliente.id"
                ") WHERE data_spedizione IS NULL"
            )
            if added_row_available_date:
                connection.exec_driver_sql(
                    "UPDATE vendite_ordini_cliente_righe "
                    "SET data_consegna = COALESCE(("
                    "SELECT ordine.data_spedizione "
                    "FROM vendite_ordini_cliente AS ordine "
                    "WHERE ordine.id = "
                    "vendite_ordini_cliente_righe.ordine_cliente_id"
                    "), data_consegna)"
                )
            if "vendite_spedizioni_confermate" in tables:
                connection.exec_driver_sql(
                    "UPDATE vendite_spedizioni_confermate "
                    "SET data_spedizione = ("
                    "SELECT ordine.data_spedizione "
                    "FROM vendite_ordini_cliente_righe AS riga "
                    "JOIN vendite_ordini_cliente AS ordine "
                    "ON ordine.id = riga.ordine_cliente_id "
                    "WHERE riga.id = "
                    "vendite_spedizioni_confermate.ordine_cliente_riga_id"
                    ") WHERE data_spedizione IS NULL"
                )
                if added_row_available_date:
                    connection.exec_driver_sql(
                        "UPDATE vendite_spedizioni_confermate "
                        "SET data_disponibile = COALESCE(data_disponibile, data_consegna), "
                        "data_consegna = COALESCE(data_spedizione, data_consegna)"
                    )

    # Conserva i sensori già registrati dalla versione che li memorizzava
    # insieme alla conferma di imballo.
    tables = set(inspect(engine).get_table_names())
    if {
        "vendite_imballi_macchina",
        "vendite_sensori_macchina",
    }.issubset(tables):
        packaging_columns = {
            column["name"]
            for column in inspect(engine).get_columns("vendite_imballi_macchina")
        }
        if "sensori_antiribaltamento" in packaging_columns:
            with engine.begin() as connection:
                connection.exec_driver_sql(
                    "INSERT OR IGNORE INTO vendite_sensori_macchina "
                    "(matricola, sensori, aggiornato_il, aggiornato_da_id, "
                    "aggiornato_da_nome) "
                    "SELECT matricola, sensori_antiribaltamento, confermata_il, "
                    "confermata_da_id, confermata_da_nome "
                    "FROM vendite_imballi_macchina "
                    "WHERE TRIM(COALESCE(sensori_antiribaltamento, '')) <> ''"
                )

    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            "uq_vendite_ordine_cliente_gestionale "
            "ON vendite_ordini_cliente (gestionale_cod_cliente) "
            "WHERE gestionale_cod_cliente IS NOT NULL"
        )
        connection.exec_driver_sql(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            "uq_vendite_ordine_cliente_riga_gestionale "
            "ON vendite_ordini_cliente_righe "
            "(gestionale_id_documento, gestionale_id_riga, gestionale_unita) "
            "WHERE gestionale_id_documento IS NOT NULL"
        )

    if "vendite_note_imballaggio" in tables:
        now = datetime.now(ZoneInfo("Europe/Rome")).isoformat(timespec="seconds")
        with engine.begin() as connection:
            for (
                reference,
                note,
            ) in vendite_models.VENDITE_DEFAULT_PACKAGING_NOTES.items():
                connection.exec_driver_sql(
                    "INSERT OR IGNORE INTO vendite_note_imballaggio "
                    "(riferimento_interno, note, aggiornato_il, aggiornato_da_nome) "
                    "VALUES (?, ?, ?, ?)",
                    (reference, note or None, now, "Configurazione iniziale"),
                )


def load_config(config: Path) -> dict:
    """
    Caricamento e lettura file configurazioni

    :return: Ritorna un dizionario con le configurazioni
    :rtype: dict[Any, Any]
    """
    with config.open("rb") as f:
        return tomllib.load(f)


configurazione = load_config(CONFIG_PATH)


def _resolve_logistica_db_path(paths: dict) -> str:
    return paths.get("percorso_db_logistica") or str(
        Path(paths["percorso_db"]).with_name("db_carichi_scarichi.sqlite")
    )


def setup_request_logging(app):
    # livello log
    app.logger.setLevel(logging.INFO)

    @app.before_request
    def _log_request():
        g.rid = uuid4().hex[:8]  # request id breve
        app.logger.info(
            "[%s] %s %s endpoint=%s blueprint=%s ref=%s ip=%s ua=%s",
            g.rid,
            request.method,
            request.full_path,
            request.endpoint,
            request.blueprint,
            request.headers.get("Referer"),
            request.headers.get("X-Forwarded-For", request.remote_addr),
            (request.headers.get("User-Agent") or "")[:120],
        )

    @app.after_request
    def _log_response(resp):
        app.logger.info("[%s] -> %s %s", g.rid, resp.status_code, resp.mimetype)
        return resp


def _ensure_builtin_permissions() -> None:
    builtins = {
        "home_lct_multifase": "Visualizzazione della home LCT a quattro sezioni per fresatura e buratto",
        "visualizza_pianificati": "Visualizzazione delle macchine pianificate nelle viste Vendite",
        "vendite": (
            "Visualizzazione ordini macchina e gestione ordini cliente per le vendite"
        ),
        "utente_vendite": (
            "Gestione commerciale degli ordini cliente e dei nomi personali delle fasi"
        ),
        "utente_produzione": (
            "Gestione produttiva di matricole, letture, priorità e raggruppamenti"
        ),
        "utente_imballi": "Consultazione Vendite e conferma imballo macchine",
        "utente_amministrazione": "Gestione delle note per produzione negli ordini cliente",
        "storico_ordini": "Storico ordini",
        "pianificazione_produzione": "Pianificazione degli ordini per gli operatori del reparto",
        "scorte_segnalazione_libera": ("Segnalazione scorte con testo libero"),
        "stampa_etichette_scorta": "Stampa etichette di scorta",
        "all_serbatoi": "Serbatoi: accesso a tutte le sezioni",
        "produzione_serbatoi": "Serbatoi: ordini cliente, ODP e stock, spedizioni e controllo qualità",
        "fresa_serbatoi": "Serbatoi: accesso al solo controllo qualità",
        # Rifiuti
        "rifiuti_carica": ("Caricamento dei rifiuti nello stock virtuale"),
        "rifiuti_elimina": (
            "Registrazione dello smaltimento dei rifiuti dallo stock virtuale"
        ),
        # Carichi e scarichi
        "carica": ("Gestione dei vettori e delle movimentazioni logistiche attese"),
        "ricezione": ("Conferma delle movimentazioni logistiche avvenute"),
        # Manutenzioni
        "manutenzioni_visualizza": ("Accesso alla gestione delle manutenzioni"),
        "manutenzioni_gestisci_macchinari": (
            "Creazione e modifica dell'anagrafica macchinari"
        ),
        "manutenzioni_visualizza_tutti_reparti": (
            "Visualizzazione dei macchinari di tutti i reparti"
        ),
        "manutenzioni_gestisci_piani": (
            "Creazione e modifica dei piani di manutenzione"
        ),
        "manutenzioni_esegui": ("Registrazione delle manutenzioni eseguite"),
        "manutenzioni_visualizza_registro": (
            "Visualizzazione del registro delle manutenzioni"
        ),
        "manutenzioni_amministrazione": ("Amministrazione completa delle manutenzioni"),
        # Tarature
        "tarature": ("Gestione delle tarature degli strumenti di misura"),
        "carica_documenti": "Caricamento fotografie e metodi di produzione",
    }
    existing = {
        row.Codice
        for row in Permissions.query.filter(Permissions.Codice.in_(builtins.keys()))
    }
    for code, description in builtins.items():
        if code not in existing:
            db.session.add(Permissions(Codice=code, Descrizione=description))
    db.session.flush()

    # Mantiene i ruoli esistenti senza lasciare attivi i vecchi permessi.
    # nomi_fase non viene migrato da solo: trasformarlo in utente_vendite
    # allargherebbe impropriamente i privilegi dei ruoli non commerciali.
    replacements = {
        "carica_ordini_cliente": "utente_vendite",
        "assegna_matricole": "utente_produzione",
        "conferma_lettura_ordine": "utente_produzione",
        "priorità_vendite": "utente_produzione",
        "nomi_fase": None,
        "serbatoi_produzione": "produzione_serbatoi",
        "CQ_serbatoi": "fresa_serbatoi",
        "serbatoi_acquisti": None,
    }
    for legacy_code, replacement_code in replacements.items():
        replacement = (
            Permissions.query.filter_by(Codice=replacement_code).first()
            if replacement_code
            else None
        )
        for legacy in Permissions.query.filter_by(Codice=legacy_code).all():
            for role in legacy.roles.all():
                if (
                    replacement
                    and role.permissions.filter_by(id=replacement.id).first() is None
                ):
                    role.permissions.append(replacement)
                role.permissions.remove(legacy)
            db.session.delete(legacy)
    db.session.commit()


def create_app(*, sandbox_db_paths=None):
    app = Flask(
        __name__,
        instance_relative_config=True,
        static_folder="static",
        template_folder="templates",
    )
    # setup_request_logging(app)
    app.debug = sandbox_db_paths is None

    # chiave segreta per sessioni e Flask-Login
    app.config["SECRET_KEY"] = "Berserk"

    # DB SQLite dentro instance
    app.config["SQLALCHEMY_DATABASE_URI"] = (
        f"sqlite:///{configurazione['Percorsi']['percorso_db']}"
    )
    logistica_db_path = _resolve_logistica_db_path(configurazione["Percorsi"])
    app.config["SQLALCHEMY_BINDS"] = {
        "log": f"sqlite:///{configurazione['Percorsi']['percorso_db_log']}",
        "acq": f"sqlite:///{configurazione['Percorsi']['percorso_db_acq']}",
        "manutenzioni": (
            f"sqlite:///{configurazione['Percorsi']['percorso_db_manutenzioni']}"
        ),
        "rifiuti": f"sqlite:///{configurazione['Percorsi']['percorso_db_rifiuti']}",
        "logistica": f"sqlite:///{logistica_db_path}",
    }
    app.config["ERP_EXPORT_DIR"] = configurazione["Percorsi"]["percorso_file_output"]
    app.config["PRODUCTION_SANDBOX"] = sandbox_db_paths is not None
    if sandbox_db_paths is not None:
        app.config["SQLALCHEMY_DATABASE_URI"] = URL.create(
            "sqlite", database=str(sandbox_db_paths[None]),
        )
        app.config["SQLALCHEMY_BINDS"] = {
            key: URL.create("sqlite", database=str(path))
            for key, path in sandbox_db_paths.items() if key is not None
        }
    app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
    app.config["VENDITE_GEOCODER_URL"] = os.environ.get(
        "VENDITE_GEOCODER_URL",
        "https://nominatim.openstreetmap.org/search",
    )
    app.config["VENDITE_GEOCODER_USER_AGENT"] = os.environ.get(
        "VENDITE_GEOCODER_USER_AGENT",
        "AvanzamentiProduzione/1.0 (internal customer order map)",
    )
    app.config["VENDITE_TILE_URL"] = os.environ.get(
        "VENDITE_TILE_URL",
        "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
    )
    app.config["DIMENSIONI"] = configurazione["parametri_etichette"]["dimensioni"]
    app.config["DPI"] = configurazione["parametri_etichette"]["dpi"]
    app.config["FONT_PATH"] = configurazione["parametri_etichette"]["font_path"]
    app.config["LAVORAZIONI_RICHIESTA_DISEGNI"] = configurazione[
        "lavorazioni_richiesta_disegni"
    ]["lavorazioni"]
    app.config["MONTAGGIO_PDF_DIR"] = configurazione["Percorsi"][
        "percorso_metodi_montaggio"
    ]
    app.config["COLLAUDO_PDF_DIR"] = configurazione["Percorsi"].get(
        "percorso_metodi_collaudo",
        "",
    )
    app.config["FOTOGRAFIE_MATERIALE"] = configurazione["Percorsi"][
        "percorso_fotografie_materiale"
    ]
    app.config["ETICHETTE_OUTPUT_DIR"] = configurazione["Percorsi"][
        "percorso_etichette_generate"
    ]
    app.config["LABEL_PRINTER_NAME"] = configurazione.get(
        "parametri_etichette", {}
    ).get(
        "nome_stampante",
        "",
    )
    app.config["METODO_UTILIZZO_DIR"] = configurazione["Percorsi"][
        "percorso_metodo_utilizzo"
    ]
    app.config["TARATURE_CERTIFICATI_DIR"] = configurazione["Percorsi"].get(
        "percorso_certificati_tarature"
    ) or str(
        Path(app.root_path).parent
        / "materiale_avanzmaneti_produzione"
        / "tarature_strumenti"
    )
    label_params = configurazione.get("parametri_etichette", {})

    app.config["LABEL_PRINT_ROTATION"] = int(label_params.get("stampa_rotazione", 0))
    app.config["LABEL_PRINT_OFFSET_X_MM"] = float(
        label_params.get("stampa_offset_x_mm", 0.0)
    )
    app.config["LABEL_PRINT_OFFSET_Y_MM"] = float(
        label_params.get("stampa_offset_y_mm", 0.0)
    )
    app.config["LABEL_PRINT_SCALE"] = float(label_params.get("stampa_scala", 1.0))
    # inizializza estensioni
    db.init_app(app)
    register_filters(app)
    app.add_template_filter(display_username)
    login_manager = LoginManager()
    login_manager.init_app(app)
    login_manager.login_view = "auth.login"

    login_manager.user_loader(load_active_user)

    @app.context_processor
    def inject_policy():
        try:
            request_token = (request.args.get("tab_session") or "").strip()
            active_request_token = active_token()
            token = request_token or active_request_token

            user = active_user()

            if getattr(user, "is_authenticated", False):
                policy_obj = active_policy()
            else:
                policy_obj = None

            def operator_url_for(endpoint, **values):
                current_request_token = (request.args.get("tab_session") or "").strip()
                current_active_token = active_token()
                current_token = current_request_token or current_active_token

                if current_token and "tab_session" not in values:
                    values["tab_session"] = current_token

                return url_for(endpoint, **values)

            return {
                "policy": policy_obj,
                "operator_user": user if token else None,
                "operator_policy": policy_obj if token else None,
                "tab_session": token,
                "operator_url_for": operator_url_for,
            }

        except Exception:
            return {
                "policy": None,
                "operator_user": None,
                "operator_policy": None,
                "tab_session": "",
                "operator_url_for": url_for,
            }

    with app.app_context():
        for eng in db.engines.values():
            _apply_sqlite_pragmas(eng)

        if sandbox_db_paths is None:
            db.create_all()
            _ensure_etichette_produzione_schema()
            _ensure_serbatoi_schema()
            _ensure_priorita_schema()
            db.create_all(bind_key="log")
            _ensure_order_log_schema()
            db.create_all(bind_key="acq")
            _ensure_acquisti_schema()
            db.create_all(bind_key="manutenzioni")
            db.create_all(bind_key="rifiuti")
            _ensure_rifiuti_schema()
            db.create_all(bind_key="logistica")
            _ensure_vendite_schema()
            _ensure_logistica_schema()
            _ensure_manutenzioni_schema()
            _ensure_builtin_permissions()
        _ensure_pianificazione_schema()

    app.register_blueprint(auth_bp)
    app.register_blueprint(main_bp)
    if sandbox_db_paths is None:
        install_production_sandbox(app, create_app)

    return app
