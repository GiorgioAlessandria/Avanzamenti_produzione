# region LIBRERIE
"""
Programma per l'acquisizione dei dati acquisti:
- anagrafica articoli
- giacenze
- fabbisogno materiali da ODP aperti
- riepilogo acquisti
"""

import logging
import statistics
from typing import Optional, Literal
import json
import math
import tomllib
from pathlib import Path
import pandas as pd
import sqlalchemy as sa
from sqlalchemy import create_engine
from zoneinfo import ZoneInfo
from datetime import datetime, time, timedelta, date
import time as time_mod
import urllib.parse
import pathlib

# endregion

# region COSTANTI
CONFIG = None
sqlite_engine_app = None
sqlite_engine_acq = None
sqlserver_engine_app = None
ALLOWED_WEEKDAYS = None
START_H = None
END_H = None
TIMEZONE = None
POLL_SECONDS_DEFAULT = None
ELEMENTI_ESCLUSI = None
ELEMENTI_SELEZIONATI = None
_INITIALIZED = False
# endregion

# region DB E CONFIG
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "app_odp" / "static" / "config.toml"


def init(config_path: str | pathlib.Path = None, *, force: bool = False):
    global CONFIG, sqlite_engine_app, sqlite_engine_acq, sqlserver_engine_app
    global ALLOWED_WEEKDAYS, START_H, END_H, TIMEZONE, POLL_SECONDS_DEFAULT
    global ELEMENTI_ESCLUSI, ELEMENTI_SELEZIONATI, _INITIALIZED

    if _INITIALIZED and not force:
        return

    if config_path is None:
        config_path = DEFAULT_CONFIG_PATH

    CONFIG = load_config(config_path)

    percorsi = CONFIG["Percorsi"]
    sync_cfg = CONFIG["sync_config"]
    ELEMENTI_ESCLUSI = CONFIG["Elementi_esclusi"]
    ELEMENTI_SELEZIONATI = CONFIG["Elementi_selezionati"]

    ALLOWED_WEEKDAYS = set(sync_cfg["giorni_settimanali"])
    START_H = int(sync_cfg["ora_inizio"])
    END_H = int(sync_cfg["ora_fine"])
    TIMEZONE = sync_cfg.get("time_zone", "Europe/Rome")
    POLL_SECONDS_DEFAULT = float(sync_cfg.get("tempo_polling", 5))

    percorso_db = percorsi.get("percorso_db")
    if not percorso_db:
        raise KeyError("Percorsi.percorso_db mancante in config.toml")

    percorso_db_acq = percorsi.get("percorso_db_acq")
    if not percorso_db_acq:
        raise KeyError("Percorsi.percorso_db_acq mancante in config.toml")

    sql_params = sync_cfg.get("sql_params")
    if not sql_params:
        raise KeyError("sync_config.sql_params mancante in config.toml")

    params = urllib.parse.quote_plus(sql_params)

    sqlite_engine_app = create_engine(f"sqlite:///{percorso_db}")
    sqlite_engine_acq = create_engine(f"sqlite:///{percorso_db_acq}")
    sqlserver_engine_app = create_engine(f"mssql+pyodbc:///?odbc_connect={params}")

    logging.info("sqlite_engine_app=%s", sqlite_engine_app.url)
    logging.info("sqlite_engine_acq=%s", sqlite_engine_acq.url)
    logging.info("sqlserver_engine_app=%s", sqlserver_engine_app.url)

    _INITIALIZED = True


def ensure_init():
    if not _INITIALIZED:
        init()


def load_config(config: Path) -> dict:
    with config.open("rb") as f:
        return tomllib.load(f)


# endregion

# region LETTURA ERP / DB


def leggi_view(
    table: Literal[
        "vwESGiacenza",
        "vwESGiacenzaLotti",
        "vwESArticoli",
        "vwESMatricole",
        "vwESClientiFornitori",
        "vwESOrdiniForCLavAperti",
        "vwESOrdiniClienteAperti",
    ],
    colonna_filtro_esclusi: Optional[str] = "",
    colonna_filtro_stato: Optional[str] = "",
) -> pd.DataFrame:
    ensure_init()

    query = f"SELECT * FROM BernardiProd.dbo.{table}"
    df = pd.read_sql(query, sqlserver_engine_app)

    if colonna_filtro_esclusi != "":
        esclusi = ELEMENTI_ESCLUSI.get(colonna_filtro_esclusi, [])
        if esclusi:
            df = df[~df[colonna_filtro_esclusi].isin(esclusi)]
        df = df.dropna(subset=[colonna_filtro_esclusi], how="any")

    if colonna_filtro_stato != "":
        selezionato = ELEMENTI_SELEZIONATI.get(colonna_filtro_stato)
        if selezionato is not None:
            df = df[df[colonna_filtro_stato] == selezionato]
        df = df.dropna(subset=[colonna_filtro_stato], how="any")

    df = df.reset_index(drop=True)
    return df


def leggi_input_odp_aperti() -> pd.DataFrame:
    """
    Legge gli ODP da RBAC.db escludendo gli ordini chiusi.
    Si appoggia a input_odp e usa StatoOrdine come stato ERP disponibile.
    """
    ensure_init()

    query = """
            SELECT *
            FROM input_odp
            WHERE COALESCE(StatoOrdine, '') <> 'Chiusa' \
            """
    df = pd.read_sql(query, sqlite_engine_app)
    return df.reset_index(drop=True)


# endregion

# region HELPERS GENERALI


def _norm_text(value) -> str:
    if value is None:
        return ""

    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass

    return str(value).strip()


def _normalize_variante_lookup(value) -> str:
    variante = _norm_text(value)
    if not variante:
        return ""
    if variante == "-" or variante.upper() == "X":
        return ""
    return variante


def _normalize_indice_lookup(value) -> str:
    indice = _norm_text(value)
    if not indice:
        return ""

    if indice == "-" or indice.upper() in {"X", "NAN", "NONE", "NULL"}:
        return ""

    return indice


def _now_local_date() -> date:
    tz_name = TIMEZONE or "Europe/Rome"
    return datetime.now(ZoneInfo(tz_name)).date()


def _safe_float(value, default=0.0) -> float:
    if value is None:
        return default
    try:
        if isinstance(value, str):
            value = value.strip().replace(".", "").replace(",", ".")
        out = float(value)
        if math.isnan(out):
            return default
        return out
    except (TypeError, ValueError):
        return default


def _safe_int(value, default=0) -> int:
    return int(round(_safe_float(value, default=default)))


def add_workdays(start_date: date, days: int) -> date:
    """
    Aggiunge giorni lavorativi escludendo sabato e domenica.
    """
    if days <= 0:
        return start_date

    current = start_date
    added = 0
    while added < days:
        current += timedelta(days=1)
        if current.weekday() < 5:
            added += 1
    return current


# endregion

# region SCHEMA TABELLE CACHE


def _ensure_acq_giacenze_schema(conn) -> None:
    cols = conn.execute(sa.text("PRAGMA table_info(acq_giacenze)")).fetchall()

    # Tabella non esistente: la crea sotto.
    if not cols:
        conn.execute(
            sa.text("""
                             CREATE TABLE IF NOT EXISTS acq_giacenze (
                                                                         CodArt TEXT NOT NULL,
                                                                         VarianteArt TEXT NOT NULL DEFAULT '',
                                                                         CodMag TEXT NOT NULL,
                                                                         Giacenza REAL,
                                                                         synced_at TEXT,
                                                                         PRIMARY KEY (CodArt, VarianteArt, CodMag)
                             )
                             """)
        )
        return

    col_names = {row[1] for row in cols}

    # pk order: row[5] contiene la posizione nella primary key.
    pk_cols = [row[1] for row in sorted(cols, key=lambda r: r[5] or 999) if row[5]]

    expected_pk = ["CodArt", "VarianteArt", "CodMag"]

    if "VarianteArt" not in col_names or pk_cols != expected_pk:
        conn.execute(sa.text("DROP TABLE IF EXISTS acq_giacenze"))
        conn.execute(
            sa.text("""
                             CREATE TABLE acq_giacenze (
                                                           CodArt TEXT NOT NULL,
                                                           VarianteArt TEXT NOT NULL DEFAULT '',
                                                           CodMag TEXT NOT NULL,
                                                           Giacenza REAL,
                                                           synced_at TEXT,
                                                           PRIMARY KEY (CodArt, VarianteArt, CodMag)
                             )
                             """)
        )


def ensure_schema():
    ensure_init()

    ddl = [
        """
        CREATE TABLE IF NOT EXISTS acq_articoli (
                                                    CodArt TEXT PRIMARY KEY,
                                                    DesArt TEXT,
                                                    IndiceModifica TEXT,
                                                    LottoRiordino REAL,
                                                    PuntoRiordino REAL,
                                                    PianTempoApprovFisso INTEGER,
                                                    DataPrevistaApprovvigionamento TEXT,
                                                    synced_at TEXT,
                                                    MagUM TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS acq_giacenze (
                                                    CodArt TEXT NOT NULL,
                                                    VarianteArt TEXT NOT NULL DEFAULT '',
                                                    CodMag TEXT NOT NULL,
                                                    Giacenza REAL,
                                                    synced_at TEXT,
                                                    PRIMARY KEY (CodArt, VarianteArt, CodMag)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS acq_fabbisogno_odp (
                                                          IdDocumento TEXT NOT NULL,
                                                          IdRiga TEXT NOT NULL,
                                                          NumFase TEXT NOT NULL,
                                                          CodArt TEXT NOT NULL,
                                                          VarianteArt TEXT,
                                                          QuantitaNecessaria REAL,
                                                          synced_at TEXT,
                                                          PRIMARY KEY (IdDocumento, IdRiga, NumFase, CodArt, VarianteArt)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS acq_riepilogo_materiali (
                                                               IdDocumento TEXT NOT NULL,
                                                               IdRiga TEXT NOT NULL,
                                                               NumFase TEXT NOT NULL,
                                                               CodArt TEXT NOT NULL,
                                                               VarianteArt TEXT,
                                                               QuantitaNecessaria REAL,
                                                               GiacenzaTotale REAL,
                                                               LottoRiordino REAL,
                                                               PuntoRiordino REAL,
                                                               PianTempoApprovFisso INTEGER,
                                                               DataPrevistaApprovigionamento TEXT,
                                                               synced_at TEXT,
                                                               PRIMARY KEY (IdDocumento, IdRiga, NumFase, CodArt, VarianteArt)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS matricole_macchine (
                                                     CodMatricola TEXT NOT NULL PRIMARY KEY,
                                                     CodArt TEXT NOT NULL,
                                                     CodMag TEXT NOT NULL,
                                                     CodAreaMag TEXT,
                                                     synced_at TEXT
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_matricole_macchine_codart
            ON matricole_macchine (CodArt)
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_matricole_macchine_codmag
            ON matricole_macchine (CodMag)
        """,
        """
        CREATE TABLE IF NOT EXISTS matricole_macchine_uscite (
            CodMatricola TEXT NOT NULL PRIMARY KEY,
            CodArt TEXT NOT NULL,
            uscita_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS clienti_fornitori (
                                                         TipoAnagrafica TEXT NOT NULL,
                                                         CodCliFor TEXT NOT NULL,
                                                         RagioneSociale TEXT,
                                                         Indirizzo TEXT,
                                                         Cap TEXT,
                                                         Localita TEXT,
                                                         Provincia TEXT,
                                                         CodStato TEXT,
                                                         synced_at TEXT,
                                                         PRIMARY KEY (TipoAnagrafica, CodCliFor)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_clienti_fornitori_codclifor
            ON clienti_fornitori (CodCliFor)
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_clienti_fornitori_ragionesociale
            ON clienti_fornitori (RagioneSociale)
        """,
        """
        CREATE TABLE IF NOT EXISTS ordini_for_clav_aperti (
                                                               IdDocumento TEXT NOT NULL,
                                                               IdRigaDoc TEXT NOT NULL,
                                                               GruppoDoc TEXT,
                                                               CodTipoDoc TEXT,
                                                               DataRegistrazione TEXT,
                                                               CodSerie TEXT,
                                                               NumRegistraz TEXT,
                                                               NumDocOriginale TEXT,
                                                               DataOriginale TEXT,
                                                               TipoAnagrafica TEXT,
                                                               CodCliFor TEXT,
                                                               TipoRigaDoc TEXT,
                                                               CodArt TEXT,
                                                               DesArt TEXT,
                                                               DesEstesa TEXT,
                                                               DataConsegna TEXT,
                                                               UmDoc TEXT,
                                                               QTA_ORD REAL,
                                                               QTA_CONS REAL,
                                                               QTA_SALDO_DOC REAL,
                                                               Commento_Riga_Saldata TEXT,
                                                               NotaInterna TEXT,
                                                               synced_at TEXT,
                                                               PRIMARY KEY (IdDocumento, IdRigaDoc)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_ordini_for_clav_codclifor
            ON ordini_for_clav_aperti (CodCliFor)
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_ordini_for_clav_codart
            ON ordini_for_clav_aperti (CodArt)
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_ordini_for_clav_dataconsegna
            ON ordini_for_clav_aperti (DataConsegna)
        """,
        """
        CREATE TABLE IF NOT EXISTS ordini_cliente_aperti (
                                                               IdDocumento TEXT NOT NULL,
                                                               IdRigaDoc TEXT NOT NULL,
                                                               CodTipoDoc TEXT,
                                                               DataRegistrazione TEXT,
                                                               CodSerie TEXT,
                                                               NumRegistraz TEXT,
                                                               NumDocOriginale TEXT,
                                                               DataOriginale TEXT,
                                                               CodCliFor TEXT,
                                                               TipoRigaDoc TEXT,
                                                               CodArt TEXT,
                                                               DesArt TEXT,
                                                               DesEstesa TEXT,
                                                               DataConsegna TEXT,
                                                               UmDoc TEXT,
                                                               QTA_ORD REAL,
                                                               QTA_CONS REAL,
                                                               QTA_SALDO_DOC REAL,
                                                               Commento_Riga_Saldata TEXT,
                                                               NotaInterna TEXT,
                                                               synced_at TEXT,
                                                               PRIMARY KEY (IdDocumento, IdRigaDoc)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_ordini_cliente_codclifor
            ON ordini_cliente_aperti (CodCliFor)
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_ordini_cliente_codart
            ON ordini_cliente_aperti (CodArt)
        """,
        """
        CREATE INDEX IF NOT EXISTS ix_ordini_cliente_dataconsegna
            ON ordini_cliente_aperti (DataConsegna)
        """,
        """
        CREATE TABLE IF NOT EXISTS acq_articoli_lookup (
                                                           CodArt TEXT NOT NULL,
                                                           VarianteArt TEXT NOT NULL,
                                                           IndiceModifica TEXT NOT NULL,
                                                           DesArt TEXT,
                                                           GestioneLotto TEXT,
                                                           GestioneMatricola TEXT,
                                                           GestioneQualita TEXT,
                                                           CodFamiglia TEXT,
                                                           CodClassifTecnica TEXT,
                                                           MagUM TEXT,
                                                           TecniciUm TEXT,
                                                           TecniciCoeffUmDen TEXT,
                                                           TecniciCoeffUmNum TEXT,
                                                           PuntoRiordino REAL,
                                                           LottoRiordino REAL,
                                                           PianTempoApprovFisso INTEGER,
                                                           DataPrevistaApprovvigionamento TEXT,
                                                           synced_at TEXT,
                                                           PRIMARY KEY (CodArt, VarianteArt, IndiceModifica)
        )
        """,
    ]

    with sqlite_engine_acq.begin() as conn:
        for stmt in ddl:
            conn.execute(sa.text(stmt))

        _ensure_acq_giacenze_schema(conn)

        cols = conn.execute(sa.text("PRAGMA table_info(acq_articoli)")).fetchall()
        col_names = {row[1] for row in cols}
        if "MagUM" not in col_names:
            conn.execute(sa.text("ALTER TABLE acq_articoli ADD COLUMN MagUM TEXT"))
        if "IndiceModifica" not in col_names:
            conn.execute(
                sa.text("ALTER TABLE acq_articoli ADD COLUMN IndiceModifica TEXT")
            )


# endregion

# region COSTRUZIONE CACHE


def build_acq_articoli(df_articoli: pd.DataFrame) -> pd.DataFrame:
    today = _now_local_date()
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = [
        "CodArt",
        "DesArt",
        "IndiceModifica",
        "MagUM",
        "LottoRiordino",
        "PuntoRiordino",
        "PianTempoApprovFisso",
    ]

    for col in needed_cols:
        if col not in df_articoli.columns:
            df_articoli[col] = None

    df = df_articoli[needed_cols].copy()

    df = df.dropna(subset=["CodArt"], how="any")
    df["CodArt"] = df["CodArt"].astype(str).str.strip()
    df = df[df["CodArt"] != ""]

    df["DesArt"] = df["DesArt"].fillna("").astype(str).str.strip()
    df["IndiceModifica"] = df["IndiceModifica"].apply(_normalize_indice_lookup)
    df["MagUM"] = df["MagUM"].fillna("").astype(str).str.strip()

    df["LottoRiordino"] = df["LottoRiordino"].apply(_safe_float)
    df["PuntoRiordino"] = df["PuntoRiordino"].apply(lambda valore: _safe_float(valore, default=None))
    df["PianTempoApprovFisso"] = df["PianTempoApprovFisso"].apply(_safe_int)

    df["DataPrevistaApprovvigionamento"] = df["PianTempoApprovFisso"].apply(
        lambda x: add_workdays(today, x).isoformat()
    )

    df["synced_at"] = synced_at

    df = df.drop_duplicates(subset=["CodArt"], keep="last")

    return df[
        [
            "CodArt",
            "DesArt",
            "IndiceModifica",
            "MagUM",
            "LottoRiordino",
            "PuntoRiordino",
            "PianTempoApprovFisso",
            "DataPrevistaApprovvigionamento",
            "synced_at",
        ]
    ].copy()


def build_acq_articoli_lookup(
    df_articoli: pd.DataFrame,
    df_giacenza: pd.DataFrame,
) -> pd.DataFrame:
    today = _now_local_date()
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = [
        "CodArt",
        "VarianteArt",
        "IndiceModifica",
        "DesArt",
        "GestioneLotto",
        "GestioneMatricola",
        "GestioneQualità",
        "CodFamiglia",
        "CodClassifTecnica",
        "MagUM",
        "TecniciUm",
        "TecniciCoeffUmDen",
        "TecniciCoeffUmNum",
        "LottoRiordino",
        "PuntoRiordino",
        "PianTempoApprovFisso",
    ]
    varianti_cols = ["CodArt", "VarianteArt"]
    for col in varianti_cols:
        if col not in df_giacenza.columns:
            df_giacenza[col] = None

    df_varianti = df_giacenza[varianti_cols].copy()
    df_varianti = df_varianti.dropna(subset=["CodArt"], how="any")
    df_varianti["CodArt"] = df_varianti["CodArt"].astype(str).str.strip()
    df_varianti = df_varianti[df_varianti["CodArt"] != ""]
    df_varianti["VarianteArt"] = df_varianti["VarianteArt"].apply(
        _normalize_variante_lookup
    )
    df_varianti = df_varianti.drop_duplicates(
        subset=["CodArt", "VarianteArt"],
        keep="last",
    )
    for col in needed_cols:
        if col not in df_articoli.columns:
            df_articoli[col] = None

    articoli_cols = [col for col in needed_cols if col != "VarianteArt"]
    df = df_articoli[articoli_cols].copy()

    df = df.merge(
        df_varianti,
        on="CodArt",
        how="left",
    )

    df = df.dropna(subset=["CodArt"], how="any")
    df["CodArt"] = df["CodArt"].astype(str).str.strip()
    df = df[df["CodArt"] != ""]

    df["VarianteArt"] = df["VarianteArt"].apply(_normalize_variante_lookup)
    df["IndiceModifica"] = df["IndiceModifica"].apply(_normalize_indice_lookup)
    df["DesArt"] = df["DesArt"].fillna("").astype(str).str.strip()
    df["GestioneLotto"] = df["GestioneLotto"].fillna("").astype(str).str.strip()
    df["GestioneMatricola"] = df["GestioneMatricola"].fillna("").astype(str).str.strip()
    df["GestioneQualita"] = df["GestioneQualità"].fillna("").astype(str).str.strip()
    df["CodFamiglia"] = df["CodFamiglia"].fillna("").astype(str).str.strip()
    df["CodClassifTecnica"] = df["CodClassifTecnica"].fillna("").astype(str).str.strip()
    df["MagUM"] = df["MagUM"].fillna("").astype(str).str.strip()
    df["TecniciUm"] = df["TecniciUm"].fillna("").astype(str).str.strip()
    df["TecniciCoeffUmDen"] = df["TecniciCoeffUmDen"].fillna("").astype(str).str.strip()
    df["TecniciCoeffUmNum"] = df["TecniciCoeffUmNum"].fillna("").astype(str).str.strip()
    df["LottoRiordino"] = df["LottoRiordino"].apply(_safe_float)
    df["PuntoRiordino"] = df["PuntoRiordino"].apply(lambda valore: _safe_float(valore, default=None))
    df["PianTempoApprovFisso"] = df["PianTempoApprovFisso"].apply(_safe_int)

    df["DataPrevistaApprovvigionamento"] = df["PianTempoApprovFisso"].apply(
        lambda x: add_workdays(today, x).isoformat()
    )
    df["synced_at"] = synced_at

    df = df.drop_duplicates(
        subset=["CodArt", "VarianteArt", "IndiceModifica"],
        keep="last",
    )

    return df[
        [
            "CodArt",
            "VarianteArt",
            "IndiceModifica",
            "DesArt",
            "GestioneLotto",
            "GestioneMatricola",
            "GestioneQualita",
            "CodFamiglia",
            "CodClassifTecnica",
            "MagUM",
            "TecniciUm",
            "TecniciCoeffUmDen",
            "TecniciCoeffUmNum",
            "PuntoRiordino",
            "LottoRiordino",
            "PianTempoApprovFisso",
            "DataPrevistaApprovvigionamento",
            "synced_at",
        ]
    ].copy()


def build_acq_giacenze(df_giacenza: pd.DataFrame) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = ["CodArt", "VarianteArt", "CodMag", "Giacenza"]
    for col in needed_cols:
        if col not in df_giacenza.columns:
            df_giacenza[col] = None

    df = df_giacenza[needed_cols].copy()

    df = df.dropna(subset=["CodArt", "CodMag"], how="any")
    df["CodArt"] = df["CodArt"].astype(str).str.strip()
    df["VarianteArt"] = df["VarianteArt"].apply(_normalize_variante_lookup)
    df["CodMag"] = df["CodMag"].astype(str).str.strip()

    df = df[(df["CodArt"] != "") & (df["CodMag"] != "")]

    df["Giacenza"] = df["Giacenza"].apply(_safe_float)

    df = df.groupby(
        ["CodArt", "VarianteArt", "CodMag"],
        as_index=False,
        dropna=False,
    )["Giacenza"].sum()

    df["synced_at"] = synced_at

    return df[
        [
            "CodArt",
            "VarianteArt",
            "CodMag",
            "Giacenza",
            "synced_at",
        ]
    ].copy()


def build_matricole_macchine(df_matricole: pd.DataFrame) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = ["CodArt", "CodMatricola", "CodMag", "CodAreaMag"]
    for col in needed_cols:
        if col not in df_matricole.columns:
            df_matricole[col] = None

    df = df_matricole[needed_cols].copy()

    # CodArt, CodMatricola e CodMag sono obbligatori nella vista ERP.
    df = df.dropna(subset=["CodArt", "CodMatricola", "CodMag"], how="any")
    df["CodArt"] = df["CodArt"].astype(str).str.strip()
    df["CodMatricola"] = df["CodMatricola"].astype(str).str.strip()
    df["CodMag"] = df["CodMag"].astype(str).str.strip()
    df["CodAreaMag"] = df["CodAreaMag"].apply(
        lambda value: None if not _norm_text(value) else _norm_text(value)
    )

    df = df[(df["CodArt"] != "") & (df["CodMatricola"] != "") & (df["CodMag"] != "")]

    # La matricola deve essere univoca: non nascondiamo eventuali anomalie ERP.
    duplicate_mask = df["CodMatricola"].duplicated(keep=False)
    if duplicate_mask.any():
        duplicate_values = sorted(
            df.loc[duplicate_mask, "CodMatricola"].unique().tolist()
        )
        raise ValueError(
            "CodMatricola duplicata in vwESMatricole: "
            + ", ".join(duplicate_values[:20])
        )

    df["synced_at"] = synced_at

    return df[
        [
            "CodMatricola",
            "CodArt",
            "CodMag",
            "CodAreaMag",
            "synced_at",
        ]
    ].copy()


def build_clienti_fornitori(df_clienti_fornitori: pd.DataFrame) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = [
        "TipoAnagrafica",
        "CodCliFor",
        "RagioneSociale",
        "Indirizzo",
        "Cap",
        "Localita",
        "Provincia",
        "CodStato",
    ]
    for col in needed_cols:
        if col not in df_clienti_fornitori.columns:
            df_clienti_fornitori[col] = None

    df = df_clienti_fornitori[needed_cols].copy()

    # TipoAnagrafica + CodCliFor identificano in modo sicuro una riga.
    # La chiave composta evita collisioni nel caso in cui lo stesso codice
    # venga usato sia per un cliente sia per un fornitore.
    df = df.dropna(subset=["TipoAnagrafica", "CodCliFor"], how="any")
    df["TipoAnagrafica"] = df["TipoAnagrafica"].astype(str).str.strip()
    df["CodCliFor"] = df["CodCliFor"].astype(str).str.strip()
    df = df[(df["TipoAnagrafica"] != "") & (df["CodCliFor"] != "")]

    nullable_cols = [
        "RagioneSociale",
        "Indirizzo",
        "Cap",
        "Localita",
        "Provincia",
        "CodStato",
    ]
    for col in nullable_cols:
        df[col] = df[col].apply(
            lambda value: None if not _norm_text(value) else _norm_text(value)
        )

    duplicate_mask = df.duplicated(
        subset=["TipoAnagrafica", "CodCliFor"],
        keep=False,
    )
    if duplicate_mask.any():
        duplicate_values = (
            df.loc[duplicate_mask, ["TipoAnagrafica", "CodCliFor"]]
            .drop_duplicates()
            .head(20)
            .apply(lambda row: f"{row['TipoAnagrafica']}:{row['CodCliFor']}", axis=1)
            .tolist()
        )
        raise ValueError(
            "Chiave TipoAnagrafica/CodCliFor duplicata in vwESClientiFornitori: "
            + ", ".join(duplicate_values)
        )

    df["synced_at"] = synced_at

    return df[
        [
            "TipoAnagrafica",
            "CodCliFor",
            "RagioneSociale",
            "Indirizzo",
            "Cap",
            "Localita",
            "Provincia",
            "CodStato",
            "synced_at",
        ]
    ].copy()


def build_ordini_for_clav_aperti(df_ordini: pd.DataFrame) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = [
        "IdDocumento",
        "IdRigaDoc",
        "GruppoDoc",
        "CodTipoDoc",
        "DataRegistrazione",
        "CodSerie",
        "NumRegistraz",
        "NumDocOriginale",
        "DataOriginale",
        "TipoAnagrafica",
        "CodCliFor",
        "TipoRigaDoc",
        "CodArt",
        "DesArt",
        "DesEstesa",
        "DataConsegna",
        "UmDoc",
        "QTA_ORD",
        "QTA_CONS",
        "QTA_SALDO_DOC",
        "Commento_Riga_Saldata",
        "NotaInterna",
    ]

    for col in needed_cols:
        if col not in df_ordini.columns:
            df_ordini[col] = None

    df = df_ordini[needed_cols].copy()

    # La riga documento viene identificata dalla coppia IdDocumento + IdRigaDoc.
    df = df.dropna(subset=["IdDocumento", "IdRigaDoc"], how="any")
    df["IdDocumento"] = df["IdDocumento"].astype(str).str.strip()
    df["IdRigaDoc"] = df["IdRigaDoc"].astype(str).str.strip()
    df = df[(df["IdDocumento"] != "") & (df["IdRigaDoc"] != "")]

    text_cols = [
        "GruppoDoc",
        "CodTipoDoc",
        "CodSerie",
        "NumRegistraz",
        "NumDocOriginale",
        "TipoAnagrafica",
        "CodCliFor",
        "TipoRigaDoc",
        "CodArt",
        "DesArt",
        "DesEstesa",
        "UmDoc",
        "Commento_Riga_Saldata",
        "NotaInterna",
    ]
    for col in text_cols:
        df[col] = df[col].apply(
            lambda value: None if not _norm_text(value) else _norm_text(value)
        )

    # Normalizziamo le date come ISO YYYY-MM-DD[THH:MM:SS] per SQLite.
    for col in ["DataRegistrazione", "DataOriginale", "DataConsegna"]:

        def _date_to_iso(value):
            if value is None:
                return None
            try:
                if pd.isna(value):
                    return None
            except (TypeError, ValueError):
                pass
            if isinstance(value, pd.Timestamp):
                return value.isoformat()
            if isinstance(value, datetime):
                return value.isoformat()
            if isinstance(value, date):
                return value.isoformat()
            text = str(value).strip()
            return text or None

        df[col] = df[col].apply(_date_to_iso)

    for col in ["QTA_ORD", "QTA_CONS", "QTA_SALDO_DOC"]:
        df[col] = df[col].apply(
            lambda value: None if pd.isna(value) else _safe_float(value)
        )

    duplicate_mask = df.duplicated(
        subset=["IdDocumento", "IdRigaDoc"],
        keep=False,
    )
    if duplicate_mask.any():
        duplicate_values = (
            df.loc[duplicate_mask, ["IdDocumento", "IdRigaDoc"]]
            .drop_duplicates()
            .head(20)
            .apply(lambda row: f"{row['IdDocumento']}:{row['IdRigaDoc']}", axis=1)
            .tolist()
        )
        raise ValueError(
            "Chiave IdDocumento/IdRigaDoc duplicata in vwESOrdiniForCLavAperti: "
            + ", ".join(duplicate_values)
        )

    df["synced_at"] = synced_at

    return df[needed_cols + ["synced_at"]].copy()


def build_ordini_cliente_aperti(df_ordini: pd.DataFrame) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    needed_cols = [
        "IdDocumento",
        "IdRigaDoc",
        "CodTipoDoc",
        "DataRegistrazione",
        "CodSerie",
        "NumRegistraz",
        "NumDocOriginale",
        "DataOriginale",
        "CodCliFor",
        "TipoRigaDoc",
        "CodArt",
        "DesArt",
        "DesEstesa",
        "DataConsegna",
        "UmDoc",
        "QTA_ORD",
        "QTA_CONS",
        "QTA_SALDO_DOC",
        "Commento_Riga_Saldata",
        "NotaInterna",
    ]

    for col in needed_cols:
        if col not in df_ordini.columns:
            df_ordini[col] = None

    df = df_ordini[needed_cols].copy()

    # La riga documento viene identificata dalla coppia IdDocumento + IdRigaDoc.
    df = df.dropna(subset=["IdDocumento", "IdRigaDoc"], how="any")
    df["IdDocumento"] = df["IdDocumento"].astype(str).str.strip()
    df["IdRigaDoc"] = df["IdRigaDoc"].astype(str).str.strip()
    df = df[(df["IdDocumento"] != "") & (df["IdRigaDoc"] != "")]

    text_cols = [
        "CodTipoDoc",
        "CodSerie",
        "NumRegistraz",
        "NumDocOriginale",
        "CodCliFor",
        "TipoRigaDoc",
        "CodArt",
        "DesArt",
        "DesEstesa",
        "UmDoc",
        "Commento_Riga_Saldata",
        "NotaInterna",
    ]
    for col in text_cols:
        df[col] = df[col].apply(
            lambda value: None if not _norm_text(value) else _norm_text(value)
        )

    # Normalizziamo le date come ISO YYYY-MM-DD[THH:MM:SS] per SQLite.
    for col in ["DataRegistrazione", "DataOriginale", "DataConsegna"]:

        def _date_to_iso(value):
            if value is None:
                return None
            try:
                if pd.isna(value):
                    return None
            except (TypeError, ValueError):
                pass
            if isinstance(value, pd.Timestamp):
                return value.isoformat()
            if isinstance(value, datetime):
                return value.isoformat()
            if isinstance(value, date):
                return value.isoformat()
            text = str(value).strip()
            return text or None

        df[col] = df[col].apply(_date_to_iso)

    for col in ["QTA_ORD", "QTA_CONS", "QTA_SALDO_DOC"]:
        df[col] = df[col].apply(
            lambda value: None if pd.isna(value) else _safe_float(value)
        )

    duplicate_mask = df.duplicated(
        subset=["IdDocumento", "IdRigaDoc"],
        keep=False,
    )
    if duplicate_mask.any():
        duplicate_values = (
            df.loc[duplicate_mask, ["IdDocumento", "IdRigaDoc"]]
            .drop_duplicates()
            .head(20)
            .apply(lambda row: f"{row['IdDocumento']}:{row['IdRigaDoc']}", axis=1)
            .tolist()
        )
        raise ValueError(
            "Chiave IdDocumento/IdRigaDoc duplicata in vwESOrdiniClienteAperti: "
            + ", ".join(duplicate_values)
        )

    df["synced_at"] = synced_at

    return df[needed_cols + ["synced_at"]].copy()


def _parse_distinta_materiale(value) -> list[dict]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return []
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            return []
    return []


def build_acq_fabbisogno_odp(df_input_odp: pd.DataFrame) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    if df_input_odp.empty:
        return pd.DataFrame(
            columns=[
                "IdDocumento",
                "IdRiga",
                "NumFase",
                "CodArt",
                "VarianteArt",
                "QuantitaNecessaria",
                "synced_at",
            ]
        )

    righe = []

    for _, row in df_input_odp.iterrows():
        id_documento = _norm_text(row.get("IdDocumento"))
        id_riga = _norm_text(row.get("IdRiga"))
        distinta = _parse_distinta_materiale(row.get("DistintaMateriale"))

        for comp in distinta:
            cod_art = _norm_text(comp.get("CodArt"))
            num_fase = _norm_text(comp.get("NumFase"))
            variante_art = _normalize_variante_lookup(comp.get("VarianteArt"))
            quantita = _safe_float(comp.get("Quantita"), 0.0)

            if not cod_art or not num_fase:
                continue

            # stessi esclusi del sync_input.py
            esclusi_codart = ELEMENTI_ESCLUSI.get("CodArt", [])
            if cod_art in esclusi_codart:
                continue

            righe.append(
                {
                    "IdDocumento": id_documento,
                    "IdRiga": id_riga,
                    "NumFase": num_fase,
                    "CodArt": cod_art,
                    "VarianteArt": variante_art,
                    "QuantitaNecessaria": quantita,
                    "synced_at": synced_at,
                }
            )

    if not righe:
        return pd.DataFrame(
            columns=[
                "IdDocumento",
                "IdRiga",
                "NumFase",
                "CodArt",
                "VarianteArt",
                "QuantitaNecessaria",
                "synced_at",
            ]
        )

    df = pd.DataFrame(righe)

    df = df.groupby(
        ["IdDocumento", "IdRiga", "NumFase", "CodArt", "VarianteArt"],
        as_index=False,
        dropna=False,
    )["QuantitaNecessaria"].sum()
    df["synced_at"] = synced_at
    return df


def build_acq_riepilogo_materiali(
    df_fabbisogno_odp: pd.DataFrame,
    df_articoli_cache: pd.DataFrame,
    df_giacenze_cache: pd.DataFrame,
) -> pd.DataFrame:
    synced_at = datetime.now(ZoneInfo(TIMEZONE or "Europe/Rome")).isoformat(
        timespec="seconds"
    )

    if df_fabbisogno_odp.empty:
        return pd.DataFrame(
            columns=[
                "IdDocumento",
                "IdRiga",
                "NumFase",
                "CodArt",
                "VarianteArt",
                "QuantitaNecessaria",
                "GiacenzaTotale",
                "LottoRiordino",
                "PuntoRiordino",
                "PianTempoApprovFisso",
                "DataPrevistaApprovvigionamento",
                "synced_at",
            ]
        )

    giac_tot = (
        df_giacenze_cache.groupby(
            ["CodArt", "VarianteArt"],
            as_index=False,
            dropna=False,
        )["Giacenza"]
        .sum()
        .rename(columns={"Giacenza": "GiacenzaTotale"})
    )

    df = df_fabbisogno_odp.copy()
    df["VarianteArt"] = df["VarianteArt"].apply(_normalize_variante_lookup)

    df = df.merge(
        giac_tot,
        on=["CodArt", "VarianteArt"],
        how="left",
    ).merge(
        df_articoli_cache[
            [
                "CodArt",
                "LottoRiordino",
                "PuntoRiordino",
                "PianTempoApprovFisso",
                "DataPrevistaApprovvigionamento",
            ]
        ],
        on="CodArt",
        how="left",
    )

    df["GiacenzaTotale"] = df["GiacenzaTotale"].fillna(0.0)
    df["LottoRiordino"] = df["LottoRiordino"].fillna(0.0)
    df["PuntoRiordino"] = df["PuntoRiordino"].fillna(0.0)
    df["PianTempoApprovFisso"] = df["PianTempoApprovFisso"].fillna(0).astype(int)
    df["synced_at"] = synced_at

    return df[
        [
            "IdDocumento",
            "IdRiga",
            "NumFase",
            "CodArt",
            "VarianteArt",
            "QuantitaNecessaria",
            "GiacenzaTotale",
            "LottoRiordino",
            "PuntoRiordino",
            "PianTempoApprovFisso",
            "DataPrevistaApprovvigionamento",
            "synced_at",
        ]
    ].copy()


# endregion

# region WRITE CACHE


def _replace_table(engine, table_name: str, df: pd.DataFrame):
    with engine.begin() as conn:
        conn.execute(sa.text(f"DELETE FROM {table_name}"))
        if not df.empty:
            df.to_sql(name=table_name, con=conn, if_exists="append", index=False)


def _record_removed_matricole(engine, current: pd.DataFrame) -> None:
    with engine.begin() as conn:
        previous = conn.execute(
            sa.text("SELECT CodMatricola, CodArt FROM matricole_macchine")
        ).fetchall()
        current_keys = set(current["CodMatricola"].astype(str))
        removed = [row for row in previous if str(row[0]) not in current_keys]
        if removed:
            conn.execute(
                sa.text(
                    "INSERT OR IGNORE INTO matricole_macchine_uscite "
                    "(CodMatricola, CodArt, uscita_at) "
                    "VALUES (:serial, :model, :exited_at)"
                ),
                [
                    {
                        "serial": str(row[0]),
                        "model": str(row[1]),
                        "exited_at": datetime.now(
                            ZoneInfo(TIMEZONE or "Europe/Rome")
                        ).isoformat(timespec="seconds"),
                    }
                    for row in removed
                ],
            )


def elaborazione_dati_acq():
    ensure_init()
    ensure_schema()

    df_articoli = leggi_view("vwESArticoli", colonna_filtro_esclusi="CodArt")
    df_giacenza = leggi_view("vwESGiacenza", colonna_filtro_esclusi="CodArt")
    df_matricole = leggi_view("vwESMatricole")
    df_clienti_fornitori = leggi_view("vwESClientiFornitori")
    df_ordini_for_clav = leggi_view("vwESOrdiniForCLavAperti")
    df_ordini_cliente = leggi_view("vwESOrdiniClienteAperti")
    df_input_odp_aperti = leggi_input_odp_aperti()

    df_acq_articoli = build_acq_articoli(df_articoli)
    df_acq_articoli_lookup = build_acq_articoli_lookup(
        df_articoli,
        df_giacenza,
    )
    df_acq_giacenze = build_acq_giacenze(df_giacenza)
    df_matricole_macchine = build_matricole_macchine(df_matricole)
    df_clienti_fornitori_cache = build_clienti_fornitori(df_clienti_fornitori)
    df_ordini_for_clav_cache = build_ordini_for_clav_aperti(df_ordini_for_clav)
    df_ordini_cliente_cache = build_ordini_cliente_aperti(df_ordini_cliente)
    df_acq_fabbisogno_odp = build_acq_fabbisogno_odp(df_input_odp_aperti)
    df_acq_riepilogo = build_acq_riepilogo_materiali(
        df_acq_fabbisogno_odp,
        df_acq_articoli,
        df_acq_giacenze,
    )

    _replace_table(sqlite_engine_acq, "acq_articoli", df_acq_articoli)
    _replace_table(sqlite_engine_acq, "acq_articoli_lookup", df_acq_articoli_lookup)
    _replace_table(sqlite_engine_acq, "acq_giacenze", df_acq_giacenze)
    _record_removed_matricole(sqlite_engine_acq, df_matricole_macchine)
    _replace_table(sqlite_engine_acq, "matricole_macchine", df_matricole_macchine)
    _replace_table(sqlite_engine_acq, "clienti_fornitori", df_clienti_fornitori_cache)
    _replace_table(
        sqlite_engine_acq, "ordini_for_clav_aperti", df_ordini_for_clav_cache
    )
    _replace_table(sqlite_engine_acq, "ordini_cliente_aperti", df_ordini_cliente_cache)
    _replace_table(sqlite_engine_acq, "acq_fabbisogno_odp", df_acq_fabbisogno_odp)
    _replace_table(sqlite_engine_acq, "acq_riepilogo_materiali", df_acq_riepilogo)

    logging.info(
        "Sync acquisti completato | articoli=%s | articoli_lookup=%s | giacenze=%s | matricole=%s | clienti_fornitori=%s | ordini_for_clav_aperti=%s | ordini_cliente_aperti=%s | fabbisogno_odp=%s | riepilogo=%s",
        len(df_acq_articoli),
        len(df_acq_articoli_lookup),
        len(df_acq_giacenze),
        len(df_matricole_macchine),
        len(df_clienti_fornitori_cache),
        len(df_ordini_for_clav_cache),
        len(df_ordini_cliente_cache),
        len(df_acq_fabbisogno_odp),
        len(df_acq_riepilogo),
    )


# endregion

# region SCHEDULAZIONE


def _in_time_window(now_t: time, start: time, end: time) -> bool:
    if start == end:
        return True
    if start < end:
        return start <= now_t < end
    return (now_t >= start) or (now_t < end)


def _is_allowed_datetime(
    now: datetime, start: time, end: time, allowed_weekdays: set[int]
) -> bool:
    if start < end or start == end:
        return (now.weekday() in allowed_weekdays) and _in_time_window(
            now.timetz().replace(tzinfo=None), start, end
        )

    now_t = now.timetz().replace(tzinfo=None)
    if now_t >= start:
        start_day = now.weekday()
    else:
        start_day = (now.weekday() - 1) % 7

    return (start_day in allowed_weekdays) and _in_time_window(now_t, start, end)


def seconds_until_next_allowed(
    start_h: int,
    end_h: int,
    allowed_weekdays: set[int],
    tz: ZoneInfo = ZoneInfo("Europe/Rome"),
    step_minutes: int = 1,
) -> int:
    if step_minutes <= 0:
        logging.warning("step_minutes=%s non valido: imposto a 1", step_minutes)
        step_minutes = 1

    start = time(start_h, 0)
    end = time(end_h, 0)

    now = datetime.now(tz)
    if _is_allowed_datetime(now, start, end, allowed_weekdays):
        return 0

    probe = now.replace(second=0, microsecond=0)
    limit = probe + timedelta(days=8)
    step = timedelta(minutes=step_minutes)

    while probe < limit:
        probe += step
        if _is_allowed_datetime(probe, start, end, allowed_weekdays):
            return int((probe - now).total_seconds())

    raise RuntimeError(
        "Impossibile trovare una prossima finestra: controlla parametri schedule."
    )


def wait_if_not_allowed(start_h: int, end_h: int, allowed_weekdays: set[int]) -> None:
    s = seconds_until_next_allowed(start_h, end_h, allowed_weekdays)
    if s > 0:
        logging.info(
            "Fuori schedule. Sleep ~%d min (fino a prossima finestra).", s // 60
        )
        time_mod.sleep(s)


def read_cycle() -> None:
    ensure_init()
    counter = 0
    logging.info("Inizio programma sync_acq")
    list_elapsed = []
    list_sleep = []

    try:
        while True:
            wait_if_not_allowed(START_H, END_H, ALLOWED_WEEKDAYS)
            start = time_mod.time()

            try:
                elaborazione_dati_acq()
            except Exception:
                logging.exception("Errore generico sync_acq")

            elapsed = time_mod.time() - start
            sleep_for = max(0.0, float(POLL_SECONDS_DEFAULT) - elapsed)
            logging.info(
                "Ciclo %i completato in %.2f s. Sleep %.2fs",
                counter,
                elapsed,
                sleep_for,
            )

            list_elapsed.append(elapsed)
            list_sleep.append(sleep_for)
            time_mod.sleep(sleep_for)
            counter += 1

    except KeyboardInterrupt:
        if list_elapsed:
            logging.info("Media tempo ciclo %.5f", statistics.mean(list_elapsed))
        if list_sleep:
            logging.info("Media tempo riposo %.5f", statistics.mean(list_sleep))


if __name__ == "__main__":
    start_all = time_mod.time()
    read_cycle()
    end_all = time_mod.time()
    logging.info("Tempo di funzionamento %4.1f m", ((end_all - start_all) / 60))
# endregion
