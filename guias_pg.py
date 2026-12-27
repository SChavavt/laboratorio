"""Solicitudes de guía de ventas dentro del control de laboratorio.

Aquí todo son solicitudes de guía (no pedidos de venta): "📋 Solicitar guía"
registra la solicitud en ``data_pedidos`` y "📦 Guías cargadas" muestra las que ya
tienen guía en Adjuntos_Guia; las que siguen con Adjuntos_Guia vacío van en el
expander "⏳ En espera de guía" de esa misma pestaña. Se escribe con el mismo
vendedor, ID y columnas que usa ARTTD JIMENA en app_v para que ventas, almacén y
esta vista lean exactamente las mismas solicitudes.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
import time
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Mapping, Sequence
from urllib.parse import quote, unquote, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import gspread
import pandas as pd
import streamlit as st
from google.oauth2.service_account import Credentials
from google_access import google_error_kind, google_error_text, limit_client, literal_text, run_gsheets_request
from streamlit.errors import StreamlitAPIException
from guias_clientes import (SavedAddress, build_client_directory, interior_key, parse_datetime_series,
                            saved_address_labels, street_interior, street_key, unique_labels)
from guias_lectura import UPLOAD_TYPES, Lectura, combinar_lecturas, leer_archivo, leer_texto, normalizar
from page_errors import show_load_error
from save_guard import uninterrupted
from user_permissions import can_edit_orders

SCOPE = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]
# Mismo archivo que abre app_v (GOOGLE_SHEET_ID); se puede cambiar en secrets.
DEFAULT_SPREADSHEET_ID = "1aWkSelodaz0nWfQx7FZAysGnIYGQFJxAN7RO3YgCiZY"
SHEET_PEDIDOS_OPERATIVOS = "data_pedidos"
SHEET_PEDIDOS_HISTORICOS = "datos_pedidos"

GUIDE_USER_ID = "ARTTDJIM01"
GUIDE_VENDOR_NAME = "ARTTD JIMENA"
SCHAVA_VENDOR_NAME = "SCHAVA"
GUIDE_VENDORS = (SCHAVA_VENDOR_NAME, GUIDE_VENDOR_NAME)
TIPO_ENVIO_GUIA = "📋 Solicitudes de Guía"
ESTADO_INICIAL = "🟡 Pendiente"

APP_TIMEZONE = ZoneInfo("America/Mexico_City")
GUIDES_HISTORY_DAYS = 30
GUIDES_NOTICE_HOURS = 12
# El enlace se recuerda 30 min: al abrir la página le quedan entre 11.5 y 12 h.
GUIDE_LINK_HOURS = 12
GUIDES_REFRESH_COOLDOWN_SECONDS = 15

GUIDES_TAB_REQUEST = "📋 Solicitar guía"
GUIDES_TAB_LOADED = "📦 Guías cargadas"
GUIDES_TAB_LABELS = [GUIDES_TAB_REQUEST, GUIDES_TAB_LOADED]
GUIDES_PENDING_LABEL = "⏳ En espera de guía"
# Dónde se ven las solicitudes en espera: un expander dentro de Guías cargadas.
GUIDES_PENDING_LOCATION = f"{GUIDES_TAB_LOADED} › {GUIDES_PENDING_LABEL}"
GUIDES_REFRESH_TOKEN_KEY = "guides_refresh_token"
GUIDES_HISTORY_TOKEN_KEY = "guides_history_token"

# app_v agrega estas columnas a data_pedidos si faltan antes de registrar.
REQUIRED_ORDER_HEADERS = [
    "TD_Leal_Etapa",
    "Tipo_Venta",
    "Condicion_Venta_Terceros",
    "Anticipo_Credito",
    "Plazo_Credito_Meses",
    "Frecuencia_Pago_Credito",
    "Dia_Cobro_Credito",
    "Datos_Contacto_Credito",
    "Direccion_Guia_Retorno",
]
DHL_REQUIRED_FIELDS = (
    ("Nombre", "nombre"),
    ("Calle y número", "calle_numero"),
    ("Colonia", "colonia"),
    ("Código Postal", "codigo_postal"),
    ("Ciudad", "ciudad"),
    ("Estado", "estado"),
    ("País", "pais"),
    ("Teléfono", "telefono"),
)
DHL_OPTIONAL_FIELDS = (
    ("Interior / Depto", "interior"),
    ("Municipio / Alcaldía", "municipio"),
    ("Correo electrónico", "correo"),
    ("Referencias de dirección", "referencias"),
)
DEFAULT_COUNTRY = "México"
# Campo del formulario → nombre que se ve en el resumen del llenado rápido.
FORM_FIELD_LABELS = {
    key: "Destinatario" if key == "nombre" else label for label, key in (*DHL_REQUIRED_FIELDS, *DHL_OPTIONAL_FIELDS)
}
# Datos del lugar: si la dirección cambia y lo leído no los trae, son de la anterior.
PLACE_FIELDS = ("calle_numero", "colonia", "codigo_postal", "ciudad", "estado", "interior", "municipio", "referencias")

SOURCE_COLUMNS = [
    "ID_Pedido", "Cliente", "Vendedor_Registro", "Tipo_Envio", "Estado",
    "Fecha_Entrega", "Hora_Registro", "Folio_Factura", "id_vendedor",
    "Completados_Limpiado", "Adjuntos_Guia", "Fecha_Completado",
    # Dirección DHL de solicitudes y ventas: de aquí sale el buscador de clientes anteriores.
    "Direccion_Guia_Retorno",
]
GUIDE_COLUMNS = [
    "ID_Pedido", "Cliente", "Vendedor_Registro", "Tipo_Envio", "Estado",
    "Fecha_Entrega", "Hora_Registro", "Folio_Factura", "Adjuntos_Guia",
    "URLs_Guia", "Ultima_Guia", "Fuente", "id_vendedor", "Completados_Limpiado",
    "Hora_Registro_dt", "Fecha_Entrega_dt", "Fecha_Filtro_Referencia", "Folio_O_ID", "Fecha_Completado_dt",
]
# Nombre visible de cada hoja: en esta vista no se habla de pedidos.
SOURCE_LABELS = {SHEET_PEDIDOS_OPERATIVOS: "En curso", SHEET_PEDIDOS_HISTORICOS: "Histórico"}
# Columna del dataset → encabezado visible en la tabla de Guías cargadas.
TABLE_COLUMNS = {
    "Folio_O_ID": "Folio / ID",
    "Cliente": "Destinatario",
    "Vendedor_Registro": "Solicitó",
    "Estado": "Estado",
    "Fecha": "Fecha de solicitud",
    "Fuente": "Registro",
}
PENDING_COLUMNS = [
    "ID_Pedido", "Cliente", "Vendedor_Registro", "Tipo_Envio", "Estado", "Fecha_Entrega",
    "Hora_Registro", "Folio_Factura", "Fuente", "id_vendedor", "Hora_Registro_dt",
    "Fecha_Entrega_dt", "Fecha_Filtro_Referencia", "Folio_O_ID",
]
# Columna calculada → encabezado visible en la tabla de solicitudes en espera.
PENDING_TABLE_COLUMNS = {
    "Folio_O_ID": "Folio / ID",
    "Cliente": "Destinatario",
    "Vendedor_Registro": "Solicitó",
    "Estado": "Estado",
    "Solicitada": "Solicitada",
    "Espera": "En espera",
}
OFFICE_PREVIEW_EXTENSIONS = {".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx"}
INLINE_CONTENT_TYPES = {
    ".pdf": "application/pdf",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
}


# ==============================
# Utilidades
# ==============================
def app_now() -> datetime:
    """Hora de Ciudad de México sin tzinfo, igual que Hora_Registro en Sheets."""

    return datetime.now(APP_TIMEZONE).replace(tzinfo=None)


def app_today() -> date:
    return app_now().date()


def clean_cell(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    return "" if text.lower() in {"nan", "none", "nat"} else text


def normalize_vendor_id(value: Any) -> str:
    return str(value or "").strip().upper()


def rerun_active_tab() -> None:
    """Recalcula la pestaña activa; fuera de un fragmento recarga la app completa."""
    try:
        st.rerun(scope="fragment")
    except StreamlitAPIException:
        st.rerun()


# ==============================
# Configuración y conexión
# ==============================
def _secret_section(source: Any, name: str) -> Mapping[str, Any]:
    section = source.get(name, {}) if hasattr(source, "get") else {}
    return section if hasattr(section, "get") else {}


def _secret_source(secret_source: Any | None) -> Any:
    return st.secrets if secret_source is None and hasattr(st, "secrets") else (secret_source or {})


def configured_spreadsheet_id(secret_source: Any | None = None) -> str:
    """Usa una clave propia para no tocar los sheet_id de aparatos ni alineadores."""

    source = _secret_source(secret_source)
    gsheets = _secret_section(source, "gsheets")
    for key in ("ventas_sheet_id", "guias_sheet_id"):
        value = clean_cell(gsheets.get(key, ""))
        if value:
            return value
    value = clean_cell(source.get("ventas_sheet_id", "") if hasattr(source, "get") else "")
    return value or DEFAULT_SPREADSHEET_ID


def configured_credentials_info(secret_source: Any | None = None) -> dict[str, Any]:
    """Cuenta de servicio del laboratorio, o una propia de ventas si se configura."""

    gsheets = _secret_section(_secret_source(secret_source), "gsheets")
    raw = gsheets.get("ventas_google_credentials") or gsheets["google_credentials"]
    info = dict(raw) if hasattr(raw, "keys") else json.loads(str(raw))
    if "private_key" in info:
        info["private_key"] = str(info["private_key"]).replace("\\n", "\n").strip()
    return info


def _get_gs_client():
    credentials = Credentials.from_service_account_info(configured_credentials_info(), scopes=SCOPE)
    return limit_client(gspread.authorize(credentials))


@st.cache_resource
def get_spreadsheet():
    client = _get_gs_client()
    return run_gsheets_request(lambda: client.open_by_key(configured_spreadsheet_id()))


@st.cache_resource
def get_worksheet(sheet_name: str):
    spreadsheet = get_spreadsheet()
    return run_gsheets_request(lambda: spreadsheet.worksheet(sheet_name))


# ==============================
# Registro de solicitudes
# ==============================
def build_dhl_mexico_address_payload(address: Mapping[str, Any]) -> str:
    """Serializa la dirección como app_v: una línea "Etiqueta: valor" por campo."""

    rows = []
    for label, key in (*DHL_REQUIRED_FIELDS, *DHL_OPTIONAL_FIELDS):
        value = str(address.get(key, "") or "").strip()
        if value:
            rows.append(f"{label}: {value}")
    return "\n".join(rows)


def get_missing_dhl_mexico_required_fields(address: Mapping[str, Any]) -> list[str]:
    return [label for label, key in DHL_REQUIRED_FIELDS if not str(address.get(key, "") or "").strip()]


def build_submission_identity(now: datetime | None = None) -> tuple[str, str]:
    """ID_Pedido y Hora_Registro con el mismo formato que app_v."""

    now = now or app_now()
    pedido_id = f"PED-{now:%Y%m%d%H%M%S}-{uuid.uuid4().hex[:8].upper()}"
    return pedido_id, now.strftime("%Y-%m-%d %H:%M:%S")


def build_guide_request_values(
    headers: Sequence[str],
    *,
    pedido_id: str,
    hora_registro: str,
    cliente: str,
    folio_factura: str,
    comentario: str,
    direccion_guia: str,
    fecha_entrega: date,
) -> list[str]:
    """Arma el renglón exactamente como lo guarda app_v para ARTTD JIMENA.

    Las columnas de pago, crédito y casos especiales quedan vacías porque una
    solicitud de guía no es una venta. Lo escrito a mano va como texto: Sheets
    tomaba por fórmula una indicación como "- 2 cajas" y almacén veía #ERROR!.
    """

    values_by_header = {
        "ID_Pedido": pedido_id,
        "Hora_Registro": hora_registro,
        "Vendedor": GUIDE_VENDOR_NAME,
        "Vendedor_Registro": GUIDE_VENDOR_NAME,
        "Cliente": literal_text(cliente),
        "RegistroCliente": literal_text(cliente),
        "Folio_Factura": literal_text(folio_factura),
        "Tipo_Venta": "Venta TD",
        "TD_Leal_Etapa": "NO APLICA",
        "Tipo_Envio": TIPO_ENVIO_GUIA,
        "Fecha_Entrega": fecha_entrega.strftime("%Y-%m-%d"),
        "Comentario": literal_text(comentario),
        "Estado": ESTADO_INICIAL,
        "Aplica_Pago": "No",
        "Direccion_Guia_Retorno": direccion_guia,
    }
    return [
        GUIDE_USER_ID if str(header).lower() == "id_vendedor" else values_by_header.get(header, "")
        for header in headers
    ]


def ensure_order_headers(worksheet) -> list[str]:
    headers = run_gsheets_request(lambda: worksheet.row_values(1))
    if not headers:
        raise ValueError(f"La hoja {SHEET_PEDIDOS_OPERATIVOS} está vacía.")
    missing = [column for column in REQUIRED_ORDER_HEADERS if column not in headers]
    if missing:
        run_gsheets_request(lambda: worksheet.update("A1", [headers + missing]))
        headers = run_gsheets_request(lambda: worksheet.row_values(1))
    return headers


def _column_letters(number: int) -> str:
    letters = ""
    while number > 0:
        number, remainder = divmod(number - 1, 26)
        letters = chr(ord("A") + remainder) + letters
    return letters


def appended_range_start(response: Any) -> tuple[int, int] | None:
    """(renglón, columna) donde Sheets escribió el append, p. ej. AF53 → (53, 32)."""

    updates = response.get("updates") if isinstance(response, Mapping) else None
    if not isinstance(updates, Mapping):
        return None
    cell_range = str(updates.get("updatedRange") or "").rsplit("!", 1)[-1]
    match = re.match(r"\$?([A-Za-z]+)\$?(\d+)", cell_range)
    if not match:
        return None
    column = 0
    for char in match.group(1).upper():
        column = column * 26 + (ord(char) - ord("A") + 1)
    return int(match.group(2)), column


def realign_appended_row(worksheet, response: Any, values: Sequence[Any]) -> None:
    """Regresa a la columna A un renglón que Sheets anexó recorrido (igual que app_v)."""

    start = appended_range_start(response)
    if not start or start[1] == 1:
        return
    row, column = start
    last_column = column + len(values) - 1
    misplaced = f"{_column_letters(column)}{row}:{_column_letters(last_column)}{row}"
    left_cells = worksheet.get(f"A{row}:{_column_letters(column - 1)}{row}")
    if any(str(cell).strip() for left_row in left_cells for cell in left_row):
        worksheet.batch_clear([misplaced])
        raise ValueError(
            f"Google Sheets anexó la solicitud recorrida en {misplaced}; "
            "se borró para no mezclarlo con otro renglón."
        )
    padded = list(values) + [""] * (last_column - len(values))
    worksheet.update(
        f"A{row}:{_column_letters(last_column)}{row}", [padded], value_input_option="USER_ENTERED"
    )


def append_row_with_confirmation(worksheet, values: Sequence[Any], pedido_id: str, id_col_index: int,
                                 retries: int = 5, base_delay: float = 1.0) -> None:
    """Agrega el renglón una sola vez: si el ID ya existe no lo vuelve a escribir.

    Si Google contestó en qué renglón lo agregó y luego no deja releer, vale esa
    respuesta: decir que no se registró hacía capturar otra vez la solicitud.
    """

    last_error: Exception | None = None
    for attempt in range(retries):
        try:
            if pedido_id in worksheet.col_values(id_col_index + 1):
                return
            # "A1" ancla el append a la tabla que inicia en la columna A.
            response = worksheet.append_row(list(values), value_input_option="USER_ENTERED", table_range="A1")
            realign_appended_row(worksheet, response, values)
            try:
                written = pedido_id in worksheet.col_values(id_col_index + 1)
            except Exception as exc:
                if google_error_kind(exc) not in {"quota", "down"} or not appended_range_start(response):
                    raise
                written = True
            if written:
                return
            raise RuntimeError("La escritura no se confirmó")
        except Exception as exc:
            last_error = exc
            time.sleep(base_delay * (attempt + 1))
    raise RuntimeError(f"No se pudo confirmar la escritura en Google Sheets: {last_error}") from last_error


def request_fingerprint(request: Mapping[str, Any]) -> str:
    return hashlib.sha256(json.dumps(request, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def submission_identity_for(request: Mapping[str, Any]) -> tuple[str, str]:
    """Reutiliza el ID si se reenvía la misma solicitud tras un error de conexión.

    Así un reintento no duplica el renglón cuando la primera escritura sí llegó.
    La fecha no cuenta para reconocerla: la pone la app y cambia a medianoche. La
    hora se renueva por si el renglón apenas se va a escribir.
    """

    fingerprint = request_fingerprint({key: value for key, value in request.items() if key != "fecha_entrega"})
    pedido_id, hora_registro = build_submission_identity()
    pending = st.session_state.get("guides_pending_identity") or {}
    if pending.get("fingerprint") == fingerprint:
        return pending["pedido_id"], hora_registro
    st.session_state["guides_pending_identity"] = {"fingerprint": fingerprint, "pedido_id": pedido_id}
    return pedido_id, hora_registro


def register_guide_request(request: Mapping[str, Any]) -> tuple[str, str]:
    """Escribe la solicitud en data_pedidos y devuelve (destinatario, ID)."""

    address = request["direccion"]
    cliente = str(address.get("nombre", "") or "").strip()
    pedido_id, hora_registro = submission_identity_for(request)
    worksheet = get_worksheet(SHEET_PEDIDOS_OPERATIVOS)
    headers = ensure_order_headers(worksheet)
    if "ID_Pedido" not in headers:
        raise ValueError(f"No se encontró la columna ID_Pedido en {SHEET_PEDIDOS_OPERATIVOS}.")
    values = build_guide_request_values(
        headers,
        pedido_id=pedido_id,
        hora_registro=hora_registro,
        cliente=cliente,
        folio_factura=str(request.get("folio_factura", "") or "").strip(),
        comentario=str(request.get("comentario", "") or "").strip(),
        direccion_guia=build_dhl_mexico_address_payload(address),
        fecha_entrega=request["fecha_entrega"],
    )
    append_row_with_confirmation(worksheet, values, pedido_id, headers.index("ID_Pedido"))
    # Para todas las sesiones: quien recargó mientras se registraba la ve en espera.
    read_current_sheet.clear()
    st.session_state.pop("guides_pending_identity", None)
    return cliente, pedido_id


@uninterrupted
def save_guide_request(request: Mapping[str, Any], version: int) -> None:
    """Registra la solicitud y deja listos su aviso y un formulario vacío.

    Todo junto, sin que Streamlit lo corte: si la persona abre otra pestaña o vista
    mientras se registra, al volver ve que sí quedó y no la captura otra vez.
    """

    # Si la página se vuelve a cargar a medio registro (regresó la señal), el mismo
    # formulario se puede enviar otra vez: espera al primero y no agrega otro renglón.
    with st.session_state.setdefault("guides_save_lock", threading.Lock()):
        if st.session_state.get("guides_form_version", 0) != version:
            return
        destinatario, pedido_id = register_guide_request(request)
        st.session_state["guides_request_success"] = (
            f"✅ Solicitud de guía registrada para {destinatario} (ID {pedido_id})."
        )
        st.session_state["guides_request_celebrate"] = True
        st.session_state.pop(autofill_note_key(version), None)
        st.session_state.pop(previous_place_key(version), None)
        st.session_state["guides_form_version"] = version + 1
        # Relee data_pedidos para que la nueva solicitud ya aparezca en En espera.
        st.session_state[GUIDES_REFRESH_TOKEN_KEY] = time.time()


# ==============================
# Guías cargadas
# ==============================
def values_to_dataframe(values: Sequence[Sequence[Any]]) -> pd.DataFrame:
    """get_all_values → DataFrame, tolerando encabezados vacíos o repetidos."""

    if not values:
        return pd.DataFrame()
    headers: list[str] = []
    seen: dict[str, int] = {}
    for index, raw in enumerate(values[0], start=1):
        base = str(raw).strip() or f"col_{index}"
        count = seen.get(base, 0)
        seen[base] = count + 1
        headers.append(base if count == 0 else f"{base}_{count + 1}")
    width = len(headers)
    rows = [list(row[:width]) + [""] * (width - len(row[:width])) for row in values[1:]]
    return pd.DataFrame(rows, columns=headers)


def _read_sheet(sheet_name: str) -> pd.DataFrame:
    """Una hoja de solicitudes, sólo con las columnas útiles."""

    try:
        worksheet = get_worksheet(sheet_name)
    except gspread.exceptions.WorksheetNotFound:
        return pd.DataFrame()
    df = values_to_dataframe(run_gsheets_request(worksheet.get_all_values))
    return df[[column for column in SOURCE_COLUMNS if column in df.columns]].copy()


# Cada hoja se guarda aparte: registrar sólo cambia data_pedidos, y el histórico es
# mucho más grande para volver a bajarlo cada vez.
@st.cache_data(ttl=60, show_spinner=False)
def read_current_sheet(refresh_token: float | None = None) -> pd.DataFrame:
    _ = refresh_token
    return _read_sheet(SHEET_PEDIDOS_OPERATIVOS)


@st.cache_data(ttl=60, show_spinner=False)
def read_history_sheet(refresh_token: float | None = None) -> pd.DataFrame:
    _ = refresh_token
    return _read_sheet(SHEET_PEDIDOS_HISTORICOS)


def read_guides_sources(
    refresh_tokens: tuple[float | None, float | None] = (None, None),
) -> dict[str, pd.DataFrame]:
    """Las hojas donde viven las solicitudes; un token distinto relee la suya."""

    current_token, history_token = refresh_tokens
    return {
        SHEET_PEDIDOS_HISTORICOS: read_history_sheet(history_token),
        SHEET_PEDIDOS_OPERATIVOS: read_current_sheet(current_token),
    }


def _with_columns(df: pd.DataFrame | None, columns: Sequence[str]) -> pd.DataFrame:
    df = pd.DataFrame() if df is None else df.copy()
    for column in columns:
        if column not in df.columns:
            df[column] = ""
    return df.fillna("").astype(str)


def _with_request_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Fechas de solicitud y Folio / ID; deja primero las solicitudes más recientes."""

    df["Hora_Registro_dt"] = parse_datetime_series(df["Hora_Registro"])
    df["Fecha_Entrega_dt"] = parse_datetime_series(df["Fecha_Entrega"])
    df["Fecha_Filtro_Referencia"] = df["Hora_Registro_dt"].fillna(df["Fecha_Entrega_dt"])
    df["Folio_O_ID"] = df["Folio_Factura"].str.strip().mask(df["Folio_Factura"].str.strip().eq(""),
                                                             df["ID_Pedido"].str.strip())
    return df.sort_values("Fecha_Filtro_Referencia", ascending=False, na_position="last", kind="stable")


def _guide_requests(sources: Mapping[str, pd.DataFrame], *, with_guide: bool) -> pd.DataFrame | None:
    """Solicitudes de guía de ambas hojas, separadas sólo por Adjuntos_Guia.

    Con contenido en Adjuntos_Guia almacén ya subió la guía; vacía, todavía no. De
    esas, las canceladas ya no esperan nada (ver ``cancelled_requests``).
    """

    frames = []
    for sheet_name in (SHEET_PEDIDOS_HISTORICOS, SHEET_PEDIDOS_OPERATIVOS):
        df = _with_columns(sources.get(sheet_name), SOURCE_COLUMNS)
        df["Adjuntos_Guia"] = df["Adjuntos_Guia"].str.strip()
        has_guide = df["Adjuntos_Guia"].ne("")
        keep = df["Tipo_Envio"].str.strip().eq(TIPO_ENVIO_GUIA) & (has_guide if with_guide else ~has_guide)
        part = df[keep].copy()
        if not part.empty:
            part["Fuente"] = sheet_name
            frames.append(part)
    return _with_request_dates(pd.concat(frames, ignore_index=True)) if frames else None


def split_guide_urls(cell: Any) -> list[str]:
    """Guías de una celda de Adjuntos_Guia, en orden; la última es la vigente.

    Se separa sólo donde empieza otro enlace, porque el nombre de un archivo puede
    llevar coma, y se tolera una celda corregida a mano (saltos de línea, ";").
    """

    text = clean_cell(cell)
    links = re.split(r"(?=https?://)", text, flags=re.IGNORECASE)
    parts = links if len(links) > 1 else text.split(",")
    urls = [url for url in (part.strip(" \t\r\n,;") for part in parts) if url]
    # Un enlace repetido cuenta una vez, en su último lugar.
    return list(dict.fromkeys(reversed(urls)))[::-1]


def guide_ready_dates(df: pd.DataFrame) -> pd.Series:
    """Cuándo quedó lista cada guía: Fecha_Completado o, si no se sabe, Hora_Registro.

    Una fecha sin hora se lee como las 00:00; sólo ésa no cuenta desde antes de haberse
    solicitado: así no quita el aviso de una guía recién cargada ni lo hace durar de más.
    """

    requested = df["Hora_Registro_dt"]
    # Con día/mes, el lector tomaría 05/12 por el 12 de mayo: se le da mes/día.
    text = df["Fecha_Completado"].str.replace(r"^\s*(\d{1,2})([/-])(\d{1,2})\2", r"\3/\1/", regex=True)
    completed = parse_datetime_series(text)
    # Una hora sola ("09:30") no dice el día: se leería como de hoy, y avisaría todos los
    # días. Si la columna es de fecha y hora, Google la muestra como del 30/12/1899.
    has_day = text.str.replace(r"\d{1,2}(:\d{2})+\S*", "", regex=True).str.contains(r"\d")
    completed = completed.where(has_day & completed.dt.year.gt(1900))
    too_early = completed.eq(completed.dt.normalize()) & completed.lt(requested)
    return completed.mask(too_early, requested).fillna(requested)


def build_guides_dataset(sources: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
    """Solicitudes de guía a las que almacén ya les subió la guía en Adjuntos_Guia."""

    df = _guide_requests(sources, with_guide=True)
    if df is None:
        return pd.DataFrame(columns=GUIDE_COLUMNS)
    df["URLs_Guia"] = df["Adjuntos_Guia"]
    df["Ultima_Guia"] = df["URLs_Guia"].map(lambda text: (split_guide_urls(text) or [""])[-1])
    df["Fecha_Completado_dt"] = guide_ready_dates(df)
    return df[GUIDE_COLUMNS].reset_index(drop=True)


def cancelled_requests(df: pd.DataFrame) -> pd.Series:
    """Cuáles están canceladas según su Estado ("🟣 Cancelado", con o sin emoji)."""

    return df["Estado"].map(lambda status: "cancelad" in normalizar(status)).astype(bool)


def build_pending_dataset(sources: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
    """Solicitudes sin nada en Adjuntos_Guia: primero las que esperan guía y al final las canceladas."""

    df = _guide_requests(sources, with_guide=False)
    if df is None:
        return pd.DataFrame(columns=PENDING_COLUMNS)
    waiting_first = cancelled_requests(df).sort_values(kind="stable").index
    return df.loc[waiting_first, PENDING_COLUMNS].reset_index(drop=True)


def format_waiting_time(since: Any, now: datetime | None = None) -> str:
    """Cuánto lleva en espera una solicitud: "25 min", "3 h" o "2 días"."""

    if since is None or pd.isna(since):
        return ""
    minutes = max(int(((now or app_now()) - since).total_seconds() // 60), 0)
    if minutes < 60:
        return f"{minutes} min"
    hours = minutes // 60
    if hours < 24:
        return f"{hours} h"
    days = hours // 24
    return f"{days} día" if days == 1 else f"{days} días"


def pending_table(pending: pd.DataFrame, now: datetime | None = None) -> pd.DataFrame:
    """Tabla visible de las solicitudes sin guía; una cancelada ya no lleva tiempo en espera."""

    now = now or app_now()
    requested = pending["Fecha_Filtro_Referencia"]
    has_time = pending["Hora_Registro_dt"].notna()
    table = pending.assign(
        Solicitada=requested.dt.strftime("%d/%m/%y %H:%M").where(has_time, requested.dt.strftime("%d/%m/%y")),
        Espera=requested.map(lambda value: format_waiting_time(value, now)).mask(cancelled_requests(pending), ""),
    )
    table["Solicitada"] = table["Solicitada"].fillna("")
    return table[list(PENDING_TABLE_COLUMNS)].rename(columns=PENDING_TABLE_COLUMNS)


def guide_key(row: pd.Series) -> str:
    reference = str(row.get("ID_Pedido", "")).strip() or str(row.get("Folio_Factura", "")).strip()
    return f"{row.get('Fuente', '')}::{reference}::{str(row.get('Adjuntos_Guia', '')).strip()}"


def is_new_guide(df: pd.DataFrame, now: datetime | None = None, id_vendedor: str = GUIDE_USER_ID) -> pd.Series:
    """Cuáles anuncia el aviso: guía lista en las últimas 12 h, del ID de vendedor y sin limpiar."""

    now = now or app_now()
    return (
        df["id_vendedor"].map(normalize_vendor_id).eq(id_vendedor)
        & df["Completados_Limpiado"].astype(str).str.strip().eq("")
        & df["Fecha_Completado_dt"].notna()
        & (df["Fecha_Completado_dt"] >= now - timedelta(hours=GUIDES_NOTICE_HOURS))
    )


def summarize_session_guides(df: pd.DataFrame, now: datetime | None = None,
                             id_vendedor: str = GUIDE_USER_ID) -> dict[str, Any]:
    """Cuántas guías nuevas hay, para quién son y cuáles."""

    if df.empty:
        return {"total": 0, "clientes": [], "keys": []}
    rows = df[is_new_guide(df, now, id_vendedor)]
    keys = sorted({guide_key(row) for _, row in rows.iterrows()})
    clients = [client for client in rows["Cliente"].astype(str).str.strip() if client]
    return {"total": len(keys), "clientes": list(dict.fromkeys(clients)), "keys": keys}


def format_clients_preview(clients: Sequence[str]) -> str:
    preview = ", ".join(clients[:2])
    if len(clients) > 2:
        preview = f"{preview} y {len(clients) - 2} más"
    return preview


def recent_guides(df: pd.DataFrame, now: datetime | None = None) -> pd.DataFrame:
    """Sólo el último mes: mantiene la vista rápida, igual que app_v."""

    now = now or app_now()
    cutoff = now - timedelta(days=GUIDES_HISTORY_DAYS)
    reference = df["Fecha_Filtro_Referencia"]
    return df[reference.notna() & (reference >= cutoff)].copy()


def visible_vendor_guides(df: pd.DataFrame) -> pd.DataFrame:
    """ARTTD JIMENA sólo ve sus solicitudes y las de SCHAVA, como en app_v."""

    return df[df["Vendedor_Registro"].astype(str).str.strip().isin(GUIDE_VENDORS)].copy()


def apply_guides_filters(df: pd.DataFrame, *, vendor: str = "Todos", date_mode: str = "7d",
                         start: date | None = None, end: date | None = None,
                         day: date | None = None, today: date | None = None) -> pd.DataFrame:
    """date_mode: "range" (start-end), "7d" (últimos 7 días y las guías nuevas) o "day" (una fecha)."""

    today = today or app_today()
    dates = df["Fecha_Filtro_Referencia"].dt.date
    if date_mode == "range":
        if start and end and start <= end:
            df = df[dates.between(start, end)]
    elif date_mode == "7d":
        # Lo que anuncia el aviso se tiene que encontrar, aunque se haya pedido hace más días.
        df = df[dates.between(today - timedelta(days=6), today) | is_new_guide(df)]
    elif day:
        df = df[dates == day]
    if vendor != "Todos":
        df = df[df["Vendedor_Registro"] == vendor]
    return df.copy()


def guide_display_label(row: pd.Series) -> str:
    requested = row["Fecha_Filtro_Referencia"]
    when = f" · {requested:%d/%m/%y}" if pd.notna(requested) else ""
    return f"📋 {row['Folio_O_ID']} – {row['Cliente']} – {row['Vendedor_Registro']}{when}"


def guide_request_keys(guides: pd.DataFrame) -> list[str]:
    """Identifica cada solicitud sin depender de su renglón ni del texto que se ve."""

    ids = guides["ID_Pedido"].str.strip()
    return unique_labels(ids.where(ids.ne(""), guides["Folio_O_ID"]), "::" + guides["Fuente"])


def guide_display_labels(guides: pd.DataFrame) -> list[str]:
    """Las que se verían iguales llevan además la hora y, si hace falta, el final del ID y la hoja."""

    return unique_labels(
        [guide_display_label(row) for _, row in guides.iterrows()],
        guides["Hora_Registro_dt"].dt.strftime(" · %H:%M").fillna(""),
        " · …" + guides["ID_Pedido"].str.strip().str[-6:],
        " · " + guides["Fuente"].map(lambda source: SOURCE_LABELS.get(source, source)),
    )


def normalize_url(value: str) -> str:
    raw = clean_cell(value)
    parts = urlsplit(raw)
    if not parts.scheme or not parts.netloc:
        return raw
    return urlunsplit((parts.scheme, parts.netloc, quote(parts.path, safe="/%:@"),
                       quote(parts.query, safe="=&%:@"), quote(parts.fragment, safe="=&%:@")))


def file_name_from_url(value: str) -> str:
    cleaned = clean_cell(value).split("?")[0].split("#")[0]
    return unquote(cleaned.rsplit("/", 1)[-1]) or cleaned or "Archivo"


def _aws_config(secret_source: Any | None = None) -> dict[str, str]:
    """Credenciales para abrir guías en vista previa: [ventas_aws] o las del laboratorio."""

    source = _secret_source(secret_source)
    keys = ("aws_access_key_id", "aws_secret_access_key", "aws_region", "s3_bucket_name")
    for section in (_secret_section(source, "ventas_aws"), _secret_section(source, "aws"), source):
        config = {key: clean_cell(section.get(key, "")) for key in keys} if hasattr(section, "get") else {}
        if config and all(config.values()):
            return config
    return {}


@st.cache_data(ttl=1800, show_spinner=False)
def guide_browser_url(url: str) -> str:
    """Firma la URL de S3 para abrirla en el navegador en lugar de descargarla."""

    normalized = normalize_url(url)
    try:
        config = _aws_config()
    except Exception:
        return normalized
    parts = urlsplit(normalized)
    bucket, region = config.get("s3_bucket_name", ""), config.get("aws_region", "")
    hosts = {f"{bucket}.s3.{region}.amazonaws.com".casefold(), f"{bucket}.s3.amazonaws.com".casefold()}
    object_key = unquote(parts.path.lstrip("/"))
    if not config or parts.netloc.casefold() not in hosts or not object_key:
        return normalized
    file_name = object_key.rsplit("/", 1)[-1]
    extension = "." + file_name.rsplit(".", 1)[-1].lower() if "." in file_name else ""
    params = {
        "Bucket": bucket,
        "Key": object_key,
        "ResponseContentDisposition": f"inline; filename*=UTF-8''{quote(file_name)}",
    }
    if extension in INLINE_CONTENT_TYPES:
        params["ResponseContentType"] = INLINE_CONTENT_TYPES[extension]
    try:
        import boto3

        client = boto3.client(
            "s3",
            aws_access_key_id=config["aws_access_key_id"],
            aws_secret_access_key=config["aws_secret_access_key"],
            region_name=region,
        )
        signed = client.generate_presigned_url("get_object", Params=params, ExpiresIn=GUIDE_LINK_HOURS * 3600)
    except Exception:
        return normalized
    if extension in OFFICE_PREVIEW_EXTENSIONS:
        return f"https://docs.google.com/gview?url={quote(signed, safe='')}"
    return signed


# ==============================
# Interfaz
# ==============================
def apply_custom_css() -> None:
    """Complementa la paleta azul del chrome compartido con las piezas de esta vista."""

    st.markdown(
        """<style>
        .guides-section-title {
            display:inline-flex; align-items:center; gap:8px; margin:6px 0 10px;
            padding:7px 14px; border-radius:999px; background:#DCE8F9; border:1px solid #B8CDEE;
            color:#17325C; font-size:.86rem; font-weight:800; letter-spacing:.02em;
        }
        [data-testid="stBaseButton-primaryFormSubmit"] {
            background:linear-gradient(110deg,#2F76DA,#1B4F9C); border-color:#1F5DB8; color:#FFF;
            box-shadow:0 4px 12px #2F76DA2B;
        }
        [data-testid="stBaseButton-primaryFormSubmit"]:not(:disabled):hover {box-shadow:0 5px 16px #2F76DA4D;}
        /* El tema del repo es morado: en esta vista los campos también van en azul. */
        [data-testid="stTextInputRootElement"], [data-testid="stTextAreaRootElement"],
        [data-testid="stDateInputField"], [data-testid="stSelectbox"] .react-aria-ComboBox > [role="group"] {
            background-color:#E6EEFB !important; border-color:#C9D9F2 !important;
        }
        [data-testid="stTextInputRootElement"]:focus-within, [data-testid="stTextAreaRootElement"]:focus-within,
        [data-testid="stDateInputField"]:focus-within {border-color:#2F74D6 !important;}
        [data-testid="stExpander"] summary {background:#E4EDFB !important;}
        [data-testid="stFileUploaderDropzone"] {background:#E6EEFB; border:1px dashed #9DBBE8;}
        [data-testid="stCheckbox"] label:has(input:checked) > div:not([data-testid]) {
            background:#1F5DB8 !important; border-color:#1F5DB8 !important;
        }
        .guides-summary {
            display:flex; flex-wrap:wrap; gap:8px; margin:2px 0 12px;
        }
        .guides-summary span {
            border-radius:999px; padding:6px 12px; font-size:.8rem; font-weight:750;
            background:#E8F1FF; border:1px solid #BCD2F1; color:#1A4786;
        }
        /* El aviso de éxito flota fijo en pantalla: se ve aunque el formulario quede con scroll. */
        .st-key-guides_request_success_banner {
            position:fixed; left:50%; bottom:24px; transform:translateX(-50%); z-index:1000;
            width:min(620px, calc(100vw - 32px)); padding:14px 16px 12px; border-radius:16px;
            background:#E6F7EC; border:2px solid #2E9D62; box-shadow:0 14px 36px #1B6B4047;
            animation:guides-success-in 260ms ease-out;
        }
        .st-key-guides_request_success_banner [data-testid="stAlertContainer"] {
            background:#C9F0D8; color:#0F5132; font-size:1.02rem; font-weight:750;
        }
        .st-key-guides_request_success_banner [data-testid="stCaptionContainer"] {color:#1F6B45;}
        .st-key-guides_request_success_banner button {
            background:#1F8A52; border-color:#1F8A52; color:#FFF; font-weight:750;
        }
        .st-key-guides_request_success_banner button:hover {background:#17703F; border-color:#17703F; color:#FFF;}
        @keyframes guides-success-in {
            from {opacity:0; transform:translate(-50%, 16px);} to {opacity:1; transform:translate(-50%, 0);}
        }
        </style>""",
        unsafe_allow_html=True,
    )


def section_title(text: str) -> None:
    st.markdown(f'<div class="guides-section-title">{text}</div>', unsafe_allow_html=True)


def current_refresh_tokens() -> tuple[float | None, float | None]:
    """(data_pedidos, datos_pedidos): registrar renueva la primera; Actualizar guías, las dos."""

    return st.session_state.get(GUIDES_REFRESH_TOKEN_KEY), st.session_state.get(GUIDES_HISTORY_TOKEN_KEY)


def load_guides_datasets() -> tuple[pd.DataFrame, pd.DataFrame]:
    """(solicitudes con guía cargada, solicitudes en espera) del último mes, de una sola lectura.

    Los dos avisos salen de lo mismo que se lista: no se anuncia una guía que no se puede ver.
    """

    sources = read_guides_sources(current_refresh_tokens())
    return (visible_vendor_guides(recent_guides(build_guides_dataset(sources))),
            recent_guides(build_pending_dataset(sources)))


def own_pending(pending: pd.DataFrame) -> pd.DataFrame:
    return pending[pending["Vendedor_Registro"].astype(str).str.strip().eq(GUIDE_VENDOR_NAME)]


def render_guides_notice(dataset: pd.DataFrame, pending: pd.DataFrame) -> None:
    """Aviso arriba de las pestañas (el mismo que app_v, en términos de solicitudes)."""

    summary = summarize_session_guides(dataset)
    current_keys = set(summary["keys"])
    previous_keys = set(st.session_state.get("guides_home_keys") or [])
    new_keys = current_keys - previous_keys
    if previous_keys and new_keys:
        st.warning(f"🔔 Aviso rápido: almacén cargó {len(new_keys)} guía(s) nueva(s).")
    if summary["total"] > 0:
        preview = format_clients_preview(summary["clientes"])
        clients = f" Destinatarios: {preview}." if preview else ""
        st.info(f"📦 Aviso: tienes {summary['total']} solicitud(es) con guía cargada.{clients}")
    waiting = len(own_pending(pending[~cancelled_requests(pending)]))
    if waiting:
        st.info(f"⏳ Tienes {waiting} solicitud(es) en espera: almacén todavía no carga la guía. "
                f"Revísalas en {GUIDES_PENDING_LOCATION}.")
    st.session_state["guides_home_keys"] = sorted(current_keys)


def render_request_feedback() -> None:
    """Aviso verde que flota fijo en pantalla hasta que se acepta.

    El botón para registrar queda al final de un formulario largo; si el aviso
    fuera parte del flujo quedaría arriba, fuera de la vista.
    """

    message = st.session_state.get("guides_request_success")
    if not message:
        return
    if st.session_state.pop("guides_request_celebrate", False):
        st.balloons()
    with st.container(key="guides_request_success_banner"):
        st.success(message)
        st.caption(f"La encuentras en {GUIDES_PENDING_LOCATION} hasta que almacén suba la guía.")
        if st.button("✅ Aceptar y limpiar mensaje", key="guides_request_clear"):
            st.session_state.pop("guides_request_success", None)
            rerun_active_tab()


# ==============================
# Llenado rápido de la dirección
# ==============================
def form_key(field_name: str, version: int) -> str:
    return f"guides_{field_name}_{version}"


def autofill_note_key(version: int) -> str:
    return f"guides_autofill_note_{version}"


def previous_place_key(version: int) -> str:
    return f"guides_previous_place_{version}"


def saved_client_key(version: int) -> str:
    return f"guides_saved_client_{version}"


def autofill_form(address: Mapping[str, Any], version: int, *, replace: bool = False, folio: str = "") -> list[str]:
    """Pone en el formulario los datos leídos y devuelve qué campos llenó.

    Sin ``replace`` sólo se escriben los campos que se reconocieron y se respeta
    lo demás. Con ``replace`` (cliente anterior) los campos que la dirección no
    trae quedan vacíos. Si los datos son de otro destinatario que el ya escrito,
    también se reemplaza todo para no mezclar dos direcciones.
    """

    state = st.session_state
    current_name = clean_cell(state.get(form_key("nombre", version)))
    new_name = clean_cell(address.get("nombre"))
    if current_name and new_name and normalizar(current_name) != normalizar(new_name):
        replace = True
    # Leer otra vez la misma dirección (otro clic, o el texto y luego la factura) no quita el aviso.
    old_place = PLACE_FIELDS if is_another_address(address, version) else previous_place(version)
    filled, kept = [], {}
    for key, label in FORM_FIELD_LABELS.items():
        value, current = clean_cell(address.get(key)), clean_cell(state.get(form_key(key, version)))
        if value:
            state[form_key(key, version)] = value
            filled.append(label)
        elif replace:
            state[form_key(key, version)] = DEFAULT_COUNTRY if key == "pais" else ""
        elif current and key in old_place:
            kept[key] = current
    state[previous_place_key(version)] = kept
    if folio:
        state[form_key("folio", version)] = folio
        filled.append("Folio de factura")
    return filled


def is_another_address(address: Mapping[str, Any], version: int) -> bool:
    """La calle o el C.P. leídos no son los que ya estaban; escritos de otra forma cuentan como iguales."""

    for key, comparable in (("calle_numero", street_key), ("codigo_postal", lambda text: re.sub(r"\D", "", text))):
        old = comparable(clean_cell(st.session_state.get(form_key(key, version))))
        new = comparable(clean_cell(address.get(key)))
        if old and new and old != new:
            return True
    # Otro interior en el renglón de la misma calle ("… 100 Int. 305") también es otra dirección.
    new = street_interior(clean_cell(address.get("calle_numero")))
    old = {interior_key(clean_cell(st.session_state.get(form_key("interior", version)))),
           street_interior(clean_cell(st.session_state.get(form_key("calle_numero", version))))} - {""}
    return bool(new and old and new not in old)


def previous_place(version: int) -> list[str]:
    """Datos del lugar que quedaron de la dirección anterior y nadie ha cambiado en el formulario."""

    kept = st.session_state.get(previous_place_key(version)) or {}
    return [key for key, value in kept.items() if clean_cell(st.session_state.get(form_key(key, version))) == value]


def previous_address_warning(version: int) -> list[str]:
    kept = ", ".join(FORM_FIELD_LABELS[key] for key in previous_place(version))
    return [f"Quedaron datos de la dirección anterior: {kept}. Revísalos."] if kept else []


def missing_form_fields(version: int) -> list[str]:
    return [FORM_FIELD_LABELS[key] for _, key in DHL_REQUIRED_FIELDS
            if not clean_cell(st.session_state.get(form_key(key, version)))]


def set_autofill_note(version: int, *, source: str = "", filled: Sequence[str] = (),
                      warnings: Sequence[str] = (), detail: str = "") -> None:
    st.session_state[autofill_note_key(version)] = {
        "source": source, "filled": list(filled), "warnings": list(warnings),
        "missing": missing_form_fields(version) if filled else [], "detail": detail,
    }


def apply_reading(lectura: Lectura | None, warnings: Sequence[str], version: int) -> None:
    """Llena el formulario con lo leído de un texto o archivo y deja el resumen."""

    warnings = list(warnings)
    if lectura is None or not lectura.direccion:
        reason = f" ({lectura.motivo})" if lectura and lectura.motivo else ""
        source = lectura.fuente if lectura and lectura.fuente else "los archivos"
        warnings.append(f"No se reconoció una dirección de envío en {source}{reason}. "
                        "Revisa que traiga calle, colonia y C.P., o captura los datos a mano.")
        set_autofill_note(version, warnings=list(dict.fromkeys(warnings)))
        return
    if lectura.aviso:
        warnings.append(lectura.aviso)
    filled = autofill_form(lectura.direccion, version, folio=lectura.folio)
    set_autofill_note(version, source=lectura.fuente, filled=filled, warnings=list(dict.fromkeys(warnings)))
    # Otro origen de datos: el buscador de clientes anteriores ya no aplica.
    st.session_state[saved_client_key(version)] = None


def on_saved_client_selected(version: int, entries: Mapping[str, SavedAddress]) -> None:
    entry = entries.get(st.session_state.get(saved_client_key(version)) or "")
    if entry is None:
        return
    filled = autofill_form(entry.address, version, replace=True)
    detail = f"🗓 Último envío {entry.last_used:%d/%m/%y}" if entry.last_used else ""
    if entry.reference:
        detail += f" ({entry.reference})" if detail else f"🗓 Último envío: {entry.reference}"
    if entry.uses > 1:
        detail += f" · se le ha enviado {entry.uses} veces a esta dirección"
    set_autofill_note(version, source="su último envío", filled=filled, detail=detail)


def on_paste_fill(version: int) -> None:
    text = clean_cell(st.session_state.get(f"guides_paste_{version}"))
    if not text:
        set_autofill_note(version, warnings=["Pega primero el mensaje o correo con la dirección."])
        return
    lectura = leer_texto(text)
    apply_reading(lectura, [], version)


def on_files_fill(version: int) -> None:
    files = st.session_state.get(f"guides_files_{version}") or []
    if not files:
        set_autofill_note(version, warnings=["Sube primero la factura, nota de venta o captura."])
        return
    readings = []
    for uploaded in files:
        try:
            readings.append(leer_archivo(uploaded.name, uploaded.getvalue()))
        except Exception:
            # Un archivo raro no debe tumbar el formulario: se captura a mano.
            readings.append(Lectura(fuente=uploaded.name, motivo="no se pudo leer"))
    lectura, warnings = combinar_lecturas(readings)
    apply_reading(lectura, warnings, version)


def _markdown_text(text: str) -> str:
    """Texto literal en st.caption: "$" o "_" de un nombre de archivo no dan formato y los
    corchetes, que cierran los colores de Streamlit, pasan a paréntesis."""

    text = str(text).replace("[", "(").replace("]", ")")
    return re.sub(r"([\\`*_{}<>#|$~])", r"\\\1", text)


def render_autofill_note(version: int) -> None:
    note = st.session_state.get(autofill_note_key(version))
    if not note:
        return
    lines = []
    if note.get("filled"):
        lines.append(f":green[✅ Llenado con {_markdown_text(note['source'])}:] "
                     + ", ".join(_markdown_text(label) for label in note["filled"]))
    if note.get("detail"):
        lines.append(_markdown_text(note["detail"]))
    lines += [f":orange[⚠️ {_markdown_text(warning)}]"
              for warning in [*(note.get("warnings") or []), *previous_address_warning(version)]]
    if note.get("missing"):
        lines.append("⬜ Falta: " + ", ".join(note["missing"]))
    if note.get("filled"):
        lines.append("Revisa los datos abajo antes de registrar.")
    with st.container(key=f"guides_autofill_note_box_{version}"):
        st.caption("  \n".join(lines))


@st.cache_data(ttl=60, show_spinner=False)
def cached_client_directory(
    refresh_tokens: tuple[float | None, float | None] = (None, None),
) -> list[SavedAddress]:
    """Se arma una vez por lectura de las hojas, no en cada clic de la pestaña."""

    return build_client_directory(read_guides_sources(refresh_tokens))


def load_client_directory() -> list[SavedAddress] | None:
    """None si no se pudo armar: sin buscador, la solicitud se captura a mano como siempre."""

    try:
        return cached_client_directory(current_refresh_tokens())
    except Exception as exc:
        logging.getLogger("laboratorio").error("No se pudo armar la lista de clientes anteriores", exc_info=exc)
        return None


def render_quick_fill(version: int, directory: Sequence[SavedAddress] | None) -> None:
    """Cliente anterior, texto pegado o archivo: llenan la dirección del formulario."""

    with st.container(border=True, key=f"guides_quick_fill_{version}"):
        _render_quick_fill_tools(version, directory)


def _render_quick_fill_tools(version: int, directory: Sequence[SavedAddress] | None) -> None:
    section_title("⚡ Llenado rápido de la dirección")
    st.caption("Busca a un cliente al que ya se le envió, pega los datos tal como te los mandaron o sube "
               "la factura o una captura. Después revisa el formulario y registra.")
    if directory is None:
        st.caption("🔎 No se pudo leer la lista de clientes anteriores. Mientras tanto pega los datos, "
                   "sube un archivo o captura la dirección a mano.")
    elif directory:
        entries = {entry.key: entry for entry in directory}
        labels = dict(zip(entries, saved_address_labels(list(entries.values()))))
        st.selectbox(
            "🔎 Cliente anterior", list(entries), index=None, key=saved_client_key(version),
            format_func=labels.__getitem__,
            placeholder="Escribe el nombre del doctor o destinatario…",
            on_change=on_saved_client_selected, args=(version, entries),
            help="Clientes con solicitudes de guía o ventas con guía registradas. Cada solicitud que "
                 "registras aquí se guarda para la próxima vez.",
        )
    else:
        st.caption("🔎 Todavía no hay clientes con dirección guardada; cada solicitud que registres "
                   "quedará disponible aquí para la próxima vez.")
    paste_column, files_column = st.columns(2)
    with paste_column:
        st.text_area(
            "📋 Pegar datos de envío", key=f"guides_paste_{version}", height=150,
            placeholder="Pega aquí el mensaje de WhatsApp o el correo con la dirección, tal como te lo "
                        "mandaron. Si trae REMITENTE y DESTINATARIO, se usa el destinatario.",
        )
        st.button("🪄 Llenar con el texto", key=f"guides_paste_fill_{version}",
                  on_click=on_paste_fill, args=(version,))
    with files_column:
        st.file_uploader(
            "📎 Factura, nota de venta o captura", type=UPLOAD_TYPES, accept_multiple_files=True,
            key=f"guides_files_{version}",
            help="De la factura TD&S se toma el cliente, el folio y el recuadro «Consignado a». "
                 "También se leen capturas de WhatsApp y correos guardados en PDF.",
        )
        st.button("🪄 Leer archivos", key=f"guides_files_fill_{version}",
                  on_click=on_files_fill, args=(version,))
    render_autofill_note(version)


def render_request_tab(current_user: str = "Admin", lists_error: Exception | None = None) -> None:
    """Formulario de solicitud de guía DHL a nombre de ARTTD JIMENA.

    ``lists_error`` es la falla al leer las listas: se avisa, pero no impide registrar.
    """

    if not can_edit_orders(current_user):
        st.info("Tu acceso a Guías es de sólo lectura.")
        return
    st.subheader("📝 Nueva solicitud de guía")
    st.caption(
        f"La solicitud queda registrada a nombre de {GUIDE_VENDOR_NAME} en el Excel de ventas. "
        f"Puedes seguirla en {GUIDES_TAB_LOADED}: queda en «{GUIDES_PENDING_LABEL}» hasta que "
        "almacén suba la guía."
    )
    # En un contenedor fijo: al aparecer o quitarse, los avisos no mueven el formulario.
    with st.container():
        render_request_feedback()
        if lists_error is not None:
            st.warning(" ".join(filter(None, (
                "⚠️ No se pudieron leer las listas de solicitudes.", google_error_text(lists_error),
                "Lo que escribiste sigue aquí; puedes registrar la solicitud sin esperarlas."))))
    version = st.session_state.get("guides_form_version", 0)
    today = app_today()
    # País vive en session_state (no en value=) para que el llenado rápido lo cambie sin aviso.
    st.session_state.setdefault(form_key("pais", version), DEFAULT_COUNTRY)
    # Si las listas ya fallaron no se piden otra vez: sólo alargaría la espera.
    render_quick_fill(version, load_client_directory() if lists_error is None else None)

    def field(label: str, key: str, *, area: bool = False, container=st, **kwargs) -> str:
        widget = container.text_area if area else container.text_input
        return widget(label, key=f"guides_{key}_{version}", **kwargs)

    with st.form(f"guides_request_form_{version}"):
        section_title("🧾 Datos de la solicitud")
        first = st.columns(3)
        first[0].text_input("👤 Solicita", GUIDE_VENDOR_NAME, disabled=True,
                            key=f"guides_vendedor_{version}")
        first[1].text_input("🗓 Fecha de solicitud", f"{today:%d/%m/%Y}", disabled=True,
                            key=f"guides_fecha_{version}")
        folio = field("📄 Folio de factura (opcional)", "folio", container=first[2])
        comentario = field("💬 Indicaciones para la guía", "comentario", area=True,
                           help="Contenido, paquetería, horario o cualquier dato útil para almacén.")

        section_title("📬 Dirección de envío DHL")
        st.caption("Los campos con * son obligatorios para que almacén pueda generar la guía.")
        left, right = st.columns(2)
        address = {
            "nombre": field("Destinatario *", "nombre", container=left),
            "calle_numero": field("Calle y número *", "calle_numero", container=left),
            "colonia": field("Colonia *", "colonia", container=left),
            "codigo_postal": field("Código Postal *", "codigo_postal", container=left),
            "ciudad": field("Ciudad *", "ciudad", container=right),
            "estado": field("Estado *", "estado", container=right),
            "pais": field("País *", "pais", container=right),
            "telefono": field("Teléfono *", "telefono", container=right),
        }
        section_title("➕ Datos opcionales / recomendados")
        optional = st.columns(3)
        address["interior"] = field("Interior / Depto", "interior", container=optional[0])
        address["municipio"] = field("Municipio / Alcaldía", "municipio", container=optional[1])
        address["correo"] = field("Correo electrónico", "correo", container=optional[2])
        address["referencias"] = field("Referencias de dirección", "referencias", area=True)
        submitted = st.form_submit_button("📋 Registrar solicitud de guía", type="primary",
                                          key=f"guides_submit_{version}")

    if not submitted:
        return
    missing = get_missing_dhl_mexico_required_fields(address)
    if missing:
        labels = {"Nombre": "Destinatario"}
        st.warning("⚠️ La solicitud no se registró. Completa los datos obligatorios de la dirección.")
        st.write("Faltan: " + ", ".join(labels.get(item, item) for item in missing))
        return
    request = {"folio_factura": folio, "comentario": comentario, "direccion": address, "fecha_entrega": today}
    try:
        with st.spinner("Registrando la solicitud de guía..."):
            save_guide_request(request, version)
    except Exception as exc:
        logging.getLogger("laboratorio").error("No se pudo registrar la solicitud de guía", exc_info=exc)
        st.error("❌ No se pudo confirmar que la solicitud de guía quedó registrada.\n\n"
                 f"🔍 {google_error_text(exc) or f'Detalle: {exc}'}")
        st.info("Lo que escribiste sigue aquí. Vuelve a presionar Registrar solicitud de guía sin "
                "cambiar los datos: si ya había quedado registrada, no se duplica.")
        return
    rerun_active_tab()


def refresh_guides() -> None:
    last = st.session_state.get("guides_last_refresh", 0.0)
    if time.time() - last < GUIDES_REFRESH_COOLDOWN_SECONDS:
        st.session_state["guides_refresh_wait"] = True
        return
    now = time.time()
    st.session_state["guides_last_refresh"] = now
    st.session_state[GUIDES_REFRESH_TOKEN_KEY] = st.session_state[GUIDES_HISTORY_TOKEN_KEY] = now


def render_tab_guides_notice(guides: pd.DataFrame) -> None:
    """Aviso por ID de vendedor antes de aplicar filtros visuales, como app_v."""

    summary = summarize_session_guides(guides)
    rows = {guide_key(row): str(row.get("Cliente", "")).strip() or "Sin destinatario"
            for _, row in guides.iterrows()}
    current_keys = set(summary["keys"])
    previous_keys = set(st.session_state.get("guides_tab_keys") or [])
    new_keys = sorted(current_keys - previous_keys)
    if previous_keys and new_keys:
        clients = list(dict.fromkeys(rows.get(key, "Sin destinatario") for key in new_keys))
        detail = ", ".join(clients[:3]) + (f" y {len(clients) - 3} más" if len(clients) > 3 else "")
        st.success(f"🔔 Almacén cargó {len(new_keys)} guía(s) nueva(s) para tus solicitudes.")
        st.info(f"👤 Destinatarios con guía nueva: {detail}.")
        st.toast(f"🔔 Guías nuevas: {len(new_keys)}", icon="📦")
    elif current_keys:
        st.info(f"📦 Tienes {len(current_keys)} solicitud(es) con guía cargada en las últimas "
                f"{GUIDES_NOTICE_HOURS} h.")
    else:
        st.caption("Todavía no hay guías nuevas para tus solicitudes.")
    st.session_state["guides_tab_keys"] = sorted(current_keys)


def render_guide_link(row: pd.Series) -> None:
    """Botón a la última guía cargada, como app_v; si hay más, todas en un expander."""

    section_title("📎 Guía cargada")
    urls = split_guide_urls(row.get("URLs_Guia", ""))
    if not urls:
        st.warning("⚠️ No se encontró una URL válida para la guía.")
        return

    def link(url: str, number: str = "") -> None:
        st.link_button(f"📄 {number}{file_name_from_url(url)}", guide_browser_url(url),
                       key=f"guides_link_{number}{hashlib.sha256(url.encode()).hexdigest()[:10]}")

    link(urls[-1])
    if len(urls) > 1:
        with st.expander(f"Ver todas las guías ({len(urls)})"):
            for position, url in enumerate(urls, start=1):
                link(url, f"{position}. ")


def render_refresh_toolbar() -> None:
    toolbar = st.columns([1.2, 4])
    toolbar[0].button("🔄 Actualizar guías", on_click=refresh_guides, width="stretch")
    if st.session_state.pop("guides_refresh_wait", False):
        toolbar[1].caption("⏳ Espera unos segundos antes de volver a actualizar.")


def render_pending_expander(pending: pd.DataFrame) -> None:
    """Solicitudes a las que almacén todavía no les sube la guía, plegadas en Guías cargadas.

    Las canceladas se siguen viendo, pero no cuentan: nadie les va a subir la guía.
    """

    vendors = ["Todos", *GUIDE_VENDORS]
    if st.session_state.get("guides_pending_vendor") not in vendors:
        st.session_state["guides_pending_vendor"] = GUIDE_VENDOR_NAME
    vendor = st.session_state["guides_pending_vendor"]
    pending = visible_vendor_guides(pending)
    if vendor != "Todos":
        pending = pending[pending["Vendedor_Registro"].astype(str).str.strip().eq(vendor)]
    waiting = pending[~cancelled_requests(pending)]
    cancelled = len(pending) - len(waiting)
    # La key fija la identidad del expander: no se pliega cuando cambia el conteo del título.
    with st.expander(f"{GUIDES_PENDING_LABEL}: {len(waiting)}", key="guides_pending_expander"):
        st.caption("Almacén todavía no les sube la guía; en cuanto la suba, aparecen en la lista de "
                   f"guías cargadas. Se muestran las de los últimos {GUIDES_HISTORY_DAYS} días.")
        st.columns(2)[0].selectbox("👤 Solicitó", vendors, key="guides_pending_vendor")
        if waiting.empty:
            st.success("✅ No hay solicitudes en espera: almacén ya subió la guía de todas"
                       + (" las que no se cancelaron." if cancelled else "."))
        if cancelled:
            st.caption("La lista incluye 1 solicitud cancelada, que no cuenta como pendiente." if cancelled == 1 else
                       f"La lista incluye {cancelled} solicitudes canceladas, que no cuentan como pendientes.")
        if pending.empty:
            return
        now = app_now()
        oldest = waiting["Fecha_Filtro_Referencia"].min()
        if pd.notna(oldest):
            st.markdown('<div class="guides-summary"><span>🕒 La más antigua lleva '
                        f"{format_waiting_time(oldest, now)}</span></div>", unsafe_allow_html=True)
        st.dataframe(pending_table(pending, now), width="stretch", hide_index=True,
                     key="guides_pending_table")


def render_loaded_tab(guides: pd.DataFrame, pending: pd.DataFrame) -> None:
    st.subheader("📦 Solicitudes con guía cargada por almacén")
    render_refresh_toolbar()
    render_pending_expander(pending)

    if guides.empty:
        st.info("Todavía no hay solicitudes de guía con la guía cargada.")
        return
    counts = guides["Fuente"].value_counts().sort_index()
    st.markdown(
        '<div class="guides-summary">'
        + "".join(f"<span>{SOURCE_LABELS.get(source, source)}: {count}</span>"
                  for source, count in counts.items())
        + "</div>",
        unsafe_allow_html=True,
    )
    render_tab_guides_notice(guides)

    section_title("🔍 Filtros")
    st.caption(f"⚡ Por velocidad, sólo se muestran solicitudes de los últimos {GUIDES_HISTORY_DAYS} días.")
    today = app_today()
    minimum = today - timedelta(days=GUIDES_HISTORY_DAYS)
    # Los defaults viven en session_state (no en value=) para que Streamlit no
    # advierta al ajustarlos; una fecha fuera del último mes se sube al mínimo.
    defaults = {"guides_filter_7d": True, "guides_filter_start": today - timedelta(days=7),
                "guides_filter_end": today, "guides_filter_day": today}
    for key, default in defaults.items():
        st.session_state.setdefault(key, default)
        value = st.session_state[key]
        if isinstance(value, date) and value < minimum:
            st.session_state[key] = minimum
    vendor_column, date_column = st.columns(2)
    vendors = ["Todos", *GUIDE_VENDORS]
    if st.session_state.get("guides_filter_vendor") not in vendors:
        st.session_state["guides_filter_vendor"] = GUIDE_VENDOR_NAME
    vendor = vendor_column.selectbox("👤 Solicitó", vendors, key="guides_filter_vendor")
    with date_column:
        use_range = st.checkbox("🔁 Activar búsqueda por rango de fechas", key="guides_filter_range")
        if use_range and st.session_state.get("guides_filter_7d"):
            st.session_state["guides_filter_7d"] = False
        last_7 = st.checkbox("Mostrar últimos 7 días", key="guides_filter_7d", disabled=use_range)
        start = end = day = None
        if use_range:
            range_columns = st.columns(2)
            start = range_columns[0].date_input("📅 Fecha inicial:", min_value=minimum,
                                                key="guides_filter_start", format="DD/MM/YYYY")
            end = range_columns[1].date_input("📅 Fecha final:", min_value=minimum,
                                              key="guides_filter_end", format="DD/MM/YYYY")
            if start and end and start > end:
                st.warning("⚠️ La fecha inicial no puede ser mayor que la fecha final.")
        else:
            day = st.date_input("📅 Fecha de solicitud:", min_value=minimum,
                                key="guides_filter_day", disabled=last_7, format="DD/MM/YYYY")
    date_mode = "range" if use_range else ("7d" if last_7 else "day")
    guides = apply_guides_filters(guides, vendor=vendor, date_mode=date_mode, start=start, end=end,
                                  day=day, today=today).reset_index(drop=True)
    requests = guide_request_keys(guides)

    table = guides.assign(Fecha=guides["Fecha_Filtro_Referencia"].dt.strftime("%d/%m/%y").fillna(""))
    table["Fuente"] = table["Fuente"].map(lambda source: SOURCE_LABELS.get(source, source))
    table = table[list(TABLE_COLUMNS)].rename(columns=TABLE_COLUMNS)
    # La tabla recuerda el número de renglón, no la solicitud: cuando la lista cambia
    # empieza sin marca, para no abrir la guía de quien quedó en ese lugar.
    list_id = hashlib.sha256("\n".join(requests).encode("utf-8")).hexdigest()[:10]
    event = st.dataframe(table, width="stretch", hide_index=True, key=f"guides_table_{list_id}",
                         on_select="rerun", selection_mode="single-row")
    selected_rows = event.selection.rows
    marked = requests[selected_rows[0]] if selected_rows and 0 <= selected_rows[0] < len(requests) else None
    # Sólo sincroniza al cambiar de fila para que el selector se pueda mover después.
    if st.session_state.get("guides_last_table_row") != marked:
        st.session_state["guides_last_table_row"] = marked
        if marked is not None:
            st.session_state["guides_selected_order"] = marked

    section_title("📥 Selecciona una solicitud para abrir su guía")
    if not requests:
        st.info("No hay solicitudes con los filtros seleccionados.")
        return
    # Se vuelve a escribir siempre: el navegador devuelve el texto de la opción, y ese
    # texto cambia cuando llega otra solicitud que se vería igual.
    current = st.session_state.get("guides_selected_order")
    st.session_state["guides_selected_order"] = current if current in requests else requests[0]
    labels = dict(zip(requests, guide_display_labels(guides)))
    selected = st.selectbox("📋 Solicitud", requests, key="guides_selected_order", format_func=labels.__getitem__)
    render_guide_link(guides.iloc[requests.index(selected)])


@st.fragment(key="lab_guides_tab_content")
def render_guides_tabs(current_user: str) -> None:
    """El formulario se dibuja siempre; Guías cargadas, sólo mientras está abierta.

    Streamlit olvida los campos que no se dibujan y no atiende su botón: ni asomarse
    a la otra pestaña ni una falla al leer las listas deben quitar el formulario.
    """

    lists_error = None
    try:
        dataset, pending = load_guides_datasets()
    except Exception as exc:
        lists_error = exc
        logging.getLogger("laboratorio").error("No se pudieron leer las listas de guías", exc_info=exc)
    with st.container():
        if lists_error is None:
            render_guides_notice(dataset, pending)
    labels = GUIDES_TAB_LABELS if can_edit_orders(current_user) else [GUIDES_TAB_LOADED]
    tabs = st.tabs(labels, key=f"guides_primary_tabs_{current_user}", on_change="rerun")
    for label, tab in zip(labels, tabs):
        with tab:
            if label == GUIDES_TAB_REQUEST:
                render_request_tab(current_user, lists_error)
            elif not tab.open:
                continue
            elif lists_error is not None:
                show_load_error(lists_error, "la lista de guías", source="el Excel de ventas (data_pedidos)")
            else:
                render_loaded_tab(dataset, pending)


def render_embedded_workspace(current_user: str) -> None:
    """Renderiza Solicitudes de guía dentro de lab_pg usando la sesión compartida."""

    render_guides_tabs(current_user)
