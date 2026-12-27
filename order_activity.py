"""Fecha persistente de edición y orden común de las mesas de laboratorio."""

from datetime import datetime, timezone
from collections import Counter
from functools import lru_cache, wraps
from threading import Lock, RLock
from zoneinfo import ZoneInfo

import pandas as pd
from gspread.cell import Cell
from order_identifiers import identifier_resolver


LAST_EDIT_COLUMN = "_ULTIMA_EDICION_APP"
HISTORY_ACTIVITY_COLUMN = "_ULTIMA_ACTIVIDAD_HISTORICA"
ACTIVITY_ORDER_VERSION = 2
RECENT_FIRST = "Última edición primero"
SHEET_ORDER = "Orden de la hoja"
URGENT_FIRST = "Atender urgentes primero"
ORDER_MODES = [RECENT_FIRST, SHEET_ORDER, URGENT_FIRST]
APP_TIMEZONE = ZoneInfo("America/Mexico_City")
_write_lock = RLock()
_log_id_lock = Lock()
_last_log_ids: dict[str, int] = {}


def serialized_order_write(function):
    """Serializa lectura y escritura entre sesiones al incorporar el encabezado."""
    @wraps(function)
    def save(*args, **kwargs):
        with _write_lock:
            return function(*args, **kwargs)
    return save


# Aquí y no en lab_pg.py: Streamlit vuelve a crear las variables de lab_pg en cada
# recarga y no las comparte entre personas.
_stage_locks: dict[str, Lock] = {}
# Guardados terminados de cada pedido con ese candado.
_stage_saves: Counter[str] = Counter()
# Altas sin confirmar que Google aún podría aplicar: {renglón: (folio, hasta cuándo se aparta)}.
unconfirmed_orders: dict[int, tuple[str, float]] = {}
UNCONFIRMED_ORDER_SECONDS = 600


def one_stage_at_a_time(function):
    """Un pedido no avanza otra vez hasta que su etapa anterior tenga su registro de tiempo.

    Va por DENTRO de ``uninterrupted``. Sólo espera quien cambia ese mismo pedido.
    """
    @wraps(function)
    def run(*, identifier, **kwargs):
        key = str(identifier).strip()
        with _stage_locks.setdefault(key, Lock()):
            try:
                return function(identifier=identifier, **kwargs)
            finally:
                _stage_saves[key] += 1
    return run


def stage_saves(identifier) -> int:
    """Cuántos guardados de ese pedido han terminado: si cambia, lo leído antes de tomar el candado ya es viejo."""
    return _stage_saves[str(identifier).strip()]


def reserve_log_id(history: str, last_id: int) -> int:
    """Siguiente ID_LOG de una bitácora sin repetirlo entre dos guardados a la vez.

    Cada uno leyó la hoja (``last_id``) antes de que el otro escribiera; el
    último número entregado se recuerda aquí, común a todas las sesiones.
    """
    with _log_id_lock:
        _last_log_ids[history] = max(_last_log_ids.get(history, 0), last_id) + 1
        return _last_log_ids[history]


def edit_timestamp(now: datetime) -> str:
    """Texto ISO con zona horaria y microsegundos; Sheets no lo convierte en fecha local."""
    if now.tzinfo is None:
        now = now.replace(tzinfo=APP_TIMEZONE)
    return now.astimezone(timezone.utc).isoformat(timespec="microseconds")


def prepare_activity_column(worksheet, values: list[list[str]]) -> tuple[list[str], int, list[Cell]]:
    """Prepara un encabezado nuevo al final, sin pisar fórmulas ni columnas sin título.

    El llamador guarda los Cell del encabezado junto con la edición. Sólo se
    amplía la cuadrícula si la nueva columna queda fuera de su tamaño actual.
    """
    headers = list(values[1])
    position = next((index for index, header in enumerate(headers, start=1)
                     if str(header).strip().upper() == LAST_EDIT_COLUMN), None)
    if position is not None:
        return headers, position, []
    column_count = getattr(worksheet, "col_count", None)
    # Añadir después de toda la cuadrícula también respeta fórmulas sin
    # encabezado cuyo resultado vacío no aparece en get_all_values().
    position = max(max(map(len, values), default=len(headers)), column_count or 0) + 1
    if column_count is not None and position > column_count:
        worksheet.resize(cols=position)
    headers.extend([""] * (position - len(headers) - 1))
    headers.append(LAST_EDIT_COLUMN)
    return headers, position, [Cell(2, position, LAST_EDIT_COLUMN)]


def activity_timestamp(value):
    """Lee fechas ISO y de Sheets; las fechas sin zona son de Ciudad de México."""
    return _activity_timestamp(str(value).strip())


@lru_cache(maxsize=50_000)
def _activity_timestamp(text):
    if text.lower() in {"", "none", "nan", "nat", "<na>"}:
        return pd.NaT
    try:
        parsed = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        parsed = None
        for pattern in ("%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%Y/%m/%d",
                        "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y",
                        "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M", "%d-%m-%Y"):
            try:
                parsed = datetime.strptime(text, pattern)
                break
            except ValueError:
                continue
    if parsed is None:
        return pd.NaT
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=APP_TIMEZONE)
    try:
        # Un año mal escrito (0226, 2926) no cabe en las fechas de pandas: cuenta
        # como "sin fecha" para ese pedido y no detiene toda la tabla.
        return pd.Timestamp(parsed.astimezone(timezone.utc)).as_unit("ns")
    except (OverflowError, pd.errors.OutOfBoundsDatetime):
        return pd.NaT


def latest_history_activity(
    history: pd.DataFrame, id_column: str, order_ids, *, resolve_legacy: bool = True,
) -> dict[str, pd.Timestamp]:
    """Última actividad de cada folio; se calcula una vez y sirve a todas las tablas de la pantalla."""
    identifiers = [str(value).strip() for value in order_ids]
    counts = Counter(identifiers)
    resolve = identifier_resolver(identifiers) if resolve_legacy else lambda value: str(value).strip()
    latest = {}
    if id_column in history:
        events = [(history[day].tolist(), history[clock].tolist() if clock in history else [""] * len(history))
                  for day, clock in (("FECHA_REGISTRO_LOG", None), ("FECHA_INICIO", "HORA_INICIO"),
                                     ("FECHA_FIN", "HORA_FIN"), ("PAGO_FECHA", None),
                                     ("FECHA_IMPRESION", "HORA_IMPRESION")) if day in history]
        for position, value in enumerate(history[id_column].tolist()):
            identifier = resolve(value)
            if not identifier or counts[identifier] != 1:
                continue
            for days, clocks in events:
                day = str(days[position]).strip()
                if day.lower() in {"", "none", "nan", "nat", "<na>"}:
                    continue
                clock = str(clocks[position]).strip()
                if clock.lower() in {"none", "nan", "nat", "<na>"}:
                    clock = ""
                stamp = activity_timestamp(f"{day} {clock}".strip())
                if pd.notna(stamp) and (identifier not in latest or stamp > latest[identifier]):
                    latest[identifier] = stamp
    return latest


def with_history_activity(
    frame: pd.DataFrame, history: pd.DataFrame, id_column: str, *, order_ids=None, resolve_legacy: bool = True,
    latest: dict[str, pd.Timestamp] | None = None,
) -> pd.DataFrame:
    """Añade sólo a la copia de lectura la última actividad real de la bitácora.

    Se usan registros, inicios/cierres, pagos e impresión; nunca fechas límite
    o de entrega futura. Los folios se resuelven dentro de su hoja de origen.
    ``latest`` es lo ya calculado con ``latest_history_activity``.
    """
    result = frame.copy()
    if id_column not in result:
        return result
    if latest is None:
        latest = latest_history_activity(history, id_column, result[id_column] if order_ids is None else order_ids,
                                         resolve_legacy=resolve_legacy)
    result[HISTORY_ACTIVITY_COLUMN] = [latest.get(str(value).strip(), pd.NaT) for value in result[id_column]]
    return result


def initialize_recent_order(state, key: str, *, pending: bool) -> bool:
    """Activa una vez el orden nuevo en sesiones abiertas, cuando no hay borradores."""
    marker = f"{key}_activity_version"
    if pending or state.get(marker) == ACTIVITY_ORDER_VERSION:
        return False
    state[key] = RECENT_FIRST
    state[marker] = ACTIVITY_ORDER_VERSION
    return True


def recent_first(frame: pd.DataFrame) -> pd.DataFrame:
    """Última edición/actividad arriba; sin historial, recepción reciente primero."""
    if frame.empty:
        return frame.copy()
    dates = pd.DataFrame(index=range(len(frame)))
    for column in (LAST_EDIT_COLUMN, HISTORY_ACTIVITY_COLUMN):
        values = frame[column] if column in frame else pd.Series("", index=frame.index)
        dates[column] = pd.to_datetime(values.reset_index(drop=True).map(activity_timestamp), utc=True)
    dates["activity"] = dates[[LAST_EDIT_COLUMN, HISTORY_ACTIVITY_COLUMN]].max(axis=1)
    received = frame.get("FECHA DE RECEPCIÓN", pd.Series("", index=frame.index))
    dates["received"] = pd.to_datetime(received.reset_index(drop=True).map(activity_timestamp), utc=True)
    order = dates.sort_values(["activity", "received"], ascending=False,
                              kind="stable", na_position="last").index
    return frame.iloc[order].reset_index(drop=True)
