"""Acceso a Google Sheets compartido por Aparatos, Alineadores y Guías.

Reúne en un solo lugar los límites de espera, qué se reintenta, el texto que ve
la persona cuando Google falla y la comprobación de que cada cambio quedó en el
renglón de su folio.
"""

import re
import time
from typing import Any, Callable, Iterator

import gspread
import requests
from google.auth.exceptions import TransportError
from gspread.cell import Cell
from gspread.utils import absolute_range_name, cell_list_to_rect, rowcol_to_a1
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


SHEETS_HOST = "https://sheets.googleapis.com/"
# Segundos para conectar y para esperar la respuesta. Sin límite, una petición que
# Google no contesta detenía a todas las personas.
REQUEST_TIMEOUT = (10, 45)
# Lo mismo para la campana de Forms, que es un extra, y cuánto deja de preguntar
# si Google no contesta: un poco menos que su ciclo de 60 s.
EXTRA_TIMEOUT = (5, 10)
EXTRA_PAUSE_SECONDS = 50
# Cuánto sirve la lista de pestañas recién bajada: lo que tarda en abrirse una vista.
TABS_SECONDS = 60

QUOTA_TEXT = ("Google pidió esperar porque hubo demasiadas consultas en un minuto. "
              "Espera 1 minuto y vuelve a intentar.")
DOWN_TEXT = "Google Sheets no contestó. Espera unos segundos y vuelve a intentar."


class RowChanged(RuntimeError):
    """El renglón ya no es el mismo que se leyó: no se escribió el cambio."""


class ChangeRejected(RowChanged):
    """Alguien cambió, movió o borró el pedido a media escritura y de lo nuevo no quedó nada en la hoja."""


class UnconfirmedWrite(RuntimeError):
    """Google no contestó y no se pudo comprobar si el cambio quedó guardado."""


class ExtraPaused(RuntimeError):
    """Google no contestó hace un momento: la campana espera a su siguiente ciclo."""


class TabMissing(gspread.WorksheetNotFound):
    """La pestaña estaba en este libro y ya no: la renombraron o la borraron."""


class Workbook(gspread.Spreadsheet):
    """Libro que aprovecha la lista de pestañas que acaba de bajar.

    gspread descarga la descripción completa al abrir el libro y otra vez por
    cada pestaña: 16 de las 29 lecturas de la primera apertura de Aparatos. Si
    la pestaña no está en la lista, o la lista ya es vieja, se vuelve a leer.
    """

    def fetch_sheet_metadata(self, params=None):
        metadata = super().fetch_sheet_metadata(params)
        if params is None:
            self._tabs = (time.monotonic(), {sheet["properties"]["title"]: sheet["properties"]
                                             for sheet in metadata["sheets"]})
            self._seen = getattr(self, "_seen", set()) | set(self._tabs[1])
        return metadata

    def worksheet(self, title):
        read_at, tabs = self._tabs
        if title in tabs and time.monotonic() - read_at < TABS_SECONDS:
            return gspread.Worksheet(self, dict(tabs[title]))
        try:
            return super().worksheet(title)
        except gspread.WorksheetNotFound as exc:
            raise TabMissing(title) if title in self._seen else exc


# ==============================
# Cliente, reintentos y errores
# ==============================
def limit_client(client, *, timeout: tuple[float, float] = REQUEST_TIMEOUT, retry_reads: bool = True):
    """Pone límite de espera y repite sólo lecturas (GET) ante una falla momentánea.

    Una escritura nunca se repite sola: pudo aplicarse aunque la respuesta se perdiera.
    """
    client.set_timeout(timeout)
    if retry_reads:
        client.session.mount(SHEETS_HOST, HTTPAdapter(max_retries=Retry(
            total=2, connect=2, read=1, status=2, backoff_factor=0.5,
            status_forcelist=(500, 502, 503, 504), allowed_methods=("GET",),
            raise_on_status=False, respect_retry_after_header=False)))
    return client


def open_workbook(client, sheet_id: str) -> Workbook:
    """Abre un libro sin gastar después otra lectura por cada pestaña."""
    return Workbook(client, {"id": sheet_id})


def is_google_sheets_rate_limit_error(exc: BaseException) -> bool:
    """Detecta errores 429 de cuota/rate limit de Google Sheets."""

    if not isinstance(exc, gspread.exceptions.APIError):
        return False
    text = str(exc).upper()
    return _status_code(exc) == 429 or "RATE_LIMIT_EXCEEDED" in text or "RESOURCE_EXHAUSTED" in text


# Cómo suelta cada vista las pestañas que tiene abiertas ({vista: función}).
forget_tabs: dict[str, Callable[[], None]] = {}


def _tab_is_gone(exc: BaseException) -> bool:
    """La pestaña abierta ya no existe en el libro: la renombraron, borraron o reemplazaron."""
    return (isinstance(exc, gspread.exceptions.APIError) and _status_code(exc) == 400
            and any(text in str(exc) for text in ("No grid with id", "Unable to parse range")))


def run_gsheets_request(operation: Callable[[], Any], *, retries: int = 3, base_delay: float = 1.0) -> Any:
    """Ejecuta una operación de Google Sheets con reintentos sólo ante cuota 429.

    Un 429 se rechaza antes de aplicarse, así que repetirlo nunca duplica.
    """
    for attempt in range(retries + 1):
        try:
            return operation()
        except Exception as exc:
            if _tab_is_gone(exc):
                for forget in list(forget_tabs.values()):
                    forget()
            if not is_google_sheets_rate_limit_error(exc) or attempt >= retries:
                raise
            time.sleep(base_delay * (2 ** attempt))
    raise RuntimeError("No se pudo completar la operación de Google Sheets.")


_extras_resume_at = 0.0


def extra_request(operation: Callable[[], Any]) -> Any:
    """Consulta de un extra (la campana de Forms): una sola vez y sin detener a nadie.

    Si Google no contesta, ninguna sesión vuelve a preguntar en
    EXTRA_PAUSE_SECONDS; si no, cada formulario y cada persona esperarían su
    propio límite, uno tras otro.
    """
    global _extras_resume_at
    if time.monotonic() < _extras_resume_at:
        raise ExtraPaused("Google no contestó hace un momento.")
    try:
        return run_gsheets_request(operation, retries=0)
    except Exception as exc:
        if _is_service_failure(exc) and not isinstance(exc, gspread.exceptions.APIError):
            _extras_resume_at = time.monotonic() + EXTRA_PAUSE_SECONDS
        raise


def _status_code(exc: BaseException) -> int | None:
    return getattr(getattr(exc, "response", None), "status_code", None)


def _is_service_failure(exc: BaseException) -> bool:
    """Corte, límite de espera o 5xx: Google no dijo que no, sólo no contestó bien."""
    if isinstance(exc, gspread.exceptions.APIError):
        return (_status_code(exc) or 0) >= 500
    return isinstance(exc, (requests.exceptions.RequestException, TransportError, TimeoutError, ConnectionError))


def _error_chain(exc: BaseException | None) -> Iterator[BaseException]:
    """La excepción y sus causas; Streamlit envuelve los errores de cada fragmento."""
    pending, seen = [exc], set()
    while pending:
        current = pending.pop(0)
        if not isinstance(current, BaseException) or id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        pending.extend([*current.args, current.__cause__, current.__context__])


def _missing_tab(exc: BaseException) -> str:
    """Nombre de la pestaña que falta; con la app abierta, Google sólo lo dice al rechazar el rango."""
    if isinstance(exc, gspread.exceptions.WorksheetNotFound):
        return str(exc)
    found = _tab_is_gone(exc) and re.search(r"Unable to parse range: '?([^'!]+)", str(exc))
    return found[1] if found else ""


def google_error_kind(exc: BaseException) -> str:
    """"quota", "down", "tab", "access" o "" si la falla no viene de Google Sheets."""
    for error in _error_chain(exc):
        if is_google_sheets_rate_limit_error(error):
            return "quota"
        if _missing_tab(error):
            return "tab"
        if isinstance(error, gspread.exceptions.SpreadsheetNotFound) or (
                isinstance(error, gspread.exceptions.APIError) and _status_code(error) in (401, 403, 404)):
            return "access"
        if _is_service_failure(error):
            return "down"
    return ""


def google_error_text(exc: BaseException) -> str:
    """Explicación sencilla de una falla de Google, o "" si es de otro tipo."""
    kind = google_error_kind(exc)
    if kind == "tab":
        name = next(filter(None, map(_missing_tab, _error_chain(exc))), "")
        return f"No encontré la pestaña «{name}» en Google Sheets. Revisa que no la hayan renombrado o borrado."
    return {"quota": QUOTA_TEXT, "down": DOWN_TEXT,
            "access": "La app no tiene acceso al archivo de Google Sheets, o ya no existe."}.get(kind, "")


# ==============================
# Escrituras comprobadas
# ==============================
def literal_text(value: str) -> str:
    """Texto libre que Sheets no debe interpretar como fórmula ("- falta una pieza")."""
    return f"'{value}" if value[:1] in {"=", "+", "-"} else value


def confirmed_request(send: Callable[[], Any], confirm: Callable[[], bool], *, retries: int = 3,
                      base_delay: float = 1.0) -> Any:
    """Envía una escritura y, si la respuesta se pierde, comprueba si quedó antes de avisar.

    ``confirm`` relee la hoja. Nunca se repite la escritura: si no se ve, puede
    aplicarse después y repetirla dejaría dos.
    """
    try:
        return run_gsheets_request(send, retries=retries, base_delay=base_delay)
    except Exception as exc:
        if not _is_service_failure(exc):
            raise
        time.sleep(base_delay)
        try:
            found = confirm()
        except Exception:
            found = False
        if found:
            return None
        raise UnconfirmedWrite(
            "Google no contestó y no se pudo confirmar si quedó guardado. "
            "Pulsa Actualizar datos y revisa el pedido antes de volver a guardar.") from exc


def _cell_text(row: list[Any], position: int) -> str:
    value = row[position - 1] if 0 < position <= len(row) else ""
    return "" if value is None else str(value).strip()


def _rows_with_key(values: list[list[Any]], key: dict[int, str], first_row: int) -> list[int]:
    return [number for number, row in enumerate(values[first_row - 1:], start=first_row)
            if all(_cell_text(row, position) == text.strip() for position, text in key.items())]


def _restorable(text: str) -> str:
    """Una fecha mostrada día/mes/año se devuelve en ISO para que Sheets no la cambie."""
    if re.fullmatch(r"0\d+", text):
        return f"'{text}"  # Un folio «001» tecleado como número perdería sus ceros.
    match = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})((?: .*)?)", text)
    if match:
        return f"{match[3]}-{int(match[2]):02d}-{int(match[1]):02d}{match[4]}"
    return text if re.fullmatch(r"[+-]?\d+(?:[.,]\d+)*", text) else literal_text(text)


def send_cells(worksheet, updates: list[Cell], option: str = "USER_ENTERED") -> Callable[[int, int], str] | None:
    """Escribe celdas (None = no tocar) y devuelve cómo consultar lo que quedó por (renglón, columna).

    Pedir los valores en la misma respuesta no gasta otra consulta. Devuelve
    None si la hoja no los informa.
    """
    if not isinstance(worksheet, gspread.Worksheet):
        worksheet.update_cells([cell for cell in updates if cell.value is not None], value_input_option=option)
        return None
    top, bottom = min(cell.row for cell in updates), max(cell.row for cell in updates)
    left, right = min(cell.col for cell in updates), max(cell.col for cell in updates)
    response = worksheet.spreadsheet.values_update(
        absolute_range_name(worksheet.title, f"{rowcol_to_a1(top, left)}:{rowcol_to_a1(bottom, right)}"),
        params={"valueInputOption": option, "includeValuesInResponse": "true"},
        body={"values": cell_list_to_rect(updates)},
    )
    data = response.get("updatedData") if isinstance(response, dict) else None
    if not isinstance(data, dict):
        return None
    rows = data.get("values") or []

    def shown(row: int, column: int) -> str:
        return _cell_text(rows[row - top] if row - top < len(rows) else [], column - left + 1)

    return shown


def drop_apostrophes(worksheet, row_number: int, cells: dict[int, Any], shown: dict[int, str], *,
                     key: dict[int, str], values: list[list[Any]], first_row: int) -> tuple[int, str]:
    """En una celda con formato de texto el apóstrofo se guarda como una letra más: ahí se escribe tal cual.

    ``shown`` es lo que Google dice que quedó. Es otra escritura: también comprueba el folio.
    """
    literal = {position: value[1:] for position, value in cells.items()
               if str(value or "")[:1] == "'" and shown.get(position) == value.strip()}
    if not literal:
        return row_number, ""
    values = [*values, *([] for _ in range(row_number - len(values)))]
    row = values[row_number - 1]
    values[row_number - 1] = [shown.get(position, _cell_text(row, position))
                              for position in range(1, max(len(row), *shown) + 1)]
    try:
        return write_row(worksheet, row_number, literal, key=key, values=values, first_row=first_row, option="RAW",
                         retries=1, was_saved=lambda now: all(_cell_text(now, column) == text.strip()
                                                   for column, text in literal.items()))
    except RowChanged as exc:
        return row_number, str(exc)
    except Exception:
        return row_number, ""  # El cambio ya quedó guardado; sólo sobra el apóstrofo.


def _send_row(worksheet, row_number: int, cells: dict[int, Any], key: dict[int, str],
              header_cells: list[Cell], option: str) -> dict[int, str] | None:
    """Escribe el renglón y devuelve lo que Google dice que quedó en él, con el folio.

    El folio viaja vacío (None = no tocar) dentro del mismo rango.
    """
    landed = send_cells(worksheet, [
        *(Cell(row_number, position, value) for position, value in cells.items()), *header_cells,
        *(Cell(row_number, position, None) for position in key if position not in cells)], option)
    return landed and {position: landed(row_number, position) for position in {**key, **cells}}


def write_row(
    worksheet,
    row_number: int,
    cells: dict[int, Any],
    *,
    key: dict[int, str],
    values: list[list[Any]],
    first_row: int,
    header_cells: list[Cell] = (),
    was_saved: Callable[[list[Any]], bool] = lambda row: False,
    option: str = "USER_ENTERED",
    retries: int = 3,
) -> tuple[int, str]:
    """Escribe ``cells`` ({columna: valor}) en el renglón de ``key`` y comprueba que cayó ahí.

    Sheets escribe por número de renglón. Si alguien borra, inserta u ordena
    renglones entre la lectura (``values``) y la escritura, el cambio caería en
    otro pedido: se vuelve a buscar el folio antes de cada reintento y se revisa
    el folio que devuelve la propia escritura. Si cayó en otro, se le devuelven
    sus valores y se escribe en el correcto. Devuelve el renglón final y un
    aviso para la persona ("" si no pasó nada). ``retries`` es la paciencia ante
    la cuota: corta si se escribe con el candado de todos tomado.
    """
    name = next(iter(key.values()), "")
    original = values[row_number - 1] if row_number <= len(values) else []
    warning = ""

    def relocate() -> int:
        nonlocal values
        values = worksheet.get_all_values()
        rows = _rows_with_key(values, key, first_row)
        if len(rows) != 1:
            raise ChangeRejected(f"{name} ya no está una sola vez en la hoja. Actualiza los datos antes de guardar.")
        current = values[rows[0] - 1]
        if any(_cell_text(current, position) != _cell_text(original, position) for position in cells):
            raise ChangeRejected(f"Otra persona cambió {name} mientras se guardaba. Actualiza los datos antes de guardar.")
        return rows[0]

    def saved_after_all() -> bool:
        fresh = worksheet.get_all_values()
        rows = _rows_with_key(fresh, key, first_row)
        if len(rows) != 1 or was_saved(fresh[rows[0] - 1]):
            return len(rows) == 1
        # Si alguien movió renglones, el cambio pudo caer en el pedido que ahora está en ese renglón.
        there = fresh[state["row"] - 1] if state["row"] <= len(fresh) else []
        landed = {position: _cell_text(there, position) for position in key}
        same = _rows_with_key(values, landed, first_row) if any(landed.values()) else []
        before = values[same[0] - 1] if len(same) == 1 else []
        if was_saved(there) and any(_cell_text(there, column) != _cell_text(before, column) for column in cells):
            state["landed"] = landed
        return "landed" in state

    for turn in range(3):
        state = {"row": row_number, "first": turn == 0}

        def send():
            if not state["first"]:
                state["row"] = relocate()
            state["first"] = False
            return _send_row(worksheet, state["row"], cells, key, list(header_cells), option)

        shown = confirmed_request(send, saved_after_all, retries=retries)
        row_number = state["row"]
        landed = {position: shown[position] for position in key} if shown else state.get("landed")
        if landed is None or all(landed[position] == text.strip() for position, text in key.items()):
            if shown and option == "USER_ENTERED":
                row_number, moved = drop_apostrophes(
                    worksheet, row_number, cells, shown, key=key, values=values, first_row=first_row)
                warning = warning or moved
            return row_number, warning
        other = next(iter(landed.values()), "")
        give_back(worksheet, row_number, cells, landed, values, first_row, name)
        warning = (f"Alguien movió renglones en la hoja mientras se guardaba {name}. "
                   f"El cambio cayó un momento en {other or 'un renglón vacío'} y se le devolvió lo que tenía "
                   "antes; revisa los dos.")
    raise ChangeRejected(f"Los renglones de la hoja se están moviendo y {name} no se guardó. Vuelve a intentar.")


def give_back(worksheet, row_number: int, cells: dict[int, Any], landed: dict[int, str],
               values: list[list[Any]], first_row: int, name: str) -> None:
    """Regresa al pedido equivocado lo que tenía en las celdas que se acaban de escribir."""
    other = next(iter(landed.values()), "")
    previous: list[Any] = []
    if any(landed.values()):
        rows = _rows_with_key(values, landed, first_row)
        previous = values[rows[0] - 1] if len(rows) == 1 else None
    problem = (f"Alguien movió renglones en la hoja y el cambio de {name} quedó en "
               f"{other or 'un renglón vacío'} (renglón {row_number}). Revisa los dos en Google Sheets.")
    if previous is None:
        raise RowChanged(problem)
    before = {position: _cell_text(previous, position) for position in cells}
    restored = {position: _restorable(text) for position, text in before.items()}
    started, shown = time.monotonic(), None
    for turn in range(3):
        try:
            if turn and any(landed.values()):  # Repetir es seguro, pero el pedido pudo moverse otra vez.
                fresh = worksheet.get_all_values()
                rows = _rows_with_key(fresh, landed, first_row) or _rows_with_key(  # Un alta tapa hasta el folio.
                    fresh, {position: str(cells.get(position, text)) for position, text in landed.items()}, first_row)
                if len(rows) != 1:
                    raise RowChanged(problem)
                row_number = rows[0]
            shown = run_gsheets_request(
                lambda: _send_row(worksheet, row_number, restored, {**before, **landed}, [], "USER_ENTERED"))
            break
        except Exception as exc:
            # Se corrige con el candado de todos tomado: no se insiste si Google tarda.
            if turn == 2 or not _is_service_failure(exc) or time.monotonic() - started > 10:
                raise RowChanged(problem) from exc
            time.sleep(1)
    if shown is None:
        return
    again = {position: shown[position] for position in landed}
    if again != landed:
        # Se movió otra vez y lo de ``landed`` cayó sobre un tercero: también se le regresa lo suyo.
        give_back(worksheet, row_number, cells, again, values, first_row, name)
        raise RowChanged(f"{problem} Revisa también {next(iter(again.values()), '') or 'el renglón vacío de al lado'}.")
    # Lo que Sheets volvió a interpretar («1-6» o «5 de enero» son fechas) se devuelve como texto.
    changed = {position: text for position, text in before.items()
               if shown[position] != text and not re.match(r"\d{1,2}/\d{1,2}/\d{4}", text)}
    if changed:
        try:
            run_gsheets_request(lambda: _send_row(worksheet, row_number, changed, landed, [], "RAW"))
        except Exception as exc:
            raise RowChanged(problem) from exc
