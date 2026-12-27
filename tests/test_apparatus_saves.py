"""Guardar en Aparatos: cada cambio en su pedido, sin dejar nada a medias ni callado."""
import contextlib
import re
import threading
from datetime import datetime
from pathlib import Path

import gspread
import pandas as pd
import pytest
import requests
from gspread.utils import a1_to_rowcol
from streamlit.testing.v1 import AppTest

import google_access
import lab_pg as app
import order_activity
import save_guard
import libro_falso
from libro_falso import WatchedLock
from order_activity import LAST_EDIT_COLUMN

# Otras pruebas (AppTest) reemplazan funciones del módulo; se guardan al importar.
REAL = {name: getattr(app, name) for name in (
    "update_row_by_columna_1", "append_estatus_row", "apply_estatus_row_styles", "read_sheet_df",
    "read_sheet_values", "get_worksheet", "register_status_change", "advance_case_status",
    "ensure_tiempos_headers", "clear_sheet_data_cache", "get_active_tiempo_row", "update_active_tiempo_row",
    "close_previous_active_time", "reset_workbench", "get_current_user", "app_now", "app_today",
    "save_workbench_changes", "pause_workbench_cases", "mark_case_for_printing", "read_tiempos_values",
)}
PAGE_STATE, ROOT = app.st.session_state, str(Path(__file__).resolve().parents[1])
ESTATUS, TIEMPOS, ID = app.SHEET_ESTATUS, app.SHEET_TIEMPOS, app.ID_COLUMN
NOW = datetime(2026, 12, 24, 10, 0)


class Reply:
    def __init__(self, status, text):
        self.status_code, self.text = status, text

    def json(self):
        return {"error": {"code": self.status_code, "message": self.text, "status": "X"}}


def api_error(status, text="falla"):
    return gspread.exceptions.APIError(Reply(status, text))


class Book:
    """Libro en memoria: escribe por número de renglón y convierte lo tecleado, como Google."""
    client = None

    def __init__(self, sheets):
        self.rows = {name: [list(row) for row in rows] for name, rows in sheets.items()}
        self.grid = {name: 200 for name in sheets}
        self.calls = []   # (operación, hoja) en orden.
        self.plan = {}    # (operación, hoja) -> pasos: excepción, función(rows) o None (normal).
        self.lose = []    # Operaciones que se aplican pero cuya respuesta se pierde.
        self.wrote = []   # función(rows): alguien mueve renglones justo después de cada escritura.

    def step(self, operation, name):
        self.calls.append((operation, name))
        steps = self.plan.get((operation, name))
        step = steps.pop(0) if steps else None
        if isinstance(step, Exception):
            raise step
        if step:
            step(self.rows[name])

    def answer(self, operation, name, reply):
        if (operation, name) in self.lose:
            self.lose.remove((operation, name))
            raise requests.exceptions.ReadTimeout("respuesta perdida")
        return reply

    @staticmethod
    def typed(value, option):
        value = str(value)
        if option == "RAW" or not value:
            return value
        if value[0] == "'":
            return value[1:]
        if value[0] in "=+-":
            return "#ERROR!"
        if short_date := re.fullmatch(r"(\d{1,2})[/-](\d{1,2})", value):
            return f"{int(short_date[1]):02d}/{int(short_date[2]):02d}/2026"
        return value.lstrip("0") if value.isdigit() else value

    def values_update(self, range_name, params, body):
        name, start = re.match(r"'?(.*?)'?!([A-Z]+\d+)", range_name).groups()
        self.step("write", name)
        rows, (top, left) = self.rows[name], a1_to_rowcol(start)
        if top + len(body["values"]) - 1 > self.grid[name]:
            raise api_error(400, f"Range ({range_name}) exceeds grid limits. Max rows: {self.grid[name]}")
        shown = []
        for number, values in enumerate(body["values"], start=top):
            while len(rows) < number:
                rows.append([])
            line = rows[number - 1]
            line.extend([""] * (left - 1 + len(values) - len(line)))
            for column, value in enumerate(values, start=left):
                if value is not None:
                    line[column - 1] = self.typed(value, params["valueInputOption"])
            shown.append(line[left - 1:left - 1 + len(values)])
        if self.wrote:
            self.wrote.pop(0)(rows)
        return self.answer("write", name, {"updatedData": {"values": shown}})

    def values_append(self, range_name, params, body):
        name = range_name.strip("'")
        self.step("append", name)
        self.rows[name].extend([str(value) for value in row] for row in body["values"])
        return self.answer("append", name, {})

    def batch_update(self, body):
        kind = next(iter(body["requests"][0]))
        name = ESTATUS
        if kind == "appendDimension":
            self.step("grow", name)
            self.grid[name] += body["requests"][0][kind]["length"]
        else:
            self.step("colour", name)
        return {}

    def count(self, *operations):
        return sum(operation in operations for operation, _ in self.calls)

    def find(self, identifier, sheet=ESTATUS):
        """El renglón de un folio como diccionario; falla si no está una sola vez."""
        [row] = self.all(identifier, sheet)
        return row

    def all(self, identifier, sheet=ESTATUS):
        headers = self.rows[sheet][1 if sheet == ESTATUS else 0]
        found = [dict(zip(headers, [*row, *[""] * (len(headers) - len(row))])) for row in self.rows[sheet]]
        return [row for row in found if row.get(ID) == identifier]


class Tab(gspread.Worksheet):
    def __init__(self, book, name):
        super().__init__(book, {"title": name, "sheetId": 1, "index": 0,
                                "gridProperties": {"rowCount": 200, "columnCount": 12}})

    def get_all_values(self, **_):
        rows = [list(row) for row in self.spreadsheet.rows[self.title]]
        self.spreadsheet.step("read", self.title)
        while rows and not any(rows[-1]):
            rows.pop()
        width = max(map(len, rows), default=0)
        return [row + [""] * (width - len(row)) for row in rows]

    def row_values(self, number, **_):
        self.spreadsheet.step("read", self.title)
        return list(self.spreadsheet.rows[self.title][number - 1])

    def resize(self, **_):
        pass


HEADERS = [ID, "APARATO", "STATUS", "NOMBRE DOCTOR", "NOMBRE PACIENTE", "DETALLE COMENTARIOS", "VENDEDOR",
           "SERVICIO", "ARCHIVOS RECIBIDOS", "FECHA DE RECEPCIÓN", "PAGO", "FECHA IMPRESIÓN", LAST_EDIT_COLUMN]


def order(folio, status="REVISIÓN DE ARCHIVOS", patient="", **cells):
    row = {ID: folio, "APARATO": "MSE", "STATUS": status, "NOMBRE DOCTOR": "Doctor",
           "NOMBRE PACIENTE": patient or f"Paciente {folio}", **cells}
    return [row.get(column, "") for column in HEADERS]


def log(number, folio, status="REVISIÓN DE ARCHIVOS", **cells):
    row = {"ID_LOG": str(number), ID: folio, "APARATO": "MSE", "STATUS": status, "USUARIO": "Lesly",
           "FECHA_INICIO": "2026-12-23", "HORA_INICIO": "09:00:00", **cells}
    return [row.get(column, "") for column in app.TIEMPOS_HEADERS]


@pytest.fixture
def book(monkeypatch):
    folios = ["001", "002", "003", "004"]
    made = Book({
        ESTATUS: [["pEDR"], HEADERS, *[order(folio) for folio in folios]],
        TIEMPOS: [app.TIEMPOS_HEADERS, *[log(number, folio) for number, folio in enumerate(folios, start=1)]],
    })
    tabs = {name: Tab(made, name) for name in made.rows}
    for name, function in REAL.items():
        monkeypatch.setattr(app, name, function)
    monkeypatch.setattr(app, "get_worksheet", tabs.__getitem__)
    monkeypatch.setattr(app, "app_now", lambda: NOW)
    monkeypatch.setattr(app, "app_today", NOW.date)
    monkeypatch.setattr(app, "get_current_user", lambda: "Jime")
    monkeypatch.setattr(app.st, "session_state", {})
    waits = []
    monkeypatch.setattr(google_access.time, "sleep", waits.append)
    made.waits = waits
    order_activity._last_log_ids.clear()
    order_activity.unconfirmed_orders.clear()
    app.st.cache_data.clear()
    yield made
    app.st.cache_data.clear()


def delete_first_order(rows):
    rows.pop(2)


# ==============================
# Un cambio en la tabla
# ==============================
@pytest.mark.parametrize("failure", [api_error(429), api_error(503), api_error(400)])
def test_colour_never_fails_a_save(book, failure):
    book.plan["colour", ESTATUS] = [failure] * 9
    result = app.update_row_by_columna_1("002", {"STATUS": "EN PLANEACIÓN"})
    assert result["success"] and book.find("002")["STATUS"] == "EN PLANEACIÓN"
    assert sum(book.waits) <= 1  # Corre con el candado de todos tomado: casi no espera.


@pytest.mark.parametrize("checked", [None, {"NOMBRE PACIENTE": "Paciente 002"}])
def test_row_deleted_while_saving_never_changes_another_order(book, checked):
    book.plan["write", ESTATUS] = [delete_first_order]
    result = app.update_row_by_columna_1("002", {"NOMBRE PACIENTE": "Nuevo", "PAGO": "TOTAL"}, expected_values=checked)
    assert result["success"]
    assert (book.find("002")["NOMBRE PACIENTE"], book.find("002")["PAGO"]) == ("Nuevo", "TOTAL")
    assert (book.find("003")["NOMBRE PACIENTE"], book.find("003")["PAGO"]) == ("Paciente 003", "")
    assert "002" in result["warning"] and "003" in result["warning"]


def test_lost_reply_is_a_good_save_and_an_unknown_one_says_so(book):
    book.lose = [("write", ESTATUS)]
    assert app.update_row_by_columna_1("002", {"NOMBRE PACIENTE": "Nuevo"})["success"]
    book.plan["write", ESTATUS] = [requests.exceptions.ConnectionError("corte")]
    result = app.update_row_by_columna_1("003", {"NOMBRE PACIENTE": "Nuevo"})
    assert not result["success"] and result["service_error"]
    assert "no se pudo confirmar" in result["error"]
    assert book.find("003")["NOMBRE PACIENTE"] == "Paciente 003"


@pytest.mark.parametrize("operation", ["read", "write"])
def test_google_failures_are_explained_in_plain_words(book, operation):
    book.plan[operation, ESTATUS] = [api_error(429)] * 9
    result = app.update_row_by_columna_1("002", {"NOMBRE PACIENTE": "Nuevo"})
    assert not result["success"] and result["service_error"]
    assert google_access.QUOTA_TEXT in result["error"] and "429" not in result["error"]


@pytest.mark.parametrize("text", ["3/7", "10-12", "00123", "- falta STL", "+ agregar banda", "=mordida abierta",
                                  "'entre comillas'", "Falta STL"])
def test_free_text_stays_as_written(book, text):
    assert app.update_row_by_columna_1("002", {"DETALLE COMENTARIOS": text, "NOMBRE DOCTOR": text,
                                               "FECHA DE RECEPCIÓN": "2026/12/24"})["success"]
    saved = book.find("002")
    assert (saved["DETALLE COMENTARIOS"], saved["NOMBRE DOCTOR"]) == (text, text)
    # Las fechas se siguen tecleando: la fórmula de la hoja las necesita.
    assert saved["FECHA DE RECEPCIÓN"] == "2026/12/24"


def test_repeated_folio_is_never_guessed(book):
    book.rows[ESTATUS].append(order("002", patient="Copia"))
    result = app.update_row_by_columna_1("002", {"NOMBRE PACIENTE": "Nuevo"})
    assert not result["success"] and "duplicado" in result["error"] and not result["service_error"]
    assert not book.count("write")


# ==============================
# Etapa, impresión y su registro de tiempo
# ==============================
def seen(book, folio):
    """El pedido como lo tiene en pantalla la persona."""
    return pd.Series(book.find(folio))


def advance(book, folio, status, row=None, **options):
    return app.advance_case_status(identifier=folio, row=seen(book, folio) if row is None else row,
                                   new_status=status, current_user="Jime", **options)


@pytest.mark.parametrize("meanwhile", ["CANCELO", "PAGO PLANEACIÓN"])
def test_an_old_screen_never_overwrites_the_stage_of_another_person(book, meanwhile):
    row = seen(book, "002")
    book.rows[ESTATUS][3][2] = meanwhile
    assert not advance(book, "002", "EN PLANEACIÓN", row)
    assert book.find("002")["STATUS"] == meanwhile
    assert not book.count("write", "append")


def test_printing_twice_keeps_the_first_person_and_time(book):
    book.rows[ESTATUS][3][2] = "LISTO P/SINTERIZADO"
    row = seen(book, "002")
    assert app.mark_case_for_printing("002", row, "Jime")["success"]
    first = book.find("002")
    assert "marcado por Jime" in book.find("002", TIEMPOS)["COMENTARIOS_CAMBIO"]
    second = app.mark_case_for_printing("002", row, "Lesly")
    assert not second["success"] and "FECHA IMPRESIÓN" in second["message"]
    assert book.find("002") == first and book.find("002", TIEMPOS)["USUARIO_IMPRESION"] == "Jime"


def test_printing_says_when_its_time_could_not_be_logged(book):
    book.rows[ESTATUS][3][2] = "LISTO P/SINTERIZADO"
    book.plan["write", TIEMPOS] = [api_error(400)]
    result = app.mark_case_for_printing("002", seen(book, "002"), "Jime")
    assert result["success"] and book.find("002")["FECHA IMPRESIÓN"]
    assert "historial" in result["message"]
    assert any("historial" in note for note in app.st.session_state["status_change_notes"])


def open_stages(book, folio):
    return [row["STATUS"] for row in book.all(folio, TIEMPOS) if not row["FECHA_FIN"]]


def test_stage_change_reads_each_sheet_once(book):
    app.ensure_tiempos_headers()
    book.calls.clear()
    assert advance(book, "002", "EN PLANEACIÓN")
    # Los tiempos se leen antes de tocar STATUS: si Google pide esperar, no queda nada a medias.
    assert book.calls == [("read", TIEMPOS), ("read", ESTATUS), ("write", ESTATUS), ("colour", ESTATUS),
                          ("write", TIEMPOS), ("append", TIEMPOS)]
    assert open_stages(book, "002") == ["EN PLANEACIÓN"]
    closed, opened = book.all("002", TIEMPOS)
    assert (closed["STATUS"], closed["FECHA_FIN"], closed["HORA_FIN"]) == ("REVISIÓN DE ARCHIVOS", "2026-12-24", "10:00:00")
    assert (opened["ID_LOG"], opened["USUARIO"]) == ("5", "Jime")


def test_two_stages_saved_at_once_get_their_own_log_number(book):
    app.ensure_tiempos_headers()
    meet = threading.Barrier(2, timeout=5)
    book.plan["read", TIEMPOS] = [lambda _: meet.wait()] * 2
    people = [threading.Thread(target=advance, args=(book, folio, "EN PLANEACIÓN")) for folio in ("001", "002")]
    [person.start() for person in people], [person.join() for person in people]
    assert sorted(row[0] for row in book.rows[TIEMPOS][1:]) == ["1", "2", "3", "4", "5", "6"]


def test_every_open_time_of_the_order_is_closed(book):
    book.rows[TIEMPOS].append(log(9, "002", "PULIDO (EN CONFECCIÓN)"))
    assert advance(book, "002", "EN PLANEACIÓN")
    assert open_stages(book, "002") == ["EN PLANEACIÓN"]
    assert open_stages(book, "003") == ["REVISIÓN DE ARCHIVOS"]


def test_time_row_moved_while_closing_is_found_again(book):
    book.plan["write", TIEMPOS] = [lambda rows: rows.pop(1)]
    assert advance(book, "002", "EN PLANEACIÓN")
    assert open_stages(book, "002") == ["EN PLANEACIÓN"]
    assert open_stages(book, "003") == ["REVISIÓN DE ARCHIVOS"]


def test_quota_on_the_time_log_waits_up_to_a_minute_without_blocking_others(book, monkeypatch):
    held = []
    monkeypatch.setattr(google_access.time, "sleep", lambda seconds: held.append((seconds, order_activity._write_lock._is_owned())))
    book.plan["append", TIEMPOS] = [api_error(429)] * 6
    assert advance(book, "002", "EN PLANEACIÓN")
    assert open_stages(book, "002") == ["EN PLANEACIÓN"]
    assert sum(seconds for seconds, _ in held) > 55 and not any(owned for _, owned in held)


def test_lost_reply_of_the_time_log_is_not_repeated(book):
    book.lose = [("append", TIEMPOS)]
    assert advance(book, "002", "EN PLANEACIÓN")
    assert open_stages(book, "002") == ["EN PLANEACIÓN"]


def test_stage_saved_without_its_time_is_told_as_it_is(book, monkeypatch):
    shown = []
    monkeypatch.setattr(app.st, "error", shown.append)
    book.plan["append", TIEMPOS] = [api_error(503)]
    assert not advance(book, "002", "EN PLANEACIÓN")
    assert book.find("002")["STATUS"] == "EN PLANEACIÓN"
    assert "sí quedó en EN PLANEACIÓN" in shown[0] and "registro de tiempo" in shown[0]


def test_lost_reply_is_recognized_although_sheets_drops_the_last_zero(book, monkeypatch):
    typed = Book.typed
    monkeypatch.setattr(Book, "typed", staticmethod(
        lambda value, option: value[:-1] if re.fullmatch(r"\d+\.\d0", str(value)) else typed(value, option)))
    book.rows[TIEMPOS][2] = log(2, "002", FECHA_INICIO="2026-12-24", HORA_INICIO="07:30:00")
    book.lose = [("write", TIEMPOS)]
    assert advance(book, "002", "EN PLANEACIÓN")
    assert book.all("002", TIEMPOS)[0]["DURACION_HORAS"] == "2.5" and open_stages(book, "002") == ["EN PLANEACIÓN"]


def test_the_same_order_never_ends_with_two_open_times(book):
    """Mientras el registro de tiempo espera a Google, otra persona ya ve la etapa nueva y avanza."""
    second = threading.Thread(target=lambda: advance(book, "002", "PULIDO (EN CONFECCIÓN)", manual_stage=True))

    def advance_again(_):
        second.start()
        second.join(.3)
        assert second.is_alive()

    book.plan["append", TIEMPOS] = [advance_again]
    assert advance(book, "002", "EN PLANEACIÓN")
    second.join(5)
    assert book.find("002")["STATUS"] == "PULIDO (EN CONFECCIÓN)"
    assert open_stages(book, "002") == ["PULIDO (EN CONFECCIÓN)"]


def test_a_comment_does_not_wait_for_someone_changing_the_stage(book):
    comment = threading.Thread(target=lambda: save_batch(book, _002={"DETALLE COMENTARIOS": "Listo"}))

    def save_comment(_):  # El registro de tiempo puede esperar a Google un minuto.
        comment.start()
        comment.join(5)
        assert not comment.is_alive()

    book.plan["append", TIEMPOS] = [save_comment]
    assert advance(book, "002", "EN PLANEACIÓN")
    assert book.find("002")["DETALLE COMENTARIOS"] == "Listo"


def test_apparatus_changed_during_a_stage_change_reaches_the_new_time(book):
    """Quien cambia el aparato espera a que el pedido termine de abrir el tiempo de su etapa nueva."""
    second = threading.Thread(target=lambda: save_batch(book, _002={"APARATO": "HYRAX"}))

    def change_apparatus(_):
        second.start()
        second.join(.3)

    book.plan["append", TIEMPOS] = [change_apparatus]
    assert advance(book, "002", "EN PLANEACIÓN")
    second.join(5)
    assert book.find("002")["APARATO"] == "HYRAX"
    assert [row["APARATO"] for row in book.all("002", TIEMPOS) if not row["FECHA_FIN"]] == ["HYRAX"]


@pytest.mark.parametrize("batch", [True, False])
def test_a_comment_whose_column_was_renamed_is_told_although_the_stage_was_saved(book, batch):
    original = pd.DataFrame([book.find("002")])
    edited = original.assign(**{"STATUS": "EN PLANEACIÓN", "DETALLE COMENTARIOS": "Falta STL"})
    errors = []
    rename = lambda rows: rows[1].__setitem__(5, "NOTAS")
    if batch:
        book.plan["read", ESTATUS] = [rename]  # Entre la revisión del lote y su guardado.
        saved, errors = app.save_workbench_changes(original, edited, "Jime")
        assert saved == ["002"]
    else:
        rename(book.rows[ESTATUS])
        assert advance(book, "002", "EN PLANEACIÓN", extra_changes={"DETALLE COMENTARIOS": "Falta STL"})
    assert book.find("002")["STATUS"] == "EN PLANEACIÓN"
    notes = " ".join([*errors, *app.st.session_state.get("status_change_notes", [])])
    assert "No se guardó DETALLE COMENTARIOS" in notes


def test_repeated_time_title_is_named_before_touching_the_stage(book, monkeypatch):
    shown = []
    monkeypatch.setattr(app.st, "error", shown.append)
    # Una copia vacía haría parecer abiertos todos los tiempos cerrados.
    end = app.TIEMPOS_HEADERS.index("FECHA_FIN")
    for number, row in enumerate(book.rows[TIEMPOS]):
        row.insert(end, "" if number else "FECHA_FIN")
    before = [list(row) for row in book.rows[TIEMPOS]]
    assert not advance(book, "002", "EN PLANEACIÓN")
    assert "repetido el título FECHA_FIN" in shown[0] and book.rows[TIEMPOS] == before
    assert book.find("002")["STATUS"] == "REVISIÓN DE ARCHIVOS"


@pytest.mark.parametrize("value, expected", [
    ("9999-12-31", None), ("0226-01-01", None), ("2026-12-20T16:00:00Z", datetime(2026, 12, 20, 10)),
    ("2026-12-20", datetime(2026, 12, 20))])
def test_an_absurd_date_only_leaves_its_own_order_without_time(value, expected):
    import alineadores_pg
    assert app.parse_start_datetime(value, "") == expected
    assert alineadores_pg.parse_start_datetime(value, "") == expected


@pytest.mark.parametrize("value, expected", [
    ("2026-12-20T16:00:00Z", datetime(2026, 12, 20, 10)), ("2026-12-20T10:00:00-06:00", datetime(2026, 12, 20, 10)),
    ("9999-12-31", None), ("20 diciembre 2026", datetime(2026, 12, 20))])
def test_a_shipment_date_with_time_zone_never_stops_the_table(value, expected):
    assert app.parse_spanish_datetime(value) == expected


@pytest.mark.parametrize("title", ["FECHA_FIN ", "Fecha_fin"])
def test_small_title_differences_do_not_open_two_times(book, title):
    book.rows[TIEMPOS][0] = [title if name == "FECHA_FIN" else name for name in app.TIEMPOS_HEADERS]
    assert advance(book, "002", "EN PLANEACIÓN")
    assert len(book.rows[TIEMPOS][0]) == len(app.TIEMPOS_HEADERS)
    end = app.TIEMPOS_HEADERS.index("FECHA_FIN")
    assert [row[4] for row in book.rows[TIEMPOS][1:] if row[1] == "002" and not row[end]] == ["EN PLANEACIÓN"]


def test_missing_time_column_is_named_before_touching_the_stage(book, monkeypatch):
    shown = []
    monkeypatch.setattr(app.st, "error", shown.append)
    book.rows[TIEMPOS][0] = ["CIERRE" if name == "FECHA_FIN" else name for name in app.TIEMPOS_HEADERS]
    assert not advance(book, "002", "EN PLANEACIÓN")
    assert "FECHA_FIN" in shown[0] and TIEMPOS in shown[0]
    assert not book.count("write", "append") and "FECHA_FIN" not in book.rows[TIEMPOS][0]


@pytest.mark.parametrize("has_open_time", [True, False])
def test_survey_from_sent_orders_is_logged_without_opening_a_time(book, has_open_time):
    book.rows[ESTATUS][3][2] = "PRODUCTO ENVIADO"
    book.rows[TIEMPOS][2] = log(2, "002", "PRODUCTO ENVIADO", COMENTARIOS_CAMBIO="Enviado",
                                **({} if has_open_time else {"FECHA_FIN": "2026-12-23"}))
    assert advance(book, "002", "ENVÍO DE ENCUESTA", from_sent_archive=True, comment="Desde Enviados.")
    last = book.all("002", TIEMPOS)[-1]
    assert not open_stages(book, "002")
    assert all(text in last["COMENTARIOS_CAMBIO"] for text in ("ENVÍO DE ENCUESTA", "Desde Enviados.", "Jime"))
    assert len(book.all("002", TIEMPOS)) == (1 if has_open_time else 2)


@pytest.mark.parametrize("stage, has_open_time", [
    ("PAGO CONFECCIÓN", True), (app.PAUSED_STATUS, True), ("PAGO CONFECCIÓN", False)])
def test_cancelling_leaves_who_and_when_without_opening_a_time(book, stage, has_open_time):
    kept = {"PAGO_COMPROBANTE": "pagos/002/r.pdf", "PUEDE_AVANZAR": "Sí", "ARCHIVOS_ESTEFANO_URL": "estefano/002/p.stl"}
    book.rows[ESTATUS][3][2] = stage
    book.rows[TIEMPOS][2] = log(2, "002", stage, COMENTARIOS_CAMBIO="Antes", **kept,
                                **({} if has_open_time else {"FECHA_FIN": "2026-12-23"}))
    assert advance(book, "002", "CANCELO", comment="El doctor ya no lo quiere.")
    records = book.all("002", TIEMPOS)
    assert len(records) == (1 if has_open_time else 2) and not open_stages(book, "002")
    assert all(text in records[-1]["COMENTARIOS_CAMBIO"] for text in (
        f"{stage} → CANCELO", "El doctor ya no lo quiere.", "Registró Jime, 2026-12-24 10:00:00"))
    assert records[0]["COMENTARIOS_CAMBIO"].startswith("Antes") and all(
        records[0][column] == value for column, value in kept.items())
    assert advance(book, "002", "ORDEN RECIBIDA") and open_stages(book, "002") == ["ORDEN RECIBIDA"]


def test_time_log_writes_only_the_open_row_of_the_order(book):
    assert app.update_active_tiempo_row("002", {"PAGO_ESTADO": "Aprobado"})
    book.calls.clear()
    book.plan["write", TIEMPOS] = [lambda rows: rows.pop(1)]
    assert app.update_active_tiempo_row("003", {"PAGO_ESTADO": "Pendiente"})
    assert [row["PAGO_ESTADO"] for folio in ("002", "003", "004") for row in book.all(folio, TIEMPOS)] == [
        "Aprobado", "Pendiente", ""]
    assert not app.update_active_tiempo_row("999", {"PAGO_ESTADO": "Aprobado"})


# ==============================
# Pedido nuevo
# ==============================
@pytest.fixture
def new_order(book, monkeypatch):
    """Captura y guarda un pedido desde el formulario; devuelve la pantalla ya guardada."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "rerun_active_tab", app.st.rerun)

    def save(patient="Nuevo", at=None, **texts):
        if at is None:
            at = AppTest.from_string(f"import sys\nsys.path.insert(0, {ROOT!r})\n"
                                     "import lab_pg as app\napp.render_nuevo_pedido_tab()", default_timeout=20).run()
            version = 0
            at.selectbox(key=f"nuevo_pedido_aparato_{version}").set_value(app.display_selectbox_value("APARATO", "MSE"))
            at.text_input(key=f"nuevo_pedido_paciente_{version}").set_value(patient)
            for name, text in texts.items():
                (at.text_area if name == "comentarios" else at.text_input)(
                    key=f"nuevo_pedido_{name}_{version}").set_value(text)
        at.button[0].click().run()
        assert not at.exception, at.exception[0].value
        return at
    return save


def patients(book):
    return {row[0]: row[4] for row in book.rows[ESTATUS][2:] if any(row)}


def test_new_order_reads_each_sheet_once_and_starts_its_time(book, new_order):
    app.ensure_tiempos_headers()
    book.calls.clear()
    new_order(comentarios="3/7", doctor="- Dr. Uno")
    assert book.calls == [("read", TIEMPOS), ("read", ESTATUS), ("write", ESTATUS), ("colour", ESTATUS),
                          ("append", TIEMPOS)]
    saved = book.find("24122026-001")
    assert (saved["NOMBRE PACIENTE"], saved["DETALLE COMENTARIOS"], saved["NOMBRE DOCTOR"]) == ("Nuevo", "3/7", "- Dr. Uno")
    assert open_stages(book, "24122026-001") == ["ORDEN RECIBIDA"]


def press_save_in_threads(monkeypatch, comments=None):
    """Cada hilo pulsa Guardar con su nombre como paciente; AppTest no corre en dos hilos."""
    name = lambda: threading.current_thread().name
    # Sin st.form: sin página marca como formulario toda la app de las demás pruebas.
    monkeypatch.setattr(app.st, "form", lambda *_: contextlib.nullcontext())
    monkeypatch.setattr(app.st, "selectbox", lambda label, options, key, **_: "MSE" if "aparato" in key else "")
    monkeypatch.setattr(app.st, "text_input", lambda label, key, **_: name().split(",")[0])
    monkeypatch.setattr(app.st, "text_area", lambda *_, **__: name().partition(",")[2])
    monkeypatch.setattr(app.st, "form_submit_button", lambda *_, **__: True)
    monkeypatch.setattr(app, "rerun_active_tab", lambda: None)


@pytest.mark.parametrize("where", [("write", ESTATUS), ("append", TIEMPOS)])
@pytest.mark.parametrize("again, patients_saved", [
    ("Ana", ["Ana"]), ("Ana,con nota", ["Ana"]), ("Beto", ["Ana", "Beto"])])
def test_form_sent_again_while_it_is_being_saved_creates_one_order(book, monkeypatch, where, again, patients_saved):
    """La página se redibuja a medio guardado (volvió la señal) y la persona pulsa Guardar otra vez."""
    press_save_in_threads(monkeypatch)
    second = threading.Thread(target=app.render_nuevo_pedido_tab, name=again)

    def press_again(_):
        second.start()
        second.join(.3)

    book.plan[where] = [press_again]
    first = threading.Thread(target=app.render_nuevo_pedido_tab, name="Ana")
    first.start(), first.join(5), second.join(5)
    created = [(row[0], row[4]) for row in book.rows[ESTATUS] if row[0].startswith("24122026")]
    assert sorted(patient for _, patient in created) == patients_saved
    assert all(open_stages(book, folio) == ["ORDEN RECIBIDA"] for folio, _ in created)
    message = app.st.session_state["nuevo_pedido_success_message"]
    assert created[-1][0] in message and ("revisa los demás datos" in message) == (again == "Ana,con nota")


def test_two_new_orders_at_once_never_share_a_folio(book, monkeypatch):
    meet = threading.Barrier(2, timeout=1)

    def together(_):
        try:
            meet.wait()
        except threading.BrokenBarrierError:
            pass  # Con el candado sólo una persona lee a la vez.

    press_save_in_threads(monkeypatch)
    book.plan["read", ESTATUS] = [together, together]
    people = [threading.Thread(target=app.render_nuevo_pedido_tab, name=name) for name in ("Uno", "Dos")]
    [person.start() for person in people], [person.join() for person in people]
    created = [row for row in book.rows[ESTATUS] if row[0].startswith("24122026")]
    assert sorted(row[0] for row in created) == ["24122026-001", "24122026-002"]
    assert {row[4] for row in created} == {"Uno", "Dos"}


def test_new_order_never_takes_the_folio_or_row_of_another(book, new_order):
    # 001 se borró de la tabla pero su historial sigue; y alguien captura a mano sin folio todavía.
    book.rows[TIEMPOS].append(log(9, "24122026-001"))
    by_hand = order("", status="", patient="Escrito a mano", APARATO="")
    book.rows[ESTATUS].append(list(by_hand))
    new_order()
    assert book.rows[ESTATUS][6] == by_hand
    assert book.find("24122026-002")["NOMBRE PACIENTE"] == "Nuevo"
    assert not book.all("24122026-001")


def test_full_sheet_gets_more_rows(book, new_order):
    book.grid[ESTATUS] = len(book.rows[ESTATUS])
    new_order()
    assert book.count("grow") == 1 and book.find("24122026-001")["NOMBRE PACIENTE"] == "Nuevo"


def test_new_order_with_a_lost_reply_is_saved_once(book, new_order):
    book.lose = [("write", ESTATUS)]
    at = new_order()
    assert "24122026-001" in at.success[0].value
    assert open_stages(book, "24122026-001") == ["ORDEN RECIBIDA"]


def test_unconfirmed_new_order_is_found_by_the_next_click(book, new_order):
    book.lose = [("write", ESTATUS)]
    # Tampoco contesta la lectura que lo comprueba.
    book.plan["read", ESTATUS] = [None, requests.exceptions.ConnectionError("corte")]
    at = new_order()
    assert "no se pudo confirmar" in at.error[0].value and not at.success
    assert at.text_input(key="nuevo_pedido_paciente_0").value == "Nuevo"  # No hay que capturar otra vez.
    at = new_order(at=at)
    assert "24122026-001" in at.success[0].value
    assert list(patients(book)).count("24122026-001") == 1 and "24122026-002" not in patients(book)
    assert open_stages(book, "24122026-001") == ["ORDEN RECIBIDA"]


@pytest.mark.parametrize("where", [("read", TIEMPOS), ("read", ESTATUS), ("write", ESTATUS)])
def test_new_order_that_fails_saves_nothing_and_says_why(book, new_order, where):
    app.ensure_tiempos_headers()
    book.plan[where] = [api_error(429)] * 9
    at = new_order()
    assert google_access.QUOTA_TEXT in at.error[0].value and "APIError" not in at.error[0].value
    assert not at.success and not any(folio.startswith("24122026") for folio in patients(book))
    assert not book.count("append")


def test_without_the_time_log_nothing_is_written_and_the_tab_is_named(book, new_order, monkeypatch):
    """Ni la etapa ni un pedido nuevo."""
    original = pd.DataFrame([book.find("001")])
    before, tabs = [list(row) for row in book.rows[ESTATUS]], app.get_worksheet

    def without_log(name):
        if name == TIEMPOS:
            raise gspread.WorksheetNotFound(name)
        return tabs(name)

    monkeypatch.setattr(app, "get_worksheet", without_log)
    assert "«TIEMPOS_APARATOS»" in new_order().error[0].value
    monkeypatch.setattr(app.st, "session_state", {})
    saved, [error] = app.save_workbench_changes(original, original.assign(STATUS="EN PLANEACIÓN"), "Jime")
    assert not saved and "«TIEMPOS_APARATOS»" in error
    assert book.rows[ESTATUS] == before and not book.count("write", "append")


def test_new_order_without_its_time_says_so(book, new_order):
    book.plan["append", TIEMPOS] = [api_error(503)]
    at = new_order()
    assert "24122026-001 guardado" in at.success[0].value and "pendiente" in at.success[0].value
    assert "Google no contestó" in at.success[0].value


def test_row_inserted_by_hand_never_loses_the_order_below(book, new_order):
    before = book.find("004")
    book.plan["write", ESTATUS] = [lambda rows: rows.insert(2, [""] * len(HEADERS))]
    new_order()
    assert book.find("004") == before
    assert book.find("24122026-001")["NOMBRE PACIENTE"] == "Nuevo"
    assert sorted(patients(book)) == ["001", "002", "003", "004", "24122026-001"]


@pytest.mark.parametrize("gap", [False, True])
@pytest.mark.parametrize("lost_reply", [False, True])
@pytest.mark.parametrize("inserted", [1, 2, 3])
def test_rows_inserted_while_creating_an_order_never_erase_another(book, new_order, inserted, lost_reply, gap):
    if gap:  # Un renglón vacío en medio: el alta entra ahí y no al final.
        book.rows[ESTATUS].insert(4, [""] * len(HEADERS))
    before = patients(book)
    book.plan["write", ESTATUS] = [lambda rows: [rows.insert(2, [""] * len(HEADERS)) for _ in range(inserted)]]
    book.lose = [("write", ESTATUS)] * lost_reply
    at = new_order()
    after = patients(book)
    assert after == {**before, "24122026-001": "Nuevo"}
    assert "24122026-001" in at.success[0].value


def insert_blank(rows):
    rows.insert(2, [""] * len(HEADERS))


@pytest.mark.parametrize("second", [insert_blank, delete_first_order])
def test_rows_moved_twice_while_creating_an_order_never_erase_another(book, new_order, second):
    everyone = [row[0] for row in book.rows[ESTATUS][2:]]
    # Al guardar el alta alguien inserta un renglón y, antes de que se corrija, lo mueve otra vez.
    book.plan["write", ESTATUS] = [insert_blank]
    book.wrote = [second]
    new_order()
    after = [row[0] for row in book.rows[ESTATUS][2:] if any(row)]
    assert sorted(after) == sorted([*everyone, "24122026-001"])
    assert patients(book) == {**{folio: f"Paciente {folio}" for folio in everyone}, "24122026-001": "Nuevo"}


def test_orders_lost_while_rows_keep_moving_are_named(book, new_order):
    # La segunda vez se mueven después de releer: ya no se puede devolver, pero se dice cuál falta.
    book.plan["write", ESTATUS] = [insert_blank, insert_blank]
    at = new_order()
    lost = {"001", "002", "003", "004"} - set(patients(book))
    text = " ".join(item.value for item in [*at.success, *at.error])
    assert lost and all(folio in text for folio in lost)


def test_order_already_in_the_sheet_never_says_that_it_was_not_saved(book, new_order):
    """Los renglones se movieron dos veces: la app se detiene, pero el alta sí quedó."""
    book.plan["write", ESTATUS] = [insert_blank, insert_blank]
    at = new_order()
    assert "24122026-001 ya está en la hoja" in at.error[0].value and "No se guardó" not in at.error[0].value
    at = new_order(at=at)
    assert "24122026-001 guardado" in at.success[0].value and len(book.all("24122026-001")) == 1
    assert open_stages(book, "24122026-001") == ["ORDEN RECIBIDA"]


@pytest.mark.parametrize("failure", [api_error(503), requests.exceptions.ConnectionError("corte")])
def test_correction_that_fails_once_still_returns_the_covered_order(book, new_order, failure):
    before = patients(book)
    book.plan["write", ESTATUS] = [insert_blank, failure]
    at = new_order()
    assert patients(book) == {**before, "24122026-001": "Nuevo"} and "24122026-001" in at.success[0].value


def test_second_press_names_the_order_that_the_unconfirmed_one_covered(book, new_order):
    book.plan["write", ESTATUS] = [insert_blank]
    book.lose = [("write", ESTATUS)]
    book.plan["read", ESTATUS] = [None, requests.exceptions.ConnectionError("corte")]
    at = new_order()
    assert "no se pudo confirmar" in at.error[0].value and "004" not in patients(book)
    at = new_order(at=at)
    assert "24122026-001" in at.success[0].value and "Ya no encuentro 004" in at.success[0].value


@pytest.mark.parametrize("folio, name", [("001", "001 de Paciente 004"), ("", "Paciente 004")])
def test_covered_order_without_its_own_folio_is_named_by_its_patient(book, new_order, folio, name):
    book.rows[ESTATUS][5][0] = folio  # Capturado a mano: repetido o todavía sin folio.
    book.plan["write", ESTATUS] = [insert_blank]
    at = new_order()
    assert "Paciente 004" not in [row[4] for row in book.rows[ESTATUS][2:]]
    assert f"Ya no encuentro {name}" in at.success[0].value


def test_order_that_may_be_covered_is_named_although_the_sheet_cannot_be_read(book, new_order):
    book.plan["write", ESTATUS] = [insert_blank]
    book.plan["read", ESTATUS] = [None, *[api_error(503)] * 9]
    at = new_order()
    assert "sobre todo 004" in at.success[0].value


def test_order_erased_that_cannot_be_returned_is_named(book, new_order):
    book.rows[ESTATUS].insert(4, [""] * len(HEADERS))
    # Borran el renglón vacío y ordenan al revés: ya no se sabe quién quedó debajo.
    book.plan["write", ESTATUS] = [lambda rows: rows.__setitem__(slice(2, 7), rows[6:4:-1] + rows[3:1:-1])]
    at = new_order()
    lost = {"001", "002", "003", "004"} - set(patients(book))
    assert all(f"Ya no encuentro {folio}" in at.success[0].value for folio in lost)


@pytest.mark.parametrize("gap", [False, True])
def test_an_order_google_applies_late_never_erases_the_next_one(book, gap):
    if gap:
        book.rows[ESTATUS].insert(4, [""] * len(HEADERS))
    late = []

    def hold(rows):
        late.append(5 if gap else len(rows) + 1)
        raise requests.exceptions.ReadTimeout("Google no contestó a tiempo")

    values = {column: "" for column in app.NEW_ORDER_ESTATUS_FIELDS} | {"APARATO": "MSE", "STATUS": "ORDEN RECIBIDA"}
    book.plan["write", ESTATUS] = [hold]
    pending = {}
    with pytest.raises(google_access.UnconfirmedWrite):
        app.append_estatus_row({**values, "NOMBRE PACIENTE": "Ana"}, pending=pending)
    row, folio, _ = app.append_estatus_row({**values, "NOMBRE PACIENTE": "Beto"})
    assert row != late[0] and (pending["id"], folio) == ("24122026-001", "24122026-002")
    # Quien no supo el resultado vuelve a pulsar y conserva su folio y su renglón.
    row, folio, _ = app.append_estatus_row({**values, "NOMBRE PACIENTE": "Ana"}, pending=pending)
    assert (row, folio) == (late[0], "24122026-001")
    assert {"Ana", "Beto"} <= set(patients(book).values())


def test_retry_keeps_its_own_row_although_another_is_emptied_above(book):
    """Google todavía puede aplicar la primera escritura: en otro renglón quedaría dos veces."""
    late = []

    def hold(rows):
        late.append(len(rows) + 1)
        raise requests.exceptions.ReadTimeout("Google no contestó a tiempo")

    values = {"APARATO": "MSE", "STATUS": "ORDEN RECIBIDA", "NOMBRE PACIENTE": "Ana"}
    book.plan["write", ESTATUS] = [hold]
    pending = {}
    with pytest.raises(google_access.UnconfirmedWrite):
        app.append_estatus_row(dict(values), pending=pending)
    book.rows[ESTATUS][3] = [""] * len(HEADERS)
    assert app.append_estatus_row(dict(values), pending=pending)[0] == late[0]


def test_order_repeated_after_midnight_is_still_the_same(book, monkeypatch):
    values = {column: "" for column in app.NEW_ORDER_ESTATUS_FIELDS} | {
        "APARATO": "MSE", "STATUS": "ORDEN RECIBIDA", "NOMBRE PACIENTE": "Ana", "FECHA DE RECEPCIÓN": "2026-12-24"}
    monkeypatch.setattr(app, "ORDER_CATALOG", None, raising=False)
    book.lose = [("write", ESTATUS)]
    book.plan["read", ESTATUS] = [None, requests.exceptions.ConnectionError("corte")]
    assert "no se pudo confirmar" in app.save_new_order(dict(values), 0)
    monkeypatch.setattr(app, "app_today", lambda: datetime(2026, 12, 25).date())
    assert app.save_new_order({**values, "FECHA DE RECEPCIÓN": "2026-12-25"}, 0) == ""
    assert [folio for folio, patient in patients(book).items() if patient == "Ana"] == ["24122026-001"]
    assert open_stages(book, "24122026-001") == ["ORDEN RECIBIDA"]


@pytest.mark.parametrize("move", [delete_first_order, lambda rows: rows.__setitem__(slice(2, 6), rows[5:1:-1])])
def test_deleting_or_sorting_rows_never_revives_an_order(book, new_order, move):
    expected = [list(row) for row in book.rows[ESTATUS]]
    move(expected)
    book.plan["write", ESTATUS] = [move]
    new_order()
    others = [row for row in book.rows[ESTATUS] if any(row) and row[0] != "24122026-001"]
    assert others == [row for row in expected if any(row)]
    assert book.find("24122026-001")["NOMBRE PACIENTE"] == "Nuevo" and book.count("write") == 1


# ==============================
# Guardar o pausar varios pedidos
# ==============================
def save_batch(book, *, reactivate=False, **deltas):
    """Guarda desde la tabla {_folio: cambios}."""
    original = pd.DataFrame([book.find(folio[1:]) for folio in deltas])
    edited = original.copy()
    for position, changes in enumerate(deltas.values()):
        for column, value in changes.items():
            edited.loc[position, column] = value
    return app.save_workbench_changes(original, edited, "Jime", reactivate=reactivate)


def pause_batch(book, **deltas):
    original = pd.DataFrame([book.find(folio[1:]) for folio in deltas])
    return app.pause_workbench_cases(original[ID].tolist(), original, "Jime")


STAGE, DOCTOR = {"STATUS": "EN PLANEACIÓN"}, {"NOMBRE DOCTOR": "Corregido"}


@pytest.mark.parametrize("save, change", [(save_batch, STAGE), (save_batch, DOCTOR), (pause_batch, STAGE)])
def test_one_rejected_order_does_not_stop_the_others(book, save, change):
    def someone_cancels(rows):
        rows[3][2] = "CANCELO"

    # La primera lectura valida el lote; el cambio ajeno llega al escribir 001.
    book.plan["write", ESTATUS] = [someone_cancels]
    saved, errors = save(book, _001=change, _002=change, _003=change)
    assert saved == ["001", "003"]
    assert len(errors) == 1 and errors[0].startswith("002: Otro usuario cambió STATUS" if save is pause_batch
                                                     else "002 no se guardó: otro usuario cambió STATUS. Capturaste ")
    assert book.find("002")["STATUS"] == "CANCELO" and book.find("002")["NOMBRE DOCTOR"] == "Doctor"


@pytest.mark.parametrize("what, why", [
    ("cambió", "otro usuario cambió STATUS"), ("borró", "el folio desapareció o está duplicado en la hoja"),
    ("cambió al escribir", "otro usuario lo cambió, lo movió o lo borró mientras se guardaba")])
def test_order_rejected_halfway_gets_the_same_notice_as_before_starting(book, what, why):
    """La tabla se vuelve a leer: hay que decir que no se guardó y qué se había capturado."""
    def someone(rows):
        if what == "borró":
            rows.pop(3)
        else:
            rows[3][2] = "CANCELO"
        if what == "cambió al escribir":
            raise api_error(429)

    book.plan["write", ESTATUS] = [None, someone] if what == "cambió al escribir" else [someone]
    original = pd.DataFrame([book.find(folio) for folio in ("001", "002", "003")])
    edited = original.assign(STATUS="EN PLANEACIÓN")
    edited.loc[1, "NOMBRE DOCTOR"] = "$Mía"
    saved, errors = app.save_workbench_changes(original, edited, "Jime")
    assert saved == ["001", "003"] and len(errors) == 1
    assert errors[0].startswith(f"002 no se guardó: {why}. Capturaste ")
    assert "STATUS: «EN PLANEACIÓN»" in errors[0] and "NOMBRE DOCTOR: «\\$Mía»" in errors[0]
    assert errors[0].endswith("vuelve a capturarlo.") and "Actualizar datos" not in errors[0]
    assert all((row["STATUS"], row["NOMBRE DOCTOR"]) == ("CANCELO", "Doctor") for row in book.all("002"))


@pytest.mark.parametrize("save, change", [(save_batch, STAGE), (save_batch, DOCTOR), (pause_batch, STAGE)])
def test_google_failure_stops_the_batch_and_names_every_order(book, save, change):
    book.plan["write", ESTATUS] = [None, *[api_error(429)] * 99]
    saved, errors = save(book, _001=change, _002=change, _003=change, _004=change)
    assert saved == ["001"]
    assert errors[0].startswith("002: ") and google_access.QUOTA_TEXT in errors[0]
    assert "No se intentó guardar: 003, 004" in errors[1] and len(errors) == 2
    assert sum(book.waits) < 150


@pytest.mark.parametrize("where", [("write", ESTATUS), ("read", ESTATUS), ("read", TIEMPOS)])
@pytest.mark.parametrize("save", [save_batch, pause_batch])
def test_batch_waits_for_the_quota_and_goes_on_with_the_same_order(book, monkeypatch, save, where):
    app.ensure_tiempos_headers()
    waits = []
    monkeypatch.setattr(google_access.time, "sleep",
                        lambda seconds: waits.append((seconds, order_activity._write_lock._is_owned())))
    book.plan[where] = [None, None, *[api_error(429)] * 15]  # Más de lo que aguanta un solo guardado.
    folios = ["001", "002", "003", "004"]
    assert save(book, _001=STAGE, _002=STAGE, _003=STAGE, _004=STAGE) == (folios, [])
    stages = {"EN PLANEACIÓN"} if save is save_batch else {app.PAUSED_STATUS}
    assert {book.find(folio)["STATUS"] for folio in folios} == stages
    assert all(len(open_stages(book, folio)) == 1 and set(open_stages(book, folio)) == stages for folio in folios)
    # La espera larga nunca detiene los guardados de los demás.
    assert max(seconds for seconds, _ in waits) >= 15 and all(seconds <= 4 for seconds, owned in waits if owned)


def test_order_changed_while_waiting_for_the_quota_is_not_overwritten(book, monkeypatch):
    def wait(seconds):
        if seconds >= 15:
            book.rows[ESTATUS][3][2] = "CANCELO"

    monkeypatch.setattr(google_access.time, "sleep", wait)
    book.plan["write", ESTATUS] = [None, *[api_error(429)] * 4]
    saved, errors = save_batch(book, _001=STAGE, _002=STAGE, _003=STAGE)
    assert saved == ["001", "003"] and len(errors) == 1
    assert "002 no se guardó: otro usuario cambió STATUS. Capturaste STATUS: «EN PLANEACIÓN»" in errors[0]
    assert book.find("002")["STATUS"] == "CANCELO" and open_stages(book, "002") == ["REVISIÓN DE ARCHIVOS"]


@pytest.mark.parametrize("save", [save_batch, pause_batch])
def test_batch_paints_every_order_in_one_request(book, monkeypatch, save):
    painted = []
    real = Tab.batch_format
    monkeypatch.setattr(Tab, "batch_format", lambda tab, formats: painted.extend(formats) or real(tab, formats))
    # Alguien borra el primer renglón a medio lote: cada color sigue a su pedido.
    book.plan["append", TIEMPOS] = [None, lambda _: book.rows[ESTATUS].pop(2)]
    saved, errors = save(book, _002=STAGE, _003=STAGE, _004=STAGE)
    assert (saved, errors) == (["002", "003", "004"], []) and book.count("colour") == 1
    assert sorted(item["range"] for item in painted) == ["C3", "C4", "C5"]


@pytest.mark.parametrize("failure", [api_error(429), api_error(503)])
def test_colours_of_a_batch_never_fail_it(book, failure):
    book.plan["colour", ESTATUS] = [failure] * 9
    assert save_batch(book, _001=STAGE, _002=STAGE) == (["001", "002"], [])
    assert sum(book.waits) <= 7


@pytest.mark.parametrize("save", [save_batch, pause_batch])
def test_batch_that_cannot_be_read_keeps_what_was_captured(book, save):
    book.plan["read", ESTATUS] = [api_error(429)] * 99
    app.st.session_state["workbench_snapshot"] = "tabla"
    saved, errors = save(book, _001=STAGE)
    assert not saved and google_access.QUOTA_TEXT in errors[0]
    assert app.st.session_state["workbench_snapshot"] == "tabla"


def test_payment_that_cannot_be_checked_keeps_the_table(book):
    """Vero saca un pedido del pago: se revisa en TIEMPOS y Google no contesta."""
    book.rows[ESTATUS][3][2] = "PAGO CONFECCIÓN"
    original = pd.DataFrame([book.find("002")])
    book.plan["read", TIEMPOS] = [requests.exceptions.ConnectionError("corte")] * 9
    saved, [error] = app.save_workbench_changes(original, original.assign(STATUS=app.PAUSED_STATUS), "Vero")
    assert not saved and error.startswith("No se guardó nada; tus cambios siguen en la tabla.")
    assert "Google Sheets no contestó" in error and not book.count("write")


def test_stage_without_its_time_is_explained_in_the_batch(book):
    book.plan["append", TIEMPOS] = [api_error(503)]
    saved, errors = save_batch(book, _001=STAGE, _002=STAGE)
    assert not saved and "sí quedó en EN PLANEACIÓN" in errors[0]
    assert "No se intentó guardar: 002" in errors[1] and book.find("002")["STATUS"] == "REVISIÓN DE ARCHIVOS"


def test_batch_without_any_good_order_keeps_the_table_with_a_possible_action(book):
    original = pd.DataFrame([book.find("001"), book.find("002")])
    edited = original.assign(STATUS="EN PLANEACIÓN")
    book.rows[ESTATUS][2][2] = book.rows[ESTATUS][3][2] = "CANCELO"
    app.st.session_state["workbench_snapshot"] = "tabla"
    saved, errors = app.save_workbench_changes(original, edited, "Jime")
    assert not saved and not book.count("write") and app.st.session_state["workbench_snapshot"] == "tabla"
    assert len(errors) == 2 and all("otro usuario cambió STATUS" in error and "Descartar cambios" in error
                                    for error in errors)


@pytest.mark.parametrize("reactivate", [False, True])
def test_order_with_its_own_problem_is_rejected_and_the_others_are_saved(book, reactivate):
    """El problema ya estaba antes de empezar; lo capturado en él sale de la tabla y hay que decir qué era."""
    stage = "EN PLANEACIÓN"
    if reactivate:
        for row in book.rows[ESTATUS][2:]:
            row[2] = "ENVIADO"
    original = pd.DataFrame([book.find(folio) for folio in ("001", "002", "003", "004")])
    edited = original.assign(STATUS=stage)
    if not reactivate:
        edited.loc[1, "NOMBRE DOCTOR"], edited.loc[2, "FECHA DE RECEPCIÓN"] = "$Mía", "mañana"
    book.rows[ESTATUS][3][2] = "CANCELO"
    if reactivate:
        book.rows[ESTATUS].pop(4)
    saved, errors = app.save_workbench_changes(original, edited, "Jime", reactivate=reactivate)
    assert saved == ["001", "004"] and [error[:18] for error in errors] == ["002 no se guardó: ", "003 no se guardó: "]
    assert "otro usuario cambió STATUS" in errors[0] and "STATUS: «EN PLANEACIÓN»" in errors[0]
    assert ("folio desapareció" if reactivate else "fecha no reconocida") in errors[1]
    assert reactivate or ("NOMBRE DOCTOR: «\\$Mía»" in errors[0] and "«mañana»" in errors[1])
    # La tabla se volvió a leer: ya no hay nada que descartar.
    assert all("vuelve a capturarlo" in error and "Descartar" not in error for error in errors)
    assert [book.find(folio)["STATUS"] for folio in ("001", "002", "004")] == [stage, "CANCELO", stage]
    assert open_stages(book, "002") == ["REVISIÓN DE ARCHIVOS"] and open_stages(book, "001") == [stage]


def test_moved_row_is_told_after_a_batch(book):
    book.plan["write", ESTATUS] = [delete_first_order]
    saved, errors = save_batch(book, _002=DOCTOR)
    assert saved == ["002"] and "Alguien movió renglones" in errors[0]


@pytest.mark.parametrize("where", [("read", ESTATUS), ("write", ESTATUS), ("colour", ESTATUS),
                                   ("read", TIEMPOS), ("write", TIEMPOS), ("append", TIEMPOS)])
@pytest.mark.parametrize("action", ["stage", "batch", "apparatus", "pause", "print", "new"])
def test_no_save_makes_everyone_wait_for_the_quota(book, monkeypatch, action, where):
    """Con la cuota agotada en cualquier paso, el candado de todos se suelta en segundos."""
    app.ensure_tiempos_headers()
    monkeypatch.setattr(app.st, "error", lambda *_: None)
    if action == "print":
        book.rows[ESTATUS][3][2] = "LISTO P/SINTERIZADO"
    row, lock = seen(book, "002"), WatchedLock()
    save = {"stage": lambda: advance(book, "002", "EN PLANEACIÓN", row),
            "batch": lambda: save_batch(book, _001=STAGE, _002=STAGE),
            "apparatus": lambda: save_batch(book, _002={"APARATO": "HYRAX"}),
            "pause": lambda: pause_batch(book, _002=STAGE),
            "print": lambda: app.mark_case_for_printing("002", row, "Jime"),
            "new": lambda: app.save_new_order({"APARATO": "MSE", "STATUS": "ORDEN RECIBIDA", "NOMBRE DOCTOR": "",
                                               "NOMBRE PACIENTE": "Nuevo"}, 0)}[action]
    monkeypatch.setattr(order_activity, "_write_lock", lock)
    monkeypatch.setattr(google_access, "time", lock)
    monkeypatch.setattr(save_guard, "time", lock)
    book.plan[where] = [api_error(429)] * 99
    save()
    assert max(lock.held, default=0) <= 7
    assert lock.total <= 150  # Tampoco deja a la persona esperando sin fin.


@pytest.mark.parametrize("action, notice", [("batch", "workbench_feedback"), ("pause", "workbench_feedback"),
                                            ("survey", "workbench_sent_feedback")])
def test_the_notice_waits_for_whoever_changed_view_during_the_save(book, action, notice):
    if action == "survey":
        book.rows[ESTATUS][2][2] = "PRODUCTO ENVIADO"
        save_batch(book, reactivate=True, _001={"STATUS": "ENVÍO DE ENCUESTA"})
    else:
        (save_batch if action == "batch" else pause_batch)(book, _001=STAGE)
    assert app.st.session_state[notice] == (["001"], [])


@pytest.mark.parametrize("action", ["stage", "batch", "pause", "print"])
def test_a_started_save_never_runs_in_the_page_thread(book, monkeypatch, action):
    """Streamlit corta el hilo de la página al recargar; el guardado va en otro."""
    monkeypatch.setattr(save_guard, "get_script_run_ctx", lambda **_: object())
    monkeypatch.setattr(save_guard, "add_script_run_ctx", lambda thread, _: thread)
    if action == "print":
        book.rows[ESTATUS][3][2] = "LISTO P/SINTERIZADO"
    threads = set()
    note = [lambda _: threads.add(threading.current_thread().name)]
    book.plan = {("write", ESTATUS): list(note), ("write", TIEMPOS): list(note), ("append", TIEMPOS): list(note)}
    {"stage": lambda: advance(book, "002", "EN PLANEACIÓN"),
     "batch": lambda: save_batch(book, _002=STAGE),
     "pause": lambda: pause_batch(book, _002=STAGE),
     "print": lambda: app.mark_case_for_printing("002", seen(book, "002"), "Jime")}[action]()
    assert threads == {"guardado"}


# ==============================
# Consultas y avisos de la tabla
# ==============================
@pytest.fixture
def page(book, monkeypatch):
    """Seguimiento completo sobre el libro en memoria."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "get_workbench_form_catalog", lambda: {})
    monkeypatch.setattr(app, "workbench_saved_column_order", lambda *_: [])
    book.rows[app.SHEET_PROCESOS] = [["MSE"], ["ORDEN RECIBIDA"]]
    tab = Tab(book, app.SHEET_PROCESOS)
    monkeypatch.setattr(app, "get_worksheet", lambda name, tabs=app.get_worksheet: tab if name == tab.title else tabs(name))
    return lambda: AppTest.from_string(f"import sys\nsys.path.insert(0, {ROOT!r})\nimport lab_pg as app\n"
                                       "app.read_process_matrix_values()\napp.render_workbench('Jime')",
                                       default_timeout=20).run()


@pytest.mark.parametrize("label, works", [
    ("📋 Seguimiento", False), (app.case_search.TAB_LABEL, True), (app.APP_TAB_OPTIONS["estefano"], True)])
def test_without_the_time_log_only_the_tabs_that_use_it_stop(book, page, monkeypatch, label, works):
    app.ensure_tiempos_headers.clear()
    tabs = app.get_worksheet

    def without_log(name):
        if name == TIEMPOS:
            raise gspread.WorksheetNotFound(name)
        return tabs(name)

    monkeypatch.setattr(app, "get_worksheet", without_log)
    monkeypatch.setattr(app, "render_estefano_forms_review", lambda _: app.st.markdown("respuestas"))
    at = AppTest.from_string(f"import sys\nsys.path.insert(0, {ROOT!r})\nimport lab_pg as app\n"
                             "app.render_workbench_tabs('Jime')", default_timeout=20)
    at.session_state["lab_primary_tabs_Jime"] = label
    at.run()
    if label == app.case_search.TAB_LABEL:
        at.text_input[0].set_value("Paciente 002").run()
    shown = [item.value for item in [*at.caption, *at.markdown]]
    assert not at.exception and ("1 caso(s) encontrado(s)" in shown or "respuestas" in shown) is works
    assert any("«TIEMPOS_APARATOS»" in item.value for item in at.error) is not works


def test_table_reads_each_sheet_once_and_a_save_does_not_reload_the_processes(book, page, monkeypatch):
    monkeypatch.setattr(app, "forget_worksheets", lambda: None)  # Aquí las pestañas no salen de la caché.
    at = page()
    assert not at.exception and sorted(book.calls) == [
        ("read", ESTATUS), ("read", app.SHEET_PROCESOS), ("read", TIEMPOS)]
    app.clear_sheet_data_cache()  # Lo que hace cada guardado.
    app.read_process_matrix_values()
    assert book.calls.count(("read", app.SHEET_PROCESOS)) == 1
    next(button for button in at.button if button.label == "Actualizar datos").click().run()
    assert not at.exception and book.calls.count(("read", app.SHEET_PROCESOS)) == 2


@pytest.mark.parametrize("column", [ID, "STATUS"])
def test_table_names_the_missing_title_instead_of_looking_empty(book, page, column):
    book.rows[ESTATUS][1] = ["OTRO" if name == column else name for name in HEADERS]
    at = page()
    assert not at.exception
    assert any(column in error.value and "título" in error.value for error in at.error)
    assert not any("No hay pedidos activos" in info.value for info in at.info)


@pytest.mark.parametrize("notice", ["workbench_feedback", "workbench_sent_feedback"])
def test_what_was_not_saved_stays_on_screen_until_the_table_is_read_again(book, page, monkeypatch, notice):
    """También con un filtro que ya no muestra ningún pedido: el guardado pudo cambiarles la etapa a todos."""
    monkeypatch.setattr(app, "forget_worksheets", lambda: None)  # Aquí las pestañas no salen de la caché.
    at = page()
    at.session_state[notice] = (["001"], ["002 no se guardó"])
    next(field for field in at.text_input if field.key == "workbench_search").set_value("ninguno")
    for _ in range(2):
        at.run()
        assert not at.exception and [error.value for error in at.error] == ["002 no se guardó"]
    next(button for button in at.button if button.label == "Actualizar datos").click().run()
    assert not at.exception and not at.error


@pytest.mark.parametrize("column", [ID, "STATUS"])
def test_table_names_the_repeated_title(book, page, column):
    book.rows[ESTATUS] = [["", *row] for row in book.rows[ESTATUS]]
    book.rows[ESTATUS][1][0] = column
    at = page()
    assert not at.exception
    assert any(f"Está repetido el título {column}" in error.value for error in at.error)
    assert not any("No hay pedidos activos" in info.value for info in at.info)


def test_column_order_is_saved_in_the_row_that_is_read(monkeypatch):
    rows = [app.USER_PREFERENCE_HEADERS, ["Jime", '["STATUS"]', ""], ["Vero", "[]", ""], ["Jime", '["STATUS"]', ""]]
    written = []

    class Preferences:
        def get_all_values(self):
            return rows

        def update_cells(self, cells, **_):
            written.extend(cell.row for cell in cells)

    monkeypatch.setattr(app, "get_user_preferences_worksheet", Preferences)
    assert app.save_user_column_order("Jime", ["APARATO", "STATUS"], ["APARATO", "STATUS"])[0]
    assert set(written) == {4}


def test_column_order_failure_is_told_in_plain_words(monkeypatch):
    class Preferences:
        def get_all_values(self):
            raise api_error(503)

    monkeypatch.setattr(app, "get_user_preferences_worksheet", Preferences)
    ok, message = app.save_user_column_order("Jime", ["STATUS"], ["STATUS"])
    assert not ok and google_access.DOWN_TEXT in message


# ==============================
# Preferencias y campana: una fila por persona
# ==============================
@pytest.mark.parametrize("moved", ["delete", "insert", "gone"])
@pytest.mark.parametrize("sheet", [app.SHEET_USER_PREFERENCES, app.SHEET_FORMS_NOTICES])
def test_saving_what_i_prefer_never_replaces_the_row_of_someone_else(monkeypatch, sheet, moved):
    """Alguien borra o inserta un renglón entre la lectura y la escritura."""
    states = {"td": {"base": "2026-10-02T12:52:50", "vistas": []}}
    preferences = sheet == app.SHEET_USER_PREFERENCES
    others = {name: [name, f'["{name}"]' if preferences else app.forms_notices.dump_states(states), "2026/09/03 10:00"]
              for name in ("Lesly", "Vero", "Paula")}
    mine = ["Jime", '["STATUS", "APARATO"]' if preferences else "", "2026/09/03 10:00"]
    headers = app.USER_PREFERENCE_HEADERS if preferences else app.FORMS_NOTICE_HEADERS
    book = libro_falso.Book({sheet: [headers, others["Lesly"], mine, others["Vero"], others["Paula"]]})
    monkeypatch.setattr(google_access.time, "sleep", lambda _: None)
    monkeypatch.setattr(google_access, "_extras_resume_at", 0.0)
    monkeypatch.setattr(app, "get_user_preferences_worksheet", lambda: book.worksheet(sheet))
    monkeypatch.setattr(app, "get_forms_notices_worksheet", lambda: book.worksheet(sheet))
    book.on("write", sheet, do={"delete": lambda rows: rows.pop(1), "insert": lambda rows: rows.insert(1, []),
                                "gone": lambda rows: rows.__delitem__(slice(2, None))}[moved])

    save = {True: lambda: app.save_user_column_order("Jime", ["APARATO", "STATUS"], ["STATUS", "APARATO"])[0],
            False: lambda: app.save_forms_notice_states("Jime", states)}[preferences]
    first = save()
    rows = [[str(value) for value in row] for row in book.tabs[sheet][1:] if any(row)]
    assert [row for row in rows if row[0] != "Jime"] == [
        others[name] for name in others if name in [row[0] for row in rows]]
    assert all(row[0] for row in rows)
    # Lo propio queda en su fila: enseguida, o al volver a guardar (la campana lo hace sola).
    if not (preferences and first):
        save()
    expected = '["APARATO", "STATUS"]' if preferences else app.forms_notices.dump_states(states)
    assert [str(row[1]) for row in book.tabs[sheet] if row and row[0] == "Jime"] == [expected]


def test_a_bell_without_answer_still_rests_after_saving(monkeypatch):
    """Comprobar el renglón no agrega esperas a la campana ni la deja insistiendo."""
    sheet, waits = app.SHEET_FORMS_NOTICES, []
    book = libro_falso.Book({sheet: [app.FORMS_NOTICE_HEADERS, ["Jime", "", ""]]})
    monkeypatch.setattr(google_access.time, "sleep", waits.append)
    monkeypatch.setattr(google_access, "_extras_resume_at", 0.0)
    monkeypatch.setattr(app, "get_forms_notices_worksheet", lambda: book.worksheet(sheet))
    book.on("write", sheet, error=requests.exceptions.ReadTimeout("sin respuesta"))
    with pytest.raises(requests.exceptions.ReadTimeout):
        app.save_forms_notice_states("Jime", {"td": {"base": "", "vistas": []}})
    with pytest.raises(google_access.ExtraPaused):
        app.save_forms_notice_states("Jime", {"td": {"base": "", "vistas": []}})
    assert not waits and book.calls == [("read", sheet), ("write", sheet)]
