"""Guardar en Aparatos: cada cambio en su pedido, sin dejar nada a medias ni callado."""
import re
from datetime import datetime

import gspread
import pandas as pd
import pytest
import requests
from gspread.utils import a1_to_rowcol

import google_access
import lab_pg as app
from order_activity import LAST_EDIT_COLUMN

# Otras pruebas (AppTest) reemplazan funciones del módulo; se guardan al importar.
REAL = {name: getattr(app, name) for name in (
    "update_row_by_columna_1", "append_estatus_row", "apply_estatus_row_styles", "read_sheet_df",
    "read_sheet_values", "get_worksheet", "register_status_change", "advance_case_status",
    "ensure_tiempos_headers", "clear_sheet_data_cache", "get_active_tiempo_row", "update_active_tiempo_row",
    "close_previous_active_time", "reset_workbench", "get_current_user", "app_now", "app_today",
    "save_workbench_changes", "pause_workbench_cases", "mark_case_for_printing",
)}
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
        self.spreadsheet.step("read", self.title)
        rows = [list(row) for row in self.spreadsheet.rows[self.title]]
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
    from order_activity import _write_lock
    held = []
    monkeypatch.setattr(google_access.time, "sleep", lambda seconds: held.append((seconds, _write_lock._is_owned())))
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


def test_time_log_writes_only_the_open_row_of_the_order(book):
    assert app.update_active_tiempo_row("002", {"PAGO_ESTADO": "Aprobado"})
    book.calls.clear()
    book.plan["write", TIEMPOS] = [lambda rows: rows.pop(1)]
    assert app.update_active_tiempo_row("003", {"PAGO_ESTADO": "Pendiente"})
    assert [row["PAGO_ESTADO"] for folio in ("002", "003", "004") for row in book.all(folio, TIEMPOS)] == [
        "Aprobado", "Pendiente", ""]
    assert not app.update_active_tiempo_row("999", {"PAGO_ESTADO": "Aprobado"})
