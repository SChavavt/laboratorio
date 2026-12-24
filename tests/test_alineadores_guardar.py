"""Guardado de Alineadores cuando Google falla, alguien mueve renglones o se pierde la respuesta."""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import alineadores_pg as app
import google_access
from libro_falso import LOST, Book, api_error


HEADERS = [app.ID_COLUMN, app.STATUS_COLUMN, app.PRODUCT_COLUMN, "NOMBRE DOCTOR", "NOMBRE PACIENTE",
           "DETALLE COMENTARIOS", "ADEUDO", "FECHA DE RECEPCIÓN", "NO. ALIN SUP", "NO. ALIN INF", "Total",
           app.LAST_EDIT_COLUMN]
FIRST, SECOND, THIRD = "EN PLANEACIÓN", "EN IMPRESIÓN", "LISTO P/ENVÍO"
MAIN, LOG = app.SHEET_ORDERS, app.SHEET_TIMES


def definitions():
    return app.parse_process_matrix([["Graphy", ""], ["Fases", "Tiempo"], [FIRST, "<1 dia"], [SECOND, "<2 dias"],
                                     [THIRD, "<1 dia"], ["ENVIADO", ""]])


def order_row(identifier, status=FIRST):
    return [identifier, status, "Graphy", f"Dra. {identifier}", f"Paciente {identifier}", "", "", "", "", "", "", ""]


def open_log(number, identifier, status=FIRST):
    values = {"ID_LOG": str(number), app.ID_COLUMN: identifier, app.PRODUCT_COLUMN: "Graphy",
              app.STATUS_COLUMN: status, "FECHA_INICIO": "2026-12-01", "HORA_INICIO": "10:00:00"}
    return [values.get(header, "") for header in app.TIMES_HEADERS]


ORDERS = ["001", "002", "003", "004"]


@pytest.fixture
def book(monkeypatch):
    tabs = {}
    for orders, times in app.ORDER_TIME_SHEETS.items():
        tabs[orders] = [[], HEADERS, *map(order_row, ORDERS)]
        tabs[times] = [app.TIMES_HEADERS, *(open_log(number, item) for number, item in enumerate(ORDERS, 1))]
    book = Book(tabs)
    monkeypatch.setattr(app.st, "session_state", {})
    monkeypatch.setattr(app, "get_spreadsheet", lambda: book)
    monkeypatch.setattr(app, "configured_spreadsheet_id", lambda: "prueba")
    monkeypatch.setattr(app, "read_process_definitions", definitions)
    monkeypatch.setattr(google_access.time, "sleep", lambda _: None)
    caches = [app.get_worksheet, app.read_order_values, app.read_times_values, app._ensure_times_headers]
    for cache in caches:
        cache.clear()
    yield book
    for cache in caches:
        cache.clear()


def open_stages(book, identifier, sheet=LOG):
    headers = book.tabs[sheet][0]
    logs = [dict(zip(headers, row)) for row in book.tabs[sheet][1:]]
    return [log[app.STATUS_COLUMN] for log in logs if log[app.ID_COLUMN] == identifier and not log["FECHA_FIN"]]


# ==============================
# Un pedido: update_order_row
# ==============================
@pytest.mark.parametrize("move, other", [
    (lambda rows: rows.pop(2), "003"),
    (lambda rows: rows.insert(2, order_row("000")), "001"),
])
def test_change_stays_in_its_order_when_someone_moves_rows(book, move, other):
    book.on("write", MAIN, do=move)
    result = app.update_order_row("002", {"NOMBRE PACIENTE": "Nombre nuevo"})
    assert result["success"]
    assert book.column(MAIN, "NOMBRE PACIENTE", "002") == "Nombre nuevo"
    assert book.column(MAIN, "NOMBRE PACIENTE", other) == f"Paciente {other}"
    assert "002" in result["warning"] and other in result["warning"]


def test_waiting_for_quota_looks_for_the_order_again(book):
    book.on("write", MAIN, do=lambda rows: rows.pop(2), error=api_error(429))
    assert app.update_order_row("002", {"NOMBRE PACIENTE": "Nombre nuevo"})["success"]
    assert book.column(MAIN, "NOMBRE PACIENTE", "002") == "Nombre nuevo"
    assert book.column(MAIN, "NOMBRE PACIENTE", "003") == "Paciente 003"


@pytest.mark.parametrize("status", [503, 429])
def test_failed_read_is_an_answer_for_the_person_not_an_exception(book, status):
    book.on("read", MAIN, error=api_error(status), times=9)
    result = app.update_order_row("002", {"NOMBRE PACIENTE": "Nombre nuevo"})
    assert not result["success"] and result["service_error"]
    assert "Google" in result["error"] and "error" not in result["error"]
    assert not book.count("write")


def test_conflict_is_not_a_service_failure(book):
    result = app.update_order_row("002", {"NOMBRE PACIENTE": "X"}, expected_values={app.STATUS_COLUMN: SECOND})
    assert not result["success"] and not result["service_error"] and result["conflict"]


@pytest.mark.parametrize("failure", [LOST, api_error(500)])
def test_lost_answer_is_confirmed_by_the_edit_stamp(book, failure):
    book.on("write", MAIN, error=failure, after=True)
    result = app.update_order_row("002", {app.STATUS_COLUMN: SECOND})
    assert result["success"] and book.count("write") == 1

    book.on("write", MAIN, error=failure)
    result = app.update_order_row("003", {app.STATUS_COLUMN: SECOND})
    assert not result["success"] and result["service_error"]
    assert "no se pudo confirmar" in result["error"] and "rechazó" not in result["error"]
    assert book.count("write") == 2


@pytest.mark.parametrize("column, text", [("DETALLE COMENTARIOS", "- falta escaneo inferior"),
                                          ("NOMBRE PACIENTE", "=Ana"), ("NOMBRE DOCTOR", "+ Dra. Demo")])
def test_free_text_never_becomes_a_formula(book, column, text):
    assert app.update_order_row("002", {column: text})["success"]
    assert book.column(MAIN, column, "002") == text


def test_dates_amounts_and_quantities_keep_their_type(book):
    changes = {"FECHA DE RECEPCIÓN": "2026-12-05", "ADEUDO": "-150.5", "NO. ALIN SUP": "7", "Total": "7"}
    assert app.update_order_row("002", changes)["success"]
    saved = [book.column(MAIN, column, "002") for column in changes]
    assert [str(value) for value in saved] == ["2026-12-05", "-150.5", "7.0", "7.0"]
    assert not any(isinstance(value, str) for value in saved)


def test_aligner_ranges_are_never_read_as_dates(book):
    changes = {"NO. ALIN SUP": "1-7", "NO. ALIN INF": "5", "Total": "8", "NOMBRE PACIENTE": "Ana"}
    assert app.update_order_row("002", changes)["success"]
    assert book.column(MAIN, "NO. ALIN SUP", "002") == "1-7"
    assert book.column(MAIN, "Total", "002") == 8
    assert book.count("write") == 2

    book.on("write", MAIN, error=api_error(400), skip=1)
    result = app.update_order_row("003", changes)
    assert result["success"]
    assert "NO. ALIN SUP" in result["warning"] and "1-7" in result["warning"]
    assert book.column(MAIN, "NOMBRE PACIENTE", "003") == "Ana"


def test_total_is_not_overwritten_when_its_formula_cannot_be_read(book):
    book.formulas[(MAIN, 4, HEADERS.index("Total") + 1)] = "=I4+J4"
    book.on("read", MAIN, error=api_error(503), skip=1)
    result = app.update_order_row("002", {"NO. ALIN SUP": "7", "Total": "7"})
    assert not result["success"] and result["service_error"] and not book.count("write")
    assert app.update_order_row("002", {"NO. ALIN SUP": "7", "Total": "7"})["success"]
    assert book.column(MAIN, "Total", "002") == ""
