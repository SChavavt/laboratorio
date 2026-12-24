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
PAGE_STATE = app.st.session_state  # La sesión de verdad, para las pruebas que corren una página.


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


# ==============================
# Etapa y reloj: save_workbench_changes
# ==============================
def table(sheet=MAIN):
    app.st.session_state["aligners_order_sheet"] = sheet
    app.clear_sheet_data_cache()
    return app.build_tracking_table(app.read_orders_df(), app.read_times_df(), definitions())


def save(book, changes, sheet=MAIN, **options):
    """Guarda {folio: {columna: valor}} desde la tabla recién leída; las peticiones se cuentan desde aquí."""
    source = table(sheet)
    edited = source.copy()
    for identifier, delta in changes.items():
        for column, value in delta.items():
            edited.loc[edited[app.ID_COLUMN] == identifier, column] = value
    book.calls.clear()
    return app.save_workbench_changes(source, source, edited, "Jime", definitions(), **options)


def stage(*identifiers, to=SECOND):
    return {identifier: {app.STATUS_COLUMN: to} for identifier in identifiers}


def test_stage_change_reads_each_sheet_once(book):
    assert save(book, stage("002")) == (["002"], [])
    assert open_stages(book, "002") == [SECOND]
    assert book.calls == [("read", LOG), ("read", MAIN), ("write", MAIN), ("write", LOG), ("append", LOG),
                          ("color", MAIN)]


def test_batch_shares_the_log_and_paints_the_stages_together(book):
    assert save(book, stage(*ORDERS)) == (ORDERS, [])
    assert [open_stages(book, identifier) for identifier in ORDERS] == [[SECOND]] * 4
    assert (book.count("read"), book.count("write", "append", "color")) == (5, 13)
    numbers = [row[0] for row in book.tabs[LOG][1:]]
    assert numbers == [str(number) for number in range(1, 9)]


def test_quota_or_lost_answer_does_not_leave_the_stage_without_timer(book):
    book.on("append", LOG, error=api_error(429), times=5)
    assert save(book, stage("002")) == (["002"], [])
    book.on("append", LOG, error=LOST, after=True)
    assert save(book, stage("003")) == (["003"], [])
    assert [open_stages(book, identifier) for identifier in ("002", "003")] == [[SECOND], [SECOND]]


def test_unconfirmed_timer_says_so_and_where_to_fix_it(book):
    book.on("append", LOG, error=LOST)
    saved, errors = save(book, stage("002", "003"))
    assert saved == ["002"] and book.count("append") == 1
    assert "no se pudo confirmar" in errors[0] and "Iniciar conteo de esta etapa desde ahora" in errors[0]
    assert errors[1].startswith("No se intentó guardar: 003.")
    assert book.column(MAIN, app.STATUS_COLUMN, "003") == FIRST


def test_only_the_timer_of_the_order_is_closed_when_log_rows_move(book):
    book.on("write", LOG, do=lambda rows: rows.pop(1))
    saved, errors = save(book, stage("002"))
    assert saved == ["002"] and "movió renglones" in errors[0]
    assert open_stages(book, "002") == [SECOND] and open_stages(book, "003") == [FIRST]


def test_renamed_log_title_is_reported_before_changing_the_stage(book):
    book.tabs[LOG][0] = ["FIN" if title == "FECHA_FIN" else title for title in app.TIMES_HEADERS]
    source = table()
    assert set(source["DETALLE SEMÁFORO"]) == {f"Falta la columna FECHA_FIN en {LOG}; revisa su título en la fila 1."}
    app.ensure_times_headers()
    saved, errors = save(book, stage("002", "003"))
    assert saved == [] and "FECHA_FIN" in errors[0] and LOG in errors[0]
    assert "FECHA_FIN" not in book.tabs[LOG][0]
    assert book.column(MAIN, app.STATUS_COLUMN, "002") == FIRST
    # Lo demás del pedido no depende de la bitácora.
    assert save(book, {"002": {"NOMBRE PACIENTE": "Ana"}}) == (["002"], [])


def test_missing_optional_log_title_is_added_once(book):
    book.tabs[LOG] = [app.TIMES_HEADERS[:-1], *(row[:-1] for row in book.tabs[LOG][1:])]
    app.ensure_times_headers()
    assert book.tabs[LOG][0] == app.TIMES_HEADERS
    assert save(book, stage("002")) == (["002"], [])


def test_batch_continues_after_a_conflict_and_names_every_order(book):
    source = table()
    edited = source.copy()
    edited[app.STATUS_COLUMN] = SECOND
    book.tabs[MAIN][3][1] = THIRD
    saved, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions())
    assert saved == ["001", "003", "004"]
    assert len(errors) == 1 and errors[0].startswith("002: Otro usuario cambió STATUS")
    assert open_stages(book, "002") == [FIRST]


@pytest.mark.parametrize("sheet, skip", [(MAIN, 1), (LOG, 0)])
def test_batch_stops_when_google_fails_and_names_what_is_missing(book, sheet, skip):
    source = table()
    edited = source.copy()
    edited[app.STATUS_COLUMN] = SECOND
    book.on("read", sheet, error=api_error(503), times=9, skip=skip)
    saved, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions())
    assert saved == ORDERS[:skip]
    assert errors[0].startswith(f"{ORDERS[skip]}: Google Sheets no contestó")
    assert errors[1].startswith("No se intentó guardar: " + ", ".join(ORDERS[skip + 1:]) + ".")
    assert "aligners_snapshot" not in app.st.session_state


INTERRUPTED = '''
import sys
sys.path[:0] = [{tests!r}, {root!r}]
import streamlit as st
import alineadores_pg as app
import test_alineadores_guardar as prueba
from streamlit.runtime.scriptrunner import get_script_run_ctx
from streamlit.runtime.scriptrunner_utils.script_requests import RerunData

if "terminado" not in st.session_state:
    st.session_state["terminado"] = False
    book = app.get_spreadsheet()
    # La persona recarga o cambia de vista justo cuando se escribe el pedido.
    requests = get_script_run_ctx().script_requests
    book.on("{operation}", app.SHEET_ORDERS, do=lambda rows: requests.request_rerun(RerunData()))
    {action}
    st.session_state["terminado"] = True
'''


@pytest.mark.parametrize("operation, action, folios", [
    ("write", "prueba.save(book, prueba.stage('001', '002'))", ["001", "002"]),
    ("write", "prueba.save_general(book)", ["001", "002"]),
])
def test_reloading_in_the_middle_never_leaves_a_save_half_way(book, monkeypatch, operation, action, folios):
    from streamlit.testing.v1 import AppTest
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    script = INTERRUPTED.format(tests=str(Path(__file__).parent), root=str(Path(app.__file__).parent),
                                operation=operation, action=action)
    at = AppTest.from_string(script, default_timeout=20).run()
    assert not at.exception and at.session_state["terminado"] is False
    for identifier in folios:
        assert book.column(MAIN, app.STATUS_COLUMN, identifier) == SECOND
        assert open_stages(book, identifier) == [SECOND]


def save_general(book):
    source = table()
    batches = []
    for identifier in ("001", "002"):
        edited = source.copy()
        edited.loc[edited[app.ID_COLUMN] == identifier, app.STATUS_COLUMN] = SECOND
        batches.append({"source": {"sheet": MAIN, "snapshot": {"definitions": definitions()}}, "rows": source,
                        "baseline": source, "edited": edited, "changes": app.grid_changes(source, edited, definitions())})
    app.st.session_state["aligners_form_catalogs"] = {}
    app.save_general_changes(batches, "Jime")


def test_messages_name_the_real_button(book):
    import inspect

    button = "⏱️ Iniciar conteo de esta etapa desde ahora"
    assert button in inspect.getsource(app.render_case_actions)
    book.tabs[LOG].append(open_log(9, "001"))
    book.tabs[LOG][2][app.TIMES_HEADERS.index(app.STATUS_COLUMN)] = THIRD
    details = table()["DETALLE SEMÁFORO"].tolist()
    assert "varios registros" in details[0] and "no corresponde" in details[1]
    assert all("Iniciar conteo de esta etapa desde ahora" in detail for detail in details[:2])
    # Juan no tiene ese botón: el aviso le dice a quién pedirlo.
    assert "pide" in app.repair_hint("Juan").lower() and "Iniciar conteo" in app.repair_hint("Juan")
    assert "pide" not in app.repair_hint("Jime").lower()
