"""Guardado de Alineadores cuando Google falla, alguien mueve renglones o se pierde la respuesta."""
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import alineadores_pg as app
import google_access
import order_activity
import save_guard
from libro_falso import LOST, Book, WatchedLock, api_error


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
    order_activity._last_log_ids.clear()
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
                                          ("NOMBRE PACIENTE", "=Ana"), ("NOMBRE DOCTOR", "+ Dra. Demo"),
                                          ("DETALLE COMENTARIOS", "3-7"), ("NOMBRE PACIENTE", "00123"),
                                          ("DETALLE COMENTARIOS", "2026-12-05"), ("NOMBRE DOCTOR", "'Dra.'")])
def test_free_text_stays_as_written(book, column, text):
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


def test_ranges_missing_in_a_later_shipment_are_named(book):
    """Los envíos repiten sus títulos: «NO. ALIN SUP_2» sólo existe con los nombres que muestra la app."""
    book.tabs[MAIN][1] = [*HEADERS, "NO. ALIN SUP", "Total"]
    book.on("write", MAIN, error=api_error(503), skip=1)
    result = app.update_order_row("002", {"NO. ALIN SUP_2": "8-14", "Total_2": "7"})
    assert result["success"] and "NO. ALIN SUP_2: 8-14" in result["warning"]


def test_values_returned_to_the_other_order_are_not_reinterpreted(book):
    book.tabs[MAIN][4][HEADERS.index("NO. ALIN SUP")] = "1-6"
    book.tabs[MAIN][4][HEADERS.index("ADEUDO")] = 150.0
    book.on("write", MAIN, do=lambda rows: rows.pop(2))
    result = app.update_order_row("002", {"NO. ALIN SUP": "7", "ADEUDO": "80"})
    assert result["success"] and "se le devolvió lo que tenía" in result["warning"]
    assert (book.column(MAIN, "NO. ALIN SUP", "003"), book.column(MAIN, "ADEUDO", "003")) == ("1-6", 150)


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


def test_saved_orders_are_reported_even_if_the_tab_cannot_be_found_to_paint_them(book, monkeypatch):
    find, register = app.get_worksheet, app.register_status_change

    def register_and_lose_the_tab(**kwargs):
        warning = register(**kwargs)
        monkeypatch.setattr(app, "get_worksheet", lambda name: (_ for _ in ()).throw(api_error(503)))
        return warning

    monkeypatch.setattr(app, "register_status_change", register_and_lose_the_tab)
    assert save(book, stage("002")) == (["002"], [])
    monkeypatch.setattr(app, "get_worksheet", find)
    assert open_stages(book, "002") == [SECOND]


def test_old_log_rows_without_id_are_closed_by_their_start(book):
    for row in book.tabs[LOG][1:]:
        row[app.TIMES_HEADERS.index("ID_LOG")] = ""
    assert save(book, stage("002", "003")) == (["002", "003"], [])
    assert [open_stages(book, identifier) for identifier in ORDERS] == [[FIRST], [SECOND], [SECOND], [FIRST]]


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


def test_repeated_log_title_is_named_before_changing_the_stage(book):
    end = app.TIMES_HEADERS.index("FECHA_FIN")
    for number, row in enumerate(book.tabs[LOG]):
        book.tabs[LOG][number] = [*row[:end], "" if number else "FECHA_FIN", *row[end:]]
    before = [list(row) for row in book.tabs[LOG]]
    saved, errors = save(book, stage("002"))
    assert saved == [] and "repetido el título FECHA_FIN" in errors[0]
    assert book.tabs[LOG] == before and book.column(MAIN, app.STATUS_COLUMN, "002") == FIRST


def test_missing_optional_log_title_is_added_once(book):
    book.tabs[LOG] = [app.TIMES_HEADERS[:-1], *(row[:-1] for row in book.tabs[LOG][1:])]
    app.ensure_times_headers()
    assert book.tabs[LOG][0] == app.TIMES_HEADERS
    assert save(book, stage("002")) == (["002"], [])


@pytest.mark.parametrize("sheet, log", app.ORDER_TIME_SHEETS.items())
def test_without_the_time_log_nothing_is_written_and_the_tab_is_named(book, monkeypatch, sheet, log):
    """Ni la etapa ni una orden nueva; antes se creaba la pestaña vacía y se perdía de vista lo medido."""
    source = table(sheet)
    edited, before = source.assign(**{app.STATUS_COLUMN: SECOND}), [list(row) for row in book.tabs[sheet]]
    missing = {log: book.tabs.pop(log)}
    monkeypatch.setattr(Book, "add_worksheet", lambda self, title, **_: (
        self.tabs.update({title: []}) or self.worksheet(title)), raising=False)
    app.get_worksheet.clear()
    book.calls.clear()
    saved, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions())
    assert not saved and f"«{log}»" in errors[0]
    product, (flow,) = "AERIS" if sheet == app.SHEET_AERIS else "Graphy", definitions().values()
    with pytest.raises(ValueError, match=f"«{log}»"):
        app.create_order({app.PRODUCT_COLUMN: product, "NOMBRE DOCTOR": "Dra.", "NOMBRE PACIENTE": "Ana"}, "Jime",
                         {app.product_key(product): flow})
    assert book.tabs[sheet] == before and log not in book.tabs and {kind for kind, _ in book.calls} <= {"read"}
    book.tabs.update(missing)  # Al devolverla se sigue como siempre.
    assert app.save_workbench_changes(source, source, edited, "Jime", definitions()) == (ORDERS, [])


def test_batch_continues_after_a_conflict_and_names_every_order(book):
    source = table()
    edited = source.copy()
    edited[app.STATUS_COLUMN] = SECOND
    book.tabs[MAIN][3][1] = THIRD
    saved, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions())
    assert saved == ["001", "003", "004"]
    assert len(errors) == 1 and errors[0].startswith("002: Otro usuario cambió STATUS")
    assert open_stages(book, "002") == [FIRST]


def test_batch_stops_when_google_fails_and_names_what_is_missing(book):
    app.st.session_state["aligners_snapshot"] = "tabla"
    book.on("read", MAIN, error=api_error(503), times=9, skip=2)  # Abrir la tabla y el primer pedido.
    source = table()
    saved, errors = app.save_workbench_changes(
        source, source, source.assign(**{app.STATUS_COLUMN: SECOND}), "Jime", definitions())
    assert saved == ["001"]
    assert errors[0].startswith("002: Google Sheets no contestó")
    assert errors[1].startswith("No se intentó guardar: 003, 004.")
    assert "aligners_snapshot" not in app.st.session_state


@pytest.mark.parametrize("op, sheet, column, status", [
    ("read", LOG, app.STATUS_COLUMN, 503), ("read", MAIN, app.STATUS_COLUMN, 503),
    ("read", MAIN, "NOMBRE PACIENTE", 503), ("write", MAIN, "NOMBRE PACIENTE", 429)])
def test_google_failing_before_the_first_write_keeps_what_was_captured(book, op, sheet, column, status):
    source = table()
    app.st.session_state["aligners_snapshot"] = "tabla"
    edited = source.assign(**{column: SECOND})
    before = [list(row) for row in book.tabs[MAIN]]
    book.on(op, sheet, error=api_error(status), times=99)
    outcome = {}
    saved, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions(), outcome=outcome)
    assert not saved and outcome["untouched"] and book.tabs[MAIN] == before
    assert errors[0].startswith("001: Google") and errors[-1].startswith("No se guardó nada; lo que capturaste")
    assert not any("Vuelve a capturar" in error for error in errors)
    assert app.st.session_state["aligners_snapshot"] == "tabla"
    book.rules.clear()
    assert app.save_workbench_changes(source, source, edited, "Jime", definitions()) == (ORDERS, [])


def test_a_write_in_doubt_does_not_say_that_nothing_was_saved(book):
    source = table()
    book.on("write", MAIN, error=LOST, after=True)
    book.on("read", MAIN, error=api_error(503), times=9, skip=1)
    outcome = {}
    _, errors = app.save_workbench_changes(
        source, source, source.assign(**{"NOMBRE PACIENTE": "Ana"}), "Jime", definitions(), outcome=outcome)
    assert "no se pudo confirmar" in errors[0] and not outcome["untouched"]


def test_a_change_left_in_another_order_does_not_say_that_nothing_was_saved(book):
    source = table()
    edited = source.copy()
    edited.loc[1, "NOMBRE PACIENTE"] = "Ana"
    book.on("write", MAIN, do=lambda rows: rows.insert(2, [""] * len(HEADERS)))
    book.on("write", MAIN, error=api_error(503), times=99)
    outcome = {}
    _, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions(), outcome=outcome)
    assert book.column(MAIN, "NOMBRE PACIENTE", "001") == "Ana" and "quedó en 001" in errors[0]
    assert not outcome["untouched"] and not any("No se guardó nada" in error for error in errors)


@pytest.mark.parametrize("sheet, skip, column", [(MAIN, 1, "NOMBRE PACIENTE"), (LOG, 0, app.STATUS_COLUMN)])
def test_someone_elses_change_is_shown_although_google_fails_afterwards(book, sheet, skip, column):
    source = table()
    edited = source.assign(**{"NOMBRE PACIENTE": "Ana"})
    edited.loc[1:, column] = SECOND if column == app.STATUS_COLUMN else "Ana"
    app.st.session_state["aligners_snapshot"] = "tabla"
    book.tabs[MAIN][2][HEADERS.index("NOMBRE PACIENTE")] = "De otra persona"
    book.on("read", sheet, error=api_error(503), times=99, skip=skip)
    outcome = {}
    _, errors = app.save_workbench_changes(source, source, edited, "Jime", definitions(), outcome=outcome)
    assert outcome["conflicts"] == ["001"] and errors[1].startswith("002: Google Sheets no contestó")
    # «Ya se muestra el dato nuevo» sólo es cierto si la tabla se vuelve a leer.
    assert not outcome["untouched"] and "aligners_snapshot" not in app.st.session_state


@pytest.mark.parametrize("op, sheet, skip", [("write", MAIN, 1), ("read", MAIN, 1), ("read", LOG, 0)])
def test_batch_waits_for_the_quota_and_goes_on_with_the_same_order(book, monkeypatch, op, sheet, skip):
    waits = []
    monkeypatch.setattr(google_access.time, "sleep",
                        lambda seconds: waits.append((seconds, order_activity._write_lock._is_owned())))
    source = table()
    edited = source.copy()
    edited[app.STATUS_COLUMN] = SECOND
    book.on(op, sheet, error=api_error(429), times=14, skip=skip)
    assert app.save_workbench_changes(source, source, edited, "Jime", definitions()) == (ORDERS, [])
    assert [open_stages(book, identifier) for identifier in ORDERS] == [[SECOND]] * 4
    # La espera larga nunca detiene los guardados de los demás.
    assert max(seconds for seconds, _ in waits) >= 15 and all(seconds <= 4 for seconds, owned in waits if owned)


def test_batch_stops_when_the_quota_does_not_recover(book):
    book.on("write", MAIN, error=api_error(429), times=99, skip=1)
    saved, errors = save(book, stage(*ORDERS))
    assert saved == ["001"] and errors[0] == f"002: {google_access.QUOTA_TEXT}"
    assert errors[1].startswith("No se intentó guardar: 003, 004.")
    assert open_stages(book, "002") == [FIRST] and book.count("color") == 1


def test_order_changed_while_waiting_for_the_quota_is_not_overwritten(book, monkeypatch):
    def wait(seconds):
        if seconds >= 15:
            book.tabs[MAIN][3][1] = THIRD

    monkeypatch.setattr(google_access.time, "sleep", wait)
    book.on("write", MAIN, error=api_error(429), times=4, skip=1)
    saved, errors = save(book, stage(*ORDERS))
    assert saved == ["001", "003", "004"] and len(errors) == 1 and "Otro usuario cambió STATUS" in errors[0]
    assert book.column(MAIN, app.STATUS_COLUMN, "002") == THIRD


def test_colours_follow_their_order_when_rows_move_during_a_batch(book, monkeypatch):
    painted = []
    monkeypatch.setattr(app, "apply_status_style", lambda sheet, cells: painted.extend(cells))
    book.on("append", LOG, skip=1, do=lambda _: book.tabs[MAIN].pop(2))
    assert save(book, stage("002", "003", "004")) == (["002", "003", "004"], [])
    assert painted == [(row, 2, SECOND) for row in (3, 4, 5)]


def test_two_stages_saved_at_once_get_their_own_log_number(book, monkeypatch):
    source, read = table(), app.read_times_log
    meet = threading.Barrier(2, timeout=5)
    monkeypatch.setattr(app, "one_press", lambda key, changes, save: save())  # Cada persona tiene su sesión.

    def read_together():
        values = read()
        meet.wait()
        return values

    monkeypatch.setattr(app, "read_times_log", read_together)

    def save_one(identifier):
        edited = source.copy()
        edited.loc[edited[app.ID_COLUMN] == identifier, app.STATUS_COLUMN] = SECOND
        app.save_workbench_changes(source, source, edited, "Jime", definitions())

    people = [threading.Thread(target=save_one, args=(identifier,)) for identifier in ("001", "002")]
    [person.start() for person in people], [person.join() for person in people]
    assert sorted(row[0] for row in book.tabs[LOG][1:]) == ["1", "2", "3", "4", "5", "6"]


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
    ("append", "prueba.create()", None),
])
def test_reloading_in_the_middle_never_leaves_a_save_half_way(book, monkeypatch, operation, action, folios):
    from streamlit.testing.v1 import AppTest
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    script = INTERRUPTED.format(tests=str(Path(__file__).parent), root=str(Path(app.__file__).parent),
                                operation=operation, action=action)
    at = AppTest.from_string(script, default_timeout=20).run()
    assert not at.exception and at.session_state["terminado"] is False
    if folios:  # Al volver a la tabla se dice qué se guardó.
        assert at.session_state["aligners_feedback"][0]
    for identifier in folios or [new_folio()]:
        expected = SECOND if folios else FIRST
        assert book.column(MAIN, app.STATUS_COLUMN, identifier) == expected
        assert open_stages(book, identifier) == [expected]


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


@pytest.mark.parametrize("missing", [*([log] for log in app.ORDER_TIME_SHEETS.values()),
                                     [LOG, app.SHEET_POLANCO_TIMES], [*app.ORDER_TIME_SHEETS.values()]])
def test_general_saves_the_sheets_that_have_their_time_log(book, missing):
    """Sin importar cuál falta. Si a ninguna le queda la suya, la tabla conserva lo capturado."""
    batches = []
    for origin, sheet in app.GENERAL_ORIGINS:
        source = table(sheet)
        edited = source.copy()
        edited.loc[edited[app.ID_COLUMN] == "001", app.STATUS_COLUMN] = SECOND
        batches.append({"source": {"origin": origin, "sheet": sheet, "snapshot": {"definitions": definitions()}},
                        "rows": source, "baseline": source, "edited": edited,
                        "changes": app.grid_changes(source, edited, definitions())})
    assert [batch["source"]["sheet"] for batch in batches] == [MAIN, app.SHEET_POLANCO, app.SHEET_AERIS]
    app.st.session_state["aligners_form_catalogs"] = {}
    for log in missing:
        del book.tabs[log]
    app.get_worksheet.clear()
    revision = app.st.session_state.get(app.GENERAL_REVISION_KEY, 0)
    kept = app.save_general_changes(batches, "Jime")
    assert app.st.session_state.get(app.GENERAL_REVISION_KEY, 0) == revision + (len(missing) < 3)
    assert len(kept) == (4 if len(missing) == 3 else 0) and kept[-1:] == [app.NOTHING_SAVED][:len(kept)]
    for number, (origin, sheet) in enumerate(app.GENERAL_ORIGINS):
        log = app.ORDER_TIME_SHEETS[sheet]
        assert book.column(sheet, app.STATUS_COLUMN, "001") == (FIRST if log in missing else SECOND)
        with app.order_sheet_scope(sheet):
            saved, errors, _ = app.st.session_state[app.tracking_key("aligners_feedback")]
        if log not in missing:
            assert (saved, errors) == (["001"], [])
        elif kept:
            assert kept[number].startswith(origin.split(" ", 1)[1]) and f"«{log}»" in kept[number]
        else:
            assert not saved and f"«{log}»" in errors[0] and "001. Vuelve a capturar" in errors[-1]


@pytest.mark.parametrize("action", ["tab", "general", "new", "timer"])
def test_a_save_never_continues_in_another_sheet(book, action):
    """La página se vuelve a dibujar en otra pestaña a medio guardado (cambió de vista o regresó la señal)."""
    sheet, log = app.SHEET_POLANCO, app.SHEET_POLANCO_TIMES
    source = table(sheet)
    app.st.session_state["aligners_order_sheet"] = MAIN
    edited = source.assign(**{app.STATUS_COLUMN: SECOND})
    batch = {"source": {"origin": "🏢 Polanco", "sheet": sheet, "snapshot": {"definitions": definitions()}}, "rows": source,
             "baseline": source, "edited": edited, "changes": app.grid_changes(source, edited, definitions())}
    app.st.session_state["aligners_form_catalogs"] = {}
    untouched = {name: [list(row) for row in rows] for name, rows in book.tabs.items() if name not in (sheet, log)}
    for op, name in (("read", sheet), ("read", log), ("write", sheet), ("append", sheet)):
        book.on(op, name, do=lambda _: app.st.session_state.update(aligners_order_sheet=MAIN))
    if action == "general":
        app.save_general_changes([batch], "Jime")
    else:
        with app.order_sheet_scope(sheet):  # Lo que rodea a cada pestaña mientras se dibuja.
            app.st.session_state["aligners_order_sheet"] = sheet
            {"tab": lambda: app.save_workbench_changes(source, source, edited, "Jime", definitions()),
             "new": create, "timer": lambda: app.initialize_order_timer(source.iloc[1], "Jime", definitions())}[action]()
    assert {name: rows for name, rows in book.tabs.items() if name in untouched} == untouched
    if action == "new":
        assert open_stages(book, new_folio(), log) == [FIRST]
    elif action != "timer":
        assert [open_stages(book, identifier, log) for identifier in ORDERS] == [[SECOND]] * 4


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


# ==============================
# Nueva orden: create_order
# ==============================
def new_folio(number=1):
    return f"{app.app_today():%d%m%Y}-{number:03d}"


def create(patient="Paciente nuevo", user="Jime", **values):
    return app.create_order({app.PRODUCT_COLUMN: "Graphy", "NOMBRE DOCTOR": "Dra. Nueva",
                             "NOMBRE PACIENTE": patient, **values}, user, definitions())


def created(book, sheet=MAIN):
    return [(row[0], row[4]) for row in book.tabs[sheet][2 + len(ORDERS):]]


def test_new_order_uses_fewer_requests_and_keeps_date_and_amount_as_such(book):
    assert create(ADEUDO=1500.5) == (new_folio(), "")
    assert book.count("read") == 3 and book.count("append", "write") == 3
    assert open_stages(book, new_folio()) == [FIRST]
    assert book.column(MAIN, "FECHA DE RECEPCIÓN", new_folio()) == app.app_today()
    assert book.column(MAIN, "ADEUDO", new_folio()) == 1500.5

    book.on("write", MAIN, error=api_error(400))
    identifier, warning = create("Otro")
    assert identifier == new_folio(2) in warning and "quedaron como texto" in warning
    assert book.column(MAIN, "FECHA DE RECEPCIÓN", new_folio(2)) == app.app_today().isoformat()


def test_new_order_found_on_the_second_press_also_gets_its_date_and_amount(book):
    book.on("append", MAIN, error=LOST, after=True)
    book.on("read", MAIN, error=api_error(503), times=9, skip=1)
    with pytest.raises(ValueError, match="No borres lo capturado"):
        create(ADEUDO=1500.5)
    book.rules.clear()
    assert create(ADEUDO=1500.5) == (new_folio(), "")
    assert len(created(book)) == 1
    assert book.column(MAIN, "ADEUDO", new_folio()) == 1500.5
    assert book.column(MAIN, "FECHA DE RECEPCIÓN", new_folio()) == app.app_today()


def test_new_order_that_could_not_be_read_asks_to_check_its_date_and_amount(book):
    book.on("read", MAIN, error=api_error(503), times=9, skip=1)
    assert "con su fecha y su adeudo" in create(ADEUDO=1500.5)[1]


def test_new_order_does_not_say_its_date_is_wrong_when_google_did_not_answer(book):
    book.on("write", MAIN, error=LOST, after=True)
    book.on("read", MAIN, error=api_error(503), times=9, skip=2)
    identifier, warning = create(ADEUDO=1500.5)
    assert identifier in warning and "no confirmó" in warning and "como texto" not in warning


def test_date_of_a_new_order_never_stays_in_another_when_the_answer_is_lost(book):
    before = dict(zip(ORDERS, [book.column(MAIN, "ADEUDO", identifier) for identifier in ORDERS]))
    book.on("write", MAIN, error=LOST, after=True, do=lambda rows: rows.insert(2, order_row("000")))
    identifier, warning = create(ADEUDO=1500.5)
    assert identifier in warning and "evisa" in warning
    assert {one: book.column(MAIN, "ADEUDO", one) for one in ORDERS} == before
    assert book.column(MAIN, "ADEUDO", identifier) == 1500.5


@pytest.mark.parametrize("cannot_return", [False, True])
def test_new_order_names_the_order_that_got_its_date_when_rows_move(book, cannot_return):
    def move(rows):
        rows.append(rows.pop(2))  # Ordenan la hoja: el alta queda un renglón arriba y otro ocupa su lugar.
    book.on("write", MAIN, do=move)
    if cannot_return:
        book.on("write", MAIN, error=api_error(503), times=9)
    identifier, warning = create(ADEUDO=1500.5)
    assert identifier in warning and "001" in warning and "evisa" in warning
    assert ("sí se creó" in warning) == cannot_return  # Que nadie la capture otra vez.
    if not cannot_return:
        assert book.column(MAIN, "ADEUDO", identifier) == 1500.5 and not book.column(MAIN, "ADEUDO", "001")


@pytest.mark.parametrize("failure", [LOST, api_error(500)])
def test_lost_answer_does_not_duplicate_the_order_nor_lose_its_timer(book, failure):
    book.on("append", MAIN, error=failure, after=True)
    assert create() == (new_folio(), "")
    assert created(book) == [(new_folio(), "Paciente nuevo")]
    assert open_stages(book, new_folio()) == [FIRST]


def test_quota_on_the_new_order_waits_instead_of_failing(book):
    book.on("append", MAIN, error=api_error(429), times=2)
    assert create() == (new_folio(), "")
    assert len(created(book)) == 1


def test_order_already_saved_goes_on_when_it_cannot_be_read_again(book):
    book.on("read", MAIN, error=api_error(503), skip=1, times=1)
    identifier, warning = create()
    assert identifier == new_folio() and open_stages(book, identifier) == [FIRST]
    assert identifier in warning and "Actualizar datos" in warning


def test_order_that_arrives_late_is_found_by_the_next_click(book):
    book.on("append", MAIN, error=LOST)
    with pytest.raises(ValueError, match=f"{new_folio()}.*otra vez"):
        create()
    # Google sí la aplica, pero después de que la app la buscó.
    order = app.st.session_state["aligners_unconfirmed_order"]
    book.tabs[MAIN].append([order.get(header, "") for header in HEADERS])
    identifier, warning = create(**{"DETALLE COMENTARIOS": "agregado después"})
    assert identifier == new_folio() and "revisa" in warning
    assert created(book) == [(new_folio(), "Paciente nuevo")]
    assert open_stages(book, new_folio()) == [FIRST]
    assert create("Segundo")[0] == new_folio(2)


def test_order_that_never_arrived_is_created_once_by_the_next_click(book):
    book.on("append", MAIN, error=LOST)
    book.on("read", MAIN, error=api_error(503), skip=1)
    with pytest.raises(ValueError, match="otra vez"):
        create()
    assert create() == (new_folio(), "")
    assert created(book) == [(new_folio(), "Paciente nuevo")]


def test_another_patient_after_an_unconfirmed_order_keeps_both(book):
    book.on("append", MAIN, error=LOST, after=True)
    book.on("read", MAIN, error=api_error(503), skip=1)
    with pytest.raises(ValueError, match="otra vez"):
        create()
    identifier, warning = create("Otra persona")
    assert identifier == new_folio(2) and new_folio() in warning
    assert created(book) == [(new_folio(), "Paciente nuevo"), (new_folio(2), "Otra persona")]
    assert [open_stages(book, new_folio(number)) for number in (1, 2)] == [[FIRST], [FIRST]]


class Fields:
    """Campos del formulario sin página: cada hilo es quien captura («paciente,nota»)."""
    def selectbox(self, label, options, **_):
        return options[0]

    def multiselect(self, *_, **__):
        return []

    def text_input(self, label, **_):
        return threading.current_thread().name.split(",")[0]


@pytest.mark.parametrize("where", [("append", MAIN), ("append", LOG)])
@pytest.mark.parametrize("again, patients_saved", [
    ("Ana", ["Ana"]), ("Ana,con nota", ["Ana"]), ("Beto", ["Ana", "Beto"])])
def test_form_sent_again_while_it_is_being_saved_creates_one_order(book, monkeypatch, where, again, patients_saved):
    """La página se redibuja a medio guardado (volvió la señal) y la persona pulsa Guardar otra vez."""
    import contextlib

    catalog = {column: ["Graphy" if column == app.PRODUCT_COLUMN else "Opción"] for column in app.NEW_ORDER_SELECT_COLUMNS}
    monkeypatch.setattr(app, "get_order_form_catalog", lambda: catalog)
    monkeypatch.setattr(app, "rerun_active_tab", lambda: None)
    monkeypatch.setattr(app.st, "form", lambda *_: contextlib.nullcontext())
    monkeypatch.setattr(app.st, "columns", lambda spec: [Fields()] * (spec if isinstance(spec, int) else len(spec)))
    monkeypatch.setattr(app.st, "text_area", lambda *_, **__: threading.current_thread().name.partition(",")[2])
    monkeypatch.setattr(app.st, "form_submit_button", lambda *_, **__: True)
    press = lambda: app.render_new_order("Jime", {"definitions": definitions()})
    second = threading.Thread(target=press, name=again)

    def press_again(_):
        second.start()
        second.join(.3)

    book.on(*where, do=press_again)
    first = threading.Thread(target=press, name="Ana")
    first.start(), first.join(5), second.join(5)
    orders = created(book)
    assert sorted(patient for _, patient in orders) == patients_saved
    assert all(open_stages(book, identifier) == [FIRST] for identifier, _ in orders)
    saved, notices, _ = app.st.session_state["aligners_feedback"]
    assert saved == [orders[-1][0]] and ("revisa los demás datos" in " ".join(notices)) == (again == "Ana,con nota")


def test_catalog_value_with_trailing_space_is_recognized(book):
    catalog = {column: [] for column in app.NEW_ORDER_SELECT_COLUMNS} | {app.PRODUCT_COLUMN: ["Graphy "]}
    assert app.create_order({app.PRODUCT_COLUMN: "Graphy ", "NOMBRE DOCTOR": "Dra.", "NOMBRE PACIENTE": "Ana"},
                            "Jime", definitions(), catalog=catalog) == (new_folio(), "")


@pytest.mark.parametrize("after", [False, True])
def test_the_same_folio_typed_by_hand_does_not_hide_the_new_order(book, after):
    by_hand = [new_folio(), FIRST, "Graphy", "Dra. Otra", "Escrito a mano", *[""] * 7]
    if after:
        book.on("read", MAIN, do=lambda rows: rows.append(by_hand), skip=1)
    else:
        book.on("append", MAIN, do=lambda rows: rows.append(by_hand))
    assert create()[0] == new_folio()
    assert sorted(patient for _, patient in created(book)) == ["Escrito a mano", "Paciente nuevo"]
    assert open_stages(book, new_folio()) == [FIRST]


def test_order_goes_to_the_current_tab_after_someone_replaced_it(book):
    app.get_worksheet(MAIN)
    # Guardan la pestaña original como respaldo y siguen trabajando en la copia.
    book.tabs = {("RESPALDO" if name == MAIN else name): rows for name, rows in book.tabs.items()}
    book.tabs[MAIN] = [list(row) for row in book.tabs["RESPALDO"]]
    with pytest.raises(ValueError, match="No se pudo verificar"):
        create()
    assert create() == (new_folio(), "")
    assert created(book) == [(new_folio(), "Paciente nuevo")]


def test_first_order_starts_its_timer_on_an_empty_log(book):
    book.tabs[LOG] = []
    assert create() == (new_folio(), "")
    assert book.tabs[LOG][0] == app.TIMES_HEADERS and open_stages(book, new_folio()) == [FIRST]


def test_order_is_saved_with_a_notice_when_a_log_title_is_missing(book):
    book.tabs[LOG][0] = ["FIN" if title == "FECHA_FIN" else title for title in app.TIMES_HEADERS]
    identifier, warning = create()
    assert identifier == new_folio() and created(book) == [(identifier, "Paciente nuevo")]
    assert "sí se guardó" in warning and "FECHA_FIN" in warning


def test_timer_waits_without_holding_the_lock_everyone_shares(book, monkeypatch):
    free = []

    def try_locks():
        for lock in (order_activity._write_lock, app.order_creation_lock()):
            taken = lock.acquire(blocking=False)
            free.append(taken)
            if taken:
                lock.release()

    def register(**kwargs):
        thread = threading.Thread(target=try_locks)
        thread.start()
        thread.join()
        raise api_error(429)

    monkeypatch.setattr(app, "register_status_change", register)
    identifier, warning = create(user="Juan")
    assert free == [True, True]
    assert "sí se guardó" in warning and "Pide a quien puede editar" in warning and "Google pidió esperar" in warning


@pytest.mark.parametrize("op, sheet", [("read", MAIN), ("write", MAIN), ("append", MAIN), ("color", MAIN),
                                       ("read", LOG), ("write", LOG), ("append", LOG)])
@pytest.mark.parametrize("action", ["batch", "general", "new", "timer"])
def test_no_save_makes_everyone_wait_for_the_quota(book, monkeypatch, action, op, sheet):
    """Con la cuota agotada en cualquier paso, el candado de todos se suelta en segundos."""
    source, lock = table(), WatchedLock()
    edited = source.assign(**{app.STATUS_COLUMN: SECOND})
    batch = {"source": {"origin": "📋 Seguimiento", "sheet": MAIN, "snapshot": {"definitions": definitions()}}, "rows": source,
             "baseline": source, "edited": edited, "changes": app.grid_changes(source, edited, definitions())}
    save = {"batch": lambda: app.save_workbench_changes(source, source, edited, "Jime", definitions()),
            "general": lambda: app.save_general_changes([batch], "Jime"), "new": create,
            "timer": lambda: app.initialize_order_timer(source.iloc[1], "Jime", definitions())}[action]
    app.st.session_state["aligners_form_catalogs"] = {}
    monkeypatch.setattr(order_activity, "_write_lock", lock)
    monkeypatch.setattr(google_access, "time", lock)
    monkeypatch.setattr(save_guard, "time", lock)
    book.on(op, sheet, error=api_error(429), times=99)
    try:
        save()
    except ValueError as exc:  # Así avisan la orden nueva y el conteo.
        assert google_access.QUOTA_TEXT in str(exc)
    assert max(lock.held, default=0) <= 7
    assert lock.total <= 150  # Tampoco deja a la persona esperando sin fin.


# ==============================
# Iniciar conteo, ficha y Actualizar datos
# ==============================
def test_timer_starts_in_the_stage_shown_and_not_in_one_already_left(book):
    row = table().iloc[1]
    app.initialize_order_timer(row, "Jime", definitions())
    assert open_stages(book, "002") == [FIRST]
    before = [list(item) for item in book.tabs[LOG]]
    book.tabs[MAIN][3][1] = SECOND
    with pytest.raises(ValueError, match=f"002 ya no está en {FIRST}.*{SECOND}.*Actualizar datos"):
        app.initialize_order_timer(row, "Jime", definitions())
    book.tabs[MAIN].pop(3)
    with pytest.raises(ValueError, match="002 ya no aparece una sola vez"):
        app.initialize_order_timer(row, "Jime", definitions())
    book.on("read", MAIN, error=api_error(503))
    with pytest.raises(ValueError, match="Google Sheets no contestó"):
        app.initialize_order_timer(row, "Jime", definitions())
    assert book.tabs[LOG] == before


def test_two_people_starting_the_same_timer_leave_one(book):
    row = table().iloc[1]
    people = [threading.Thread(target=app.initialize_order_timer, args=(row, name, definitions()))
              for name in ("Jime", "Lesly")]
    second_reads = threading.Event()

    def slow_append(_):
        second_reads.wait(.3)

    book.on("append", LOG, do=slow_append)
    [person.start() for person in people], [person.join(5) for person in people]
    assert open_stages(book, "002") == [FIRST]


CARD = '''
import sys
sys.path[:0] = [{tests!r}, {root!r}]
import streamlit as st
import alineadores_pg as app
import test_alineadores_guardar as prueba

if "aligners_snapshot" not in st.session_state:
    st.session_state["aligners_snapshot"] = prueba.table()
app.render_aligner_order_editor(st.session_state["aligners_snapshot"].iloc[1], "Jime", prueba.definitions())
'''
PATIENT, DOCTOR = "NOMBRE PACIENTE", "NOMBRE DOCTOR"


def field(at, column):
    return next(item for item in [*at.text_input, *at.selectbox] if item.key.endswith("_" + column))


@pytest.mark.parametrize("typed, other, notice, still_typed, final", [
    # Otra persona avanzó la etapa: lo capturado en otro campo se conserva.
    ({PATIENT: "Ana"}, {app.STATUS_COLUMN: SECOND}, [app.STATUS_COLUMN, SECOND, "Guardar este pedido"],
     {PATIENT: "Ana"}, {PATIENT: "Ana", app.STATUS_COLUMN: SECOND}),
    # El mismo campo: se ven los dos valores antes de decidir.
    ({PATIENT: "Ana"}, {PATIENT: "Beatriz"}, [PATIENT, "Beatriz", "Ana"],
     {PATIENT: "Ana"}, {PATIENT: "Ana"}),
    # Alguien ya guardó lo mismo: ese campo deja de estar pendiente.
    ({PATIENT: "Ana", DOCTOR: "Dra. Dos"}, {PATIENT: "Ana"}, [PATIENT],
     {DOCTOR: "Dra. Dos"}, {PATIENT: "Ana", DOCTOR: "Dra. Dos"}),
    ({PATIENT: "Ana"}, {PATIENT: "Ana"}, [PATIENT], {}, {}),
    # La etapa elegida ya no sigue de la nueva: no se ofrece ese salto.
    ({app.STATUS_COLUMN: SECOND, PATIENT: "Ana"}, {app.STATUS_COLUMN: THIRD}, [app.STATUS_COLUMN, THIRD],
     {PATIENT: "Ana"}, {app.STATUS_COLUMN: THIRD, PATIENT: "Ana"}),
])
def test_card_keeps_what_was_typed_after_a_conflict(book, monkeypatch, typed, other, notice, still_typed, final):
    from streamlit.testing.v1 import AppTest
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "get_order_form_catalog", dict)
    at = AppTest.from_string(CARD.format(tests=str(Path(__file__).parent), root=str(Path(app.__file__).parent)),
                             default_timeout=20).run()
    assert not at.exception
    for column, value in typed.items():
        field(at, column).set_value(value).run()
    for column, value in other.items():
        book.tabs[MAIN][3][HEADERS.index(column)] = value
    save_button = lambda: next(item for item in at.button if item.key.startswith("detail_save_"))
    save_button().click().run()
    assert not at.exception and not at.error
    text = " ".join(item.value for item in at.warning)
    assert "002" in text and all(piece in text for piece in notice)
    assert at.session_state["order_detail_drafts_aligners"]["002"]["changes"] == still_typed
    assert book.count("write") == 0

    if not still_typed:
        assert "nada pendiente" in text and save_button().disabled and not at.run().warning
        return
    save_button().click().run()
    assert not at.exception and not at.error and not at.warning
    assert {column: book.column(MAIN, column, "002") for column in final} == final


def test_refresh_button_finds_the_tab_someone_replaced(book):
    app.get_worksheet(MAIN)
    # Guardan la pestaña original como respaldo y siguen trabajando en la copia.
    book.tabs = {("RESPALDO" if name == MAIN else name): rows for name, rows in book.tabs.items()}
    book.tabs[MAIN] = [list(row) for row in book.tabs["RESPALDO"]]
    app.refresh_general_sources([{"sheet": MAIN}])
    assert create() == (new_folio(), "")
