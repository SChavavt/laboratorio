"""Pantallas de Alineadores completas: tablas, avisos y formularios sobre un libro en memoria."""
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from streamlit.testing.v1 import AppTest

import aligners_grid
import alineadores_pg as app
import test_alineadores_guardar
from libro_falso import api_error
from test_alineadores_guardar import FIRST, MAIN, PAGE_STATE, SECOND, open_stages, order_row
from test_polanco import FORM_CATALOG

GENERAL, TRACKING = app.GENERAL_TAB_LABEL, "📋 Seguimiento"
VIEWS = [GENERAL, TRACKING]
book = test_alineadores_guardar.book
PAGE = f'''
import sys
sys.path[:0] = [{str(Path(app.__file__).parent)!r}]
import streamlit as st
import alineadores_pg as app
app.render_app_tabs("Jime")
'''


@pytest.fixture
def page(book, monkeypatch):
    """Abre una pestaña real; lo que devolvería la tabla del navegador se pone con ``browser``."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "get_order_form_catalog", lambda: FORM_CATALOG)

    def table(grid, *, key, gridOptions, **_):
        app.st.session_state["shown_rows"] = gridOptions["context"]["rowEditable"]
        return app.st.session_state.get(key) or {}
    monkeypatch.setattr(aligners_grid, "AgGrid", table)

    def open_tab(label):
        at = AppTest.from_string(PAGE, default_timeout=20)
        at.session_state["aligners_primary_tabs_Jime"] = label
        at.run()
        return at
    return open_tab


def editor_key(at):
    general = at.session_state["aligners_active_tab"] == GENERAL
    return at.session_state[app.GENERAL_EDITOR_KEY_STATE if general else "aligners_editor_key"]


def row_key(at, identifier, origin=TRACKING):
    general = at.session_state["aligners_active_tab"] == GENERAL
    return {app.GENERAL_ROW_KEY_COLUMN: f"{origin}|{identifier}"} if general else {app.ID_COLUMN: identifier}


def browser(at, edits=None, selected=(), origin=TRACKING):
    """Lo que manda la tabla: celdas editadas por folio y pedidos marcados en Abrir."""
    at.session_state[editor_key(at)] = {
        "editedRows": [{**row_key(at, identifier, origin), **cells} for identifier, cells in (edits or {}).items()],
        "selectedIds": [next(iter(row_key(at, identifier).values())) for identifier in selected]}


def button(at, label):
    return next(item for item in at.button if item.label == label)


def press_save(at):
    # AppTest no corre el navegador: la tabla repite su estado al pulsar.
    state = at.session_state[editor_key(at)]
    button(at, "Guardar cambios").click()
    at.session_state[editor_key(at)] = state
    at.run()


@pytest.mark.parametrize("view", VIEWS)
def test_a_repeated_folio_blocks_only_itself_and_is_named(page, book, view):
    book.tabs[MAIN].append(order_row("002"))  # Alguien copió y pegó un renglón.
    at = page(view)
    assert not at.exception
    notice, = [item.value for item in at.warning]
    assert MAIN in notice and ": 002." in notice

    # Marcar Abrir en otro pedido no es un cambio pendiente.
    browser(at, selected=["001"])
    at.run().run()
    assert not at.exception and not at.error
    assert not button(at, "Actualizar datos").disabled

    browser(at, {"001": {app.STATUS_COLUMN: SECOND}}, ["001"])
    at.run()
    assert not button(at, "Guardar cambios").disabled
    press_save(at)
    assert not at.exception and not at.error
    assert book.column(MAIN, app.STATUS_COLUMN, "001") == SECOND and open_stages(book, "001") == [SECOND]
    assert [row[1] for row in book.tabs[MAIN][2:] if row[0] == "002"] == [FIRST, FIRST]


@pytest.mark.parametrize("general", [True, False])
def test_cells_of_a_repeated_folio_are_read_only(general):
    definitions = {}
    table = app.pd.DataFrame([{app.ID_COLUMN: item, app.STATUS_COLUMN: FIRST, app.PRODUCT_COLUMN: "Graphy",
                               "NOMBRE PACIENTE": "Ana"} for item in ("001", "002", "002")])
    if general:
        sources = [{"origin": "📋 Seguimiento", "sheet": MAIN, "columns": list(table), "snapshot": {"table": table}}]
        shown = app.build_general_table(sources)
        options = app.general_grid_options(shown, shown, sources, definitions, "Jime", set())
    else:
        options = app.build_grid_configuration(table, table, definitions, select_catalog=FORM_CATALOG,
                                               current_user="Jime")
    editable = {key.split("|")[-1]: columns for key, columns in options["context"]["rowEditable"].items()}
    assert "NOMBRE PACIENTE" in editable["001"] and editable["002"] == []


def test_bulk_stage_change_skips_the_repeated_folio_and_says_so(book):
    from test_alineadores_guardar import save, stage
    book.tabs[MAIN].append(order_row("002"))
    saved, errors = save(book, stage("001", "002", "003"))
    assert saved == ["001", "003"]
    assert len(errors) == 1 and ": 002." in errors[0]


@pytest.mark.parametrize("view, failure, words", [
    (TRACKING, 503, "Google Sheets no contestó"), (TRACKING, 429, "Google pidió esperar"),
    (GENERAL, 503, "Google Sheets no contestó"), (GENERAL, 403, "no tiene acceso"),
])
def test_a_failed_reading_is_explained_after_what_was_saved_and_can_be_retried(page, book, view, failure, words):
    at = page(view)
    at.session_state["aligners_feedback"] = (["001"], [], "")
    for sheet in [MAIN] if view == TRACKING else app.ORDER_TIME_SHEETS:
        book.on("read", sheet, error=api_error(failure), times=99)
    button(at, "Actualizar datos").click().run()
    assert not at.exception
    assert any("Guardado: 001" in item.value for item in at.toast)
    for text in [item.value for item in at.error]:
        assert words in text and "APIError" not in text and str(failure) not in text
    assert at.error
    book.rules.clear()
    button(at, "🔄 Reintentar").click().run()
    assert not at.exception and not at.error
    assert button(at, "Guardar cambios")


def test_one_sheet_that_fails_does_not_hide_the_others_nor_erase_edits_when_it_returns(page, book):
    book.on("read", MAIN, error=api_error(503), times=99)
    at = page(GENERAL)
    notice, = [item.value for item in at.warning]
    assert notice.startswith("Seguimiento: ") and "Google Sheets no contestó" in notice and "503" not in notice
    assert {key.split("|")[0] for key in at.session_state["shown_rows"]} == {"🏢 Polanco", "🌬️ AERIS"}

    browser(at, {"003": {"NOMBRE PACIENTE": "Ana"}}, origin="🏢 Polanco")
    at.run()
    book.rules.clear()
    book.calls.clear()
    at.run()
    assert not book.calls  # Con cambios pendientes no se vuelve a leer: moverían la tabla.
    press_save(at)
    assert not at.exception and not at.error
    assert book.column(app.SHEET_POLANCO, "NOMBRE PACIENTE", "003") == "Ana"
    assert not at.warning
    assert app.STATUS_COLUMN in at.session_state["shown_rows"]["📋 Seguimiento|001"]


@pytest.mark.parametrize("titles, notice", [
    ({app.STATUS_COLUMN: "ETAPA"}, "No encontré el título STATUS"),
    ({"DETALLE COMENTARIOS": app.STATUS_COLUMN}, "Está repetido el título STATUS")])
def test_a_sheet_with_a_wrong_title_is_named_instead_of_disappearing(page, book, titles, notice):
    book.tabs[MAIN][1] = [titles.get(title, title) for title in book.tabs[MAIN][1]]
    at = page(GENERAL)
    text, = [item.value for item in at.warning]
    assert text.startswith("Seguimiento: no aparecen sus pedidos.") and notice in text and MAIN in text
    assert {key.split("|")[0] for key in at.session_state["shown_rows"]} == {"🏢 Polanco", "🌬️ AERIS"}


def test_only_one_sheet_waits_when_google_never_answers(page, book, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(app, "time", SimpleNamespace(monotonic=lambda: now[0]))
    timeout = requests.exceptions.ReadTimeout("x")
    for sheet in app.ORDER_TIME_SHEETS:
        book.on("read", sheet, error=timeout, times=99, do=lambda _: now.__setitem__(0, now[0] + app.REQUEST_TIMEOUT[1]))
    at = page(GENERAL)
    notices = [item.value for item in [*at.warning, *at.error]]
    assert sum("Google Sheets no contestó" in text for text in notices) == 3, notices
    assert now[0] <= app.REQUEST_TIMEOUT[1] * 2


@pytest.mark.parametrize("label", [TRACKING, app.POLANCO_TAB_LABEL, app.AERIS_TAB_LABEL])
def test_each_tab_draws_and_saves_inside_its_own_sheet(page, book, monkeypatch, label):
    seen = []
    # Aunque otra página de la sesión cambie la hoja a medio dibujo.
    monkeypatch.setattr(app, "render_workbench", lambda user: (
        app.st.session_state.update(aligners_order_sheet="otra"), seen.append(app.current_order_sheet())))
    page(label)
    assert seen == [app.TRACKING_TAB_SHEETS[label]]


def test_what_is_typed_in_the_card_while_it_saves_stays_pending(page, book, monkeypatch):
    at = page(TRACKING)
    browser(at, selected=["001"])
    at.run()
    patient = next(item for item in at.text_input if item.key.startswith("order_field_") and "PACIENTE" in item.key)
    patient.input("Ana").run()
    drafts, rerun = [], app.rerun_active_tab
    monkeypatch.setattr(app, "rerun_active_tab", lambda: drafts.append(
        deepcopy(at.session_state["order_detail_drafts_aligners"])) or rerun())
    button(at, "💾 Guardar este pedido").click().run()
    assert book.column(MAIN, "NOMBRE PACIENTE", "001") == "Ana"
    # El navegador entrega lo escrito a medio guardado antes de volver a dibujar: el borrador debe estar.
    draft = drafts[0]["001"]
    assert draft["baseline"]["NOMBRE PACIENTE"] == "Ana" and not draft["changes"]


def test_a_new_order_google_did_not_confirm_gets_one_instruction(page, book, monkeypatch):
    monkeypatch.setattr(app, "save_new_order", lambda *_, **__: (_ for _ in ()).throw(api_error(503)))
    at = page(TRACKING)
    at.session_state["aligners_new_expander"] = True
    at.run()
    button(at, "💾 Guardar nueva orden").click()
    at.session_state["aligners_new_expander"] = True
    at.run()
    assert "No se pudo confirmar el guardado" in at.error[0].value
    assert not any("verifica la orden" in item.value for item in at.info)


@pytest.mark.parametrize("view", VIEWS)
def test_the_table_returns_to_the_column_being_captured(page, book, monkeypatch, view):
    columns = []
    draw = aligners_grid.AgGrid
    monkeypatch.setattr(aligners_grid, "AgGrid", lambda grid, **options: (
        columns.append(options["gridOptions"]["context"].get("scrollToColumn")), draw(grid, **options))[1])
    at = page(view)
    browser(at, {"001": {"DETALLE COMENTARIOS": "Listo"}})
    at.session_state[editor_key(at)]["lastColumn"] = "DETALLE COMENTARIOS"
    at.run()
    press_save(at)
    assert book.column(MAIN, "DETALLE COMENTARIOS", "001") == "Listo"
    assert [column for column in columns if column] == ["DETALLE COMENTARIOS"]


def test_discarding_with_something_chosen_in_paused_draws_a_clean_table(page, book):
    at = page(TRACKING)
    before = editor_key(at)
    # Así lo deja discard_active_changes cuando no puede volver a leer la hoja.
    del at.session_state["aligners_editor_key"], at.session_state["aligners_editor_baseline"]
    at.session_state["aligners_table_revision"] = 1
    at.run()
    assert editor_key(at) != before  # Con la misma clave el navegador conservaría lo descartado.


def test_a_form_that_fails_is_named_without_technical_text(monkeypatch):
    monkeypatch.setattr(app, "get_service_account_email", lambda: "cuenta@demo")
    monkeypatch.setattr(app, "read_forms_responses_df", lambda *_: (_ for _ in ()).throw(api_error(503)))
    _, problems = app.load_forms_inbox_sources([{"key": "a", "label": "Forma A", "sheet_id": "x", "worksheet": ""}])
    assert problems == ["Forma A: no se pudieron leer sus respuestas. Google Sheets no contestó. "
                        "Espera unos segundos y vuelve a intentar."]


@pytest.mark.parametrize("view", VIEWS)
def test_a_half_written_order_survives_editing_the_table(page, book, view):
    def patient():
        return next(item for item in at.text_input if "NOMBRE PACIENTE" in item.label)

    def run(press=None):
        # AppTest no recuerda que el desplegable está abierto.
        table_state = at.session_state[editor_key(at)] if editor_key(at) in at.session_state else {}
        if press:
            button(at, press).click()
        at.session_state["general_new_expander" if view == GENERAL else "aligners_new_expander"] = True
        at.session_state["general_new_origin"] = TRACKING
        at.session_state[editor_key(at)] = table_state
        at.run()
        assert not at.exception

    at = page(view)
    run()
    patient().input("Paciente a medias")
    run()
    browser(at, {"001": {"NOMBRE DOCTOR": "Dra. Otra"}})
    run()
    run()  # La tabla ya tiene un cambio pendiente.
    assert patient().value == "Paciente a medias"
    assert button(at, "💾 Guardar nueva orden").disabled
    assert any("Guarda o descarta" in item.value for item in at.info)

    run(press="Guardar cambios")
    assert book.column(MAIN, "NOMBRE DOCTOR", "001") == "Dra. Otra"
    assert patient().value == "Paciente a medias"
    assert not button(at, "💾 Guardar nueva orden").disabled
