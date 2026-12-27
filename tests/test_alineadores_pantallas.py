"""Pantallas de Alineadores completas: tablas, avisos y formularios sobre un libro en memoria."""
import re
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from streamlit.testing.v1 import AppTest

import aligners_grid
import alineadores_pg as app
import test_alineadores_guardar
from grid_interactions import BEFORE_FIELD
from libro_falso import api_error
from test_alineadores_guardar import FIRST, LOG, MAIN, PAGE_STATE, SECOND, open_stages, order_row
from test_cambios_sin_guardar import browser_asks_for, cut_signal_once, left_in_page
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
    app.read_order_values.clear()  # Pasó más de medio minuto.
    at.run()
    assert not book.calls  # Con cambios pendientes no se vuelve a leer: moverían la tabla.
    press_save(at)
    assert not at.exception and not at.error
    assert book.column(app.SHEET_POLANCO, "NOMBRE PACIENTE", "003") == "Ana"
    assert not at.warning
    assert app.STATUS_COLUMN in at.session_state["shown_rows"]["📋 Seguimiento|001"]


@pytest.mark.parametrize("view", VIEWS)
def test_google_failing_before_writing_leaves_the_captured_cells_in_the_table(page, book, view):
    at = page(view)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}, "002": {"NOMBRE PACIENTE": "Beto"}})
    at.run()
    table = editor_key(at)
    book.on("read", MAIN, error=api_error(503), times=3)
    press_save(at)
    message, = [item.value for item in at.error]
    assert "Google Sheets no contestó" in message and "lo que capturaste sigue aquí" in message
    assert editor_key(at) == table and not button(at, "Guardar cambios").disabled
    book.rules.clear()
    press_save(at)
    assert not at.exception and not at.error
    assert [book.column(MAIN, "NOMBRE PACIENTE", identifier) for identifier in ("001", "002")] == ["Ana", "Beto"]
    at.run()
    assert not at.error


@pytest.mark.parametrize("view", VIEWS)
def test_the_page_that_returns_after_a_signal_cut_says_that_nothing_was_saved(page, book, view):
    at = page(view)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}})
    at.run()
    table = editor_key(at)
    book.on("read", MAIN, error=api_error(503), do=lambda _: cut_signal_once(), times=3)
    press_save(at)
    message, = [item.value for item in at.error]
    assert "Google Sheets no contestó" in message and "lo que capturaste sigue aquí" in message
    # Junto a los botones: arriba empujaría la tabla y el navegador la vuelve a montar sin lo capturado.
    main = [type(item).__name__ for item in at.main if type(item).__name__ in ("Error", "Button")]
    assert "Button" in main[:main.index("Error")]
    assert editor_key(at) == table and not button(at, "Guardar cambios").disabled
    # Sigue ahí hasta guardar o descartar: la página que lo dibujó pudo ya no llegar al navegador.
    at.run()
    assert [item.value for item in at.error] == [message]
    button(at, "Descartar cambios").click().run()
    assert not at.exception and not at.error


@pytest.mark.parametrize("view", VIEWS)
def test_a_bulk_stage_change_that_failed_is_always_told(page, book, view):
    at = page(view)
    browser(at, selected=["001", "002"])
    at.run()
    stage = next(item for item in at.selectbox if item.label == "Etapa para todos")
    stage.select(next(option for option in stage.options if SECOND in option)).run()
    book.on("read", LOG, error=api_error(503), times=99)
    button(at, "Aplicar a 2 pedidos").click().run()
    assert not at.exception and not book.count("write")
    expander = next(item for item in at.expander if "Cambiar etapa de los seleccionados" in item.label)
    notice, = [item.value for item in at.error]  # Junto al botón: arriba movía la tabla y no se veía.
    assert "Google" in notice and "No se guardó nada" in notice and expander.error[0].value == notice
    at.run()
    assert not at.error


@pytest.mark.parametrize("view", VIEWS)
def test_a_bulk_stage_change_that_failed_while_the_signal_was_cut_is_told_on_return(page, book, view):
    """No queda como cambio pendiente: sin aviso parecía que la etapa sí se había aplicado."""
    at = page(view)
    browser(at, selected=["001", "002"])
    at.run()
    stage = next(item for item in at.selectbox if item.label == "Etapa para todos")
    stage.select(next(option for option in stage.options if SECOND in option)).run()
    book.on("read", LOG, error=api_error(503), do=lambda _: cut_signal_once(), times=3)
    button(at, "Aplicar a 2 pedidos").click().run()
    assert not at.exception and not book.count("write")
    assert "No se guardó nada" in at.error[-1].value and "Google" in at.toast[0].value
    at.run()
    assert not at.error


@pytest.mark.parametrize("view", VIEWS)
def test_the_order_that_was_not_saved_is_told_wherever_the_person_is(page, book, view):
    """El aviso queda arriba de la tabla, fuera de la pantalla: sólo se veía «Guardado» de los demás."""
    at = page(view)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}, "002": {"NOMBRE PACIENTE": "Beto"}})
    at.run()
    book.tabs[MAIN][3][4] = "De otra persona"
    press_save(at)
    assert not at.exception
    saved, failed = [item.value for item in at.toast]
    assert "002: Otro usuario cambió NOMBRE PACIENTE" in failed and failed.endswith(at.error[0].value)
    assert "Guardado: 001" in saved


@pytest.mark.parametrize("view", VIEWS)
def test_a_rejected_value_put_back_as_it_was_leaves_no_notice(page, book, view):
    """Volvía a salir arriba de la tabla, la empujaba y se perdía lo que se tecleaba enseguida."""
    at = page(view)
    browser(at, {"001": {"FECHA DE RECEPCIÓN": "2026-02-31"}})
    at.run()
    press_save(at)
    assert "No se guardó nada" in at.error[0].value
    browser(at)
    at.run()
    assert not at.exception and not at.error


@pytest.mark.parametrize("discard", [app.discard_active_changes, lambda: app.discard_archive_changes("sent")])
def test_discarding_a_table_removes_its_notice_although_another_has_changes(page, book, monkeypatch, discard):
    at = page(TRACKING)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}})
    at.session_state["aligners_feedback"] = ([], ["009: Google no contestó.", app.NOTHING_SAVED], "")
    at.run()
    assert "009" in at.error[0].value
    state = {"aligners_feedback": at.session_state["aligners_feedback"]}
    monkeypatch.setattr(app.st, "session_state", state)
    discard()
    assert "aligners_feedback" not in state


CHOSEN = {"search": "00", "products": ["Graphy"], "statuses": [FIRST], "order_mode": app.ORDER_MODES[1],
          "hide_automatic": True, "origin_filter": TRACKING}


@pytest.mark.parametrize("view, prefix, table, names", [
    (TRACKING, "aligners_", "aligners_editor_key", ["search", "products", "statuses", "order_mode", "hide_automatic"]),
    (GENERAL, app.GENERAL_KEY_PREFIX, app.GENERAL_EDITOR_KEY_STATE, list(CHOSEN)),
    (TRACKING, "aligners_sent_", "aligners_sent_editor_key", ["search", "products"])])
def test_filters_that_arrive_with_the_edits_of_a_new_session_are_kept(page, book, view, prefix, table, names):
    """Se bloquean en esa misma corrida: Streamlit los vaciaba, la tabla era otra y lo capturado se perdía."""
    book.tabs[MAIN].append(order_row("009", "ENVIADO"))

    def filters(at):
        every = {item.key: item for item in [*at.text_input, *at.multiselect, *at.selectbox, *at.checkbox]}
        return [every[prefix + name] for name in names]

    before, at = page(view), page(view)
    for one in (before, at):
        one.session_state["aligners_sent_expander"] = True
        one.run()
        for item, name in zip(filters(one), names):
            item.set_value(CHOSEN[name])
        one.session_state["aligners_sent_expander"] = True  # AppTest lo cierra en cada corrida.
    before.run()
    key = before.session_state[table]
    at.session_state[key] = {"editedRows": [{**row_key(at, "009" if "sent" in table else "002"),
                                             app.STATUS_COLUMN: SECOND}]}
    at.run()
    assert not at.exception and [item.value for item in filters(at)] == [CHOSEN[name] for name in names]
    assert at.session_state[table] == key and all(item.disabled for item in filters(at))


@pytest.mark.parametrize("view", VIEWS)
def test_what_someone_else_changed_during_a_reconnection_is_told_and_not_replaced(page, book, view):
    at = page(view)
    state = {"born": "la sesión anterior", "editedRows": [
        {**row_key(at, "001"), "NOMBRE PACIENTE": "Ana", BEFORE_FIELD: {"NOMBRE PACIENTE": "Como estaba"}},
        {**row_key(at, "002"), "NOMBRE PACIENTE": "Beto", BEFORE_FIELD: {
            "NOMBRE PACIENTE": book.column(MAIN, "NOMBRE PACIENTE", "002")}},
        {**row_key(at, "099"), "NOMBRE PACIENTE": "Caro", BEFORE_FIELD: {"NOMBRE PACIENTE": "Como estaba"}}]}
    theirs = book.column(MAIN, "NOMBRE PACIENTE", "001")
    at.session_state[editor_key(at)] = state
    at.run()
    notice, = [item.value for item in at.warning if "no se guardará" in item.value]
    assert "001** · NOMBRE PACIENTE: capturaste «Ana»" in notice and "099** no está" in notice and "002" not in notice
    press_save(at)
    assert not at.exception and not at.error
    assert [book.column(MAIN, "NOMBRE PACIENTE", identifier) for identifier in ("001", "002")] == [theirs, "Beto"]


@pytest.mark.parametrize("view, prefix", [(GENERAL, app.GENERAL_KEY_PREFIX), (TRACKING, "aligners_")])
def test_the_page_forgets_a_saved_table_that_was_left_without_orders(page, book, view, prefix):
    at = page(view)
    if view == GENERAL:
        at.selectbox(key=prefix + "origin_filter").set_value(TRACKING)
    at.text_input(key=prefix + "search").set_value("001").run()
    saved, other = editor_key(at), "general_aligners_grid_otra"
    assert not at.get("iframe")
    browser(at, {"001": {app.STATUS_COLUMN: "CANCELADO"}})
    at.run()
    press_save(at)
    assert not at.exception and book.column(MAIN, app.STATUS_COLUMN, "001") == "CANCELADO"
    assert "No hay pedidos que coincidan" in " ".join(item.value for item in at.info)
    assert left_in_page(at, {saved: "s1", other: "s1"}) == [other]


def test_the_notice_of_a_card_shows_the_amounts_as_they_were_written(page, book):
    at = page(TRACKING)
    draft = {"baseline": {"ADEUDO": "", "PAGO": "", "DETALLE COMENTARIOS": ""},
             "changes": {"ADEUDO": "$500", "DETALLE COMENTARIOS": "Debe $20 y $30"}}
    row = {app.ID_COLUMN: "001", "ADEUDO": "$900", "PAGO": "$1", "DETALLE COMENTARIOS": "Debe $20 y $30"}
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(app, "saved_order", lambda _: app.pd.Series(row))
        patch.setattr(app, "_order_draft", lambda *_: draft)
        assert app.update_conflicted_draft("aligners", "001", ["ADEUDO", "PAGO"])
    for text in (r"ADEUDO ahora es «\$900» y tú capturaste «\$500»", r"PAGO ahora es «\$1»",
                 r"COMENTARIOS ya se había guardado como «Debe \$20 y \$30»"):
        assert text in draft["notice"]


@pytest.mark.parametrize("view", VIEWS)
def test_a_value_that_is_not_allowed_keeps_what_was_captured_in_the_other_orders(page, book, view):
    at = page(view)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}, "002": {"FECHA DE RECEPCIÓN": "2026-02-31"}})
    at.run()
    table = editor_key(at)
    press_save(at)
    message, = [item.value for item in at.error]
    assert "002: " in message and "lo que capturaste sigue aquí" in message
    assert editor_key(at) == table and not button(at, "Guardar cambios").disabled and not book.count("write")


def test_retry_waits_for_what_was_chosen_in_paused(page, book, monkeypatch):
    book.on("read", app.SHEET_POLANCO, error=api_error(503), times=99)
    at = page(GENERAL)
    assert not button(at, "🔄 Reintentar").disabled
    monkeypatch.setattr(app, "pending_change_count", lambda _: 1)
    at.run()
    assert button(at, "🔄 Reintentar").disabled  # Volver a dibujar las hojas borraba lo elegido.


@pytest.mark.parametrize("view", VIEWS)
@pytest.mark.parametrize("hidden", ["sin activos", "sin coincidencias"])
def test_a_notice_is_shown_although_there_is_no_table_beside_it(page, book, monkeypatch, view, hidden):
    if hidden == "sin activos":
        for sheet in app.ORDER_TIME_SHEETS:
            for row in book.tabs[sheet][2:]:
                row[1] = app.PAUSED_STATUS
    at = page(view)
    if hidden == "sin coincidencias":
        next(item for item in at.text_input if item.label == "Buscar pedido").input("Nadie").run()
    # Un guardado de Caso en pausa que falló cuando no había señal; lo elegido ahí sigue pendiente.
    monkeypatch.setattr(app, "pending_change_count", lambda _: 1)
    at.session_state["aligners_feedback"] = ([], ["001: Google no contestó."], "")
    at.run()
    assert not at.exception and ["001: Google no contestó." in item.value for item in at.error] == [True]
    at.run()
    assert not at.error


@pytest.mark.parametrize("view", VIEWS)
def test_the_hourly_check_of_titles_never_closes_a_table_with_changes(page, book, view):
    at = page(view)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}})
    at.run()
    app._ensure_times_headers.clear()  # Pasó una hora desde la última revisión.
    book.on("read", LOG, error=api_error(503), times=99)
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}, "002": {"NOMBRE PACIENTE": "Beto"}})
    at.run()
    assert not at.exception and not at.error and not at.warning and not button(at, "Guardar cambios").disabled


def test_google_failing_before_reactivating_keeps_what_was_chosen_in_the_archive(page, book):
    book.tabs[MAIN][2][1] = app.PAUSED_STATUS
    at = page(TRACKING)
    at.session_state["aligners_paused_expander"] = True
    at.run()
    table = at.session_state["aligners_paused_editor_key"]
    chosen = {"editedRows": [{app.ID_COLUMN: "001", app.STATUS_COLUMN: SECOND}], "selectedIds": []}

    def press():
        at.session_state[table], at.session_state["aligners_paused_expander"] = chosen, True
        at.run()
        button(at, "Guardar y reactivar").click()
        at.session_state[table], at.session_state["aligners_paused_expander"] = chosen, True
        at.run()
    book.on("read", MAIN, error=api_error(503), times=3)
    press()
    assert "lo que capturaste sigue aquí" in at.error[0].value and at.session_state["aligners_paused_editor_key"] == table
    book.rules.clear()
    press()
    assert not at.exception and not at.error and book.column(MAIN, app.STATUS_COLUMN, "001") == SECOND


@pytest.mark.parametrize("titles, notice", [
    ({app.STATUS_COLUMN: "ETAPA"}, "No encontré el título STATUS"),
    ({"DETALLE COMENTARIOS": app.STATUS_COLUMN}, "Está repetido el título STATUS")])
@pytest.mark.parametrize("retry", ["🔄 Reintentar", "Actualizar datos"])
def test_a_sheet_with_a_wrong_title_is_named_instead_of_disappearing(page, book, titles, notice, retry):
    right = book.tabs[MAIN][1]
    book.tabs[MAIN][1] = [titles.get(title, title) for title in right]
    at = page(GENERAL)
    text, = [item.value for item in at.warning]
    assert text.startswith("Seguimiento: no aparecen sus pedidos.") and notice in text and MAIN in text
    assert {key.split("|")[0] for key in at.session_state["shown_rows"]} == {"🏢 Polanco", "🌬️ AERIS"}
    book.calls.clear()
    at.run()
    assert not book.count("read")  # Cada clic volvía a pedir la hoja completa.
    # Ya corregido en Google Sheets, reaparecen sin esperar a que venza la lectura guardada.
    book.tabs[MAIN][1] = right
    button(at, retry).click().run()
    assert not at.warning and "📋 Seguimiento|001" in at.session_state["shown_rows"]


def test_the_tab_of_a_sheet_with_a_wrong_title_does_not_just_say_there_are_no_orders(page, book):
    right = book.tabs[MAIN][1]
    book.tabs[MAIN][1] = ["ETAPA" if title == app.STATUS_COLUMN else title for title in right]
    at = page(TRACKING)
    assert "No encontré el título STATUS" in at.error[0].value and "Actualizar datos" in at.error[0].value
    book.tabs[MAIN][1] = right
    button(at, "Actualizar datos").click().run()
    assert not at.error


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


def test_a_card_saved_while_the_signal_was_cut_has_nothing_pending(page, book):
    at = page(TRACKING)
    browser(at, selected=["001"])
    at.run()
    patient = next(item for item in at.text_input if item.key.startswith("order_field_") and "PACIENTE" in item.key)
    patient.input("Ana").run()
    book.on("write", MAIN, do=lambda _: cut_signal_once())
    button(at, "💾 Guardar este pedido").click().run()
    assert not at.exception and book.column(MAIN, "NOMBRE PACIENTE", "001") == "Ana"
    assert not at.session_state["order_detail_drafts_aligners"]["001"]["changes"]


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


@pytest.mark.parametrize("label, product", [
    (TRACKING, "GRAPHY"), (app.POLANCO_TAB_LABEL, "GRAPHY"), (app.AERIS_TAB_LABEL, "AERIS")])
def test_a_new_order_without_its_time_log_says_it_was_not_saved(page, book, monkeypatch, label, product):
    flow, = app.read_process_definitions().values()
    monkeypatch.setattr(app, "read_process_definitions", lambda: {app.product_key(product): flow})
    monkeypatch.setattr(app, "get_order_form_catalog", lambda: {**FORM_CATALOG, "PRODUCTO": [product]})
    sheet = app.TRACKING_TAB_SHEETS[label]
    with app.order_sheet_scope(sheet):
        expander, unconfirmed = map(app.tracking_key, ("aligners_new_expander", "aligners_unconfirmed_order"))
    at = page(label)
    at.session_state[expander] = True
    at.run()
    next(item for item in at.selectbox if "PRODUCTO" in item.label).select(product)
    for name in ("NOMBRE DOCTOR", "NOMBRE PACIENTE"):
        next(item for item in at.text_input if name in item.label).input("Ana")
    before = [list(row) for row in book.tabs[sheet]]
    del book.tabs[app.ORDER_TIME_SHEETS[sheet]]  # La borran con el formulario abierto.
    app.get_worksheet.clear()
    button(at, "💾 Guardar nueva orden").click()
    at.session_state[expander] = True
    at.run()
    assert not at.exception and book.tabs[sheet] == before
    missing = (f"No encontré la pestaña «{app.ORDER_TIME_SHEETS[sheet]}» en Google Sheets. "
               "Revisa que no la hayan renombrado o borrado.")
    assert [item.value for item in at.error] == [f"No se guardó la orden. {missing}"]
    # Un intento anterior sin respuesta pudo dejarla escrita: no se afirma que no.
    at.session_state[unconfirmed] = {app.ID_COLUMN: "001"}
    button(at, "💾 Guardar nueva orden").click()
    at.session_state[expander] = True
    at.run()
    assert [item.value for item in at.error] == [f"No se pudo confirmar el guardado: {missing}"]


@pytest.mark.parametrize("view", VIEWS)
def test_the_notices_never_move_the_order_being_written(page, book, view):
    """Un aviso arriba de Nueva orden volvía a montar sus campos: el navegador dejaba de preguntar y lo escrito se perdía."""
    def place(block):
        for index, child in getattr(block, "children", {}).items():
            if "Nueva orden" in str(getattr(child, "label", "")):
                return [index]
            if path := place(child):
                return [index, *path]

    at = page(view)
    before = place(at.main)
    at.session_state["aligners_feedback"] = (["001"], ["002: Google no contestó."], "")
    if view == GENERAL:  # Además, al volver a leer después de guardar, una hoja no contestó.
        book.on("read", app.SHEET_POLANCO, error=api_error(503), times=99)
        app.read_order_values.clear(app.SHEET_POLANCO)
        del at.session_state["polanco_aligners_snapshot"]
    at.run()
    assert not at.exception and "002: Google no contestó." in at.error[0].value
    assert view != GENERAL or button(at, "🔄 Reintentar")
    assert before and place(at.main) == before


@pytest.mark.parametrize("view", VIEWS)
def test_the_browser_question_knows_the_names_the_aligners_page_draws(page, book, view):
    at = page(view)
    browser(at, {"002": {"NOMBRE PACIENTE": "Ana"}}, ["001"])
    at.run()
    assert not at.exception and any('is-pending"' in item.value for item in at.markdown)
    browser(at, selected=["001"])
    at.run()
    new_order = next(item for item in at.expander if "Nueva orden" in item.label).proto.id
    assert browser_asks_for(at, "order_field_", "_new_", "_expander") and "_new_" in new_order and "_expander" in new_order


@pytest.mark.parametrize("view", VIEWS)
@pytest.mark.parametrize("value, before, left", [("Dr. Hoja", "Antes", False), ("Ana", "Dr. Hoja", True), ("Ana", "Antes", True)],
                         ids=["ya está en la hoja", "falta guardar", "otra persona lo cambió"])
def test_the_page_is_told_when_nothing_it_remembers_is_left_to_save(page, book, view, value, before, left):
    headers = book.tabs[MAIN][1]
    book.tabs[MAIN][2][headers.index("NOMBRE PACIENTE")] = "Dr. Hoja"
    at = page(view)
    key = editor_key(at)
    at.session_state[key] = {"born": "otra sesión", "sequence": 3, "editedRows": [
        {**row_key(at, "001"), "NOMBRE PACIENTE": value, BEFORE_FIELD: {"NOMBRE PACIENTE": before}}]}
    at.run()
    assert not at.exception and key == editor_key(at)
    assert any(f'class="{key}-3"' in item.value for item in at.caption) is not left


@pytest.mark.parametrize("view", VIEWS)
def test_the_table_returns_to_the_column_being_captured(page, book, monkeypatch, view):
    columns, rows, tables, shown = [], [], [], []
    draw = aligners_grid.AgGrid
    monkeypatch.setattr(aligners_grid, "AgGrid", lambda grid, **options: (
        columns.append(options["gridOptions"]["context"].get("scrollToColumn")),
        rows.append(options["gridOptions"]["context"].get("scrollToId")),
        tables.append(options["gridOptions"]["context"]["table"]),
        shown.append(re.sub("0x[0-9a-f]+", "", repr(options))), draw(grid, **options))[-1])
    at = page(view)
    browser(at, {"001": {"DETALLE COMENTARIOS": "Listo"}})
    at.session_state[editor_key(at)]["lastColumn"] = "DETALLE COMENTARIOS"
    at.run()
    press_save(at)
    assert book.column(MAIN, "DETALLE COMENTARIOS", "001") == "Listo"
    assert columns[-1] == "DETALLE COMENTARIOS" and not any(columns[:-1])
    assert rows[-1] == next(iter(row_key(at, "001").values())) and not any(rows[:-1])
    assert tables[-1] == editor_key(at) and tables[-1] not in tables[:-1]  # Empieza limpia.
    # Si las opciones cambian en la primera edición, el navegador rehace las columnas y cierra la celda abierta.
    browser(at, {"002": {"DETALLE COMENTARIOS": "Otro"}})
    at.run()
    assert shown[-1] == shown[-2] and "DETALLE COMENTARIOS" in shown[-1]
    press_save(at)  # Aquí la tabla no dijo en qué columna se quedó.
    assert columns[-1] is None


def test_discarding_with_something_chosen_in_paused_draws_a_clean_table(page, book):
    at = page(TRACKING)
    before = editor_key(at)
    # Así lo deja discard_active_changes cuando no puede volver a leer la hoja.
    del at.session_state["aligners_editor_key"], at.session_state["aligners_editor_baseline"]
    at.session_state["aligners_table_revision"] = 1
    at.run()
    assert editor_key(at) != before  # Con la misma clave el navegador conservaría lo descartado.


def test_discarding_the_general_table_keeps_what_was_chosen_in_paused(page, book, monkeypatch):
    at = page(GENERAL)
    monkeypatch.setattr(app, "archive_change_count", lambda _: 1)
    snapshot = at.session_state["aligners_snapshot"]
    at.session_state["aligners_paused_editor_key"] = "pausados"
    browser(at, {"001": {"NOMBRE PACIENTE": "Ana"}})
    at.run()
    button(at, "Descartar cambios").click().run()
    assert not at.exception and at.session_state["aligners_snapshot"] is snapshot
    assert at.session_state["aligners_paused_editor_key"] == "pausados" and button(at, "Guardar cambios").disabled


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
