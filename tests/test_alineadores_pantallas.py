"""Pantallas de Alineadores completas: tablas, avisos y formularios sobre un libro en memoria."""
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

import aligners_grid
import alineadores_pg as app
from test_alineadores_guardar import FIRST, MAIN, PAGE_STATE, SECOND, book, open_stages, order_row  # noqa: F401
from test_polanco import FORM_CATALOG

GENERAL, TRACKING = app.GENERAL_TAB_LABEL, "📋 Seguimiento"
VIEWS = [GENERAL, TRACKING]
PAGE = f'''
import sys
sys.path[:0] = [{str(Path(app.__file__).parent)!r}]
import streamlit as st
import alineadores_pg as app
app.render_app_tabs("Jime")
'''


@pytest.fixture
def page(book, monkeypatch):  # noqa: F811
    """Abre una pestaña real; lo que devolvería la tabla del navegador se pone con ``browser``."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "get_order_form_catalog", lambda: FORM_CATALOG)
    monkeypatch.setattr(aligners_grid, "AgGrid",
                        lambda grid, *, key, **_: app.st.session_state.get(key) or {})

    def open_tab(label):
        at = AppTest.from_string(PAGE, default_timeout=20)
        at.session_state["aligners_primary_tabs_Jime"] = label
        at.run()
        return at
    return open_tab


def editor_key(at):
    general = at.session_state["aligners_active_tab"] == GENERAL
    return at.session_state[app.GENERAL_EDITOR_KEY_STATE if general else "aligners_editor_key"]


def row_key(at, identifier):
    general = at.session_state["aligners_active_tab"] == GENERAL
    return {app.GENERAL_ROW_KEY_COLUMN: f"📋 Seguimiento|{identifier}"} if general else {app.ID_COLUMN: identifier}


def browser(at, edits=None, selected=()):
    """Lo que manda la tabla: celdas editadas por folio y pedidos marcados en Abrir."""
    at.session_state[editor_key(at)] = {
        "editedRows": [{**row_key(at, identifier), **cells} for identifier, cells in (edits or {}).items()],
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
def test_a_repeated_folio_blocks_only_itself_and_is_named(page, book, view):  # noqa: F811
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


def test_bulk_stage_change_skips_the_repeated_folio_and_says_so(book):  # noqa: F811
    from test_alineadores_guardar import save, stage
    book.tabs[MAIN].append(order_row("002"))
    saved, errors = save(book, stage("001", "002", "003"))
    assert saved == ["001", "003"]
    assert len(errors) == 1 and ": 002." in errors[0]
