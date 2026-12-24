"""Lo que falta guardar nunca se pierde en silencio: tablas, pestañas, vistas, campana y sesión."""
import sys
from copy import deepcopy
from pathlib import Path

import pytest
from streamlit.runtime.scriptrunner import get_script_run_ctx
from streamlit.runtime.scriptrunner_utils.script_requests import RerunData
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import alineadores_pg as align
import lab_pg as app
from grid_interactions import TABLES_KEY
from test_workbench import case

PENDING = "sin guardar"

APPARATUS = '''
import sys
sys.path.insert(0, {root!r})
import lab_pg as app
import pandas as pd
import streamlit as st
from unittest.mock import patch
st.session_state.setdefault("rows", {rows!r})
st.session_state.setdefault("workbench_paused_expanded", True)
st.session_state.setdefault("workbench_sent_expanded", True)
if st.session_state.get("authenticated_user") is None and not st.session_state.get("logged_out"):
    st.session_state["authenticated_user"] = st.session_state["current_user"] = "Jime"


def update(identifier, changes, **kwargs):
    for row in st.session_state["rows"]:
        if row[app.ID_COLUMN] == identifier:
            row.update(changes)
    return {{"success": True, "updated_columns": list(changes), "skipped_columns": [], "error": ""}}


def check_google():
    if st.session_state.get("google_down"):
        raise ConnectionError("HTTPSConnectionPool(host='sheets.googleapis.com')")


def read(name):
    check_google()
    return pd.DataFrame(st.session_state["rows"]) if name == app.SHEET_ESTATUS else pd.DataFrame()


with patch.multiple(
    app,
    get_user_passwords=lambda: {{"Jime": "demo"}},
    ensure_tiempos_headers=check_google,
    refresh_dynamic_process_catalog=lambda: None,
    clear_sheet_data_cache=lambda: None,
    forms_notice_sources=lambda user: [],
    get_workbench_form_catalog=lambda: {{}},
    read_sheet_df=read,
    read_tiempos_values=lambda: [],
    register_status_change=lambda **kwargs: None,
    update_row_by_columna_1=update,
    render_case_search=lambda user: st.write("buscar"),
), patch.object(app.guias_pg, "render_embedded_workspace", lambda user: st.write("vista de guías")):
    app.main()
'''
ROWS = [case("001"), case("003"), case("002", app.PAUSED_STATUS), case("900", "PRODUCTO ENVIADO")]


def apparatus(*rows):
    at = AppTest.from_string(APPARATUS.format(root=str(ROOT), rows=[*ROWS, *rows]), default_timeout=20)
    at.query_params["vista"] = "aparatos"
    at.run()
    assert not at.exception
    return at


def edit(at, prefix, identifier, column=app.STATUS_COLUMN, value="ORDEN RECIBIDA"):
    """Como el navegador: la tabla devuelve sus renglones editados en cada corrida."""
    rows = at.session_state[f"{prefix}_editor_baseline"].to_dict("records")
    for row in rows:
        if row[app.ID_COLUMN] == identifier:
            row[column] = app.display_selectbox_value(column, value) if column == app.STATUS_COLUMN else value
    at.session_state[at.session_state[f"{prefix}_editor_key"]] = {"rows": rows}


def button(at, label, index=0):
    return [item for item in at.button if item.label == label][index]


def sheet_row(at, identifier):
    return next(row for row in at.session_state["rows"] if row[app.ID_COLUMN] == identifier)


def texts(at):
    return " ".join(item.value for item in [*at.markdown, *at.warning, *at.sidebar.warning, *at.info, *at.caption])


# ---------- Confección en pausa ----------

def test_paused_stage_counts_as_pending_and_has_its_own_discard():
    at = apparatus()
    edit(at, "workbench_paused", "002")
    at.run()
    assert not at.exception
    assert button(at, "Actualizar datos").disabled
    assert not at.button(key="save_paused_workbench").disabled
    # El Descartar de arriba es de la tabla principal: aquí no tiene nada que quitar.
    assert button(at, "Descartar cambios").disabled
    edit(at, "workbench_paused", "002")
    at.button(key="discard_paused_workbench").click().run()
    assert not at.exception
    assert not button(at, "Actualizar datos").disabled
    assert at.button(key="save_paused_workbench").disabled
    assert sheet_row(at, "002")[app.STATUS_COLUMN] == app.PAUSED_STATUS


def test_paused_save_waits_for_the_main_table_and_neither_erases_the_other():
    at = apparatus()
    at.text_input(key="workbench_sent_search").set_value("900").run()
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    edit(at, "workbench_paused", "002")
    at.run()
    assert at.button(key="save_paused_workbench").disabled and button(at, "Guardar cambios").disabled
    assert "Se guarda una tabla a la vez: descarta aquí o en la tabla principal" in texts(at)
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    edit(at, "workbench_paused", "002")
    button(at, "Descartar cambios").click().run()
    # Un st.rerun() a media página habría borrado el estado de todo lo dibujado más abajo.
    assert at.text_input(key="workbench_sent_search").value == "900"
    # Sólo se limpió la tabla principal: lo elegido en Pausados sigue y ya se puede guardar.
    edit(at, "workbench_paused", "002")
    at.run()
    assert button(at, "Descartar cambios").disabled
    assert not at.button(key="save_paused_workbench").disabled
    edit(at, "workbench_paused", "002")
    at.button(key="save_paused_workbench").click().run()
    assert not at.exception
    assert sheet_row(at, "002")[app.STATUS_COLUMN] == "ORDEN RECIBIDA"


def test_discarding_a_card_keeps_what_was_chosen_in_paused():
    at = apparatus()
    rows = at.session_state["workbench_editor_baseline"].to_dict("records")
    at.session_state[at.session_state["workbench_editor_key"]] = {
        "rows": [{**row, "SELECCIONAR": row[app.ID_COLUMN] == "001"} for row in rows]}
    at.run()
    next(item for item in at.text_input if "DOCTOR" in item.label.upper()).input("Doctora corregida").run()
    edit(at, "workbench_paused", "002")
    button(at, "↩️ Descartar esta edición").click().run()
    assert not at.exception
    edit(at, "workbench_paused", "002")
    at.run()
    assert not at.button(key="save_paused_workbench").disabled
    assert sheet_row(at, "001")["NOMBRE DOCTOR"] != "Doctora corregida"


def open_card(at, identifier):
    rows = at.session_state["workbench_editor_baseline"].to_dict("records")
    at.session_state[at.session_state["workbench_editor_key"]] = {
        "rows": [{**row, "SELECCIONAR": row[app.ID_COLUMN] == identifier} for row in rows]}
    at.run()


def doctor(at):
    return next(item for item in at.text_input if "DOCTOR" in item.label.upper())


def test_discarding_a_card_shows_what_another_person_saved():
    at = apparatus()
    open_card(at, "001")
    doctor(at).input("Doctora mía").run()
    sheet_row(at, "001")["NOMBRE DOCTOR"] = "Doctora de otra persona"
    button(at, "↩️ Descartar esta edición").click().run()
    open_card(at, "001")
    assert not at.exception and doctor(at).value == "Doctora de otra persona"


def test_what_is_typed_in_the_apparatus_card_while_it_saves_stays_pending(monkeypatch):
    at = apparatus()
    open_card(at, "001")
    doctor(at).input("Doctora corregida").run()
    drafts, rerun = [], app.rerun_active_tab
    monkeypatch.setattr(app, "rerun_active_tab", lambda: drafts.append(
        deepcopy(app.st.session_state.get("order_detail_drafts_apparatus"))) or rerun())
    button(at, "💾 Guardar este pedido").click().run()
    assert not at.exception and sheet_row(at, "001")["NOMBRE DOCTOR"] == "Doctora corregida"
    # El navegador entrega lo escrito a medio guardado antes de volver a dibujar: el borrador debe estar.
    draft = drafts[0]["001"]
    assert draft["baseline"]["NOMBRE DOCTOR"] == "Doctora corregida" and not draft["changes"]


def cut_signal_once():
    """La señal se va a medio guardado: Streamlit detiene la página en cuanto pueda."""
    page = get_script_run_ctx()
    if not getattr(page, "signal_cut", False):
        page.signal_cut = True
        page.script_requests.request_rerun(RerunData())


def test_a_card_saved_while_the_signal_was_cut_has_nothing_pending(monkeypatch):
    at = apparatus()
    open_card(at, "001")
    doctor(at).input("Doctora corregida").run()
    save = app.save_order_batch
    monkeypatch.setattr(app, "save_order_batch", lambda *args, **options: (cut_signal_once(), save(*args, **options))[1])
    button(at, "💾 Guardar este pedido").click().run()
    assert not at.exception and sheet_row(at, "001")["NOMBRE DOCTOR"] == "Doctora corregida"
    assert not at.session_state["order_detail_drafts_apparatus"]["001"]["changes"]


def test_the_last_cell_arrives_after_the_press_and_the_table_returns_to_it(monkeypatch):
    """En el celular la celda se cierra al tocar Guardar: llega en la corrida siguiente."""
    at = apparatus()
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.run()
    draw, scrolled, shown = app.render_grid, [], []

    def last_cell_arrives(grid, options, key):
        edited, order = draw(grid, options, key)
        scrolled.append(options["context"]["scrollToColumn"])
        assert options["context"]["table"].split("|")[1] == key  # Con otra clave empieza limpia.
        shown.append(repr(options))
        if app.st.session_state.get("workbench_save_pressed"):
            edited.loc[edited[app.ID_COLUMN] == "003", "NOMBRE PACIENTE"] = "Última celda"
            edited.attrs["lastColumn"] = "NOMBRE PACIENTE"
        return edited, order

    monkeypatch.setattr(app, "render_grid", last_cell_arrives)
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    button(at, "Guardar cambios").click().run()
    assert not at.exception
    assert sheet_row(at, "001")["NOMBRE DOCTOR"] == "Doctora corregida"
    assert sheet_row(at, "003")["NOMBRE PACIENTE"] == "Última celda"
    assert scrolled[-1] == "NOMBRE PACIENTE" and not any(scrolled[:-1])
    # Si las opciones cambian en la primera edición, el navegador rehace las columnas y cierra la celda abierta.
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Otra doctora")
    at.run()
    assert shown[-1] == shown[-2]


def test_discarding_aligners_keeps_what_was_chosen_in_paused(monkeypatch):
    pending = [1]
    state = {"aligners_snapshot": {"definitions": {}, "table": None}, "aligners_editor_key": "tabla",
             "aligners_paused_editor_key": "pausados", "aligners_paused_editor_baseline": "base"}
    monkeypatch.setattr(align.st, "session_state", state)
    monkeypatch.setattr(align, "archive_change_count", lambda _: pending[0])
    align.discard_active_changes()
    assert state["aligners_paused_editor_key"] == "pausados" and "aligners_snapshot" in state
    assert "aligners_editor_key" not in state and state["aligners_table_revision"] == 1
    pending[0] = 0  # Sin nada elegido ahí, se muestra lo último de la hoja.
    align.discard_active_changes()
    assert "aligners_snapshot" not in state and "aligners_paused_editor_key" not in state


# ---------- Folios repetidos ----------

@pytest.mark.parametrize("prefix,identifier", [("workbench_paused", "002"), ("workbench_sent", "900")])
def test_batch_change_does_not_erase_what_was_chosen_in_the_archives(prefix, identifier):
    at = apparatus()

    def select_both():
        rows = at.session_state["workbench_editor_baseline"].assign(SELECCIONAR=True).to_dict("records")
        at.session_state[at.session_state["workbench_editor_key"]] = {"rows": rows}
        at.run()
        assert not at.exception
        return any(item.key == "apparatus_bulk_apply" for item in at.button)

    assert select_both()
    edit(at, prefix, identifier)
    assert not select_both()


@pytest.mark.parametrize("other", [case("009"), case("009", "PRODUCTO ENVIADO")], ids=["visible", "en Enviados"])
def test_repeated_folio_blocks_only_itself_and_is_named(other):
    at = apparatus(case("009"), other)
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.run()
    assert not at.exception and not at.error
    warning = next(item.value for item in at.warning if "Folio repetido" in item.value)
    assert "009" in warning and "001" not in warning
    assert not button(at, "Guardar cambios").disabled
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    button(at, "Guardar cambios").click().run()
    assert not at.exception
    assert sheet_row(at, "001")["NOMBRE DOCTOR"] == "Doctora corregida"
    assert sheet_row(at, "009")["NOMBRE DOCTOR"] == "Doctora ejemplo"


def test_the_hourly_check_of_titles_never_closes_a_table_with_changes():
    at = apparatus()
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.run()
    at.session_state["google_down"] = True
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.run()
    assert not at.exception and not at.error and not button(at, "Guardar cambios").disabled


def test_repeated_folio_in_paused_does_not_block_the_others():
    at = apparatus(case("009", app.PAUSED_STATUS), case("009", app.PAUSED_STATUS))
    assert not button(at, "Actualizar datos").disabled
    edit(at, "workbench_paused", "002")
    at.run()
    assert any("Folio repetido" in item.value and "009" in item.value for item in at.warning)
    edit(at, "workbench_paused", "002")
    at.button(key="save_paused_workbench").click().run()
    assert not at.exception
    assert sheet_row(at, "002")[app.STATUS_COLUMN] == "ORDEN RECIBIDA"
    assert sheet_row(at, "009")[app.STATUS_COLUMN] == app.PAUSED_STATUS


# ---------- Cambiar de vista, de pestaña o de usuario ----------

def choose_view(at, view):
    at.segmented_control(key=app.LAB_WORKSPACE_STATE_KEY).set_value(view).run()


@pytest.mark.parametrize("prefix,identifier", [("workbench", "001"), ("workbench_paused", "002")])
def test_view_selector_returns_with_a_notice_and_opens_after_saving(prefix, identifier):
    at = apparatus()
    edit(at, prefix, identifier)
    choose_view(at, app.LAB_VIEW_GUIDES)
    assert not at.exception
    assert at.session_state[app.LAB_WORKSPACE_STATE_KEY] == app.LAB_VIEW_APPARATUS
    assert at.query_params["vista"] == ["aparatos"]
    assert "No se cambió de vista" in texts(at) and "vista de guías" not in texts(at)
    # El selector nunca se apaga: después de guardar seguía bloqueado hasta recargar la página.
    assert not at.segmented_control(key=app.LAB_WORKSPACE_STATE_KEY).disabled
    edit(at, prefix, identifier)
    (at.button(key="save_paused_workbench") if prefix == "workbench_paused" else button(at, "Guardar cambios")).click().run()
    assert "No se cambió de vista" not in texts(at)
    choose_view(at, app.LAB_VIEW_GUIDES)
    assert "vista de guías" in texts(at)


ALIGNERS_GRIDS = {
    "vista general": {align.GENERAL_EDITOR_KEY_STATE: "grid", align.GENERAL_EDITOR_BASELINE_STATE: "baseline"},
    "Polanco": {"polanco_aligners_editor_key": "grid", "polanco_aligners_editor_baseline": "baseline"},
    "ficha de AERIS": {"order_detail_drafts_aeris_aligners": {"001": {"baseline": {}, "changes": {"ADEUDO": "1"}}}},
}


@pytest.mark.parametrize("where", ALIGNERS_GRIDS)
def test_aligners_edits_stop_the_view_the_bell_and_the_logout(monkeypatch, where):
    baseline = align.pd.DataFrame([{align.GENERAL_ROW_KEY_COLUMN: "a", align.ID_COLUMN: "001", "ADEUDO": "500"}])
    state = {key: baseline if value == "baseline" else value for key, value in ALIGNERS_GRIDS[where].items()}
    state.update({"grid": {"rows": [{**baseline.iloc[0].to_dict(), "ADEUDO": "250"}]},
                  app.LAB_WORKSPACE_STATE_KEY: app.LAB_VIEW_ALIGNERS})
    query = {"vista": "alineadores"}
    monkeypatch.setattr(app.st, "session_state", state)
    monkeypatch.setattr(app.st, "query_params", query)
    monkeypatch.setattr(app, "get_query_param_value", query.get)
    assert app.workspace_has_pending_edits(app.LAB_VIEW_ALIGNERS)
    assert app.forms_notice_blocker()
    state[app.LAB_WORKSPACE_STATE_KEY] = app.LAB_VIEW_APPARATUS
    app.persist_workspace_view()
    assert state[app.LAB_WORKSPACE_STATE_KEY] == app.LAB_VIEW_ALIGNERS and query["vista"] == "alineadores"


def test_logout_warns_first_and_leaves_nothing_to_the_next_user():
    at = apparatus()
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    next(item for item in at.sidebar.button if "Cerrar sesión" in item.label).click().run()
    assert not at.exception
    assert at.session_state["authenticated_user"] == "Jime"
    assert any(PENDING in item.value for item in at.sidebar.warning)
    at.session_state["workbench_selected_ids"] = ["001"]
    at.session_state["order_detail_choice_apparatus"] = "001"
    at.session_state[TABLES_KEY] = "tablas de Jime"  # Con esta clave el navegador repone lo editado.
    at.session_state["logged_out"] = True
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.button(key="logout_discarding").click().run()
    assert not at.exception
    state = at.session_state.filtered_state
    assert not state.get("authenticated_user")
    assert not {"workbench_selected_ids", "order_detail_choice_apparatus", TABLES_KEY} & set(state)


def test_logout_of_aligners_alone_forgets_its_tables_too(monkeypatch):
    state = {TABLES_KEY: "tablas de Jime"}
    monkeypatch.setattr(align.st, "session_state", state)
    monkeypatch.setattr(align, "clear_persisted_login_url", lambda: None)
    align.logout_user()
    assert TABLES_KEY not in state


def test_the_logout_notice_goes_away_once_nothing_is_pending():
    at = apparatus()
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    next(item for item in at.sidebar.button if "Cerrar sesión" in item.label).click().run()
    # Guardar sólo redibuja la pestaña, no la barra lateral: el aviso se oculta con la barra de pendientes.
    assert "is-pending" in texts(at)
    assert ":not(:has(.is-pending)) .st-key-logout_pending {display: none;}" in texts(at)
    notice, = [item.value for item in at.sidebar.warning if PENDING in item.value]
    assert "No se cerró la sesión porque había cambios" in notice


def test_a_reloaded_page_waits_for_the_previous_save_before_reading(monkeypatch):
    steps, draw = [], app.render_selected_workspace
    monkeypatch.setattr(app, "wait_previous_save", lambda user: steps.append(user))
    monkeypatch.setattr(app, "render_selected_workspace", lambda *args: (steps.append("lee"), draw(*args))[1])
    apparatus()
    assert steps[:2] == ["Jime", "lee"]


def test_logout_without_changes_takes_one_press():
    at = apparatus()
    at.session_state["logged_out"] = True
    next(item for item in at.sidebar.button if "Cerrar sesión" in item.label).click().run()
    assert not at.session_state.filtered_state.get("authenticated_user")


def test_tab_notice_is_above_the_tabs_and_says_where_to_return():
    at = apparatus()
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.session_state["lab_primary_tabs_Jime"] = app.case_search.TAB_LABEL
    at.session_state["workbench_tab_warning"] = "📋 Seguimiento"
    at.run()
    notice = next(item.value for item in at.warning if PENDING in item.value)
    assert "Regresa a 📋 Seguimiento" in notice
    # Dentro de la pestaña empujaría la tabla y el navegador la volvería a montar sin lo editado.
    assert not any(PENDING in item.value for tab in at.tabs for item in tab.warning)


def test_aligners_tab_notice_is_above_the_tabs_and_says_where_to_return():
    at = AppTest.from_string(f'''
import sys
sys.path.insert(0, {str(ROOT)!r})
import alineadores_pg as app
import streamlit as st
from unittest.mock import patch
st.session_state.setdefault("aligners_tab_warning", app.GENERAL_TAB_LABEL)
with patch.multiple(app, render_general_workbench=lambda user: st.write("tabla"), render_board=lambda user: None,
                    render_workbench=lambda user: st.write("tabla"), ensure_times_headers=lambda: None):
    app.render_app_tabs("Jime")
''').run()
    assert not at.exception
    assert f"Regresa a {align.GENERAL_TAB_LABEL}" in at.warning[0].value
    assert not any(tab.warning for tab in at.tabs)


# ---------- Pedido nuevo a medias y fallas de lectura ----------

def test_half_written_order_survives_editing_a_cell():
    at = apparatus()
    at.session_state["apparatus_new_order_expander"] = True
    at.run()
    patient = next(item for item in at.text_input if "NOMBRE PACIENTE" in item.label)
    for typed in (lambda: patient.input("Paciente a medias"),
                  lambda: edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")):
        typed()
        at.session_state["apparatus_new_order_expander"] = True
        at.run()
    assert not at.exception
    assert at.text_input(key=patient.key).value == "Paciente a medias"
    save = next(item for item in at.button if "Guardar nuevo pedido" in item.label)
    assert save.disabled and "antes de crear el pedido" in texts(at)


def test_failed_read_after_a_save_says_what_was_saved_and_retries_in_place():
    at = apparatus()
    del at.session_state["workbench_snapshot"]
    at.session_state["workbench_feedback"] = (["001"], ["003: otro usuario cambió la etapa."])
    at.session_state["google_down"] = True
    at.run()
    assert not at.exception
    assert any("001" in item.value for item in at.success)
    assert any("003" in item.value for item in at.error)
    assert any("No se pudo cargar" in item.value and "Google Sheets" in item.value for item in at.error)
    at.session_state["google_down"] = False
    next(item for item in at.button if "Reintentar" in item.label).click().run()
    assert not at.exception
    assert button(at, "Guardar cambios") and not any("No se pudo cargar" in item.value for item in at.error)


# ---------- La página vuelve con otra sesión ----------

def test_page_is_told_when_it_comes_back_with_another_session(monkeypatch):
    pages = []
    monkeypatch.setattr(app.components, "html", lambda html, height: pages.append(html))
    session = {}
    for state in (session, session, {}, {"lab_page_session": "tv", app.LAB_WORKSPACE_STATE_KEY: app.LAB_VIEW_ALIGNERS,
                                         align.BOARD_SCREEN_KEY: True}):
        monkeypatch.setattr(app.st, "session_state", state)
        app.render_new_session_notice()
    same, again, other, screen = pages
    assert same == again != other
    assert "|| !true)" in other and "|| !false)" in screen


def test_edits_the_browser_brings_back_after_a_restart_lock_the_refresh_at_once():
    at = apparatus()
    key = at.session_state["workbench_editor_key"]
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    returned = at.session_state[key]
    fresh = AppTest.from_string(APPARATUS.format(root=str(ROOT), rows=ROWS), default_timeout=20)
    fresh.query_params["vista"] = "aparatos"
    fresh.session_state[key] = returned
    fresh.run()
    assert not fresh.exception
    assert not button(fresh, "Guardar cambios").disabled
    assert button(fresh, "Actualizar datos").disabled


def test_aligners_edits_the_browser_brings_back_are_counted_at_once():
    at = AppTest.from_string(f'''
import sys
sys.path.insert(0, {str(ROOT)!r})
import alineadores_pg as app
import pandas as pd
import streamlit as st
from unittest.mock import patch

def table(user):
    st.write(f"pendientes: {{app.workspace_pending_edits()}}")
    row = {{app.GENERAL_ROW_KEY_COLUMN: "a", app.ID_COLUMN: "001", "ADEUDO": "500"}}
    st.session_state["grid"] = {{"rows": [{{**row, "ADEUDO": "250"}}]}}
    st.session_state[app.GENERAL_EDITOR_KEY_STATE] = "grid"
    st.session_state[app.GENERAL_EDITOR_BASELINE_STATE] = pd.DataFrame([row])

with patch.multiple(app, render_general_workbench=table):
    app.render_app_tabs("Jime")
''').run()
    assert not at.exception
    assert [item.value for item in at.markdown if "pendientes" in item.value] == ["pendientes: 1"]
