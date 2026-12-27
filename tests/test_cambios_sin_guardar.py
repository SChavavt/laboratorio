"""Lo que falta guardar nunca se pierde en silencio: tablas, pestañas, vistas, campana y sesión."""
import sys
from copy import deepcopy
from pathlib import Path

import pytest
from streamlit.proto.WidgetStates_pb2 import WidgetStates
from streamlit.runtime.scriptrunner import get_script_run_ctx
from streamlit.runtime.scriptrunner_utils.script_requests import RerunData
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import alineadores_pg as align
import lab_pg as app
from grid_interactions import (ASK_BEFORE_LEAVING, BEFORE_FIELD, TABLES_KEY, configure_selection, nothing_left,
                               table_context)
from test_dropdown_fields import COLLECT_AND_RESTORE, MOUNT, javascript, run_js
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
    read_tiempos_values=lambda **_: [],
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


def left_in_page(at, tables):
    """Tablas que la página sigue recordando después de sus guiones; ``tables`` es clave: sesión."""
    scripts = [frame.proto.srcdoc.split("<script>")[1].split("</script>")[0] for frame in at.get("iframe")
               if "labTables" in frame.proto.srcdoc]
    return run_js('''
window.parent = {document: {}, labTables: Object.fromEntries(
    Object.entries(data.tables).map(([table, session]) => [table.replace(/_[^_]*$/, ''), {table, session}]))};
data.scripts.forEach(code => eval(code));
console.log(JSON.stringify(Object.values(window.parent.labTables).map(item => item.table)));
''', tables=tables, scripts=scripts)


def browser_asks_for(at, *names):
    """Cada nombre está en ASK_BEFORE_LEAVING y en una clave que la página dibuja.

    Si uno cambia sólo de un lado, el navegador deja de preguntar sin que nada falle.
    """
    nodes, keys = [at.main], []
    while nodes:
        node = nodes.pop()
        nodes += getattr(node, "children", {}).values()
        keys.append(str(getattr(getattr(node, "proto", None), "id", "")).split("-", 2)[-1])
    for name in names:
        prefix = "" if name.startswith("_") else "st-key-"  # Así pone Streamlit la clave en la clase.
        assert f'[class*="{prefix}{name}"]' in ASK_BEFORE_LEAVING, name
        assert any(key.startswith(name) if prefix else name in key for key in keys), name
    return True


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


def test_paused_stays_open_after_reactivating_and_after_a_restart():
    """Su estado inicial cambiaba: tras un reinicio volvía cerrada y escondía la etapa elegida."""
    at = apparatus(case("004", app.PAUSED_STATUS))
    paused = lambda: next(item for item in at.expander if "Confección en pausa" in item.label)
    number = paused().proto.id
    at.session_state["workbench_paused_expanded"] = False
    at.run()
    assert paused().proto.id == number  # Con otro número la página no la reconoce y la deja cerrada.
    at.session_state["workbench_paused_expanded"] = True
    at.run()
    edit(at, "workbench_paused", "002")
    at.run()
    edit(at, "workbench_paused", "002")
    at.button(key="save_paused_workbench").click().run()
    assert not at.exception and "1 pedido(s)" in paused().label
    assert paused().proto.expanded and at.button(key="save_paused_workbench")


def test_a_filter_released_while_its_section_was_closed_is_shown_when_it_opens_again():
    """Tras reactivar, la búsqueda de Enviados salía vacía y la lista seguía filtrada: «0 de 727»."""
    at = AppTest.from_string(f'''
import sys
sys.path.insert(0, {str(ROOT)!r})
import streamlit as st
from grid_interactions import held
locked = st.session_state.get("pending", False)
if not st.session_state.get("closed"):
    st.text_input("Buscar pedido", key=held("search", locked), disabled=locked)
    if st.button("Guardar etapas"):
        st.session_state.update(pending=False, closed=True)
        st.rerun()
''').run()
    at.text_input[0].set_value("900").run()
    at.session_state["pending"] = True
    at.run()
    at.button[0].click().run()
    assert not at.text_input
    at.session_state["closed"] = False
    at.run()
    assert not at.exception
    assert at.text_input[0].proto.set_value and at.text_input[0].proto.value == "900"
    at.run()
    assert not at.text_input[0].proto.set_value  # Sólo una vez: después manda lo que se escriba.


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
        assert options["context"]["table"] == key  # Con otra clave empieza limpia.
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
    at.session_state["logged_out"] = True
    at.session_state["workbench_sent_save_errors"] = ["900 no se guardó"]
    edit(at, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    at.button(key="logout_discarding").click().run()
    assert not at.exception
    state = at.session_state.filtered_state
    assert not state.get("authenticated_user")
    assert "workbench_selected_ids" not in state and "order_detail_choice_apparatus" not in state
    assert "workbench_sent_save_errors" not in state


@pytest.mark.parametrize("table, identifier, chosen", [
    ("workbench", "004", {"search": "00", "filter_APARATO": ["MSE"], "filter_STATUS": ["REVISIÓN DE ARCHIVOS"],
                          "filter_VENDEDOR": ["Vendedora"], "filter_PAGO": ["SIN PAGO"], "hide_automatic": True,
                          "owner": 1, "order": app.ORDER_MODES[1]}),
    ("workbench_sent", "900", {"search": "00", "apparatus": ["MSE"]})])
def test_filters_that_arrive_with_the_edits_of_a_new_session_are_kept(table, identifier, chosen):
    """Se bloquean en esa misma corrida: Streamlit los vaciaba, la tabla era otra y lo capturado se perdía."""
    def filters(at):
        every = {item.key: item for item in [*at.text_input, *at.multiselect, *at.selectbox, *at.checkbox]}
        return [every[f"{table}_{name}"] for name in chosen]

    before, at = (apparatus(case("004", VENDEDOR="Vendedora")) for _ in range(2))
    for one in (before, at):
        for item, value in zip(filters(one), chosen.values()):
            item.set_value(item.options[value] if value == 1 and value is not True else value)
    expected = [item.value for item in filters(before)]
    before.run()
    edit(before, table, identifier)
    key = before.session_state[f"{table}_editor_key"]
    at.session_state[key] = before.session_state[key]
    at.run()
    assert not at.exception and [item.value for item in filters(at)] == expected
    assert at.session_state[f"{table}_editor_key"] == key and all(item.disabled for item in filters(at))


def test_what_someone_else_changed_during_a_reconnection_is_told_and_not_replaced():
    at = apparatus()
    theirs = sheet_row(at, "001")["NOMBRE DOCTOR"]
    at.session_state[at.session_state["workbench_editor_key"]] = {"born": "la sesión anterior", "editedRows": [
        {app.ID_COLUMN: "001", "NOMBRE DOCTOR": "Mía", BEFORE_FIELD: {"NOMBRE DOCTOR": "Como estaba"}},
        {app.ID_COLUMN: "003", "NOMBRE DOCTOR": "Mía", BEFORE_FIELD: {"NOMBRE DOCTOR": theirs}}]}
    state = at.session_state[at.session_state["workbench_editor_key"]]
    at.run()
    notice, = [item.value for item in at.warning if "no se guardará" in item.value]
    assert "001** · NOMBRE DOCTOR: capturaste «Mía»" in notice and "003" not in notice
    at.session_state[at.session_state["workbench_editor_key"]] = state
    button(at, "Guardar cambios").click().run()
    assert not at.exception
    assert [sheet_row(at, identifier)["NOMBRE DOCTOR"] for identifier in ("001", "003")] == [theirs, "Mía"]


def test_the_owner_chosen_by_hand_comes_back_with_the_edits_of_a_new_session():
    """Vero ve sus pedidos de entrada: al reiniciarse la app volvía a VERO y se perdía lo editado en otros."""
    def vero():
        rows = [*ROWS, case("004", "LISTO P/EMPAQUETADO")]
        at = AppTest.from_string(APPARATUS.format(root=str(ROOT), rows=rows), default_timeout=20)
        at.query_params["vista"] = "aparatos"
        at.session_state["authenticated_user"] = at.session_state["current_user"] = "Vero"
        return at

    before, fresh = vero(), vero()
    before.run()
    owner = before.selectbox(key="workbench_owner")
    assert owner.value == "VERO"
    owner.set_value("Todos").run()
    edit(before, "workbench", "001", "NOMBRE DOCTOR", "Doctora corregida")
    key = before.session_state["workbench_editor_key"]
    fresh.session_state[key] = before.session_state[key]
    fresh._run(before._tree.get_widget_states())  # Como el navegador al volver con otra sesión.
    assert not fresh.exception and fresh.selectbox(key="workbench_owner").value == "Todos"
    assert not button(fresh, "Guardar cambios").disabled


@pytest.mark.parametrize("table, identifier, search", [
    ("workbench", "004", "workbench_search"), ("workbench_sent", "900", "workbench_sent_search"),
    ("workbench_paused", "002", None)])
def test_the_page_forgets_a_saved_table_that_was_left_without_orders(table, identifier, search):
    """Otra sesión la tomaba como pendiente: una reactivación ya guardada volvía a ofrecerse."""
    at = apparatus(case("004", "EMPACADO/LISTO P/ENVÍO"))
    if search:
        at.text_input(key=search).set_value(identifier).run()
    saved, other = at.session_state[f"{table}_editor_key"], "otra_mesa_1"
    assert left_in_page(at, {saved: "s1", other: "s1"}) == [saved, other]
    before = sheet_row(at, identifier)[app.STATUS_COLUMN]
    edit(at, table, identifier, value="PRODUCTO ENVIADO" if table == "workbench" else "ORDEN RECIBIDA")
    state = at.session_state[saved]
    at.run()
    at.session_state[saved] = state
    {"workbench": lambda: button(at, "Guardar cambios"), "workbench_sent": lambda: button(at, "Guardar etapas"),
     "workbench_paused": lambda: at.button(key="save_paused_workbench")}[table]().click().run()
    assert not at.exception and sheet_row(at, identifier)[app.STATUS_COLUMN] != before
    assert left_in_page(at, {saved: "s1", other: "s1"}) == [other]


def test_a_section_whose_title_changed_does_not_break_the_other_tabs():
    """«Confección en pausa · 2» pasó a «· 1» al reactivar: el navegador sigue mandando la de antes y cada búsqueda fallaba."""
    at = AppTest.from_string(f"""
import sys
sys.path.insert(0, {str(ROOT)!r})
import streamlit as st
from grid_interactions import forget_saved_tables
if paused := st.session_state["paused"]:
    st.expander(f"Confección en pausa · {{paused}}", key="seccion", on_change="rerun")
forget_saved_tables()
""")
    browser = WidgetStates()
    for paused in (2, 1, 0, 0):
        at.session_state["paused"] = paused
        at._run(browser)
        assert not at.exception
        if paused == 2:
            browser.widgets.add(id=at.get("expander")[0].proto.id, bool_value=True)


def test_the_page_forgets_the_tables_of_whoever_was_there_before_a_password_login():
    """Se conservaba la de cada pestaña que la persona nueva no abría, y al reiniciarse la app aparecía como suya."""
    at = apparatus()
    tables = {"polanco_mesa_1": "de Jime", "mesa_1": "de Lesly"}
    assert left_in_page(at, tables) == list(tables)
    at.session_state[TABLES_KEY] = {"session": "de Lesly", "first": None}
    at.query_params["vista"] = "guias"  # También si entra a una vista sin tablas.
    at.session_state[app.LAB_WORKSPACE_STATE_KEY] = app.LAB_VIEW_GUIDES
    at.run()
    assert "vista de guías" in texts(at) and left_in_page(at, tables) == ["mesa_1"]


@pytest.mark.parametrize("module", [app, align])
def test_only_who_comes_back_by_the_link_recovers_the_edits_of_the_page(monkeypatch, module):
    monkeypatch.setattr(module.st, "session_state", {})
    monkeypatch.setattr(module, "persist_login_in_url", lambda _: None)
    module.set_authenticated_user("Jime", remember_in_url=False)
    assert table_context("mesa_1")["first"] and table_context("mesa_1")["first"]
    assert not table_context("mesa_2")["first"]  # Guardar o descartar cambia la clave.
    session = table_context("mesa_1")["session"]
    module.set_authenticated_user("Jime")  # Con contraseña: aquí pudo estar otra persona.
    assert not table_context("mesa_1")["first"] and table_context("mesa_1")["session"] != session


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


def test_the_browser_asks_before_reloading_only_if_something_would_be_lost(monkeypatch):
    """Recargar con cambios sin guardar los borraba sin decir nada; preguntar de más cansa y se deja de leer."""
    pages = []
    monkeypatch.setattr(app.components, "html", lambda html, height: pages.append(html))
    monkeypatch.setattr(app.st, "session_state", {})
    app.render_new_session_notice()
    first = app.pd.DataFrame()
    first.attrs["sequence"] = 1
    options = configure_selection({"context": {}, "columnDefs": []}, first, "id", "mesa_1")
    opened = f"({javascript(options['onCellEditingStarted'])})"
    assert run_js('''
const page = window.parent, listeners = {beforeunload: [], focusin: []}, asked = {}, fields = [];
const listen = (name, callback) => { (listeners[name] ||= []).push(callback); };
const write = (field, value) => { listeners.focusin.forEach(notify => notify({target: field})); field.value = value; };
const document = page.document = {pending: false, read: '', addEventListener: listen, createElement: () => ({remove() {}}),
    querySelector(names) { return (names.includes('stFileChip') ? this.file : this.pending) ? {} : null; }, querySelectorAll: () => fields,
    getElementsByClassName(name) { return this.read.includes(`"${name}"`) ? [{}] : []; },
    head: {appendChild(script) { new Function('window', 'document', script.textContent)(page, document); return script; }}};
page.addEventListener = listen;
window.frameElement = {isConnected: true, contentWindow: window};
const leave = name => { let stopped = false;
    listeners.beforeunload.forEach(ask => ask({preventDefault() { stopped = true; }})); asked[name] = stopped; };
[1, 2].forEach(() => eval(data.script));  // Cada corrida de la página lo manda otra vez.
''' + MOUNT + '''
leave('nada');
let table = mount('a');
table.edit(0, 'notes', 'Nota'); leave('celda editada');
table.edit(0, 'notes', 'Antes'); leave('celda como estaba');
table.edit(0, 'notes', 'Nota'); mount('b'); leave('guardada o descartada');
mount('b').edit(1, 'notes', 'Nota'); mount('b'); leave('volvió la señal');
const back = mount('k0', 's2', true); leave('la app se reinició');
back.edit(1, 'notes', 'Antes'); leave('la app se reinició y la celda volvió a como estaba');
for (const [name, was, now] of [['un número', 1500, 1600], ['un cero', '', 0], ['un falso', true, false], ['vacía', 'Nota', null],
                                ['una fecha', null, '29/12/2026']]) {
    const old = mount('antes de ' + name, 's2'); old.rows[0].notes = was; old.edit(0, 'notes', now);
    const again = mount(name, 's3', true); leave(name);
    again.edit(0, 'notes', was === null ? '' : was); leave(name + ', como estaba'); mount('otra', 's2');
}
table = mount('repetido');
table.edit(1, 'notes', 'Nota'); leave('la app aún no lee la edición');
document.read = data.read; leave('la app la leyó y no le falta nada');
table.edit(0, 'notes', 'Nota'); leave('se escribió algo más');
mount('b').edit(1, 'notes', 'Nota');
window.frameElement.isConnected = false; leave('otra vista');
let typed = 'Nota';  // La tabla de verdad define labTyping al abrir una celda.
window.addEventListener = () => {};
eval(data.opened)({value: 'Antes', api: {getCellEditorInstances: () => [{getValue: () => typed}]}});
leave('otra vista, celda abierta');
window.frameElement.isConnected = true; mount('c'); leave('celda abierta');
typed = 'Antes'; leave('celda sin tocar');
document.pending = true; leave('la app cuenta cambios');
document.pending = false; leave('la app ya no cuenta');
document.file = true; leave('archivo elegido');
document.file = false; leave('archivo guardado o quitado');
const field = (value, ...inside) => ({value, closest: selector => inside.find(name => selector.includes(name)) || null});
const guide = ['primary_tabs_', 'stForm'], order = field(''), card = field('Doctora');
fields.push(order, card); leave('alta y ficha abiertas');
write(order, 'Paciente'); leave('alta escrita');
write(order, ' '); leave('alta borrada');
write(card, 'Doctora Uno'); leave('ficha a medio escribir');
fields.length = 0; leave('se guardó: los campos son otros');
const name = field('', ...guide), country = field('México', 'guides_pais_', ...guide);
fields.push(name, country); leave('guía sin tocar');
name.value = 'Dra. Hoja'; leave('la app llenó la guía');
write(name, name.value); leave('la app llenó la guía y se pasó por el campo');
name.value = ''; leave('guía vacía otra vez');
console.log(JSON.stringify({asked, once: listeners.beforeunload.length === 1}));
''', script=pages[0].split("<script>")[1].split("</script>")[0], read=nothing_left("repetido", first, []), opened=opened, codes=[javascript(code) for code in COLLECT_AND_RESTORE]) == {
        "once": True, "asked": {
            "nada": False, "celda editada": True, "celda como estaba": False, "guardada o descartada": False,
            "volvió la señal": True, "la app se reinició": True, "la app se reinició y la celda volvió a como estaba": False,
            **{name + end: not end for name in ("un número", "un cero", "un falso", "vacía", "una fecha")
               for end in ("", ", como estaba")},
            "la app aún no lee la edición": True, "la app la leyó y no le falta nada": False, "se escribió algo más": True,
            "otra vista": False, "otra vista, celda abierta": False, "celda abierta": True,
            "celda sin tocar": False, "la app cuenta cambios": True, "la app ya no cuenta": False,
            "archivo elegido": True, "archivo guardado o quitado": False,
            "alta y ficha abiertas": False, "alta escrita": True, "alta borrada": False,
            "ficha a medio escribir": True, "se guardó: los campos son otros": False,
            "guía sin tocar": False, "la app llenó la guía": True, "la app llenó la guía y se pasó por el campo": True,
            "guía vacía otra vez": False}}


def test_the_browser_question_knows_the_names_the_apparatus_page_draws():
    at = apparatus()
    open_card(at, "001")
    doctor(at).input("Doctora corregida").run()
    assert not at.exception and "is-pending" in texts(at) and "querySelector('.is-pending')" in ASK_BEFORE_LEAVING
    new_order = next(item for item in at.expander if "Nuevo pedido" in item.label).proto.id
    assert browser_asks_for(at, "order_field_", "_new_", "_expander") and "_new_" in new_order and "_expander" in new_order


def test_the_browser_question_knows_the_payment_the_planning_files_and_the_comment_of_vero():
    at = apparatus(case("005", "PAGO CONFECCIÓN"), case("006", "EN PLANEACIÓN"), case("007", "ARENADO (EN CONFECCIÓN)"))
    for identifier, panel, names in [("005", "detail_payment_", ["pago_link_", "pago_comprobante_"]),
                                     ("006", "detail_files_", ["detail_files_"])]:
        at.session_state[panel + identifier] = True
        open_card(at, identifier)
        assert not at.exception and browser_asks_for(at, *names)
    at.session_state["authenticated_user"] = at.session_state["current_user"] = "Vero"
    at.session_state["lab_primary_tabs_Vero"] = app.APP_TAB_OPTIONS["vero"]
    at.run()
    assert not at.exception and browser_asks_for(at, "vero_comment_")


@pytest.mark.parametrize("identifier, value, before, left", [
    ("001", "Dra. Hoja", "Antes", False),  # La app se reinició cuando ya estaba en la hoja.
    ("009", "Dra. Nueva", "Dra. Hoja", False),  # Folio repetido: no se guarda.
    ("001", "Dra. Nueva", "Dra. Hoja", True),
    ("001", "Dra. Nueva", "Antes", True),  # Otra persona la cambió: no se guarda, pero hay que capturarla otra vez.
])
def test_the_page_is_told_when_nothing_it_remembers_is_left_to_save(identifier, value, before, left):
    at = apparatus(*({**case(folio), "NOMBRE DOCTOR": "Dra. Hoja"} for folio in ("009", "009")))
    at.session_state["rows"][0]["NOMBRE DOCTOR"] = "Dra. Hoja"
    button(at, "Actualizar datos").click().run()
    key = at.session_state["workbench_editor_key"]
    at.session_state[key] = {"born": "otra sesión", "sequence": 3, "editedRows": [
        {app.ID_COLUMN: identifier, "NOMBRE DOCTOR": value, BEFORE_FIELD: {"NOMBRE DOCTOR": before}}]}
    at.run()
    assert not at.exception and key == at.session_state["workbench_editor_key"]
    assert (f'class="{key}-3"' in texts(at)) is not left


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
