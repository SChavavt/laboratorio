"""Lo que falta guardar nunca se pierde en silencio: tablas, pestañas, vistas, campana y sesión."""
import sys
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import alineadores_pg as align
import lab_pg as app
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


def read(name):
    if st.session_state.get("google_down"):
        raise ConnectionError("HTTPSConnectionPool(host='sheets.googleapis.com')")
    return pd.DataFrame(st.session_state["rows"]) if name == app.SHEET_ESTATUS else pd.DataFrame()


with patch.multiple(
    app,
    get_user_passwords=lambda: {{"Jime": "demo"}},
    ensure_tiempos_headers=lambda: None,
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
    assert "Guarda o descarta primero los cambios de la tabla principal" in texts(at)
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
