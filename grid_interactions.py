"""Eventos pequeños y selección explícita para las dos mesas de trabajo."""
from functools import lru_cache
from pathlib import Path
import time

import pandas as pd
import streamlit as st
from st_aggrid import JsCode

from save_guard import SAVING_VEIL

MANUAL_STAGE_FIELD = "__manualStageTarget"
# El editor de una línea pega los renglones de un comentario; éste los conserva y,
# si no se le dice otra cosa, corta a 200 caracteres.
LONG_TEXT_EDITOR = {"cellEditor": "agLargeTextCellEditor", "cellEditorPopup": True,
                    "cellEditorParams": {"maxLength": 50_000},
                    "headerTooltip": "Enter termina; Mayús + Enter agrega un renglón."}


@lru_cache(maxsize=1)
def selection_renderer():
    return JsCode((Path(__file__).parent / "ui" / "order_selection.js").read_text())


# Lo fijo no se puede recorrer: en un celular o una laptop tapaba al resto de la tabla.
# Si no quedan 100 px libres, sólo siguen fijos Abrir, el folio y lo que quepa en media tabla.
PIN_WHAT_FITS = JsCode("""function(params) {
    const api = params.api, width = document.documentElement.clientWidth, context = params.context;
    if (!width || params.finished === false) return;
    context.pinned = context.pinned || api.getAllDisplayedColumns().filter(column => column.getPinned() === 'left')
        .map(column => column.getColId());
    const size = id => api.getColumn(id).getActualWidth(), always = ['SELECCIONAR', 'No. Orden', 'Columna 1'];
    const total = context.pinned.reduce((sum, id) => sum + size(id), 0);
    let room = width - total >= 100 ? width : width / 2;
    context.pinned.filter(id => always.includes(id)).forEach(id => { room -= size(id); });
    api.applyColumnState({state: context.pinned.map(id => (
        {colId: id, pinned: always.includes(id) || (room -= size(id)) >= 0 ? 'left' : null}))});
}""")


COLLECT_ROWS = JsCode("""function(params) {
    const event = params.eventData;
    const api = event.api;
    const idColumn = api.getGridOption('context').idColumn;
    const state = api.__orderEvents || (api.__orderEvents = {edits: {}, sequence: 0});
    if (event.type === 'cellValueChanged' && event.colDef.field !== 'SELECCIONAR') {
        // Sólo viaja lo que la persona editó. Con la fila completa, si la sesión se
        // reinicia, los datos viejos de esta pantalla pisarían los que otra persona guardó.
        const id = String(event.data[idColumn]), field = event.colDef.field;
        const edit = state.edits[id] || (state.edits[id] = {[idColumn]: event.data[idColumn]});
        edit[field] = event.data[field] ?? null;
        if (field === 'STATUS') edit.__manualStageTarget = event.data.__manualStageTarget ?? null;
    }
    const selectedIds = [];
    api.forEachNode(node => {
        if (node.data && node.data.SELECCIONAR === true) selectedIds.push(String(node.data[idColumn]));
    });
    const activeId = event.type === 'cellValueChanged' && event.colDef.field === 'SELECCIONAR'
        && event.newValue === true ? String(event.data[idColumn]) : null;
    if (event.type === 'cellValueChanged') state.lastColumn = event.colDef.field;
    return {editedRows: Object.values(state.edits), selectedIds, activeId, lastColumn: state.lastColumn,
        sequence: ++state.sequence,
        columnOrder: api.getColumnState().map(column => column.colId).filter(Boolean)};
}""")


def pressed_with_last_cell(pressed, key, rerun):
    """En el celular la última celda escrita llega justo después de pulsar Guardar: se guarda en la
    corrida siguiente, que ya la trae."""
    # Con hora: si esa corrida no llegara, un toque viejo no debe guardar más tarde por su cuenta.
    before = time.monotonic() - st.session_state.pop(key, float("-inf")) < 30
    if pressed:
        st.session_state[key] = time.monotonic()
        st.markdown(SAVING_VEIL, unsafe_allow_html=True)
        rerun()
    return before


def response_frame(grid, response, id_column):
    """Reconstruye por ID; marcar una casilla no transfiere toda la tabla."""
    returned_rows = response.get("rows") if response.get("rows") is not None else response.get("editedRows") or []
    manual_targets = {str(row[id_column]): row[MANUAL_STAGE_FIELD] for row in returned_rows
                      if row.get(id_column) is not None and row.get(MANUAL_STAGE_FIELD)}
    if response.get("rows") is not None:  # Eventos de sesiones anteriores.
        edited = pd.DataFrame(response["rows"]).reindex(columns=grid.columns)
        edited.attrs["manualStageTargets"] = manual_targets
        return edited
    edited = grid.copy()
    for row in response.get("editedRows") or []:
        matches = edited[id_column].astype(str).eq(str(row.get(id_column, "")))
        if not matches.any():
            # Conserva anomalías para que la validación de identidad las rechace.
            edited = pd.concat([edited, pd.DataFrame([row])], ignore_index=True)
        else:
            for column in grid.columns.intersection(row):
                edited.loc[matches, column] = row[column]
    if response.get("selectedIds") is not None and "SELECCIONAR" in edited:
        edited["SELECCIONAR"] = edited[id_column].astype(str).isin(response["selectedIds"])
    edited.attrs["activeId"] = response.get("activeId")
    edited.attrs["lastColumn"] = response.get("lastColumn")
    edited.attrs["manualStageTargets"] = manual_targets
    return edited.reindex(columns=grid.columns)


def configure_selection(options, grid, id_column):
    options["context"]["idColumn"] = id_column
    if id_column in grid and not grid[id_column].duplicated().any():
        options["getRowId"] = JsCode("function(p) { return String(p.data[p.context.idColumn]); }")
    # Los cuadros (comentarios, fecha, aparato, listas) flotan sobre la tabla: al tocar fuera
    # de ella, como en Guardar cambios, seguían abiertos y lo elegido no contaba como cambio.
    options["onCellEditingStarted"] = JsCode("""function(params) {
        const cell = {rowNodes: [params.node], columns: [params.column]};
        const leave = event => {
            const editor = params.api.getCellEditorInstances(cell)[0];
            if (!editor) window.removeEventListener('blur', leave);
            // El foco no pasó a la página: lo tomó el calendario del celular u otra aplicación y sigue abierto.
            // Se mira dos veces porque algunos navegadores avisan antes de mover el foco.
            else if (window.parent.document.activeElement === window.frameElement) event && setTimeout(leave, 0);
            else if (String(editor.getValue() ?? '') !== String(params.value ?? '')) params.api.stopEditing();
        };
        window.addEventListener('blur', leave);
    }""")
    options["rowClassRules"] = {"lab-row-open": JsCode("function(p) { return p.data && p.data.SELECCIONAR === true; }")}
    for column in options["columnDefs"]:
        if column["field"] == "SELECCIONAR":
            column.update(editable=False, cellRenderer=selection_renderer(),
                          cellRendererParams={"suppressMouseEventHandling": JsCode("function() { return true; }")})
            column.pop("cellEditor", None)
    return options
