"""Eventos pequeños y selección explícita para las dos mesas de trabajo."""
from functools import lru_cache
from pathlib import Path
from uuid import uuid4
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


# Lo editado sólo vive en el navegador, y éste puede volver a montar la tabla (un corte de señal,
# otra vista). La página lo recuerda por tabla; guardar o descartar crea otra, que empieza limpia.
# Si la app se reinicia, la tabla que sigue en pantalla cambia de nombre pero conserva lo suyo.
TABLE_MEMORY = """(api => {
    const tables = window.parent.labTables || (window.parent.labTables = {}), {table} = api.getGridOption('context');
    return tables[table] = api.__orderEvents = api.__orderEvents || tables[table] || {edits: {}, sequence: 0};
})"""
TABLES_KEY = "lab_tables"  # Al cerrar sesión se olvida: quien entre después no hereda lo editado.

RESTORE_EDITS = JsCode("""function(params) {
    const edits = Object.assign({}, TABLE_MEMORY(params.api).edits), idColumn = params.context.idColumn, rows = [];
    params.api.forEachNode(node => { if (node.data && edits[String(node.data[idColumn])]) rows.push(node); });
    rows.forEach(node => {
        const {__manualStageTarget: target, ...cells} = edits[String(node.data[idColumn])];
        if (target) node.data.__manualStageTarget = target;
        Object.keys(cells).forEach(field => { if (field !== idColumn) node.setDataValue(field, cells[field]); });
    });
}""".replace("TABLE_MEMORY", TABLE_MEMORY))

# Guardar vuelve a crear la tabla: regresa, una sola vez, a la fila y la columna que se estaban
# capturando. Se intenta dos veces por si las filas aún no están dibujadas.
SCROLL_BACK = """(params => {
    const {scrollToId: id, scrollToColumn: column, idColumn} = params.context, table = TABLE_MEMORY(params.api);
    if (table.scrolled || !(id || column)) return;
    setTimeout(() => { table.scrolled = true; }, 400);
    [0, 250].forEach(wait => setTimeout(() => {
        let row = null;
        params.api.forEachNode(node => { if (!row && node.data && String(node.data[idColumn]) === id) row = node; });
        if (row) params.api.ensureIndexVisible(row.rowIndex, 'middle');
        if (column) params.api.ensureColumnVisible(column, 'middle');
    }, wait));
})""".replace("TABLE_MEMORY", TABLE_MEMORY)


COLLECT_ROWS = JsCode("""function(params) {
    const event = params.eventData;
    const api = event.api;
    const idColumn = api.getGridOption('context').idColumn;
    const state = TABLE_MEMORY(api);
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
}""".replace("TABLE_MEMORY", TABLE_MEMORY))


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


def configure_selection(options, grid, id_column, key=""):
    table = f"{st.session_state.setdefault(TABLES_KEY, uuid4().hex)}|{key}"
    options["context"].update(idColumn=id_column, table=table)
    options["onFirstDataRendered"] = RESTORE_EDITS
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
