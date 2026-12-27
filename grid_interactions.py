"""Eventos pequeños y selección explícita para las dos mesas de trabajo."""
from functools import lru_cache
from pathlib import Path
from uuid import uuid4
import json
import re
import time

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
from st_aggrid import JsCode

from save_guard import SAVING_VEIL

MANUAL_STAGE_FIELD = "__manualStageTarget"
BEFORE_FIELD = "__before"  # Lo que decía cada celda cuando la persona la editó.
RESTORED_EVENT = "labRestored"  # Lo editado volvió y falta un pedido: Python debe saberlo aunque nada cambie.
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


# Lo editado sólo vive en el navegador, y éste puede volver a montar la tabla (un corte de señal, otra
# vista). La página recuerda la última tabla de cada tipo: se repone si es la misma, o si la sesión es
# nueva (la app se reinició o pasó un rato sin señal) y ésta es su primera tabla; guardar o descartar crea
# otra, que empieza limpia.
TABLE_MEMORY = """(api => {
    const tables = window.parent.labTables || (window.parent.labTables = {});
    const {kind, table, session, first} = api.getGridOption('context'), last = tables[kind];
    const same = last && (last.session === session ? last.table === table : first);
    const state = api.__orderEvents || (same ? last : {edits: {}, sequence: 0, born: session});
    return tables[kind] = api.__orderEvents = Object.assign(state, {table, session, frame: window.frameElement});
})"""
TABLES_KEY = "lab_tables"

# El navegador pregunta antes de recargar o cerrar la página, sólo si algo se perdería: lo que la app ya
# marca «con cambios» (tablas y fichas), lo editado en una tabla a la vista (sin señal no llega al servidor)
# y lo escrito en las altas, que el servidor no conoce hasta guardarlas, o en una ficha que no ha contestado.
# Del pago sólo cuentan el link y el archivo: la lista del estado se queda igual después de guardar.
# Corre en la página y una sola vez: lo que crea un iframe deja de responder cuando Streamlit lo quita.
ASK_BEFORE_LEAVING = """(() => {
    if (window.labUnsaved) return;
    const guide = '[class*="st-key-guides_primary_tabs_"] [data-testid="stForm"]';
    const fields = ':is([class*="st-key-order_field_"], [class*="st-key-shipment_"], [class*="_new_"][class*="_expander"], '
        + '[class*="st-key-pago_link_"], [class*="st-key-detail_files_"], [class*="st-key-vero_comment_"], '
        + '[class*="st-key-guides_quick_fill_"], ' + guide + ') :is(input, textarea)';
    const files = ':is([class*="st-key-pago_comprobante_"], [class*="st-key-detail_files_"]) [data-testid="stFileChip"]';
    const before = new WeakMap(), text = field => String(field.value ?? '').trim();
    // Solicitar guía empieza vacía, menos lo que la app da puesto, y la app puede llenarla sin que nadie toque sus campos.
    const given = ':is([class*="st-key-guides_vendedor_"], [class*="st-key-guides_fecha_"], [class*="st-key-guides_pais_"])';
    const start = field => field.closest(guide) && !field.closest(given) ? '' : before.get(field) ?? text(field);
    // Lo que volvió de otra sesión se queda en edits aunque la celda ya diga otra vez lo de antes.
    const differs = edit => Object.entries(edit.__before).some(([cell, was]) => String(edit[cell] ?? '') !== String(was ?? ''));
    document.addEventListener('focusin', ({target}) => before.has(target) || before.set(target, text(target)));
    window.labUnsaved = () => !!document.querySelector('.is-pending')
        || Object.values(window.labTables || {}).some(({frame, edits, table, sequence}) => !!frame && frame.isConnected
            && (Object.values(edits).some(differs) && !document.getElementsByClassName(`${table}-${sequence}`).length
                || !!frame.contentWindow.labTyping && frame.contentWindow.labTyping()))
        || !!document.querySelector(files) || [...document.querySelectorAll(fields)].some(field => start(field) !== text(field));
    window.addEventListener('beforeunload', event => {
        if (window.labUnsaved()) { event.preventDefault(); event.returnValue = true; }
    });
})();"""


def nothing_left(key, edited, changes):
    """Marca para ASK_BEFORE_LEAVING: la app ya leyó la tabla hasta aquí y no queda nada por guardar.

    El navegador aún recuerda la edición si ya estaba en la hoja (la app se reinició a medio guardar)
    o si nunca se guarda (folio repetido).
    """
    if changes or edited.attrs.get("lost"):
        return ""
    return f'<span class="{key}-{edited.attrs.get("sequence")}"></span>'


def forget_tables():
    """Quien entra con contraseña no hereda lo que alguien dejó sin guardar en esta página."""
    st.session_state[TABLES_KEY] = {"session": uuid4().hex, "first": None}


def password_session():
    """Sesión de quien entró con contraseña: la página debe olvidar las tablas de cualquier otra."""
    tables = st.session_state.get(TABLES_KEY) or {"first": {}}
    return tables["session"] if tables["first"] is None else ""


def forget_saved_tables():
    """La página olvida las tablas que se guardaron o descartaron y no se volvieron a dibujar.

    Si ya no quedan pedidos que mostrar no hay tabla nueva que tome su lugar, y en otra
    sesión lo ya guardado volvería como pendiente.
    """
    drawn = (st.session_state.get(TABLES_KEY) or {}).get("drawn", {}).values()
    # Sólo esas claves: Streamlit puede nombrar una sección que ya no se dibuja y no tener su valor (KeyError).
    current = {st.session_state[key] for key in st.session_state if str(key).endswith("_editor_key")}
    if saved := [key for key in drawn if key not in current]:
        components.html("""<script>
            const tables = window.parent.labTables || {}, saved = SAVED;
            Object.keys(tables).forEach(kind => { if (saved.includes(tables[kind].table)) delete tables[kind]; });
        </script>""".replace("SAVED", json.dumps(saved)), height=0)


def held(key, locked):
    """Clave de un filtro que se bloquea con cambios pendientes, sin perder lo elegido.

    En una sesión nueva el filtro y la tabla editada llegan juntos: Streamlit descarta el valor
    de un control que se bloquea antes del siguiente clic, y al quitarse el filtro cambiaba la tabla.
    Se manda una vez más ya sin bloqueo: si la sección se cierra al guardar, al reabrirla el
    navegador dibujaba el filtro vacío y aquí seguía puesto.
    """
    released = st.session_state.pop(f"{key}_held", False)
    if locked:
        st.session_state[f"{key}_held"] = True
    if (locked or released) and key in st.session_state:
        st.session_state[key] = st.session_state[key]
    return key


def table_context(key):
    """Nombre de la tabla para TABLE_MEMORY; su tipo es la clave sin la firma de filtros y revisión."""
    tables = st.session_state.setdefault(TABLES_KEY, {"session": uuid4().hex, "first": {}})
    kind = key.rpartition("_")[0]
    first = tables["first"] is not None and tables["first"].setdefault(kind, key) == key
    tables.setdefault("drawn", {})[kind] = key
    return {"kind": kind, "table": key, "session": tables["session"], "first": first}


RESTORE_EDITS = JsCode("""function(params) {
    const state = TABLE_MEMORY(params.api), edits = Object.assign({}, state.edits);
    const idColumn = params.context.idColumn, rows = [];
    params.api.forEachNode(node => { if (node.data && edits[String(node.data[idColumn])]) rows.push(node); });
    rows.forEach(node => {
        const {__manualStageTarget: target, __before, ...cells} = edits[String(node.data[idColumn])];
        if (target) node.data.__manualStageTarget = target;
        Object.keys(cells).forEach(field => { if (field !== idColumn) node.setDataValue(field, cells[field]); });
    });
    if (state.born !== state.session && rows.length < Object.keys(edits).length) {
        params.api.dispatchEvent({type: 'RESTORED_EVENT', api: params.api});
    }
}""".replace("TABLE_MEMORY", TABLE_MEMORY).replace("RESTORED_EVENT", RESTORED_EVENT))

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
        const edit = state.edits[id] || (state.edits[id] = {[idColumn]: event.data[idColumn], __before: {}});
        const made = state.made || (state.made = {}), cell = JSON.stringify([id, field]);
        if (!(field in edit.__before)) {
            edit.__before[field] = event.oldValue ?? null;
            made[cell] = state.session;
        }
        edit[field] = event.data[field] ?? null;
        if (field === 'STATUS') edit.__manualStageTarget = event.data.__manualStageTarget ?? null;
        // Regresó a como estaba: no es un cambio, ni debe pisar lo que otra persona guarde después.
        // Lo que viene de otra sesión sí viaja: la hoja pudo cambiar y hay que decirlo.
        if ([state.born, made[cell]].includes(state.session) && String(edit[field] ?? '') === String(edit.__before[field] ?? '')) {
            delete edit[field]; delete edit.__before[field];
            if (field === 'STATUS') delete edit.__manualStageTarget;
            if (!Object.keys(edit.__before).length) delete state.edits[id];
        }
    }
    const selectedIds = [];
    api.forEachNode(node => {
        if (node.data && node.data.SELECCIONAR === true) selectedIds.push(String(node.data[idColumn]));
    });
    const activeId = event.type === 'cellValueChanged' && event.colDef.field === 'SELECCIONAR'
        && event.newValue === true ? String(event.data[idColumn]) : null;
    if (event.type === 'cellValueChanged') state.lastColumn = event.colDef.field;
    return {editedRows: Object.values(state.edits), born: state.born, selectedIds, activeId, lastColumn: state.lastColumn,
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


def _plain(value):
    text = "" if value is None or value != value else str(value).strip()
    text = re.sub(r"^(\d{4})[/-](\d\d)[/-](\d\d)[T ]?", r"\3/\2/\1 ", text).strip()  # Como la escribe el calendario.
    return re.sub(r"^(-?\d+)\.0+$", r"\1", text)


def _as_stored(value):
    """Como queda en la hoja si es un número: 1700.50 vuelve como 1700.5."""
    return re.sub(r"^(-?\d+\.\d*?)0+$", r"\1", _plain(value))


def quoted(value):
    """Lo escrito tal cual, dentro de un aviso: «$500 y debe $300» se leía como fórmula."""
    return "«" + re.sub(r"([\\`*_~$:#<&\[\]])", r"\\\1", re.sub(r"\s+", " ", str(value))) + "»"


def captured(row, columns):
    """Lo que la persona escribió en esas columnas, para que lo pueda volver a capturar."""
    return "Capturaste " + "; ".join(f"{column}: {quoted(_plain(row.get(column)))}" for column in columns)


def warn_lost(lost):
    """Lo editado en otra sesión que ya no se puede guardar sin pisar a otra persona."""
    if lost:
        st.warning("\n".join(["Estos pedidos ya no están como cuando los editaste. Lo que capturaste aquí **no se guardará**: "
                              "guarda lo demás o pulsa Actualizar datos y, si hace falta, vuelve a capturarlo.",
                              "", *lost]))


def response_frame(grid, response, id_column):
    """Reconstruye por ID; marcar una casilla no transfiere toda la tabla.

    Si la tabla se empezó a editar en otra sesión, en ``attrs["lost"]`` queda lo que ya no se
    aplica: el pedido salió de la tabla u otra persona cambió esa misma celda.
    """
    returned_rows = response.get("rows") if response.get("rows") is not None else response.get("editedRows") or []
    manual_targets = {str(row[id_column]): row[MANUAL_STAGE_FIELD] for row in returned_rows
                      if row.get(id_column) is not None and row.get(MANUAL_STAGE_FIELD)}
    if response.get("rows") is not None:  # Eventos de sesiones anteriores.
        edited = pd.DataFrame(response["rows"]).reindex(columns=grid.columns)
        edited.attrs["manualStageTargets"] = manual_targets
        return edited
    edited, lost = grid.copy(), []
    inherited = response.get("born") != (st.session_state.get(TABLES_KEY) or {}).get("session")
    for row in response.get("editedRows") or []:
        matches = edited[id_column].astype(str).eq(str(row.get(id_column, "")))
        before, name = row.get(BEFORE_FIELD) or {}, str(row.get(id_column, "")).replace("|", " · ")
        if not matches.any() and before and inherited:
            lost.append(f"- **{name}** no está en esta tabla: ya se guardó, alguien lo movió o su hoja no cargó. "
                        + captured(row, before))
        elif not matches.any():
            # Conserva anomalías para que la validación de identidad las rechace.
            edited = pd.concat([edited, pd.DataFrame([row])], ignore_index=True)
        else:
            for column in grid.columns.intersection(row):
                now = _plain(grid.loc[matches, column].iloc[0])
                if inherited and column in before and now != _plain(before[column]) and _as_stored(now) != _as_stored(row[column]):
                    lost.append(f"- **{name}** · {column}: capturaste {quoted(_plain(row[column]))} y ahora dice {quoted(now)}")
                else:
                    edited.loc[matches, column] = row[column]
    if response.get("selectedIds") is not None and "SELECCIONAR" in edited:
        edited["SELECCIONAR"] = edited[id_column].astype(str).isin(response["selectedIds"])
    edited.attrs["lost"] = lost
    edited.attrs["sequence"] = response.get("sequence")
    edited.attrs["activeId"] = response.get("activeId")
    edited.attrs["lastColumn"] = response.get("lastColumn")
    edited.attrs["manualStageTargets"] = manual_targets
    return edited.reindex(columns=grid.columns)


def configure_selection(options, grid, id_column, key=""):
    options["context"].update(idColumn=id_column, **table_context(key))
    options["onFirstDataRendered"] = RESTORE_EDITS
    options["onNewColumnsLoaded"] = PIN_WHAT_FITS  # Bloquear y soltar la tabla vuelve a fijar todas.
    if id_column in grid and not grid[id_column].duplicated().any():
        options["getRowId"] = JsCode("function(p) { return String(p.data[p.context.idColumn]); }")
    # Los cuadros (comentarios, fecha, aparato, listas) flotan sobre la tabla: al tocar fuera
    # de ella, como en Guardar cambios, seguían abiertos y lo elegido no contaba como cambio.
    options["onCellEditingStarted"] = JsCode("""function(params) {
        const cell = {rowNodes: [params.node], columns: [params.column]};
        window.labTyping = () => {  // Para ASK_BEFORE_LEAVING: lo escrito en una celda que sigue abierta.
            const editor = params.api.getCellEditorInstances(cell)[0];
            return !!editor && String(editor.getValue() ?? '') !== String(params.value ?? '');
        };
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
