"""Editor de celdas con opciones por pedido; las escrituras se validan en lab_pg."""
from functools import lru_cache
from pathlib import Path

import pandas as pd
from st_aggrid import AgGrid, JsCode
from grid_interactions import COLLECT_ROWS, LONG_TEXT_EDITOR, PIN_WHAT_FITS, configure_selection, response_frame

BUSINESS_ORDER = ["APARATO", "STATUS", "NOMBRE DOCTOR", "NOMBRE PACIENTE", "DETALLE COMENTARIOS"]
# Ayuda de las fechas de Stefano que la app registra sola; la ficha (lab_pg) la reutiliza.
STEFANO_COLUMN_HELP = {
    "FECHA/HORA ENVÍO STEFANO": "Se registra sola al pasar a EN PLANEACIÓN, SOLICITUD DE CAMBIOS o "
                                "EN DISEÑO; elige otro día sólo si lo enviaste antes, en el mismo "
                                "guardado del cambio de etapa o después (si lo guardas antes, el "
                                "cambio de etapa lo reemplaza). De aquí se cuenta el regreso de Stefano.",
    "FECHA/HORA ENTREGA STEFANO": "Se registra sola cuando el pedido sale de EN PLANEACIÓN, "
                                  "SOLICITUD DE CAMBIOS o EN DISEÑO; si fue otro día, captúrala en el "
                                  "mismo guardado del cambio de etapa o después.",
}


@lru_cache(maxsize=1)
def date_editor():
    return JsCode((Path(__file__).parent / "ui" / "workbench_date_editor.js").read_text())


@lru_cache(maxsize=1)
def status_editor():
    return JsCode((Path(__file__).parent / "ui" / "workbench_status_editor.js").read_text())


@lru_cache(maxsize=1)
def apparatus_editor():
    return JsCode(
        (Path(__file__).parent / "ui" / "workbench_apparatus_editor.js").read_text()
    )


GRID_CSS = {
    ".lab-dropdown-chips": {"display": "flex", "flex-wrap": "wrap", "gap": "4px", "padding": "4px 0", "line-height": "22px", "min-width": "0"},
    ".lab-dropdown-chip": {"border-radius": "12px", "padding": "0 9px", "font-size": "12px", "font-weight": "600", "max-width": "100%", "overflow": "hidden", "text-overflow": "ellipsis", "white-space": "nowrap"},
    ".lab-dropdown-editor": {"background": "#FFFFFF", "border": "1px solid #B199D4", "border-radius": "12px", "padding": "12px", "width": "320px", "box-shadow": "0 8px 24px #39236530", "display": "grid", "gap": "10px", "font": "14px sans-serif", "color": "#392365"},
    ".lab-dropdown-editor input": {"padding": "9px", "border": "1px solid #CBBDE3", "border-radius": "7px", "font": "inherit"},
    ".lab-dropdown-list": {"display": "grid", "gap": "5px", "max-height": "240px", "overflow-y": "auto"},
    ".lab-dropdown-option": {"text-align": "left", "padding": "8px 12px", "border": "2px solid transparent", "border-radius": "9px", "cursor": "pointer", "font": "inherit"},
    ".lab-dropdown-option[aria-pressed='true']": {"border-color": "#68419D", "font-weight": "700"},
    ".lab-dropdown-option:focus-visible": {"outline": "2px solid #68419D"},
    ".lab-order-check": {"width": "19px", "height": "19px", "cursor": "pointer", "accent-color": "#7443AA", "vertical-align": "middle"},
    ".lab-row-open": {"background": "#EDE2FF !important"},
    ".ag-root-wrapper": {"border": "2px solid #B199D4", "border-radius": "12px", "width": "100%", "max-width": "100%"},
    ".ag-root-wrapper-body": {"width": "100%"},
    ".ag-root": {"width": "100%"},
    ".ag-header": {"background": "#594080", "color": "#FFFFFF"},
    ".ag-header-cell": {"border-right": "1px solid #FFFFFF26"},
    ".lab-header-fixed": {"background": "#493064 !important"},
    ".lab-header-editable": {"background": "#7443AA !important"},
    ".lab-header-readonly": {"background": "#52667D !important"},
    ".lab-header-automatic": {"background": "#147C84 !important"},
    ".lab-header-auto-editable": {"background": "linear-gradient(100deg,#147C84 0 48%,#7443AA 52% 100%) !important"},
    ".ag-cell": {"border-right": "1px solid #DCD3E9"},
    ".ag-row-odd": {"background": "#F7F3FC"},
    ".ag-row-hover": {"background": "#EDE2FF !important"},
    ".lab-cell-editable": {"cursor": "pointer", "box-shadow": "inset 0 0 0 1px #8C62D255"},
    ".lab-cell-editable:after": {"content": "' ✎'", "opacity": "0.72", "font-size": "10px"},
    ".lab-cell-readonly": {"color": "#4A5568"},
    ".lab-cell-automatic": {"box-shadow": "inset 3px 0 0 #238D94"},
    ".lab-status-editor": {
        "background": "#F7F1FF", "padding": "12px", "border": "1px solid #9E7CC7",
        "border-radius": "12px", "box-shadow": "0 8px 24px #39236530", "width": "340px",
        "max-height": "360px", "overflow-y": "auto", "display": "grid", "gap": "8px",
        "font": "14px sans-serif", "box-sizing": "border-box",
    },
    ".lab-status-editor strong": {"color": "#392365", "padding": "3px 4px"},
    ".lab-status-options": {"display": "grid", "gap": "8px"},
    ".lab-status-navigation": {"background": "#E9DDF7", "color": "#392365", "border-color": "#9E7CC7 !important"},
    ".lab-status-editor button": {
        "border": "1px solid", "border-radius": "8px", "padding": "10px 12px",
        "text-align": "left", "font": "inherit", "font-weight": "650", "cursor": "pointer",
    },
    ".lab-status-editor button:focus": {"outline": "3px solid #4C288355", "outline-offset": "1px"},
    ".lab-apparatus-editor": {
        "background": "#F7F1FF", "padding": "12px", "border": "1px solid #9E7CC7",
        "border-radius": "12px", "box-shadow": "0 8px 24px #39236530", "width": "300px",
        "max-height": "430px", "overflow-y": "auto", "display": "grid", "gap": "8px",
        "font": "14px sans-serif", "box-sizing": "border-box",
    },
    ".lab-apparatus-editor strong": {"color": "#392365", "padding": "3px 4px"},
    ".lab-apparatus-summary": {
        "min-height": "34px", "padding": "8px 10px", "border-radius": "8px",
        "background": "#E9DDF7", "color": "#3D2468", "font-weight": "700",
        "overflow-wrap": "anywhere",
    },
    ".lab-apparatus-option": {
        "display": "flex", "align-items": "center", "gap": "9px", "width": "100%",
        "border": "1px solid #CBBDE3", "border-radius": "8px", "padding": "9px 10px",
        "background": "#FFFFFF", "color": "#35234E", "text-align": "left",
        "font": "inherit", "cursor": "pointer",
    },
    ".lab-apparatus-option[aria-pressed='true']": {
        "background": "#E8F8F1", "border-color": "#2FA77E", "box-shadow": "inset 0 0 0 1px #2FA77E",
    },
    ".lab-apparatus-dot": {"width": "11px", "height": "11px", "border-radius": "50%", "flex": "0 0 11px"},
    ".lab-apparatus-check": {"margin-left": "auto", "font-weight": "900", "color": "#13735A"},
    ".lab-apparatus-actions": {"display": "flex", "gap": "8px", "padding-top": "4px"},
    ".lab-apparatus-actions button": {
        "flex": "1", "border": "1px solid #9E7CC7", "border-radius": "7px", "padding": "9px",
        "font": "inherit", "font-weight": "700", "cursor": "pointer",
    },
    ".lab-apparatus-apply": {"background": "#68419D", "color": "#FFFFFF"},
    ".lab-apparatus-cancel": {"background": "#FFFFFF", "color": "#4C3270"},
    ".lab-date-editor": {
        "background": "#F7F1FF", "color": "#332444", "padding": "16px",
        "border": "1px solid #9E7CC7", "border-radius": "12px", "width": "320px",
        "box-shadow": "0 8px 24px #39236530", "font": "14px sans-serif",
        "display": "grid", "gap": "12px", "box-sizing": "border-box",
    },
    ".lab-date-editor label": {"display": "grid", "gap": "5px"},
    ".lab-date-editor input": {
        "padding": "9px", "border": "1px solid #B49BCD", "border-radius": "6px",
        "background": "white", "color": "#332444", "font": "inherit", "width": "100%",
        "box-sizing": "border-box",
    },
    ".lab-date-editor small": {"color": "#5C4B70", "line-height": "1.4", "overflow-wrap": "anywhere"},
    ".lab-date-actions": {"display": "flex", "gap": "6px", "flex-wrap": "wrap"},
    ".lab-date-actions button": {
        "background": "#E9DDF7", "color": "#47216E", "border": "1px solid #B49BCD",
        "border-radius": "6px", "padding": "8px", "cursor": "pointer", "font": "inherit",
    },
    ".lab-date-actions .lab-date-primary": {"background": "#68419D", "color": "white"},
}


def build_grid_options(grid, *, editable, automatic, stage_options, select_options, date_values,
                       datetime_columns, palettes, time_zone, preferred_order=None, hidden_columns=None,
                       apparatus_options=None, apparatus_stage_options=None,
                       apparatus_flow_keys=None, manual_stage_options=None,
                       apparatus_manual_stage_options=None):
    """Mantiene opciones ligadas a la fotografía guardada, incluso tras editar STATUS."""
    labels = {"SELECCIONAR": "Abrir", "Columna 1": "Folio", "SEMÁFORO": "Semáforo",
              "APARATO": "Aparato", "STATUS": "🎨 Etapa / status", "NOMBRE DOCTOR": "Doctor",
              "NOMBRE PACIENTE": "Paciente", "DETALLE COMENTARIOS": "Comentarios",
              "DETALLE SEMÁFORO": "Motivo del semáforo",
              "FECHA/HORA ENVÍO STEFANO": "Fecha/hora envío Stefano",
              "FECHA/HORA ENTREGA STEFANO": "Fecha/hora entrega Stefano",
              "SIGUIENTE ETAPA": "⏭️ Siguiente etapa", "PRÓXIMA FECHA": "📅 Próxima fecha",
              "ENTREGA ESTIMADA": "🚚 Entrega estimada"}
    header_tooltips = {
        "PRÓXIMA FECHA": "Cuándo regresa Stefano o vence la etapa; si se espera al doctor "
                         "o el pago, desde cuándo.",
        "ENTREGA ESTIMADA": "Salida proyectada (entrada a PRODUCTO ENVIADO): suma el tiempo de las "
                            "etapas pendientes. El pago no la detiene; las esperas del doctor la mueven.",
        "FECHA PARA ENTREGA": "La calcula la hoja: envío a Stefano + 6 días hábiles. Sólo lectura.",
        **STEFANO_COLUMN_HELP,
    }
    widths = {"SELECCIONAR": 58, "Columna 1": 74, "SEMÁFORO": 112, "APARATO": 126,
              "STATUS": 150, "NOMBRE DOCTOR": 118, "NOMBRE PACIENTE": 118,
              "DETALLE COMENTARIOS": 130, "DETALLE SEMÁFORO": 260,
              "SIGUIENTE ETAPA": 170, "PRÓXIMA FECHA": 230, "ENTREGA ESTIMADA": 190}
    minimum_widths = {"SELECCIONAR": 54, "Columna 1": 68, "SEMÁFORO": 104, "APARATO": 112,
                      "STATUS": 136, "NOMBRE DOCTOR": 102, "NOMBRE PACIENTE": 102,
                      "DETALLE COMENTARIOS": 112}
    maximum_widths = {"SELECCIONAR": 62, "Columna 1": 90, "SEMÁFORO": 126, "APARATO": 156,
                      "STATUS": 180, "NOMBRE DOCTOR": 150, "NOMBRE PACIENTE": 150,
                      "DETALLE COMENTARIOS": 175, "DETALLE SEMÁFORO": 330, "PRÓXIMA FECHA": 340}
    business_order = BUSINESS_ORDER
    default_order = [*business_order, "RESPONSABLE", "HORAS EN ETAPA",
                     "PLAZO HORAS", "LÍMITE ETAPA", "SIGUIENTE ETAPA", "PRÓXIMA FECHA",
                     "ENTREGA ESTIMADA", "DETALLE SEMÁFORO"]
    system_fixed = [column for column in ["SELECCIONAR", "Columna 1", "SEMÁFORO"] if column in grid]
    business_fixed = [column for column in business_order if column in grid]
    pinned = system_fixed + business_fixed
    available = [column for column in grid if column not in pinned]
    preferred = [column for column in (preferred_order or []) if column in available]
    fallback = [column for column in default_order if column in available and column not in preferred]
    order = pinned + preferred + fallback + [column for column in available if column not in {*preferred, *fallback}]
    hidden_columns = set(hidden_columns or [])
    columns = []
    for column in order:
        can_edit = column in editable
        config = {
            "field": column,
            "headerName": labels.get(column, column.title()),
            "width": widths.get(column, 150),
            "minWidth": minimum_widths.get(column, 90),
            "maxWidth": maximum_widths.get(column, 320),
            "editable": can_edit,
            "hide": column in hidden_columns,
        }
        if column != "SELECCIONAR":
            config["tooltipField"] = column
        if column in header_tooltips:
            config["headerTooltip"] = header_tooltips[column]
        if column in pinned:
            config.update(pinned="left", lockPinned=True, lockPosition=True,
                          suppressMovable=True, suppressAutoSize=True)
        if column in system_fixed:
            config["headerClass"] = "lab-header-fixed"
        elif column in automatic and can_edit:
            config["headerClass"] = "lab-header-auto-editable"
        elif column in automatic:
            config["headerClass"] = "lab-header-automatic"
        elif can_edit:
            config["headerClass"] = "lab-header-editable"
        else:
            config["headerClass"] = "lab-header-readonly"
        if column == "SELECCIONAR":
            config.update(editable=True, cellDataType="boolean", sortable=False,
                          cellRenderer="agCheckboxCellRenderer", cellEditor="agCheckboxCellEditor")
        elif column == "STATUS":
            config.update(
                cellEditor=status_editor(), cellEditorPopup=True,
                editable=JsCode(r"""function(p) {
                    const identifier = p.data['Columna 1'];
                    const apparatus = p.data['APARATO'] || '';
                    const byApparatus = (p.context.apparatusStageOptions[identifier] || {});
                    const keys = [];
                    String(apparatus).split(/\s*\+\s*/).forEach(option => {
                        const key = p.context.apparatusFlowKeys[option.trim()];
                        if (key && !keys.includes(key)) keys.push(key);
                    });
                    keys.sort();
                    const options = byApparatus[keys.join('|')] || p.context.stageOptions[identifier] || [];
                    return options.length > 1;
                }""") if can_edit else False,
            )
        elif column == "APARATO" and can_edit:
            config.update(
                cellEditor=apparatus_editor(),
                cellEditorPopup=True,
            )
        elif can_edit and column in select_options:
            config.update(cellEditor="agSelectCellEditor", cellEditorParams={"values": select_options[column]})
        elif can_edit and column in date_values:
            config.update(cellEditor=date_editor(), cellEditorPopup=True,
                          cellEditorParams={"withTime": column in datetime_columns,
                                            "initialValues": date_values[column], "timeZone": time_zone})
        elif can_edit and "COMENTARIO" in column:
            config.update(LONG_TEXT_EDITOR)
        if can_edit and column == "STATUS":
            config["cellClass"] = JsCode(r"""function(p) {
                const identifier = p.data['Columna 1'];
                const apparatus = p.data['APARATO'] || '';
                const byApparatus = (p.context.apparatusStageOptions[identifier] || {});
                const keys = [];
                String(apparatus).split(/\s*\+\s*/).forEach(option => {
                    const key = p.context.apparatusFlowKeys[option.trim()];
                    if (key && !keys.includes(key)) keys.push(key);
                });
                keys.sort();
                const options = byApparatus[keys.join('|')] || p.context.stageOptions[identifier] || [];
                return options.length > 1 ?
                    'lab-cell-editable' : 'lab-cell-readonly';
            }""")
        elif can_edit:
            config["cellClass"] = "lab-cell-editable lab-cell-automatic" if column in automatic else "lab-cell-editable"
        elif column in automatic:
            config["cellClass"] = "lab-cell-automatic"
        elif column not in system_fixed:
            config["cellClass"] = "lab-cell-readonly"
        if column in palettes:
            config["cellStyle"] = JsCode("""function(p) {
                const colors = (p.context.palettes[p.colDef.field] || {})[p.value];
                return colors ? {backgroundColor: colors[0], color: colors[1], fontWeight: '600'} :
                    {backgroundColor: '', color: '', fontWeight: 'normal'};
            }""")
        if column in {"HORAS EN ETAPA", "PLAZO HORAS"}:
            config.update(width=145, valueFormatter=JsCode("""function(p) {
                return p.value == null ? '—' : Number(p.value).toFixed(2) + ' h';
            }"""))
        columns.append(config)
    apparatus_palette = {
        option: list((palettes.get("APARATO") or {}).get(option, ("#E9DDF7", "#392365")))
        for option in (apparatus_options or [])
    }
    return {
        "columnDefs": columns, "context": {"stageOptions": stage_options,
        "apparatusStageOptions": apparatus_stage_options or {},
        "manualStageOptions": manual_stage_options or {},
        "apparatusManualStageOptions": apparatus_manual_stage_options or {},
        "apparatusFlowKeys": apparatus_flow_keys or {},
        "apparatusOptions": apparatus_options or [], "apparatusColors": apparatus_palette,
        "palettes": palettes},
        "defaultColDef": {"resizable": True, "sortable": True, "filter": False, "cellDataType": False},
        "onGridSizeChanged": PIN_WHAT_FITS, "onColumnResized": PIN_WHAT_FITS,
        "rowHeight": 36, "headerHeight": 42, "animateRows": False,
        # Un grid creado dentro de un expander cerrado recibe ancho cero en su
        # primer render. Al abrirlo, fuerza a AG Grid a recalcular su layout;
        # de lo contrario sólo queda visible una línea vertical vacía.
        "onGridReady": JsCode("""function(params) {
            const relayout = () => {
                if (document.body.clientWidth > 0) {
                    params.api.sizeColumnsToFit();
                    params.api.redrawRows();
                }
            };
            const observer = new ResizeObserver(relayout);
            observer.observe(document.body);
            setTimeout(relayout, 0);
            setTimeout(relayout, 250);

            // Guardar cambios reconstruye la grilla entera (nueva clave), así
            // que sin esto el scroll siempre regresa al principio. Se vuelve
            // a intentar por si las filas aún no están dibujadas.
            const scrollToId = params.context.scrollToId;
            if (scrollToId) {
                const scrollToRow = () => {
                    let target = null;
                    params.api.forEachNode(node => {
                        if (!target && node.data && node.data['Columna 1'] === scrollToId) target = node;
                    });
                    if (target) params.api.ensureIndexVisible(target.rowIndex, 'middle');
                    if (params.context.scrollToColumn) params.api.ensureColumnVisible(params.context.scrollToColumn, 'middle');
                };
                setTimeout(scrollToRow, 0);
                setTimeout(scrollToRow, 250);
            }
        }"""),
        "autoSizeStrategy": {"type": "fitCellContents", "skipHeader": False, "defaultMinWidth": 76},
        "suppressColumnVirtualisation": True, "enableBrowserTooltips": True,
        "singleClickEdit": True, "stopEditingWhenCellsLoseFocus": True,
        "suppressScrollOnNewData": True, "suppressFieldDotNotation": True,
        "localeText": {"noRowsToShow": "No hay pedidos", "loadingOoo": "Cargando…",
                       "ariaRowSelect": "Abrir pedido", "ariaRowDeselect": "Cerrar pedido"},
    }


def render_grid(grid: pd.DataFrame, options: dict, key: str) -> tuple[pd.DataFrame, list[str]]:
    configure_selection(options, grid, "Columna 1")
    response = AgGrid(
        grid.copy(), gridOptions=options, key=key, height=min(680, max(270, 36 * (len(grid) + 1) + 24)),
        data_return_mode="CUSTOM", custom_jscode_for_grid_return=COLLECT_ROWS,
        update_on=["cellValueChanged", ("columnMoved", 350)], allow_unsafe_jscode=True,
        enable_enterprise_modules=False, server_sync_strategy="client_wins",
        theme="streamlit", custom_css=GRID_CSS, show_toolbar=False,
    )
    edited = response_frame(grid, response, "Columna 1")
    order = response.get("columnOrder") or [column["field"] for column in options["columnDefs"]]
    return edited, order
