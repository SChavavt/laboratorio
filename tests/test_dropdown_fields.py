"""Regresiones de los valores compuestos y de los editores usados en el navegador."""
import json
import shutil
import subprocess
from pathlib import Path
import sys

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import dropdown_fields as dropdown
import grid_interactions as interactions
import alineadores_pg as align
import workbench_grid as apparatus_grid
import aligners_grid


def run_js(code, **values):
    node = shutil.which('node')
    if not node:
        pytest.skip('Node no está instalado')
    result = subprocess.run([node, '-e', 'const data = ' + json.dumps(values) + ';\n' + code],
                            capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


def javascript(js):
    return js.js_code.replace('::JSCODE::', '')


def test_partial_sheets_cannot_drop_active_sellers_or_reintroduce_aliases_and_santiago():
    catalog = {'VENDEDOR': ['JIMENA', 'JIME', 'ALEX', 'ALEJANDRO', ' santiago ',
                            'Lesly ', 'LESLY', 'JUAN', ' juan ', '👤 JUAN', 'IGNACIO', ' Ignacio ', '👤 IGNACIO', '',
                            'KAREN JACQUIE', 'KAREN JACKIE', ' Karen Jaquie ', 'KAREN ORTEGA', 'Ana Karen'],
               'SERVICIO': ['NO APLICA ', 'Foto, lateral']}
    result = dropdown.with_app_vendors(catalog)
    assert result['VENDEDOR'] == [*dropdown.APP_VENDORS, 'JUAN']
    assert result['SERVICIO'] == catalog['SERVICIO']
    assert catalog['VENDEDOR'][0] == 'JIMENA'
    assert dropdown.with_app_vendors({})['VENDEDOR'] == list(dropdown.APP_VENDORS)


def test_grid_resolves_historical_vendor_aliases_without_duplicate_choices_or_false_changes():
    import lab_pg as lab
    historical = ['JIMENA', 'ALEX', 'KAREN JACKIE', 'KAREN JAQUIE', 'KAREN ORTEGA']
    catalog = dropdown.with_app_vendors({'VENDEDOR': historical})
    source = pd.DataFrame([{'id': str(i), 'VENDEDOR': value} for i, value in enumerate(historical)])
    options = {'context': {}, 'columnDefs': [{'field': 'VENDEDOR', 'editable': True}]}
    spec = dropdown.decorate_grid(options, catalog, source)['context']['dropdowns']['VENDEDOR']
    assert spec['aliases'] == {'JIMENA': 'JIME', 'ALEX': 'ALEJANDRO',
                              'KAREN JACKIE': 'KAREN JACQUIE', 'KAREN JAQUIE': 'KAREN JACQUIE',
                              'KAREN ORTEGA': 'ANA KAREN'}
    assert not set(historical) & set(spec['values'])
    for old, new in spec['aliases'].items():
        assert lab.values_equivalent_for_column('VENDEDOR', old, new)
        assert align.values_equivalent('VENDEDOR', old, new)
    for id_column, changes in ((lab.ID_COLUMN, lab.workbench_changes),
                              (align.ID_COLUMN, lambda a, b: align.grid_changes(a, b, {}))):
        original = source.rename(columns={'id': id_column})
        displayed = original.copy()
        displayed['VENDEDOR'] = displayed['VENDEDOR'].map(dropdown.canonical_vendor)
        assert changes(original, displayed) == []


@pytest.mark.parametrize('canonical,label', [('KAREN JACQUIE', 'KAREN JACQUIE'), ('ANA KAREN', 'ANA KAREN')])
def test_vendor_names_display_and_roundtrip_with_the_requested_spelling(canonical, label):
    import lab_pg as lab
    assert lab.display_selectbox_value('VENDEDOR', canonical) == '👩 ' + label
    assert lab.clean_display_value('👩 ' + label) == canonical
    assert align.new_order_option_label('VENDEDOR', canonical) == '👤 ' + label


def test_compound_values_preserve_native_spaces_and_commas_inside_options():
    options = ['STLs', 'TOMO', 'NO APLICA ', 'Foto, lateral']
    assert dropdown.split_values('STLs, NO APLICA , Foto, lateral', options) == ['STLs', 'NO APLICA ', 'Foto, lateral']
    assert dropdown.join_values(['STLs', 'NO APLICA ', 'STLs']) == 'STLs, NO APLICA '
    assert dropdown.valid_value('STLs, TOMO', options, multiple=True)
    assert not dropdown.valid_value('STLs, INVÁLIDO', options, multiple=True)
    assert not dropdown.valid_value('STLs, TOMO', options)
    assert dropdown.valid_value('STLs, Antiguo', options, multiple=True, previous='Antiguo')
    source = pd.DataFrame({'Archivos': ['STLs, TOMO'], 'Servicio': ['PLAN+CONFEC.']})
    assert dropdown.multiple_columns({'Archivos': options, 'Servicio': ['PLAN+CONFEC.']}, source) == {'Archivos'}


def test_grid_uses_unused_native_choices_and_separate_colored_chips():
    source = pd.DataFrame([{align.ID_COLUMN: '001', align.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS',
        align.PRODUCT_COLUMN: 'GRAPHY', 'ARCHIVOS RECIBIDOS': 'STLs, TOMO', 'SERVICIO': 'PLANEACIÓN',
        'TIPO': 'ARTTDLAB', 'FECHA ENVÍO_2': '2026-10-05'}])
    catalog = {'ARCHIVOS RECIBIDOS': ['STLs', 'TOMO', 'FOTO INTRA'],
               'SERVICIO': ['PLANEACIÓN', 'NUEVO SERVICIO'], 'TIPO': ['ARTTDLAB', 'MARCA BLANCA']}
    options = align.build_grid_configuration(source, source, {}, select_catalog=catalog)
    spec = options['context']['dropdowns']['ARCHIVOS RECIBIDOS']
    assert spec['values'] == catalog['ARCHIVOS RECIBIDOS']
    assert spec['multiple']
    assert 'STLs, TOMO' not in spec['values']
    assert spec['labels']['STLs'].startswith('📁')
    assert all(len(colors) == 2 for colors in spec['colors'].values())
    columns = {column['field']: column for column in options['columnDefs']}
    assert columns['ARCHIVOS RECIBIDOS']['autoHeight']
    assert 'NUEVO SERVICIO' in options['context']['dropdowns']['SERVICIO']['values']
    assert columns['FECHA ENVÍO_2']['cellEditorParams']['initialValues']['2026-10-05'] == '2026-10-05'


def test_selection_events_are_compact_and_preserve_edits_after_multiple_clicks():
    result = run_js('''
const collect = eval('(' + data.collect + ')');
const rows = Array.from({length: 1000}, (_, i) => ({id: String(i), SELECCIONAR: false, notes: 'x'.repeat(100)}));
const api = {getGridOption: () => ({idColumn: 'id'}), forEachNode: callback => rows.forEach(data => callback({data})),
             getColumnState: () => [{colId: 'id'}]};
const event = (index, field, value) => { rows[index][field] = value; return collect({eventData: {
    api, data: rows[index], colDef: {field}, type: 'cellValueChanged', newValue: value}}); };
const first = event(700, 'SELECCIONAR', true);
event(700, 'notes', 'Cambio local');
event(1, 'SELECCIONAR', true);
const last = event(700, 'SELECCIONAR', false);
console.log(JSON.stringify({first, last, bytes: JSON.stringify(first).length}));
''', collect=javascript(interactions.COLLECT_ROWS))
    assert result['first']['selectedIds'] == ['700']
    assert result['first']['activeId'] == '700'
    assert result['bytes'] < 300
    assert result['last']['selectedIds'] == ['1']
    assert result['last']['editedRows'][0]['notes'] == 'Cambio local'
    grid = pd.DataFrame([{'id': '700', 'SELECCIONAR': False, 'notes': 'Original'},
                         {'id': '1', 'SELECCIONAR': False, 'notes': 'Otro'}])
    edited = interactions.response_frame(grid, result['last'], 'id')
    assert edited.loc[0, 'notes'] == 'Cambio local'
    assert edited.loc[1, 'SELECCIONAR'] and not edited.loc[0, 'SELECCIONAR']
    assert edited.loc[1, 'notes'] == 'Otro'


@pytest.mark.parametrize('id_column', ['Columna 1', 'No. Orden'])
def test_only_edited_cells_travel_so_a_colleagues_changes_survive_a_restart(id_column):
    import lab_pg as lab
    # La app se reinicia con una edición pendiente: la pantalla sigue con los datos
    # viejos, pero el servidor compara contra la hoja que otra persona ya corrigió.
    old = {id_column: '001', 'STATUS': 'REVISIÓN DE ARCHIVOS', 'NOMBRE PACIENTE': 'Nombre mal escrito',
           'NOMBRE DOCTOR': 'Doctora', 'DETALLE COMENTARIOS': ''}
    payload = run_js('''
const collect = eval('(' + data.collect + ')');
const row = {...data.row};
const api = {getGridOption: () => ({idColumn: data.id}), forEachNode: callback => callback({data: row}),
             getColumnState: () => []};
const edit = (field, value, extra = {}) => { Object.assign(row, {[field]: value}, extra); return collect({eventData: {
    api, data: row, colDef: {field}, type: 'cellValueChanged', newValue: value}}); };
edit('STATUS', 'PLANEACIÓN', {__manualStageTarget: 'PLANEACIÓN'});
edit('NOMBRE DOCTOR', undefined);
console.log(JSON.stringify(edit('DETALLE COMENTARIOS', 'Nota mía')));
''', collect=javascript(interactions.COLLECT_ROWS), row=old, id=id_column)
    assert payload['editedRows'] == [{id_column: '001', 'STATUS': 'PLANEACIÓN', '__manualStageTarget': 'PLANEACIÓN',
                                      'NOMBRE DOCTOR': None, 'DETALLE COMENTARIOS': 'Nota mía'}]
    fresh = pd.DataFrame([{**old, 'NOMBRE PACIENTE': 'Nombre corregido por otra persona'}])
    edited = interactions.response_frame(fresh, payload, id_column)
    assert edited.attrs['manualStageTargets'] == {'001': 'PLANEACIÓN'}
    changes = (lab.workbench_changes(fresh, edited) if id_column == lab.ID_COLUMN
               else align.grid_changes(fresh, edited, {}))
    assert changes == [('001', {'STATUS': 'PLANEACIÓN', 'NOMBRE DOCTOR': '',
                                 'DETALLE COMENTARIOS': 'Nota mía'})]


@pytest.mark.parametrize('id_column,build', [
    ('Columna 1', lambda grid: apparatus_grid.build_grid_options(
        grid, editable={'DETALLE COMENTARIOS'}, automatic=set(), stage_options={}, select_options={},
        date_values={}, datetime_columns=set(), palettes={}, time_zone='America/Mexico_City')),
    ('No. Orden', lambda grid: aligners_grid.build_aligners_grid_options(
        grid, editable={'DETALLE COMENTARIOS'}, automatic=set(), stage_options={}, select_options={},
        date_values={}, palettes={}, time_zone='America/Mexico_City')),
])
def test_comments_keep_their_lines_and_count_when_leaving_the_table(id_column, build):
    grid = pd.DataFrame([{'SELECCIONAR': False, id_column: '001', 'DETALLE COMENTARIOS': 'Uno\nDos'}])
    options = interactions.configure_selection(build(grid), grid, id_column)
    column = next(item for item in options['columnDefs'] if item['field'] == 'DETALLE COMENTARIOS')
    # El editor de una línea pega los renglones; el de varias corta a 200 si no se le dice otra cosa.
    assert column.get('cellEditor') == 'agLargeTextCellEditor' and column['cellEditorPopup']
    assert column['cellEditorParams']['maxLength'] == 50_000
    # Al tocar fuera de la tabla se confirma lo escrito, sólo si sigue abierta esa misma celda.
    stops = run_js('''
let leave; const window = {addEventListener: (name, fn) => { leave = fn; }};
const started = eval('(' + data.started + ')'); let open = 'DETALLE COMENTARIOS', stops = 0;
const start = editor => started({rowIndex: 3, column: {getColId: () => 'DETALLE COMENTARIOS'}, colDef: {cellEditor: editor},
    api: {getEditingCells: () => [{rowIndex: 3, colId: open}], stopEditing: () => stops++}});
start(undefined); const plain = Boolean(leave);
start('agLargeTextCellEditor'); leave(); const comment = stops;
open = 'FECHA'; leave();
console.log(JSON.stringify([plain, comment, stops]));
''', started=javascript(options['onCellEditingStarted']))
    assert stops == [False, 1, 1]


FAKE_DOM = '''
class Element {
 constructor(tag) { this.tag = tag; this.children = []; this.style = {}; this.listeners = {}; this.attrs = {}; this.value = ''; }
 appendChild(child) { this.children.push(child); }
 replaceChildren() { this.children = []; }
 setAttribute(name, value) { this.attrs[name] = value; }
 addEventListener(name, fn) { this.listeners[name] = fn; }
 focus() {}
}
const document = {createElement: tag => new Element(tag)};
'''


def test_status_submenu_navigates_without_saving_and_marks_only_manual_choices():
    result = run_js(FAKE_DOM + '''
const Editor = eval('(' + data.editor + ')');
const commits = [];
const row = {'Columna 1': '001', APARATO: 'MSE'};
const params = {value: 'Revisión', data: row, stopEditing: cancelled => commits.push(Boolean(cancelled)),
 context: {stageOptions: {'001': ['Revisión', 'Pago']}, manualStageOptions: {'001': ['Otra etapa ajena']},
 apparatusFlowKeys: {MSE: 'mse'}, apparatusManualStageOptions: {'001': {mse: ['Revisión', 'Pago', 'Planeación']}},
 palettes: {STATUS: {'Planeación': ['#ABCDEF', '#123456']}}}};
const editor = new Editor(); editor.init(params);
const labels = () => editor.buttons.map(button => button.textContent);
const click = label => editor.buttons.find(button => button.textContent === label).listeners.click();
const initial = labels();
click('Ver todas las etapas… →');
const full = labels();
const beforeChoice = {commits: commits.length, value: editor.getValue(), target: row.__manualStageTarget || null};
const color = editor.buttons.find(button => button.textContent === 'Planeación').style.backgroundColor;
click('← Volver a etapas sugeridas');
const returned = labels();
click('Ver todas las etapas… →');
editor.gui.listeners.keydown({key: 'Escape', preventDefault() {}});
const cancelled = editor.getValue();
click('Planeación');
const chosen = {value: editor.getValue(), target: row.__manualStageTarget};
editor.render(false);
click('Pago');
console.log(JSON.stringify({initial, full, beforeChoice, color, returned, cancelled, chosen,
 recommended: {value: editor.getValue(), target: row.__manualStageTarget}, commits}));
''', editor=javascript(apparatus_grid.status_editor()))
    assert result['initial'] == ['Revisión', 'Pago', 'Ver todas las etapas… →']
    assert result['full'] == ['← Volver a etapas sugeridas', 'Revisión', 'Pago', 'Planeación']
    assert result['beforeChoice'] == {'commits': 0, 'value': 'Revisión', 'target': None}
    assert result['returned'] == result['initial']
    assert result['color'] == '#ABCDEF'
    assert result['cancelled'] == 'Revisión'
    assert result['chosen'] == {'value': 'Planeación', 'target': 'Planeación'}
    assert result['recommended'] == {'value': 'Pago', 'target': None}
    assert result['commits'] == [True, False, False]


def test_status_without_extra_permissions_has_no_all_stages_menu():
    result = run_js(FAKE_DOM + '''
const Editor = eval('(' + data.editor + ')');
const editor = new Editor();
editor.init({value: 'Revisión', data: {'Columna 1': '001', APARATO: 'MSE'}, stopEditing() {},
 context: {stageOptions: {'001': ['Revisión', 'Pago']}, palettes: {}}});
console.log(JSON.stringify(editor.buttons.map(button => button.textContent)));
''', editor=javascript(apparatus_grid.status_editor()))
    assert result == ['Revisión', 'Pago']


def test_aligners_status_submenu_matches_apparatus_behaviour():
    result = run_js(FAKE_DOM + '''
const Editor = eval('(' + data.editor + ')');
const commits = [];
const row = {'No. Orden': '001'};
const params = {value: 'Revisión', data: row, stopEditing: cancelled => commits.push(Boolean(cancelled)),
 context: {idColumn: 'No. Orden', stageOptions: {'001': ['Revisión', 'Planeación']},
 manualStageOptions: {'001': ['Revisión', 'Planeación', 'En impresión']}, palettes: {STATUS: {}}}};
const editor = new Editor(); editor.init(params);
const labels = () => editor.buttons.map(button => button.textContent);
const click = label => editor.buttons.find(button => button.textContent === label).listeners.click();
const initial = labels();
click('Ver todas las etapas… →');
const full = labels();
click('En impresión');
const chosen = {value: editor.getValue(), target: row.__manualStageTarget};
const plain = new Editor();
plain.init({value: 'Revisión', data: {'No. Orden': '002'}, stopEditing() {},
 context: {idColumn: 'No. Orden', stageOptions: {'002': ['Revisión', 'Planeación']}, palettes: {}}});
console.log(JSON.stringify({initial, full, chosen, commits,
 plain: plain.buttons.map(button => button.textContent)}));
''', editor=javascript(aligners_grid.aligners_status_editor()))
    assert result['initial'] == ['Revisión', 'Planeación', 'Ver todas las etapas… →']
    assert result['full'] == ['← Volver a etapas sugeridas', 'Revisión', 'Planeación', 'En impresión']
    assert result['chosen'] == {'value': 'En impresión', 'target': 'En impresión'}
    assert result['commits'] == [False]
    assert result['plain'] == ['Revisión', 'Planeación']


def test_grid_event_keeps_manual_intent_by_id_without_adding_sheet_columns():
    grid = pd.DataFrame([{'id': '001', 'STATUS': 'Revisión', 'notes': 'Original', 'SELECCIONAR': False}])
    response = {'editedRows': [{'id': '001', 'STATUS': 'Planeación', 'notes': 'Editado',
                                interactions.MANUAL_STAGE_FIELD: 'Planeación'}], 'selectedIds': ['001']}
    edited = interactions.response_frame(grid, response, 'id')
    assert edited.attrs['manualStageTargets'] == {'001': 'Planeación'}
    assert list(edited.columns) == list(grid.columns)
    assert edited.iloc[0]['STATUS'] == 'Planeación' and edited.iloc[0]['SELECCIONAR']
    response['editedRows'][0][interactions.MANUAL_STAGE_FIELD] = None
    assert interactions.response_frame(grid, response, 'id').attrs['manualStageTargets'] == {}


def test_checkbox_toggles_once_without_entering_cell_edit_mode():
    result = run_js(FAKE_DOM + '''
const Renderer = eval('(' + data.renderer + ')');
const renderer = new Renderer();
const writes = [];
const params = {value: false, data: {'NOMBRE DOCTOR': 'Ejemplo'}, node: {setDataValue: (field, value) => writes.push([field, value])}};
renderer.init(params);
const input = renderer.getGui();
for (const checked of [true, false, true]) {
 input.checked = checked;
 input.listeners.click({stopPropagation() {}});
 input.listeners.change();
 renderer.refresh({...params, value: checked});
}
console.log(JSON.stringify(writes));
''', renderer=javascript(interactions.selection_renderer()))
    assert result == [['SELECCIONAR', True], ['SELECCIONAR', False], ['SELECCIONAR', True]]


def test_apparatus_list_changes_nothing_until_chosen_and_keeps_unlisted_apparatus():
    result = run_js(FAKE_DOM.replace('class Element {', '''class Element {
 append(...children) { this.children.push(...children); }
 querySelector(name) { return this.children.find(child => '.' + child.className === name); }
 get dataset() { return this.data ||= {}; }''') + '''
const Editor = eval('(' + data.editor + ')');
const open = value => { const editor = new Editor(); editor.init({value, context: {apparatusOptions: ['MSE', 'TIGER', 'LEONE']},
    stopEditing() {}}); return editor; };
const press = (editor, name) => editor.options.find(button => button.dataset.option === name)
    .listeners.click({preventDefault() {}});
const looked = ['LEONE + APARATO ESPECIAL', 'LEONE + MSE', ''].map(value => open(value).getValue());
const more = open('LEONE + APARATO ESPECIAL'); press(more, 'MSE');
const less = open('LEONE + APARATO ESPECIAL'); press(less, 'APARATO ESPECIAL');
console.log(JSON.stringify({looked, more: more.getValue(), less: less.getValue()}));
''', editor=javascript(apparatus_grid.apparatus_editor()))
    assert result['looked'] == ['LEONE + APARATO ESPECIAL', 'LEONE + MSE', '']
    assert result['more'] == 'MSE + LEONE + APARATO ESPECIAL'
    assert result['less'] == 'LEONE'


def test_multiselect_editor_keeps_checked_options_until_apply_and_can_cancel():
    result = run_js(FAKE_DOM + '''
const Editor = eval('(' + data.editor + ')');
const Chips = eval('(' + data.renderer + ')');
const values = ['STLs', 'TOMO', 'Foto, lateral', 'NO APLICA '];
const spec = {multiple: true, values, labels: Object.fromEntries(values.map(v => [v, '📁 ' + v])),
 colors: Object.fromEntries(values.map(v => [v, ['#DBEAFE', '#1E40AF']])), aliases: {}};
let commits = 0;
const params = {value: 'STLs, Foto, lateral', context: {dropdowns: {files: spec}}, colDef: {field: 'files'}, stopEditing: () => commits++};
const editor = new Editor(); editor.init(params);
editor.list.children[1].listeners.click();
const added = editor.getValue();
const beforeApply = commits;
editor.gui.children[3].children[1].listeners.click();
const chips = new Chips(); chips.init({...params, value: added});
editor.gui.children[3].children[2].listeners.click();
console.log(JSON.stringify({added, beforeApply, commits, cancelled: editor.getValue(),
 chips: chips.gui.children.map(c => ({label: c.textContent, color: c.style.backgroundColor}))}));
''', editor=javascript(dropdown.dropdown_js('editor')), renderer=javascript(dropdown.dropdown_js('renderer')))
    assert result['added'] == 'STLs, Foto, lateral, TOMO'
    assert result['beforeApply'] == 0
    assert result['cancelled'] == 'STLs, Foto, lateral'
    assert [chip['label'] for chip in result['chips']] == ['📁 STLs', '📁 Foto, lateral', '📁 TOMO']
    assert all(chip['color'] == '#DBEAFE' for chip in result['chips'])
