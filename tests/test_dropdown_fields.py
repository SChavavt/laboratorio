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
    page = 'globalThis.window = {parent: {}};\n'
    result = subprocess.run([node, '-e', page + 'const data = ' + json.dumps(values) + ';\n' + code],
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


MOUNT = '''
const [collect, restore] = data.codes.map(code => eval('(' + code + ')'));
const mount = (table, session = 's1', first = false, rows = ['001', '002']) => {
    rows = rows.map(id => ({id, STATUS: 'Revisión', notes: 'Antes'}));
    const context = {idColumn: 'id', kind: 'mesa', table, session, first};
    const collected = event => { sent = structuredClone(collect({eventData: {api, ...event}})); };
    const nodes = rows.map(data => ({data, setDataValue(field, newValue) {
        const oldValue = data[field];
        if (oldValue !== newValue) { data[field] = newValue;
            collected({data, colDef: {field}, type: 'cellValueChanged', oldValue, newValue}); } }}));
    const api = {getGridOption: () => context, forEachNode: callback => nodes.forEach(callback), getColumnState: () => [],
                 dispatchEvent: collected};
    let sent = null;
    restore({api, context});
    return {rows, context, sent: () => sent, edit: (index, field, value, target) => {
        if (target) nodes[index].data.__manualStageTarget = target;
        nodes[index].setDataValue(field, value); }};
};
'''
COLLECT_AND_RESTORE = [interactions.COLLECT_ROWS, interactions.RESTORE_EDITS]


def test_a_table_mounted_again_recovers_what_was_edited_and_a_new_one_starts_clean():
    """Al volver la señal el navegador rehace la tabla: mostraba lo de antes y otra edición borraba la primera."""
    result = run_js(MOUNT + '''
const first = mount('a');
first.edit(0, 'STATUS', 'Pago', 'Pago');
const again = mount('a');
again.edit(1, 'notes', 'Nota');
const other = mount('b').rows;  // Guardar, descartar o filtrar hacen otra tabla.
console.log(JSON.stringify({before: first.sent(), again: again.sent(), rows: again.rows, other, back: mount('a').rows}));
''', codes=[javascript(code) for code in COLLECT_AND_RESTORE])
    stage = {'id': '001', 'STATUS': 'Pago', '__manualStageTarget': 'Pago', '__before': {'STATUS': 'Revisión'}}
    assert result['before']['editedRows'] == [stage]
    assert result['rows'][0] == {'id': '001', 'STATUS': 'Pago', '__manualStageTarget': 'Pago', 'notes': 'Antes'}
    assert result['again']['editedRows'] == [stage, {'id': '002', 'notes': 'Nota', '__before': {'notes': 'Antes'}}]
    clean = [{'id': one, 'STATUS': 'Revisión', 'notes': 'Antes'} for one in ('001', '002')]
    assert result['other'] == result['back'] == clean


def test_a_new_session_recovers_the_edits_of_the_page_until_they_are_discarded():
    """Más de dos minutos sin señal, o un reinicio: la sesión es otra y la página sigue abierta."""
    result = run_js(MOUNT + '''
const old = mount('a');
old.edit(0, 'notes', 'Nota');
const adopted = mount('k0', 's2', true);  // Su revisión volvió a empezar: la clave es otra.
adopted.edit(1, 'notes', 'Otra');
const kept = structuredClone(adopted.rows), blinked = mount('k0', 's2', true).rows, discarded = mount('k1', 's2').rows;
const open = mount('b', 's2');
open.edit(0, 'notes', 'Nota');
open.context.session = 's3'; open.context.first = true;  // La app se reinició con la tabla abierta.
open.edit(1, 'notes', 'Otra');
const live = open.sent();
console.log(JSON.stringify({sent: adopted.sent(), kept, blinked, discarded, live,
    login: mount('b', 's4').rows}));  // Alguien entró con contraseña en la misma página.
''', codes=[javascript(code) for code in COLLECT_AND_RESTORE])
    both = [{'id': one, 'STATUS': 'Revisión', 'notes': note} for one, note in (('001', 'Nota'), ('002', 'Otra'))]
    edits = [{'id': row['id'], 'notes': row['notes'], '__before': {'notes': 'Antes'}} for row in both]
    assert result['kept'] == result['blinked'] == both
    assert (result['sent']['editedRows'], result['sent']['born']) == (edits, 's1')
    assert (result['live']['editedRows'], result['live']['born']) == (edits, 's2')
    assert result['discarded'] == result['login'] == [{**row, 'notes': 'Antes'} for row in both]


def test_a_cell_put_back_as_it_was_stops_being_an_edit():
    """Seguía viajando: tras una sesión nueva pisaba lo que otra persona guardó en esa celda."""
    sent = run_js(MOUNT + '''
const table = mount('a'), sent = [];
const edit = (...cell) => { table.edit(...cell); sent.push(table.sent().editedRows); };
edit(0, 'STATUS', 'Pago', 'Pago'); edit(0, 'notes', 'Nota'); edit(0, 'STATUS', 'Revisión'); edit(0, 'notes', 'Antes');
console.log(JSON.stringify(sent));
''', codes=[javascript(code) for code in COLLECT_AND_RESTORE])
    assert sent[2:] == [[{'id': '001', 'notes': 'Nota', '__before': {'notes': 'Antes'}}], []]


def test_edits_whose_orders_left_the_table_still_reach_python():
    """Si ningún pedido editado sigue en la tabla, nada cambia en ella y el aviso no salía."""
    result = run_js(MOUNT + '''
const old = mount('a');
old.edit(0, 'notes', 'Nota');
console.log(JSON.stringify([mount('b', 's2', true, ['002']).sent(), mount('c', 's2', false, ['002']).sent()]));
''', codes=[javascript(code) for code in COLLECT_AND_RESTORE])
    assert result[0]['editedRows'] == [{'id': '001', 'notes': 'Nota', '__before': {'notes': 'Antes'}}] and result[1] is None
    options = interactions.configure_selection({'context': {}, 'columnDefs': []}, pd.DataFrame(), 'id', 'mesa_1')
    assert interactions.RESTORED_EVENT in options['onFirstDataRendered'].js_code


@pytest.mark.parametrize('module, render', [(apparatus_grid, 'render_grid'), (aligners_grid, 'render_aligners_grid')])
def test_both_grids_listen_when_edits_come_back_without_their_order(monkeypatch, module, render):
    heard = []
    monkeypatch.setattr(module, 'AgGrid', lambda *_, update_on, **__: heard.extend(update_on) or {})
    getattr(module, render)(pd.DataFrame({'Columna 1': [], 'No. Orden': []}), {'context': {}, 'columnDefs': []}, 'mesa_1')
    assert interactions.RESTORED_EVENT in heard


def test_an_edit_of_another_session_is_told_although_the_old_value_is_typed_again():
    """La hoja ya dice otra cosa: el aviso desaparecía y la pantalla mostraba lo que ya no es."""
    sent = run_js(MOUNT + '''
mount('a').edit(0, 'notes', 'Nota');
const adopted = mount('b', 's2', true);
adopted.edit(0, 'notes', 'Antes');
console.log(JSON.stringify(adopted.sent().editedRows));
''', codes=[javascript(code) for code in COLLECT_AND_RESTORE])
    assert sent == [{'id': '001', 'notes': 'Antes', '__before': {'notes': 'Antes'}}]


def test_an_edit_undone_after_reconnecting_does_not_travel():
    """En otra reconexión se avisaba que no se guardaría algo que nadie había capturado."""
    sent = run_js(MOUNT + '''
mount('a').edit(0, 'notes', 'Nota');
const adopted = mount('b', 's2', true);
adopted.edit(1, 'notes', 'Provisional');
adopted.edit(1, 'notes', 'Antes');
console.log(JSON.stringify(adopted.sent().editedRows.map(row => row.id)));
''', codes=[javascript(code) for code in COLLECT_AND_RESTORE])
    assert sent == ['001']


@pytest.mark.parametrize('before, now', [('25.1', '25.10'), ('2.50', '2.5'), ('007', '7')])
def test_a_text_that_only_looks_like_the_same_number_is_not_replaced(before, now):
    interactions.st.session_state[interactions.TABLES_KEY] = {'session': 's2', 'first': {}}
    row = {'id': '001', 'notes': 'Lista', '__before': {'notes': before}}
    edited = interactions.response_frame(pd.DataFrame([{'id': '001', 'notes': now}]),
                                         {'editedRows': [row], 'born': 's1'}, 'id')
    assert edited.attrs['lost'] == [f'- **001** · notes: capturaste «Lista» y ahora dice «{now}»']
    assert edited.loc[0, 'notes'] == now


def test_the_notice_shows_what_was_typed_and_ignores_the_zeros_google_drops():
    interactions.st.session_state[interactions.TABLES_KEY] = {'session': 's2', 'first': {}}
    grid = pd.DataFrame([{'id': '001', 'amount': 1700.5, 'notes': '$800', 'whole': 10}], dtype=object)
    typed = {'amount': '1700.50', 'notes': 'Pago $500 & debe $300\n\n- [x] *hoy*', 'whole': '100.50'}
    row = {'id': '001', **typed, '__before': dict.fromkeys(typed, '')}
    lost = interactions.response_frame(grid, {'editedRows': [row], 'born': 's1'}, 'id').attrs['lost']
    assert lost == [r'- **001** · notes: capturaste «Pago \$500 \& debe \$300 - \[x\] \*hoy\*» y ahora dice «\$800»',
                    '- **001** · whole: capturaste «100.50» y ahora dice «10»']


def test_edits_of_another_session_never_replace_what_someone_else_saved():
    interactions.st.session_state[interactions.TABLES_KEY] = {'session': 's2', 'first': {}}
    grid = pd.DataFrame([
        {'id': 'Polanco|001', 'patient': 'De otra persona', 'date': '29/12/2026 17:20', 'amount': 1500.0, 'notes': None}])
    row = {'id': 'Polanco|001', 'patient': 'Mío', 'date': '2026/12/29 17:20', 'amount': 1600, 'notes': 'Nota',
           '__before': {'patient': 'Ana', 'date': '17/12/2026 13:28', 'amount': 1500, 'notes': ''}}
    gone = {'id': 'Polanco|002', 'patient': 'Beto', '__before': {'patient': 'Ana'}}
    response = {'editedRows': [row, gone], 'born': 's1'}
    edited = interactions.response_frame(grid, response, 'id')
    # La fecha ya se había guardado igual; el adeudo y la nota nadie más los tocó.
    assert edited.iloc[0][['patient', 'amount', 'notes']].tolist() == ['De otra persona', 1600, 'Nota']
    assert len(edited) == 1
    conflict, missing = edited.attrs['lost']
    assert 'Polanco · 001** · patient: capturaste «Mío» y ahora dice «De otra persona»' in conflict
    assert 'Polanco · 002** no está en esta tabla' in missing and 'patient: «Beto»' in missing
    # En la misma sesión la comparación con la hoja se hace al guardar.
    same = interactions.response_frame(grid, {**response, 'born': 's2'}, 'id')
    assert not same.attrs['lost'] and same.iloc[0]['patient'] == 'Mío' and len(same) == 2


def test_a_table_unlocked_again_lets_its_columns_scroll():
    """Al descartar en la ficha se vuelven a mandar las columnas y quedaban todas fijas."""
    for id_column, build in GRIDS:
        grid = pd.DataFrame([{'SELECCIONAR': False, id_column: '001'}])
        options = interactions.configure_selection(build(grid), grid, id_column, 'mesa_1')
        assert options['onNewColumnsLoaded'] is interactions.PIN_WHAT_FITS


def test_a_new_table_goes_back_to_the_saved_cell_only_once():
    """Al volver de otra vista la persona ya estaba en otro lado: no se le mueve la tabla."""
    moves = run_js('''
const later = []; globalThis.setTimeout = (run, wait) => later.push([wait, run]);
const back = eval('(' + data.back + ')'), moves = [];
const mount = (table, extra) => {
    const nodes = ['001', '002'].map((id, rowIndex) => ({data: {id}, rowIndex}));
    const context = {idColumn: 'id', kind: 'mesa', table, session: 's1', ...extra};
    back({context, api: {getGridOption: () => context, forEachNode: callback => nodes.forEach(callback),
        ensureIndexVisible: index => moves.push(index), ensureColumnVisible: column => moves.push(column)}});
    later.splice(0).sort((a, b) => a[0] - b[0]).forEach(([, run]) => run());
    return moves.splice(0);
};
const saved = {scrollToId: '002', scrollToColumn: 'notes'};
console.log(JSON.stringify([mount('a', saved), mount('a', saved), mount('b', {}), mount('c', {scrollToColumn: 'notes'})]));
''', back=interactions.SCROLL_BACK)
    assert moves == [[1, 'notes', 1, 'notes'], [], [], ['notes', 'notes']]
    for id_column, build in GRIDS:
        options = build(pd.DataFrame([{'SELECCIONAR': False, id_column: '001'}]))
        assert javascript(interactions.JsCode(interactions.SCROLL_BACK)) in javascript(options['onGridReady'])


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
const edit = (field, value, extra = {}) => { const oldValue = row[field]; Object.assign(row, {[field]: value}, extra);
    return collect({eventData: {api, data: row, colDef: {field}, type: 'cellValueChanged', oldValue, newValue: value}}); };
edit('STATUS', 'PLANEACIÓN', {__manualStageTarget: 'PLANEACIÓN'});
edit('NOMBRE DOCTOR', undefined);
console.log(JSON.stringify(edit('DETALLE COMENTARIOS', 'Nota mía')));
''', collect=javascript(interactions.COLLECT_ROWS), row=old, id=id_column)
    assert payload['editedRows'] == [{id_column: '001', 'STATUS': 'PLANEACIÓN', '__manualStageTarget': 'PLANEACIÓN',
                                      'NOMBRE DOCTOR': None, 'DETALLE COMENTARIOS': 'Nota mía', '__before': {
                                          'STATUS': 'REVISIÓN DE ARCHIVOS', 'NOMBRE DOCTOR': 'Doctora',
                                          'DETALLE COMENTARIOS': ''}}]
    fresh = pd.DataFrame([{**old, 'NOMBRE PACIENTE': 'Nombre corregido por otra persona'}])
    edited = interactions.response_frame(fresh, payload, id_column)
    assert edited.attrs['manualStageTargets'] == {'001': 'PLANEACIÓN'}
    changes = (lab.workbench_changes(fresh, edited) if id_column == lab.ID_COLUMN
               else align.grid_changes(fresh, edited, {}))
    assert changes == [('001', {'STATUS': 'PLANEACIÓN', 'NOMBRE DOCTOR': '',
                                 'DETALLE COMENTARIOS': 'Nota mía'})]


GRIDS = [
    ('Columna 1', lambda grid: apparatus_grid.build_grid_options(
        grid, editable={'DETALLE COMENTARIOS'}, automatic=set(), stage_options={}, select_options={},
        date_values={}, datetime_columns=set(), palettes={}, time_zone='America/Mexico_City')),
    ('No. Orden', lambda grid: aligners_grid.build_aligners_grid_options(
        grid, editable={'DETALLE COMENTARIOS'}, automatic=set(), stage_options={}, select_options={},
        date_values={}, palettes={}, time_zone='America/Mexico_City')),
]


@pytest.mark.parametrize('id_column,build', GRIDS)
def test_comments_keep_their_lines_and_count_when_leaving_the_table(id_column, build):
    grid = pd.DataFrame([{'SELECCIONAR': False, id_column: '001', 'DETALLE COMENTARIOS': 'Uno\nDos'}])
    options = interactions.configure_selection(build(grid), grid, id_column)
    column = next(item for item in options['columnDefs'] if item['field'] == 'DETALLE COMENTARIOS')
    # El editor de una línea pega los renglones; el de varias corta a 200 si no se le dice otra cosa.
    assert column.get('cellEditor') == 'agLargeTextCellEditor' and column['cellEditorPopup']
    assert column['cellEditorParams']['maxLength'] == 50_000
    # Al tocar fuera de la tabla se confirma lo escrito, sólo si sigue abierta esa misma celda.
    stops = run_js('''
let leave, text = 'Uno', stops = 0, open = true;
const window = {addEventListener: (name, fn) => { leave = fn; }, removeEventListener() {}, frameElement: {},
 parent: {document: {}}}, node = {}, column = {};
const same = cell => open && cell.rowNodes[0] === node && cell.columns[0] === column;
eval('(' + data.started + ')')({node, column, value: 'Uno', api: {stopEditing: () => stops++,
    getCellEditorInstances: cell => same(cell) ? [{getValue: () => text}] : []}});
const count = () => { leave(); return stops; };
console.log(JSON.stringify([count(), (text = 'Uno y dos', count()), (open = false, count())]));
''', started=javascript(options['onCellEditingStarted']))
    assert stops == [0, 1, 1]


FAKE_DOM = '''
const setTimeout = later => { window.later = later; };
class Element {
 constructor(tag) { this.tag = tag; this.children = []; this.style = {}; this.listeners = {}; this.attrs = {}; this.value = ''; }
 appendChild(child) { this.children.push(child); }
 replaceChildren() { this.children = []; }
 setAttribute(name, value) { this.attrs[name] = value; }
 addEventListener(name, fn) { this.listeners[name] = fn; }
 focus() {}
}
const document = {createElement: tag => new Element(tag)};
const window = {frameElement: {}, parent: {document: {}}, listeners: {},
 addEventListener(name, fn) { this.listeners[name] = fn; },
 removeEventListener(name) { delete this.listeners[name]; }};
'''
APPARATUS_DOM = FAKE_DOM.replace('class Element {', '''class Element {
 append(...children) { this.children.push(...children); }
 querySelector(name) { return this.children.find(child => '.' + child.className === name); }
 get dataset() { return this.data ||= {}; }''')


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
    result = run_js(APPARATUS_DOM + '''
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


def test_what_was_chosen_without_apply_is_kept_when_pressing_outside_the_table():
    """Guardar cambios está fuera de la tabla: el cuadro abierto se perdía al volver a crearla."""
    grid = pd.DataFrame([{'SELECCIONAR': False, 'Columna 1': '001', 'DETALLE COMENTARIOS': ''}])
    options = interactions.configure_selection(GRIDS[0][1](grid), grid, 'Columna 1')
    result = run_js(APPARATUS_DOM + '''
const [DateEditor, Apparatus, Options, started] = data.codes.map(code => eval('(' + code + ')'));
const files = {multiple: true, values: ['STLs', 'TOMO'], labels: {}, colors: {}, aliases: {}};
const open = (Editor, value, choose) => {
 let editor = new Editor(), closed = 0;
 const params = {value, initialValues: {}, colDef: {field: 'files', headerName: 'Fecha'}, node: {}, column: {},
  context: {dropdowns: {files}, apparatusOptions: ['MSE', 'TIGER']}, stopEditing: () => closed++,
  api: {getCellEditorInstances: () => editor ? [editor] : [], stopEditing: () => closed++}};
 editor.init(params); started(params);
 if (choose) choose(editor);
 window.listeners.blur();
 const seen = {closed, value: editor.getValue()};
 editor = null; window.listeners.blur();  // Ya cerrado, deja de escuchar.
 return {...seen, listening: Boolean(window.listeners.blur)};
};
const type = value => editor => { editor.date.value = value; editor.date.checkValidity = () => true; editor.date.listeners.input(); };
console.log(JSON.stringify({
 date: open(DateEditor, '', type('2026-12-28')), empty: open(DateEditor, null, type('')),
 apparatus: open(Apparatus, 'MSE', editor => editor.options.find(option => option.dataset.option === 'TIGER')
  .listeners.click({preventDefault() {}})),
 options: open(Options, 'STLs', editor => editor.list.children[1].listeners.click()),
 untouched: open(Options, 'STLs,TOMO')}));
''', codes=[javascript(js) for js in (apparatus_grid.date_editor(), apparatus_grid.apparatus_editor(),
                                       dropdown.dropdown_js('editor'), options['onCellEditingStarted'])])
    assert {name: (seen['closed'], seen['value']) for name, seen in result.items()} == {
        'date': (1, '2026/12/28'), 'empty': (0, ''), 'apparatus': (1, 'MSE + TIGER'),
        'options': (1, 'STLs, TOMO'), 'untouched': (0, 'STLs,TOMO')}  # Sin elegir nada sigue abierto y sin cambios.
    assert not any(seen['listening'] for seen in result.values())


def test_a_popup_stays_open_while_the_focus_goes_to_the_calendar_or_another_program():
    """Con la fecha elegida y sin la hora, se cerraba y quedaba la fecha nueva con la hora de antes."""
    grid = pd.DataFrame([{'SELECCIONAR': False, 'Columna 1': '001', 'DETALLE COMENTARIOS': ''}])
    options = interactions.configure_selection(GRIDS[0][1](grid), grid, 'Columna 1')
    closed = run_js(FAKE_DOM + '''
let closed = 0;
eval('(' + data.started + ')')({node: {}, column: {}, value: 'Antes', api: {stopEditing: () => closed++,
    getCellEditorInstances: () => [{getValue: () => 'Después'}]}});
const seen = [], page = window.parent.document;
page.activeElement = window.frameElement;  // La página sigue señalando a la tabla.
window.listeners.blur({}); seen.push(closed); window.later(); seen.push(closed);
window.listeners.blur({}); page.activeElement = {};  // Avisó antes de mover el foco.
window.later(); seen.push(closed);
window.listeners.blur({}); seen.push(closed);
console.log(JSON.stringify(seen));
''', started=javascript(options['onCellEditingStarted']))
    assert closed == [0, 0, 1, 2]


@pytest.mark.parametrize('width, fixed', [
    (0, 'SELECCIONAR|ORIGEN|No. Orden|SEMÁFORO|STATUS'), (350, 'SELECCIONAR|No. Orden'),
    (660, 'SELECCIONAR|ORIGEN|No. Orden'), (800, 'SELECCIONAR|ORIGEN|No. Orden|SEMÁFORO|STATUS')])
def test_fixed_columns_always_leave_room_to_scroll_the_others(width, fixed):
    result = run_js('''
const document = {documentElement: {clientWidth: data.width}};
const sizes = {SELECCIONAR: 62, ORIGEN: 121, 'No. Orden': 96, 'SEMÁFORO': 116, STATUS: 184};
const columns = Object.entries(sizes).map(([id, size]) => (
 {pinned: 'left', getColId: () => id, getActualWidth: () => size, getPinned() { return this.pinned; }}));
const api = {getAllDisplayedColumns: () => columns, getColumn: id => columns.find(column => column.getColId() === id),
 applyColumnState: ({state}) => state.forEach(({colId, pinned}) => { api.getColumn(colId).pinned = pinned; })};
const context = {}, fit = eval('(' + data.fit + ')');
fit({api, context}); fit({api, context});  // Girar el celular vuelve a llamarla.
console.log(JSON.stringify(columns.filter(column => column.pinned).map(column => column.getColId())));
''', width=width, fit=javascript(interactions.PIN_WHAT_FITS))
    assert result == fixed.split('|')
    for id_column, build in GRIDS:
        options = build(pd.DataFrame([{'SELECCIONAR': False, id_column: '001', 'DETALLE COMENTARIOS': ''}]))
        assert options['onGridSizeChanged'] is options['onColumnResized'] is interactions.PIN_WHAT_FITS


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
let focused = 0; editor.gui.focus = () => focused++;
editor.list.children[1].listeners.click();
const added = editor.getValue();
const beforeApply = commits;
editor.gui.children[3].children[1].listeners.click();
const chips = new Chips(); chips.init({...params, value: added});
editor.gui.children[3].children[2].listeners.click();
console.log(JSON.stringify({added, beforeApply, commits, focused: focused && editor.gui.tabIndex, cancelled: editor.getValue(),
 chips: chips.gui.children.map(c => ({label: c.textContent, color: c.style.backgroundColor}))}));
''', editor=javascript(dropdown.dropdown_js('editor')), renderer=javascript(dropdown.dropdown_js('renderer')))
    assert result['added'] == 'STLs, Foto, lateral, TOMO'
    assert result['beforeApply'] == 0
    assert result['focused'] == -1  # Sin foco en el cuadro, Escape ya no cancelaba lo marcado.
    assert result['cancelled'] == 'STLs, Foto, lateral'
    assert [chip['label'] for chip in result['chips']] == ['📁 STLs', '📁 Foto, lateral', '📁 TOMO']
    assert all(chip['color'] == '#DBEAFE' for chip in result['chips'])
