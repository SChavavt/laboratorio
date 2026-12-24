"""Regresiones de aislamiento de hojas y alta de órdenes, sin datos ni writes reales."""
import copy
import sys
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import alineadores_pg as app


FORM_CATALOG = {
    'PRODUCTO': ['CONVENC.', 'GRAPHY'], 'TIPO': ['ARTTDLAB', 'MARCA BLANCA'],
    'ETAPA SOLICITUD': ['NUEVO', 'REFIN'], 'VENDEDOR': ['JIMENA', 'MICHELLE'],
    'SERVICIO': ['PLANEACIÓN', 'PLAN+CONFEC.'],
    'PAQUETE MARCA BLANCA': ['Lite', 'NO APLICA '],
    'ARCHIVOS RECIBIDOS': ['STLs', 'TOMO'],
}


class Sheet:
    def __init__(self, values):
        self.values = copy.deepcopy(values)
        self.appends = []
        self.batches = []
        self.id = id(self)
        self.spreadsheet = self

    def get_all_values(self):
        return copy.deepcopy(self.values)

    def row_values(self, index):
        return self.values[index - 1] if len(self.values) >= index else []

    def append_row(self, row, **kwargs):
        self.values.append(row)
        self.appends.append(kwargs)

    def batch_update(self, body):
        self.batches.append(body)
        for request in body['requests']:
            append = request['appendCells']
            assert append['sheetId'] == self.id
            assert append['fields'] == 'userEnteredValue'
            for row in append['rows']:
                self.values.append([cell['userEnteredValue']['stringValue'] for cell in row['values']])

    def update_cells(self, cells, **kwargs):
        for cell in cells:
            row = self.values[cell.row - 1]
            row.extend([''] * max(0, cell.col - len(row)))
            row[cell.col - 1] = cell.value

    def batch_format(self, formats):
        pass


@pytest.fixture
def sheets(monkeypatch):
    headers = [app.ID_COLUMN, app.STATUS_COLUMN, app.PRODUCT_COLUMN,
               'NOMBRE DOCTOR', 'NOMBRE PACIENTE', 'ADEUDO', 'FECHA ENVÍO',
               'FECHA ENVÍO', 'FECHA DE RECEPCIÓN']
    order = ['001', 'REVISIÓN DE ARCHIVOS', 'Graphy', 'Doctor demo', 'Paciente demo',
             '500', 'primero', 'segundo', '2026-09-23']
    data = {name: Sheet([[], headers, order]) for name in (app.SHEET_ORDERS, app.SHEET_POLANCO)}
    data.update({name: Sheet([app.TIMES_HEADERS]) for name in (app.SHEET_TIMES, app.SHEET_POLANCO_TIMES)})
    monkeypatch.setattr(app.st, 'session_state', {})
    def get_worksheet(name):
        return data[name]
    get_worksheet.clear = lambda *_: None
    monkeypatch.setattr(app, 'get_worksheet', get_worksheet)
    app.read_order_values.clear()
    app.read_times_values.clear()
    app._ensure_times_headers.clear()
    yield data
    app.read_order_values.clear()
    app.read_times_values.clear()
    app._ensure_times_headers.clear()


def definitions():
    return app.parse_process_matrix([['Graphy', ''], ['Fases', 'Tiempo'],
                                    ['REVISIÓN DE ARCHIVOS', '<1 dia'], ['ENVIADO', '']])


@pytest.mark.parametrize('user', ['Juan', 'Paula'])
@pytest.mark.parametrize('sheet_name', [app.SHEET_ORDERS, app.SHEET_POLANCO])
def test_limited_users_create_orders_with_initial_timer_only_in_selected_sheet(sheets, user, sheet_name):
    app.st.session_state['aligners_order_sheet'] = sheet_name
    identifier, warning = app.create_order({app.PRODUCT_COLUMN: 'Graphy',
        'NOMBRE DOCTOR': 'Doctor nuevo', 'NOMBRE PACIENTE': 'Paciente nuevo'}, user, definitions())
    assert not warning
    assert sheets[sheet_name].values[-1][0] == identifier
    assert sheets[sheet_name].values[-1][1] == 'REVISIÓN DE ARCHIVOS'
    times = sheets[app.current_times_sheet()].values
    assert len(times) == 2
    assert times[-1][app.TIMES_HEADERS.index('USUARIO')] == user
    other = app.SHEET_POLANCO if sheet_name == app.SHEET_ORDERS else app.SHEET_ORDERS
    assert len(sheets[other].values) == 3


def test_polanco_edit_and_create_never_write_other_sheet(sheets):
    before = copy.deepcopy(sheets[app.SHEET_ORDERS].values)
    app.st.session_state['aligners_order_sheet'] = app.SHEET_POLANCO
    result = app.update_order_row('001', {'ADEUDO': '250', 'FECHA ENVÍO_2': 'tercero'})
    assert result['success']
    assert sheets[app.SHEET_POLANCO].values[2][5:8] == ['250', 'primero', 'tercero']
    identifier, warning = app.create_order({app.ID_COLUMN: '002', app.PRODUCT_COLUMN: 'Graphy',
        'NOMBRE DOCTOR': 'Doctor ejemplo', 'NOMBRE PACIENTE': 'Paciente ejemplo', 'ADEUDO': '700'},
        'Jime', definitions())
    assert identifier == f'{app.app_today():%d%m%Y}-001'
    assert warning == ''
    assert sheets[app.SHEET_POLANCO].values[-1][5] == '700'
    assert len(sheets[app.SHEET_POLANCO_TIMES].values) == 2
    assert len(sheets[app.SHEET_TIMES].values) == 1
    assert sheets[app.SHEET_ORDERS].values == before
    assert sheets[app.SHEET_POLANCO].batches[0]['requests'][0]['appendCells']['fields'] == 'userEnteredValue'
    second, _ = app.create_order({app.ID_COLUMN: '002', app.PRODUCT_COLUMN: 'Graphy',
        'NOMBRE DOCTOR': 'Doctor ejemplo', 'NOMBRE PACIENTE': 'Paciente ejemplo'}, 'Jime', definitions())
    assert second == f'{app.app_today():%d%m%Y}-002'
    assert len(sheets[app.SHEET_POLANCO].values) == 5


def test_cached_reads_snapshots_and_resets_are_isolated(sheets, monkeypatch):
    sheets[app.SHEET_POLANCO].values[2][5] = 'POLANCO'
    monkeypatch.setattr(app, 'read_process_definitions', definitions)
    normal = app.get_snapshot('Jime')
    app.st.session_state['aligners_order_sheet'] = app.SHEET_POLANCO
    polanco = app.get_snapshot('Jime')
    assert normal['orders'].iloc[0]['ADEUDO'] == '500'
    assert polanco['orders'].iloc[0]['ADEUDO'] == 'POLANCO'
    assert 'ADEUDO' in app.tracking_columns(polanco['table'].columns)
    assert '_SHEET_ROW' not in app.tracking_columns(polanco['table'].columns)
    app.reset_workbench()
    assert app.st.session_state['aligners_snapshot'] is normal
    assert 'polanco_aligners_snapshot' not in app.st.session_state
    app.st.session_state['aligners_order_sheet'] = app.SHEET_ORDERS
    assert app.get_snapshot('Jime') is normal


def test_create_without_folio_and_log_failure_does_not_claim_order_failed(sheets, monkeypatch):
    def fail(**kwargs):
        raise RuntimeError('bitácora no disponible')
    monkeypatch.setattr(app, 'register_status_change', fail)
    identifier, warning = app.create_order({app.PRODUCT_COLUMN: 'Graphy',
        'NOMBRE DOCTOR': 'Doctor ejemplo', 'NOMBRE PACIENTE': 'Paciente ejemplo'}, 'Jime', definitions())
    assert identifier == f'{app.app_today():%d%m%Y}-001'
    assert 'sí se guardó' in warning
    assert len(sheets[app.SHEET_ORDERS].values) == 4
    assert len(sheets[app.SHEET_POLANCO].values) == 3


@pytest.mark.parametrize('sheet_name', [app.SHEET_ORDERS, app.SHEET_POLANCO])
def test_sparse_table_two_cases_same_doctor_append_in_creation_order(sheets, sheet_name):
    class SparseSheet(Sheet):
        def append_row(self, row, **kwargs):
            # Sheets can locate the end of a logical table before later rows.
            if kwargs.get('insert_data_option') == 'INSERT_ROWS':
                self.values.insert(3, row)
            elif len(self.values) > 3:
                self.values[3] = row
            else:
                self.values.append(row)
            self.appends.append(kwargs)

    app.st.session_state['aligners_order_sheet'] = sheet_name
    sheet = SparseSheet(sheets[sheet_name].values)
    sheets[sheet_name] = sheet
    # A blank row, a preassigned folio, then an existing case after the gap.
    sheet.values.extend([[], ['002'], ['003', 'REVISIÓN DE ARCHIVOS', 'Graphy',
                                     'Doctor anterior', 'Paciente anterior']])
    before = copy.deepcopy(sheet.values)
    identifiers = []
    for patient in ['Paciente primero', 'Paciente segundo']:
        identifier, warning = app.create_order({app.PRODUCT_COLUMN: 'Graphy',
            'NOMBRE DOCTOR': 'Misma doctora', 'NOMBRE PACIENTE': patient}, 'Jime', definitions())
        identifiers.append(identifier)
        assert not warning
    assert identifiers[0] != identifiers[1]
    assert sheet.values[0] == before[0]
    assert sheet.values[1][:len(before[1])] == before[1]
    assert sheet.values[2:len(before)] == before[2:]
    assert [row[4] for row in sheet.values[len(before):]] == ['Paciente primero', 'Paciente segundo']
    assert [row[0] for row in sheet.values[len(before):]] == identifiers
    table = app.build_tracking_table(app.read_orders_df(), app.read_times_df(), definitions())
    new_cases = table[table[app.ID_COLUMN].isin(identifiers)]
    assert len(new_cases) == 2
    assert set(new_cases['SEMÁFORO']) == {'🟢 En tiempo'}


def test_create_reserves_folios_from_orphan_history(sheets):
    reserved = f'{app.app_today():%d%m%Y}-001'
    sheets[app.SHEET_TIMES].values.append(['1', reserved])
    identifier, warning = app.create_order({app.PRODUCT_COLUMN: 'Graphy',
        'NOMBRE DOCTOR': 'Doctor demo', 'NOMBRE PACIENTE': 'Paciente nuevo'}, 'Jime', definitions())
    assert identifier == f'{app.app_today():%d%m%Y}-002'
    assert not warning


def test_create_does_not_report_success_when_readback_is_missing(sheets, monkeypatch):
    monkeypatch.setattr(sheets[app.SHEET_ORDERS], 'batch_update', lambda *args, **kwargs: None)
    with pytest.raises(ValueError, match='No se pudo verificar'):
        app.create_order({app.PRODUCT_COLUMN: 'Graphy', 'NOMBRE DOCTOR': 'Doctor demo',
                          'NOMBRE PACIENTE': 'Paciente nuevo'}, 'Jime', definitions())
    assert len(sheets[app.SHEET_TIMES].values) == 1


def test_legacy_numeric_log_is_closed_and_new_folio_stays_text(sheets):
    times = sheets[app.SHEET_TIMES]
    old = {app.ID_COLUMN: '1', 'ID_LOG': '1', app.PRODUCT_COLUMN: 'Graphy',
           app.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS', 'FECHA_INICIO': '2026-09-23',
           'HORA_INICIO': '10:00:00'}
    times.values.append([old.get(header, '') for header in app.TIMES_HEADERS])
    app.register_status_change(identifier='001', product='Graphy', previous_status='REVISIÓN DE ARCHIVOS',
        new_status='REVISIÓN DE ARCHIVOS', current_user='Jime', definitions=definitions())
    assert times.values[1][app.TIMES_HEADERS.index('FECHA_FIN')]
    assert times.values[2][app.TIMES_HEADERS.index(app.ID_COLUMN)] == '001'
    assert times.appends[-1]['value_input_option'] == 'RAW'
    assert times.appends[-1]['insert_data_option'] == 'INSERT_ROWS'


def test_pending_polanco_changes_block_tab_switch(sheets):
    app.st.session_state.update({'aligners_order_sheet': app.SHEET_POLANCO,
        'aligners_active_tab': app.POLANCO_TAB_LABEL,
        'aligners_primary_tabs_Jime': '📋 Seguimiento',
        'polanco_aligners_editor_key': 'polanco_grid',
        'polanco_aligners_editor_baseline': pd.DataFrame([{app.ID_COLUMN: '001', 'ADEUDO': '500'}]),
        'polanco_grid': {'rows': [{app.ID_COLUMN: '001', 'ADEUDO': '250'}]}})
    app.guard_tracking_tab_change('Jime')
    assert app.st.session_state['aligners_primary_tabs_Jime'] == app.POLANCO_TAB_LABEL
    assert app.st.session_state['aligners_tab_warning']


def test_empty_polanco_has_closed_form_and_creates_on_correct_sheet():
    from streamlit.testing.v1 import AppTest
    script = f'''
import sys
sys.path.insert(0, {str(Path(__file__).resolve().parents[1])!r})
import streamlit as st
import pandas as pd
import alineadores_pg as app
from unittest.mock import patch
snapshot = {{'user': 'Jime', 'definitions': app.parse_process_matrix(
    [['Graphy', ''], ['Fases', 'Tiempo'], ['REVISIÓN DE ARCHIVOS', '<1 dia']]),
    'orders': pd.DataFrame(), 'times': pd.DataFrame(), 'table': pd.DataFrame(columns=app.COMPUTED_COLUMNS), 'at': app.app_now()}}
def create(values, user, definitions, **kwargs):
    st.session_state['created_in'] = app.current_order_sheet()
    st.session_state['created_values'] = values
    return 'POL-DEMO', ''
with patch.object(app, 'ensure_times_headers', lambda: None), \\
     patch.object(app, 'get_snapshot', lambda _: snapshot), \\
     patch.object(app, 'get_order_form_catalog', lambda: {FORM_CATALOG!r}), \\
     patch.object(app, 'create_order', create):
    st.session_state['aligners_primary_tabs_Jime'] = st.session_state.get('test_tab', '📋 Seguimiento')
    if st.session_state.get('test_open'):
        st.session_state['polanco_aligners_new_expander'] = True
    app.render_app_tabs('Jime')
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    assert not at.text_input
    at.session_state['test_tab'] = app.POLANCO_TAB_LABEL
    at.run()
    assert not at.exception
    assert not at.text_input
    at.session_state['test_open'] = True
    at.run()
    assert not at.exception
    assert any(item.label == '💰 ADEUDO' for item in at.number_input)
    assert len(at.text_input) == 2
    assert not any('Orden' in item.label for item in at.text_input)
    assert len(at.selectbox) == 6
    files = next(item for item in at.multiselect if 'ARCHIVOS RECIBIDOS' in item.label)
    files.select('STLs').select('TOMO')
    product = next(item for item in at.selectbox if 'PRODUCTO' in item.label)
    assert product.options == ['🔵 CONVENC.', '🟠 GRAPHY']
    product.select('GRAPHY')
    for item in at.text_input:
        if 'NOMBRE DOCTOR' in item.label or 'NOMBRE PACIENTE' in item.label:
            item.input('Ejemplo')
    next(button for button in at.button if button.label == '💾 Guardar nueva orden').click().run()
    assert not at.exception
    assert at.session_state['created_in'] == app.SHEET_POLANCO
    assert at.session_state['created_values']['NOMBRE PACIENTE'] == 'Ejemplo'
    assert at.session_state['created_values']['ARCHIVOS RECIBIDOS'] == 'STLs, TOMO'


@pytest.mark.parametrize('sheet_name,times_name,other_name', [
    (app.SHEET_ORDERS, app.SHEET_TIMES, app.SHEET_POLANCO),
    (app.SHEET_POLANCO, app.SHEET_POLANCO_TIMES, app.SHEET_ORDERS),
])
def test_reactivating_sent_order_returns_it_to_active_table(
        sheets, monkeypatch, sheet_name, times_name, other_name):
    monkeypatch.setattr(app, 'read_process_definitions', definitions)
    sheets[sheet_name].values[2][1] = 'ENVIADO'
    other_before = copy.deepcopy(sheets[other_name].values)
    app.st.session_state['aligners_order_sheet'] = sheet_name
    snapshot = app.get_snapshot('Jime')
    assert snapshot['table'].empty
    assert list(snapshot['sent'][app.ID_COLUMN]) == ['001']

    grid = app.display_workbench_df(snapshot['sent'], snapshot['definitions'])
    edited = grid.copy()
    edited.loc[0, app.STATUS_COLUMN] = app.status_display_value('REVISIÓN DE ARCHIVOS')
    saved, errors = app.save_workbench_changes(
        snapshot['sent'], grid, edited, 'Jime', snapshot['definitions'], reactivate=True)

    assert (saved, errors) == (['001'], [])
    assert sheets[sheet_name].values[2][1] == 'REVISIÓN DE ARCHIVOS'
    log = dict(zip(app.TIMES_HEADERS, sheets[times_name].values[-1]))
    assert log[app.STATUS_COLUMN] == 'REVISIÓN DE ARCHIVOS'
    assert 'ENVIADO → REVISIÓN DE ARCHIVOS' in log['COMENTARIOS_CAMBIO']
    assert 'histórico de Enviados' in log['COMENTARIOS_CAMBIO']
    assert sheets[other_name].values == other_before
    refreshed = app.get_snapshot('Jime')
    assert list(refreshed['table'][app.ID_COLUMN]) == ['001']
    assert refreshed['sent'].empty


def test_old_snapshot_without_sent_archive_is_rebuilt(sheets, monkeypatch):
    monkeypatch.setattr(app, 'read_process_definitions', definitions)
    app.st.session_state['aligners_snapshot'] = {'user': 'Jime', 'table': pd.DataFrame()}
    assert 'sent' in app.get_snapshot('Jime')


def test_native_table_catalog_includes_unused_options_and_keeps_raw_values():
    metadata = {'sheets': [{'properties': {'title': name}, 'tables': [{
        'range': {'startRowIndex': 1}, 'columnProperties': [
            {'columnName': column, 'dataValidationRule': {'condition': {
                'type': 'ONE_OF_LIST', 'values': [{'userEnteredValue': option} for option in options]}}}
            for column, options in FORM_CATALOG.items()]}]}
        for name in (app.SHEET_ORDERS, app.SHEET_POLANCO)]}
    result = app.parse_order_form_catalogs(metadata)
    assert result[app.SHEET_POLANCO] == FORM_CATALOG
    assert result[app.SHEET_ORDERS]['PAQUETE MARCA BLANCA'][-1] == 'NO APLICA '
    assert app.new_order_option_label('PAQUETE MARCA BLANCA', 'NO APLICA ') == '⚪ NO APLICA'


def test_catalog_is_read_once_and_scoped_to_each_sheet(sheets, monkeypatch):
    calls = []
    monkeypatch.setattr(app, 'configured_spreadsheet_id', lambda: 'demo')
    def read(identifier):
        calls.append(identifier)
        return {app.SHEET_ORDERS: {**FORM_CATALOG, 'VENDEDOR': [
                    'JIMENA', 'MICHELLE', 'KAREN JACQUIE', 'KAREN JACKIE', 'KAREN ORTEGA', 'ANA KAREN', 'JUAN', 'Ignacio']},
                app.SHEET_POLANCO: {**FORM_CATALOG, 'VENDEDOR': ['POLANCO DEMO']}}
    monkeypatch.setattr(app, 'read_order_form_catalogs', read)
    assert app.get_order_form_catalog()['VENDEDOR'] == [*app.dropdown_fields.APP_VENDORS, 'JUAN']
    app.st.session_state['aligners_order_sheet'] = app.SHEET_POLANCO
    assert app.get_order_form_catalog()['VENDEDOR'] == [
        *app.dropdown_fields.APP_VENDORS, 'POLANCO DEMO']
    app.get_order_form_catalog()
    assert calls == ['demo']


def test_new_aligner_form_shows_each_karen_once_with_the_requested_name():
    from streamlit.testing.v1 import AppTest
    catalog = {**FORM_CATALOG, 'VENDEDOR': [
        'JIMENA', 'JUAN', 'MICHELLE', 'IGNACIO', 'LESLY', 'ALEX', 'JIME',
        'KAREN JACQUIE', 'KAREN ORTEGA', 'KAREN JACKIE', 'ANA KAREN', 'SANTIAGO']}
    script = f'''
import sys
sys.path.insert(0, {str(Path(__file__).resolve().parents[1])!r})
from unittest.mock import patch
import alineadores_pg as app
with patch.multiple(app,
    configured_spreadsheet_id=lambda: 'demo',
    read_order_form_catalogs=lambda _: {{app.SHEET_ORDERS: {catalog!r}}}):
    app.render_new_order('Jime', {{'definitions': {{}}}})
'''
    at = AppTest.from_string(script).run()
    assert not at.exception
    vendor = next(item for item in at.selectbox if 'VENDEDOR' in item.label)
    assert vendor.options == [app.new_order_option_label('VENDEDOR', value)
                              for value in (*app.dropdown_fields.APP_VENDORS, 'JUAN')]
    assert vendor.options.count('👤 KAREN JACQUIE') == 1
    assert vendor.options.count('👤 ANA KAREN') == 1
    assert all(label.isupper() for label in vendor.options)
    assert len(set(vendor.options)) == len(vendor.options)
    vendor.select('ANA KAREN').run()
    assert not at.exception
    assert next(item for item in at.selectbox if 'VENDEDOR' in item.label).value == 'ANA KAREN'


def test_invalid_dropdown_value_is_rejected_before_writing(sheets):
    with pytest.raises(ValueError, match='catálogo'):
        app.create_order({'PRODUCTO': 'GRAPHY', 'NOMBRE DOCTOR': 'Demo',
                          'NOMBRE PACIENTE': 'Demo', 'VENDEDOR': 'NO CONFIGURADO'},
                         'Jime', definitions(), catalog=FORM_CATALOG)
    assert not sheets[app.SHEET_ORDERS].appends
    assert not sheets[app.SHEET_ORDERS].batches


def test_dropdown_raw_values_written_without_visual_prefixes(sheets):
    sheet = sheets[app.SHEET_ORDERS]
    sheet.values[1].extend(['VENDEDOR', 'PAQUETE MARCA BLANCA'])
    app.create_order({'PRODUCTO': 'GRAPHY', 'NOMBRE DOCTOR': 'Demo',
                      'NOMBRE PACIENTE': 'Demo', 'VENDEDOR': 'JIMENA',
                      'PAQUETE MARCA BLANCA': 'NO APLICA '},
                     'Jime', definitions(), catalog=FORM_CATALOG)
    assert [sheet.values[-1][sheet.values[1].index(column)]
            for column in ['VENDEDOR', 'PAQUETE MARCA BLANCA']] == ['JIMENA', 'NO APLICA ']
    assert sheet.values[-1][2] == 'GRAPHY'


def test_multiple_files_are_validated_and_written_as_native_values(sheets):
    sheet = sheets[app.SHEET_ORDERS]
    sheet.values[1].append('ARCHIVOS RECIBIDOS')
    values = {'PRODUCTO': 'GRAPHY', 'NOMBRE DOCTOR': 'Demo',
              'NOMBRE PACIENTE': 'Demo', 'ARCHIVOS RECIBIDOS': 'STLs, TOMO'}
    app.create_order(values, 'Jime', definitions(), catalog=FORM_CATALOG)
    assert sheet.values[-1][sheet.values[1].index('ARCHIVOS RECIBIDOS')] == 'STLs, TOMO'
    before = copy.deepcopy(sheet.values)
    with pytest.raises(ValueError, match='catálogo'):
        app.create_order({**values, 'ARCHIVOS RECIBIDOS': 'STLs, INVÁLIDO'},
                         'Jime', definitions(), catalog=FORM_CATALOG)
    assert sheet.values == before
