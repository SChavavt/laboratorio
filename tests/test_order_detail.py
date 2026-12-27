"""Regresiones de edición por identidad, borradores y permisos de acciones en lote."""
from datetime import date, datetime
from pathlib import Path
import sys

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import order_detail as detail
import lab_pg as lab
import alineadores_pg as align
from workbench_grid import BUSINESS_ORDER as APPARATUS_PINNED
from aligners_grid import BUSINESS_ORDER as ALIGNERS_PINNED


ROOT = str(Path(__file__).resolve().parents[1])


@pytest.fixture(autouse=True)
def restore_demo_overrides():
    # AppTest comparte los módulos importados con pytest; sus fakes no deben
    # sobrevivir al caso que los instaló ni sustituir el backend de otras pruebas.
    overrides = {
        lab: ('require_authenticated_user', 'workbench_tab_options', 'ensure_tiempos_headers',
              'read_sheet_df', 'get_latest_estefano_files', 'get_workbench_form_catalog', 'save_workbench_changes'),
        align: ('get_order_form_catalog', 'save_workbench_changes'),
    }
    original = {(module, name): getattr(module, name) for module, names in overrides.items() for name in names}
    yield
    for (module, name), value in original.items():
        setattr(module, name, value)


def test_fields_start_with_pinned_business_columns_and_exclude_computed_and_totals():
    columns = [lab.ID_COLUMN, *APPARATUS_PINNED, 'VENDEDOR', 'FECHA ENVÍO', 'SEMÁFORO', '_SHEET_ROW']
    assert detail.detail_columns(columns, lab.workbench_editable_columns('Jime', columns), APPARATUS_PINNED) == [*APPARATUS_PINNED, 'VENDEDOR', 'FECHA ENVÍO']
    columns = [align.ID_COLUMN, *ALIGNERS_PINNED, 'SERVICIO', 'FECHA ENVÍO_2', 'Total_2', '_SHEET_ROW']
    assert detail.detail_columns(columns, align.aligners_editable_columns(columns), ALIGNERS_PINNED) == [*ALIGNERS_PINNED, 'SERVICIO', 'FECHA ENVÍO_2']


@pytest.mark.parametrize('module', ['lab_pg', 'alineadores_pg'])
@pytest.mark.parametrize('historic,canonical', [('JIMENA', 'JIME'), ('ALEX', 'ALEJANDRO'),
    ('KAREN JACKIE', 'KAREN JACQUIE'), ('KAREN JAQUIE', 'KAREN JACQUIE'), ('KAREN ORTEGA', 'ANA KAREN')])
def test_vendor_editor_shows_one_name_and_keeps_history_when_another_field_is_saved(module, historic, canonical):
    at = AppTest.from_string(f'''
import sys
sys.path.insert(0, {ROOT!r})
import streamlit as st
import pandas as pd
import dropdown_fields as dropdown
import order_detail as detail
import {module} as app
catalog = dropdown.with_app_vendors({{'VENDEDOR': ['JIMENA', 'JIME', 'ALEX', 'ALEJANDRO', 'SANTIAGO',
    'KAREN JACKIE', 'KAREN JACQUIE', 'KAREN ORTEGA', 'ANA KAREN']}})
row = pd.Series({{'id': '001', 'NOMBRE DOCTOR': 'Doctora anterior', 'VENDEDOR': {historic!r}}})
result = detail.render_editor(row, namespace='vendor_demo', id_column='id',
    columns=['NOMBRE DOCTOR', 'VENDEDOR'], catalog=catalog,
    labels={{'NOMBRE DOCTOR': 'Doctor', 'VENDEDOR': 'VENDEDOR'}},
    option_label=app.{'workbench_form_option_label' if module == 'lab_pg' else 'new_order_option_label'}, palettes={{}},
    parse_date=lambda value: None, format_date=lambda value: str(value),
    equivalent=app.{'values_equivalent_for_column' if module == 'lab_pg' else 'values_equivalent'})
if result:
    st.session_state['saved'] = result
''').run()
    assert not at.exception
    vendor = next(item for item in at.selectbox if item.label == 'VENDEDOR')
    assert vendor.value == canonical
    labeler = lab.workbench_form_option_label if module == 'lab_pg' else align.new_order_option_label
    assert vendor.options == ['— Sin dato —', *[labeler('VENDEDOR', value) for value in lab.VENDEDOR_OPTIONS]]
    assert vendor.options.count(labeler('VENDEDOR', canonical)) == 1
    assert any(value.endswith('KAREN JACQUIE') for value in vendor.options)
    assert any(value.endswith('ANA KAREN') for value in vendor.options)
    assert all(label.isupper() for label in vendor.options[1:])
    next(item for item in at.text_input if item.label == 'Doctor').input('Doctora corregida').run()
    next(item for item in at.button if 'Guardar este pedido' in item.label).click().run()
    assert not at.exception
    baseline, delta = at.session_state['saved']
    assert baseline['VENDEDOR'] == historic
    assert delta == {'NOMBRE DOCTOR': 'Doctora corregida'}


def test_catalog_reads_unused_values_and_cell_validation_without_private_row_values():
    metadata = {'sheets': [{'properties': {'title': 'Pedidos'}, 'tables': [{
        'range': {'startRowIndex': 1}, 'columnProperties': [{'columnName': 'SERVICIO',
        'dataValidationRule': {'condition': {'type': 'ONE_OF_LIST', 'values': [
            {'userEnteredValue': 'Nuevo servicio'}, {'userEnteredValue': 'No aplica '}]}}}]}],
        'data': [{'startRow': 1, 'rowData': [{'values': [{'formattedValue': 'VENDEDOR'}]},
            {'values': [{'formattedValue': 'Dato de pedido', 'dataValidation': {'condition': {
                'type': 'ONE_OF_LIST', 'values': [{'userEnteredValue': 'Vendedor nuevo'}]}}}]}]}]}]}
    assert detail.parse_sheet_catalogs(metadata)['Pedidos'] == {
        'SERVICIO': ['Nuevo servicio', 'No aplica '], 'VENDEDOR': ['Vendedor nuevo']}


def test_common_stages_respect_every_product_and_user():
    definitions = align.parse_process_matrix([
        ['Graphy', '', 'CONVENC.', ''], ['Fases', 'Tiempo', 'Fases', 'Tiempo'],
        ['REVISIÓN DE ARCHIVOS', '1 día', 'REVISIÓN DE ARCHIVOS', '1 día'],
        ['EN PLANEACIÓN', '1 día', 'POR HACER SETUP', '1 día'],
        ['IMPRESIÓN EN PAUSA', '', 'IMPRESIÓN EN PAUSA', '']])
    rows = pd.DataFrame([
        {align.ID_COLUMN: '001', align.PRODUCT_COLUMN: product, align.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS'}
        for product in ['Graphy', 'CONVENC.']])
    options = {align.status_key(value) for value in align.aligners_batch_stages(rows, definitions)}
    assert 'EN PLANEACION' not in options
    assert 'POR HACER SETUP' not in options
    assert 'IMPRESION EN PAUSA' in options
    rows = pd.DataFrame([{lab.ID_COLUMN: str(i), lab.APARATO_COLUMN: 'MSE', lab.STATUS_COLUMN: stage}
                         for i, stage in enumerate(['REVISIÓN DE ARCHIVOS', 'EN PLANEACIÓN'])])
    for user in lab.APP_USERS:
        for target in lab.workbench_batch_stages(rows, user):
            for _, row in rows.iterrows():
                assert target in [lab.normalize_status_alias(value) for value in lab.workbench_stage_options(row, user)]


def test_invalid_bulk_is_rejected_before_first_write(monkeypatch):
    definitions = align.parse_process_matrix([['Graphy', ''], ['Fases', 'Tiempo'],
        ['REVISIÓN DE ARCHIVOS', '1 día'], ['EN PLANEACIÓN', '1 día'], ['ENVIADO', '']])
    source = pd.DataFrame([
        {align.ID_COLUMN: '001', align.PRODUCT_COLUMN: 'Graphy', align.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS'},
        {align.ID_COLUMN: '002', align.PRODUCT_COLUMN: 'Graphy', align.STATUS_COLUMN: 'ENVIADO'}])
    edited = source.copy()
    edited[align.STATUS_COLUMN] = 'EN PLANEACIÓN'
    writes = []
    monkeypatch.setattr(align, 'update_order_row', lambda *a, **k: writes.append(a))
    saved, errors = align.save_workbench_changes(source, source, edited, 'Jime', definitions)
    assert not saved and errors and writes == []


def test_sheet_catalog_allows_new_option_and_rejects_arbitrary_value(monkeypatch):
    row = {lab.ID_COLUMN: '001', lab.APARATO_COLUMN: 'MSE', lab.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS',
           'SERVICIO': 'PLANEACIÓN'}
    source = pd.DataFrame([row])
    catalog = {'SERVICIO': ['PLANEACIÓN', 'SERVICIO NUEVO']}
    assert lab.validate_workbench_changes(source, source, [('001', {'SERVICIO': 'SERVICIO NUEVO'})], 'Jime', select_catalog=catalog) == []
    assert lab.validate_workbench_changes(source, source, [('001', {'SERVICIO': 'INVALIDO'})], 'Jime', select_catalog=catalog)


def test_an_unlisted_apparatus_already_in_the_order_does_not_block_choosing_another():
    source = pd.DataFrame([{lab.ID_COLUMN: '001', lab.APARATO_COLUMN: 'LEONE + APARATO ESPECIAL',
                            lab.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS'}])
    check = lambda value: lab.validate_workbench_changes(source, source, [('001', {lab.APARATO_COLUMN: value})], 'Jime')
    assert check('MSE + LEONE + APARATO ESPECIAL') == []
    assert 'aparato válido' in check('LEONE + OTRO ESCRITO A MANO')[0]
    assert 'aparato válido' in check('')[0]


def button(at, label):
    return next(item for item in at.button if item.label == label)


def field(at, label):
    return next(item for item in at.selectbox if label in item.label)


APPARATUS_SCRIPT = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import streamlit as st
import lab_pg as app
st.session_state.setdefault("demo_rows", [
    {{app.ID_COLUMN: "002", app.APARATO_COLUMN: "MSE", app.STATUS_COLUMN: "REVISIÓN DE ARCHIVOS",
      "NOMBRE DOCTOR": "Cliente B", "NOMBRE PACIENTE": "Paciente B", "VENDEDOR": "JIMENA",
      "SERVICIO": "PLANEACIÓN", "FECHA ENVÍO": "", "FECHA/HORA ENVÍO STEFANO": "",
      "DETALLES & COMENTARIOS FINALES": "Sin cambio"}},
    {{app.ID_COLUMN: "001", app.APARATO_COLUMN: "MSE", app.STATUS_COLUMN: "REVISIÓN DE ARCHIVOS",
      "NOMBRE DOCTOR": "Cliente A", "NOMBRE PACIENTE": "Paciente A", "VENDEDOR": "JIMENA",
      "SERVICIO": "PLANEACIÓN", "FECHA ENVÍO": "valor antiguo", "FECHA/HORA ENVÍO STEFANO": "",
      "DETALLES & COMENTARIOS FINALES": "Sin cambio"}}])
app.require_authenticated_user = lambda: st.session_state.get("demo_user", "Jime")
app.workbench_tab_options = lambda _: ["📋 Seguimiento"]
app.ensure_tiempos_headers = lambda: None
app.read_sheet_df = lambda name: pd.DataFrame(st.session_state.demo_rows) if name == app.SHEET_ESTATUS else pd.DataFrame()
app.read_sheet_df.clear = lambda: None
app.get_latest_estefano_files = lambda _: ""
app.get_workbench_form_catalog = lambda: {{"VENDEDOR": ["JIMENA", "MICHELLE"], "SERVICIO": ["PLANEACIÓN", "SERVICIO NUEVO"]}}
def save(original, edited, user, **kwargs):
    changes = app.workbench_changes(original, edited)
    st.session_state["attempt"] = changes
    st.session_state["save_options"] = kwargs
    st.session_state["manual_targets"] = edited.attrs.get("manualStageTargets", {{}})
    if st.session_state.get("fail_save"):
        return [], ["Otro usuario cambió el pedido"]
    for identifier, delta in changes:
        for row in st.session_state.demo_rows:
            if row[app.ID_COLUMN] == identifier:
                row.update(delta)
    app.reset_workbench()
    return [identifier for identifier, _ in changes], []
app.save_workbench_changes = save
app.main()
'''


def apparatus_app(selected=('001',)):
    at = AppTest.from_string(APPARATUS_SCRIPT, default_timeout=15).run()
    key = at.session_state['workbench_editor_key']
    rows = at.session_state['workbench_editor_baseline'].to_dict('records')
    for row in rows:
        row['SELECCIONAR'] = row[lab.ID_COLUMN] in selected
    at.session_state[key] = {'rows': rows}
    return at.run()


def test_form_saves_only_selected_id_and_changed_fields_then_stays_open():
    at = apparatus_app()
    assert not at.exception
    assert any(item.value == 'Pedido · Cliente A' for item in at.subheader)
    assert button(at, '💾 Guardar este pedido').disabled
    assert any('NOMBRE DOCTOR' in item.label for item in at.text_input)
    field(at, 'VENDEDOR').select('MICHELLE').run()
    assert not at.exception
    assert at.text_input(key='workbench_search').disabled
    assert button(at, 'Confección en pausa').disabled
    assert not button(at, '💾 Guardar este pedido').disabled
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['attempt'] == [('001', {'VENDEDOR': 'MICHELLE'})]
    assert at.session_state['demo_rows'][0]['VENDEDOR'] == 'JIMENA'
    assert any(item.value == 'Pedido · Cliente A' for item in at.subheader)
    assert button(at, '💾 Guardar este pedido').disabled
    assert not at.text_input(key='workbench_search').disabled


def test_refresh_button_opens_the_sheet_tabs_again(monkeypatch):
    """Si alguien reemplazó la pestaña en Google Sheets, el botón deja de usar la vieja."""
    at, released = apparatus_app(), []
    monkeypatch.setattr(lab, 'forget_worksheets', lambda: released.append(True), raising=False)
    button(at, 'Actualizar datos').click().run()
    assert not at.exception
    assert released == [True]


@pytest.mark.parametrize('user', ['Admin', 'Jime', 'Lesly'])
def test_status_choices_follow_saved_stage_until_next_save(user):
    at = apparatus_app()
    at.session_state['demo_user'] = user
    button(at, 'Actualizar datos').click().run()
    label = lambda value: lab.workbench_form_option_label(lab.STATUS_COLUMN, value)
    assert label('REVISIÓN DE ARCHIVOS') in field(at, 'STATUS').options
    assert label('REALIZAR SOLICITUD PAGO PLANEACIÓN') in field(at, 'STATUS').options
    assert label('EN PLANEACIÓN') in field(at, 'STATUS').options
    for stage in ('ORDEN RECIBIDA', 'PRODUCTO ENVIADO'):
        assert label(stage) not in field(at, 'STATUS').options
    field(at, 'STATUS').select('REALIZAR SOLICITUD PAGO PLANEACIÓN').run()
    assert not at.exception
    assert label('PAGO PLANEACIÓN') not in field(at, 'STATUS').options
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert field(at, 'STATUS').value == 'REALIZAR SOLICITUD PAGO PLANEACIÓN'
    assert label('PAGO PLANEACIÓN') in field(at, 'STATUS').options
    assert label('EN PLANEACIÓN') not in field(at, 'STATUS').options


@pytest.mark.parametrize('target', ['ESCANEO MAL (EN REPETICIÓN)', 'PAGO PLANEACIÓN'])
def test_review_files_form_can_repeat_or_advance_to_payment(monkeypatch, target):
    flow = lab.parse_aparato_process_matrix([
        ['MSE', ''], ['Fases', 'Tiempo'], ['ORDEN RECIBIDA', ''],
        ['REVISIÓN DE ARCHIVOS', ''], ['ESCANEO MAL (EN REPETICIÓN)', ''],
        ['PAGO PLANEACIÓN', ''], ['EN PLANEACIÓN', '<3 dias'],
    ])['MSE']
    monkeypatch.setattr(lab, 'get_process_flow', lambda _: flow)
    at = apparatus_app()
    assert not at.exception
    options = field(at, 'STATUS').options
    for choice in ('ESCANEO MAL (EN REPETICIÓN)', 'PAGO PLANEACIÓN'):
        assert lab.workbench_form_option_label(lab.STATUS_COLUMN, choice) in options
    assert lab.workbench_form_option_label(lab.STATUS_COLUMN, 'EN PLANEACIÓN') in options
    field(at, 'STATUS').select(target).run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['attempt'] == [('001', {'STATUS': target})]
    assert at.session_state['demo_rows'][1][lab.STATUS_COLUMN] == target


@pytest.mark.parametrize('user', ['Admin', 'Jime', 'Lesly'])
def test_new_case_can_advance_from_receipt_to_review_and_planning(user):
    script = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import streamlit as st
import lab_pg as app
from unittest.mock import patch
st.session_state.setdefault('rows', [{{app.ID_COLUMN: '001', app.APARATO_COLUMN: 'MSE',
    app.STATUS_COLUMN: 'ORDEN RECIBIDA', 'NOMBRE DOCTOR': 'Caso nuevo', 'PAGO': 'SIN PAGO'}}])
st.session_state.setdefault('logs', [])
def update(identifier, changes, **kwargs):
    for row in st.session_state['rows']:
        if row[app.ID_COLUMN] == identifier:
            row.update(changes)
    return {{'success': True, 'skipped_columns': [], 'error': ''}}
with patch.multiple(app,
    require_authenticated_user=lambda: {user!r},
    workbench_tab_options=lambda _: ['📋 Seguimiento'],
    ensure_tiempos_headers=lambda: None,
    read_sheet_df=lambda name: pd.DataFrame(st.session_state['rows']) if name == app.SHEET_ESTATUS else pd.DataFrame(),
    get_workbench_form_catalog=lambda: {{}},
    clear_sheet_data_cache=lambda: None,
    update_row_by_columna_1=update,
    register_status_change=lambda **kwargs: st.session_state['logs'].append(kwargs),
    read_tiempos_values=lambda: [],
):
    app.main()
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    key = at.session_state['workbench_editor_key']
    rows = at.session_state['workbench_editor_baseline'].to_dict('records')
    rows[0]['SELECCIONAR'] = True
    at.session_state[key] = {'rows': rows}
    at.run()
    for target in ('REVISIÓN DE ARCHIVOS', 'EN PLANEACIÓN'):
        assert lab.workbench_form_option_label(lab.STATUS_COLUMN, target) in field(at, 'STATUS').options
        field(at, 'STATUS').select(target).run()
        button(at, '💾 Guardar este pedido').click().run()
        assert not at.exception
        assert at.session_state['rows'][0][lab.STATUS_COLUMN] == target
    assert [(log['previous_status'], log['new_status']) for log in at.session_state['logs']] == [
        ('ORDEN RECIBIDA', 'REVISIÓN DE ARCHIVOS'), ('REVISIÓN DE ARCHIVOS', 'EN PLANEACIÓN')]


@pytest.mark.parametrize('user', ['Admin', 'Jime', 'Lesly'])
def test_all_stages_opens_from_status_and_uses_the_usual_save(user):
    at = apparatus_app()
    at.session_state['demo_user'] = user
    button(at, 'Actualizar datos').click().run()
    assert not at.exception
    assert detail.MORE_STAGES_LABEL in field(at, 'STATUS').options
    assert lab.workbench_form_option_label(lab.STATUS_COLUMN, 'ORDEN RECIBIDA') not in field(at, 'STATUS').options
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    assert not at.exception
    assert field(at, 'STATUS').value == 'REVISIÓN DE ARCHIVOS'
    assert at.session_state[detail.draft_key('apparatus')]['001']['changes'] == {}
    assert button(at, '💾 Guardar este pedido').disabled
    selector = next(item for item in at.selectbox if item.label == 'Etapa del flujo')
    assert lab.workbench_form_option_label(lab.STATUS_COLUMN, 'ORDEN RECIBIDA') in selector.options
    selector.select('ORDEN RECIBIDA').run()
    field(at, 'VENDEDOR').select('MICHELLE').run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['attempt'] == [('001', {'STATUS': 'ORDEN RECIBIDA', 'VENDEDOR': 'MICHELLE'})]
    assert at.session_state['manual_targets'] == {'001': 'ORDEN RECIBIDA'}
    assert at.session_state['demo_rows'][1][lab.STATUS_COLUMN] == 'ORDEN RECIBIDA'
    assert at.session_state['demo_rows'][1]['VENDEDOR'] == 'MICHELLE'
    assert button(at, '💾 Guardar este pedido').disabled
    assert not any(item.label == 'Etapa del flujo' for item in at.selectbox)


@pytest.mark.parametrize('archive', ['sent', 'paused'])
def test_manual_stage_does_not_save_over_pending_archive_edits(monkeypatch, archive):
    at = apparatus_app()
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    next(item for item in at.selectbox if item.label == 'Etapa del flujo').select('ORDEN RECIBIDA').run()
    assert not button(at, '💾 Guardar este pedido').disabled
    monkeypatch.setattr(lab, f'workbench_{archive}_pending_count', lambda: 1)
    at.run()
    assert not at.exception
    assert button(at, '💾 Guardar este pedido').disabled


def test_all_stages_option_is_not_shown_to_vero():
    at = apparatus_app()
    at.session_state['demo_user'] = 'Vero'
    button(at, 'Actualizar datos').click().run()
    assert not at.exception
    assert detail.MORE_STAGES_LABEL not in field(at, 'STATUS').options
    assert not any(item.label == 'Etapa del flujo' for item in at.selectbox)


def test_failed_manual_save_preserves_intent_and_discard_restores_normal_status():
    at = apparatus_app()
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    field(at, 'Etapa del flujo').select('ORDEN RECIBIDA').run()
    at.session_state['fail_save'] = True
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['manual_targets'] == {'001': 'ORDEN RECIBIDA'}
    assert field(at, 'STATUS').value == 'ORDEN RECIBIDA'
    assert not button(at, '💾 Guardar este pedido').disabled
    button(at, '↩️ Descartar esta edición').click().run()
    assert field(at, 'STATUS').value == 'REVISIÓN DE ARCHIVOS'
    assert not any(item.label == 'Etapa del flujo' for item in at.selectbox)
    assert button(at, '💾 Guardar este pedido').disabled


def test_returning_to_a_suggested_stage_clears_manual_intent():
    at = apparatus_app()
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    field(at, 'Etapa del flujo').select('ORDEN RECIBIDA').run()
    field(at, 'STATUS').select('EN PLANEACIÓN').run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['manual_targets'] == {}
    assert at.session_state['attempt'] == [('001', {'STATUS': 'EN PLANEACIÓN'})]


def test_all_stages_follows_apparatus_edits_and_clears_a_foreign_manual_choice():
    at = apparatus_app()
    next(item for item in at.multiselect if 'APARATO' in item.label).set_value(['LEONE']).run()
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    field(at, 'Etapa del flujo').select('SOLICITUD GUÍA PSM + PSM').run()
    assert field(at, 'STATUS').value == 'SOLICITUD GUÍA PSM + PSM'
    next(item for item in at.multiselect if 'APARATO' in item.label).set_value(['MSE']).run()
    assert not at.exception
    assert field(at, 'STATUS').value == 'REVISIÓN DE ARCHIVOS'
    assert not any(item.label == 'Etapa del flujo' for item in at.selectbox)
    assert button(at, '💾 Guardar este pedido').disabled
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    assert lab.workbench_form_option_label(lab.STATUS_COLUMN, 'SOLICITUD GUÍA PSM + PSM') not in field(at, 'Etapa del flujo').options


def test_grid_all_stages_choice_uses_the_main_save_and_keeps_manual_intent():
    at = apparatus_app()
    key = at.session_state['workbench_editor_key']
    response = {'editedRows': [{'Columna 1': '001',
        'STATUS': lab.display_selectbox_value('STATUS', 'ORDEN RECIBIDA'),
        '__manualStageTarget': lab.display_selectbox_value('STATUS', 'ORDEN RECIBIDA')}], 'selectedIds': ['001']}
    at.session_state[key] = response
    at.run()
    assert not button(at, 'Guardar cambios').disabled
    button(at, 'Guardar cambios').click()
    # AppTest no ejecuta el navegador de AG Grid: reenvía su estado al guardar.
    at.session_state[key] = response
    at.run()
    assert not at.exception
    assert at.session_state['attempt'] == [('001', {'STATUS': 'ORDEN RECIBIDA'})]
    assert lab.normalize_status_alias(at.session_state['manual_targets']['001']) == 'ORDEN RECIBIDA'
    assert at.session_state['demo_rows'][0]['STATUS'] == 'REVISIÓN DE ARCHIVOS'
    assert at.session_state['demo_rows'][1]['STATUS'] == 'ORDEN RECIBIDA'


@pytest.mark.parametrize('archive', ['sent', 'paused'])
def test_grid_manual_change_waits_for_archive_edits(monkeypatch, archive):
    at = apparatus_app()
    key = at.session_state['workbench_editor_key']
    at.session_state[key] = {'editedRows': [{'Columna 1': '001', 'STATUS': 'ORDEN RECIBIDA',
                                           '__manualStageTarget': 'ORDEN RECIBIDA'}], 'selectedIds': ['001']}
    monkeypatch.setattr(lab, f'workbench_{archive}_pending_count', lambda: 1)
    at.run()
    assert not at.exception
    assert button(at, 'Guardar cambios').disabled
    assert 'attempt' not in at.session_state


def test_draft_survives_uncheck_and_failed_save_and_can_be_discarded():
    at = apparatus_app()
    field(at, 'VENDEDOR').select('MICHELLE').run()
    key = at.session_state['workbench_editor_key']
    rows = at.session_state['workbench_editor_baseline'].to_dict('records')
    for row in rows:
        row['SELECCIONAR'] = False
    at.session_state[key] = {'rows': rows}
    at.run()
    assert field(at, 'VENDEDOR').value == 'MICHELLE'
    at.session_state['fail_save'] = True
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert field(at, 'VENDEDOR').value == 'MICHELLE'
    assert any('Otro usuario' in item.value for item in at.error)
    button(at, '↩️ Descartar esta edición').click().run()
    assert not at.exception
    assert not at.text_input(key='workbench_search').disabled
    assert at.session_state['demo_rows'][1]['VENDEDOR'] == 'JIMENA'


def test_what_was_typed_while_the_card_was_saving_is_still_pending(monkeypatch):
    state = {'order_detail_drafts_demo': {
        '001': {'baseline': {'VENDEDOR': 'JIMENA', 'NOMBRE PACIENTE': 'Ana'}, 'changes': {'VENDEDOR': 'MICHELLE'}},
        '002': {'baseline': {'VENDEDOR': 'JIMENA'}, 'changes': {}}}}
    monkeypatch.setattr(detail.st, 'session_state', state)
    detail.keep_unsaved('demo', '001', {'VENDEDOR': 'MICHELLE'})
    assert detail.pending_count('demo') == 0
    # El borrador sigue ahí para anotar lo que el navegador entrega en la corrida siguiente.
    draft = state['order_detail_drafts_demo']['001']
    assert draft == {'baseline': {'VENDEDOR': 'MICHELLE', 'NOMBRE PACIENTE': 'Ana'}, 'changes': {}}
    draft['changes']['NOMBRE PACIENTE'] = 'Beto'
    assert detail.pending_count('demo') == 1


def test_card_shows_stage_and_signal_once_without_fixed_texts():
    at = apparatus_app()
    assert not at.exception
    texts = [item.value for item in [*at.markdown, *at.caption]]
    assert not any(phrase in text for text in texts for phrase in (
        'Pedidos seleccionados', 'Editar este pedido', 'Completa los campos', 'Datos principales',
        'Paciente:', 'Tu usuario puede mover'))
    [header] = [text for text in texts if 'class="order-chip"' in text]
    assert '🔵 REVISIÓN DE ARCHIVOS' in header and '⚪ Sin medición' in header
    assert 'Sin registro de inicio de esta etapa' in header
    assert 'Siguiente etapa y alternativas permitidas' in field(at, 'STATUS').help
    # El color de Sheets pinta el propio campo; no hay un chip repetido debajo.
    css = ''.join(item.proto.body for item in at.get('html'))
    assert detail.widget_class(field(at, 'STATUS').key) + ' [role="group"] {background: #C9E6EC' in css


def test_signal_detail_drops_only_the_part_that_repeats_the_signal():
    assert lab.workbench_signal_detail('🟢 En tiempo', 'En tiempo') == ''
    assert lab.workbench_signal_detail('🟡 Por vencer', 'Próximo a vencer') == ''
    assert lab.workbench_signal_detail('⚪ Sin medición', 'Sin registro de inicio de esta etapa') == \
        'Sin registro de inicio de esta etapa'
    special = 'Atrasado - Pago planeación > 10 días hábiles sin GUÍA PSM + PSM ENVIADA'
    assert lab.workbench_signal_detail('🔴 Atrasado', f'Atrasado · {special}') == special
    assert lab.workbench_signal_detail('🔴 Atrasado', f'En tiempo · {special}') == f'En tiempo · {special}'


def test_fields_fill_rows_and_colors_target_the_widget_streamlit_draws():
    assert [detail.grid_width(count) for count in range(1, 9)] == [3, 3, 3, 4, 3, 3, 4, 4]
    # Como el navegador: cada unidad UTF-16 fuera de [a-zA-Z0-9_-] se vuelve guion.
    assert detail.widget_class(' order_field_1_FECHA/HORA ENVÍO 🦷') == 'st-key-order_field_1_FECHA-HORA-ENV-O---'
    tags = detail.value_css('k', 'APARATO', ['MSE', 'TIGER'], lab.SHEET_STYLE_COLORS, True)
    assert '.st-key-k [data-tag-index="1"] {background: #C99A2E !important; color: #FFFFFF' in tags
    single = detail.value_css('k', 'STATUS', ['EN PLANEACIÓN'], lab.SHEET_STYLE_COLORS, False)
    assert single.startswith('.st-key-k [role="group"] {background: #FFE86A !important; color: #000000')


def test_aligner_card_header_keeps_signal_progress_and_stage_color():
    script = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import alineadores_pg as app
definitions = app.parse_process_matrix([['GRAPHY', ''], ['Fases', 'Tiempo'],
    ['REVISIÓN DE ARCHIVOS', '1 día'], ['EN PLANEACIÓN', '1 día']])
app.get_order_form_catalog = lambda: {{'VENDEDOR': ['JIMENA', 'MICHELLE']}}
app.render_case_actions(pd.DataFrame([{{app.ID_COLUMN: '0001', app.STATUS_COLUMN: 'EN PLANEACIÓN',
    app.PRODUCT_COLUMN: 'GRAPHY', 'NOMBRE DOCTOR': 'Cliente demo', 'VENDEDOR': 'JIMENA',
    'SEMÁFORO': '🟢 En tiempo', 'DETALLE SEMÁFORO': '3.20 de 8 h hábiles consumidas (40%).'}}]),
    pd.DataFrame(), 'Jime', definitions, False)
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    [header] = [item.value for item in at.markdown if 'class="order-chip"' in item.value]
    assert '🟢 En tiempo' in header and '3.20 de 8 h hábiles consumidas (40%).' in header
    assert not any('Opciones permitidas' in item.value or 'Paciente:' in item.value for item in at.caption)
    # STATUS usa el color de la etapa, igual que la tabla y el encabezado.
    background = align.status_palette_value('EN PLANEACIÓN')[0]
    css = ''.join(item.proto.body for item in at.get('html'))
    assert detail.widget_class(field(at, 'STATUS').key) + f' [role="group"] {{background: {background}' in css


def test_aligner_paused_card_names_the_pause_once_and_keeps_its_guidance():
    assert align.signal_detail('Pausa: BORRADOR TITAN · 2.00 h hábiles') == '2.00 h hábiles'
    assert align.signal_detail('Sin registro de inicio para la etapa actual.') == \
        'Sin registro de inicio para la etapa actual.'
    script = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import alineadores_pg as app
definitions = app.parse_process_matrix([['GRAPHY', ''], ['Fases', 'Tiempo'],
    ['REVISIÓN DE ARCHIVOS', '1 día'], ['BORRADOR TITAN', '']])
app.get_order_form_catalog = lambda: {{'VENDEDOR': ['JIMENA', 'MICHELLE']}}
app.render_case_actions(pd.DataFrame([{{app.ID_COLUMN: '0001', app.STATUS_COLUMN: 'BORRADOR TITAN',
    app.PRODUCT_COLUMN: 'GRAPHY', 'NOMBRE DOCTOR': 'Cliente demo', 'VENDEDOR': 'JIMENA',
    'SEMÁFORO': '🟣 En pausa', 'DETALLE SEMÁFORO': 'Pausa: BORRADOR TITAN · 2.00 h hábiles'}}]),
    pd.DataFrame(), 'Jime', definitions, False)
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception and not at.warning
    [header] = [item.value for item in at.markdown if 'class="order-chip"' in item.value]
    assert header.count('BORRADOR TITAN') == 1 and '🟣 En pausa' in header and '2.00 h hábiles' in header
    assert 'en pausa por **BORRADOR TITAN**' in field(at, 'STATUS').help


def test_multi_selection_can_choose_one_form_without_clearing_other_checks():
    at = apparatus_app(('001', '002'))
    assert not at.exception
    assert any(item.value == '### Pedidos seleccionados · 2' for item in at.markdown)
    chooser = field(at, 'Pedido para editar')
    chooser.select('001').run()
    assert any(item.value == 'Pedido · Cliente A' for item in at.subheader)
    assert at.session_state['workbench_selected_ids'] == ['002', '001']
    assert '002' not in next(item for item in at.subheader if item.value.startswith('Pedido')).value
    field(at, 'VENDEDOR').select('MICHELLE').run()
    assert field(at, 'Pedido para editar').disabled
    assert not any(item.key == 'apparatus_bulk_apply' for item in at.button)
    button(at, '↩️ Descartar esta edición').click().run()
    assert field(at, 'VENDEDOR').value == 'JIMENA'
    assert button(at, '💾 Guardar este pedido').disabled


@pytest.mark.parametrize('status,printed,user,can_print', [
    ('EN SINTERIZADO Y HORNEADO', '', 'Jime', False),
    ('LISTO P/SINTERIZADO', '', 'Jime', True),
    ('LISTO P/SINTERIZADO', '', 'Lesly', True),
    ('LISTO P/SINTERIZADO', '2026-09-01 12:00:00', 'Jime', False),
    ('LISTO P/SINTERIZADO', '', 'Vero', False),
])
def test_single_order_uses_its_own_stage_field_and_only_relevant_print_action(status, printed, user, can_print):
    at = apparatus_app()
    rows = at.session_state['demo_rows']
    rows[1][lab.STATUS_COLUMN] = status
    rows[1][lab.ESTATUS_PRINT_DATE_COLUMN] = printed
    at.session_state['demo_rows'] = rows
    at.session_state['demo_user'] = user
    button(at, 'Actualizar datos').click().run()
    assert not at.exception
    assert field(at, 'STATUS').value == status
    assert not any(item.label == 'Impresión y avance por lote' for item in at.expander)
    assert any(item.label == '🖨️ Registrar impresión' for item in at.button) == can_print


def test_single_print_action_records_print_date_without_changing_stage(monkeypatch):
    at = apparatus_app()
    rows = at.session_state['demo_rows']
    rows[1][lab.STATUS_COLUMN] = 'LISTO P/SINTERIZADO'
    at.session_state['demo_rows'] = rows
    button(at, 'Actualizar datos').click().run()
    timing_updates = []
    def update(identifier, changes, **kwargs):
        for row in at.session_state['demo_rows']:
            if row[lab.ID_COLUMN] == identifier:
                row.update(changes)
        return {'success': True, 'skipped_columns': []}
    monkeypatch.setattr(lab, 'update_row_by_columna_1', update)
    monkeypatch.setattr(lab, 'get_active_tiempo_row', lambda _: (2, {}))
    monkeypatch.setattr(lab, 'update_active_tiempo_row', lambda identifier, changes: timing_updates.append((identifier, changes)))
    button(at, '🖨️ Registrar impresión').click().run()
    assert not at.exception
    saved = at.session_state['demo_rows'][1]
    assert saved[lab.STATUS_COLUMN] == 'LISTO P/SINTERIZADO'
    assert saved[lab.ESTATUS_PRINT_DATE_COLUMN]
    assert timing_updates[0][0] == '001'
    assert timing_updates[0][1]['USUARIO_IMPRESION'] == 'Jime'
    assert not any(item.label == '🖨️ Registrar impresión' for item in at.button)


def test_refresh_reloads_clean_widgets_and_now_sets_only_one_datetime():
    at = apparatus_app()
    rows = at.session_state['demo_rows']
    rows[1]['VENDEDOR'] = 'MICHELLE'
    at.session_state['demo_rows'] = rows
    button(at, 'Actualizar datos').click().run()
    assert not at.exception
    assert field(at, 'VENDEDOR').value == 'MICHELLE'
    assert button(at, '💾 Guardar este pedido').disabled
    button(at, 'Ahora').click().run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    [(identifier, delta)] = at.session_state['attempt']
    assert identifier == '001'
    assert set(delta) == {'FECHA/HORA ENVÍO STEFANO'}
    assert lab.parse_spanish_datetime(delta['FECHA/HORA ENVÍO STEFANO']) is not None


@pytest.mark.parametrize('existing', ['', '2 septiembre 2026 09:15'])
def test_stefano_shipping_only_asks_for_day_and_uses_save_time(monkeypatch, existing):
    clock = [datetime(2026, 10, 7, 10, 20)]
    monkeypatch.setattr(lab, 'app_now', lambda: clock[0])
    at = apparatus_app()
    rows = at.session_state['demo_rows']
    rows[1]['FECHA/HORA ENVÍO STEFANO'] = existing
    at.session_state['demo_rows'] = rows
    button(at, 'Actualizar datos').click().run()
    assert not at.exception
    assert not any('FECHA/HORA ENVÍO STEFANO' in item.key for item in at.time_input)
    assert button(at, '💾 Guardar este pedido').disabled
    calendar = next(item for item in at.date_input if 'ENVÍO STEFANO' in item.label)
    # La ayuda (?) avisa que se registra sola al pasar a una etapa de Stefano.
    assert calendar.help.startswith('Se registra sola al pasar a EN PLANEACIÓN')
    assert calendar.help.endswith('La hora se registra automáticamente al guardar (Ciudad de México).')
    calendar.set_value(date(2026, 9, 1)).run()
    clock[0] = datetime(2026, 10, 7, 11, 45)
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    [(identifier, delta)] = at.session_state['attempt']
    assert identifier == '001'
    assert set(delta) == {'FECHA/HORA ENVÍO STEFANO'}
    assert lab.parse_spanish_datetime(delta['FECHA/HORA ENVÍO STEFANO']) == datetime(2026, 9, 1, 11, 45)


@pytest.mark.parametrize('sheet', [align.SHEET_ORDERS, align.SHEET_POLANCO])
def test_aligner_editor_scoped_to_current_sheet_with_calendar_and_raw_options(sheet):
    script = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import streamlit as st
import alineadores_pg as app
st.session_state["aligners_order_sheet"] = {sheet!r}
st.session_state.setdefault("row", {{app.ID_COLUMN: "0001", app.STATUS_COLUMN: "REVISIÓN DE ARCHIVOS",
    app.PRODUCT_COLUMN: "GRAPHY", "NOMBRE DOCTOR": "Cliente demo", "NOMBRE PACIENTE": "Paciente demo",
    "VENDEDOR": "JIMENA", "PAQUETE MARCA BLANCA": "Lite", "FECHA OBJETIVO ENVÍO": "", "ADEUDO": "200"}})
app.get_order_form_catalog = lambda: {{"VENDEDOR": ["JIMENA", "MICHELLE"], "PAQUETE MARCA BLANCA": ["Lite", "NO APLICA "]}}
def save(source, baseline, edited, user, definitions, **kwargs):
    changes = app.grid_changes(baseline, edited, definitions)
    app.order_detail.restore_catalog_values(changes, kwargs.get("select_catalog"))
    st.session_state["attempt"] = (app.current_order_sheet(), changes)
    st.session_state.row.update(dict(changes)["0001"])
    return ["0001"], []
app.save_workbench_changes = save
app.render_case_actions(pd.DataFrame([st.session_state.row]), pd.DataFrame(), "Jime", {{}}, False)
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    assert any(item.value == 'Pedido · Cliente demo' for item in at.subheader)
    assert button(at, '💾 Guardar este pedido').disabled
    field(at, 'PAQUETE MARCA BLANCA').select('NO APLICA ').run()
    at.date_input[0].set_value(date(2026, 10, 5)).run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    actual_sheet, changes = at.session_state['attempt']
    assert actual_sheet == sheet
    assert changes == [('0001', {'PAQUETE MARCA BLANCA': 'NO APLICA ', 'FECHA OBJETIVO ENVÍO': '2026-10-05'})]
    assert button(at, '💾 Guardar este pedido').disabled


def test_equal_folios_have_isolated_drafts_between_areas(monkeypatch):
    monkeypatch.setattr(detail.st, 'session_state', {})
    for namespace in ['apparatus', 'aligners', 'polanco_aligners']:
        detail.st.session_state[detail.draft_key(namespace)] = {'001': {'baseline': {}, 'changes': {'VENDEDOR': namespace}}}
    detail.clear_drafts('polanco_aligners')
    assert detail.pending_count('apparatus') == detail.pending_count('aligners') == 1
    assert detail.pending_count('polanco_aligners') == 0


RESTORED = """
import sys
sys.path.insert(0, {root!r})
import streamlit as st
import pandas as pd
import order_detail as detail
import lab_pg as app
row = pd.Series({{'id': '001', 'NOMBRE DOCTOR': 'Doctora', 'VENDEDOR': 'JIME', 'TRATAMIENTO': 'MSE',
                 'FECHA PAGO': '', 'FECHA CITA': '2 septiembre 2026 09:15', 'DETALLE COMENTARIOS': 'Nota'}})
result = detail.render_editor(row, namespace='demo', id_column='id', columns=list(row.index[1:]),
    catalog={{'VENDEDOR': ['JIME', 'MICHELLE'], 'TRATAMIENTO': ['MSE', 'TIGER']}}, labels={{}}, palettes={{}},
    option_label=lambda column, value: value, equivalent=app.values_equivalent_for_column,
    multiple=('TRATAMIENTO',), datetime_columns=('FECHA CITA',),
    parse_date=app.parse_simple_date, format_date=app.format_sheet_date,
    parse_datetime=app.parse_spanish_datetime, format_datetime=app.format_sheet_datetime, now=app.app_now)
if result:
    st.session_state['saved'] = result
"""


@pytest.mark.parametrize('column,suffix,typed,saved', [
    ('NOMBRE DOCTOR', '', 'Doctora corregida', 'Doctora corregida'),
    ('DETALLE COMENTARIOS', '', 'Nota nueva', 'Nota nueva'),
    ('VENDEDOR', '', 'MICHELLE', 'MICHELLE'),
    ('TRATAMIENTO', '', ['MSE', 'TIGER'], 'MSE, TIGER'),
    ('FECHA PAGO', '', date(2026, 9, 1), lab.format_sheet_date(date(2026, 9, 1))),
    ('FECHA CITA', '_date', date(2026, 9, 1), lab.format_sheet_datetime(datetime(2026, 9, 1, 9, 15))),
])
def test_what_the_browser_restores_after_a_restart_can_be_saved(column, suffix, typed, saved):
    """El navegador devuelve lo escrito a una sesión nueva sin avisar que cambió."""
    at = AppTest.from_string(RESTORED.format(root=ROOT)).run()
    assert not at.exception and button(at, '💾 Guardar este pedido').disabled
    key = next(item.key for kind in ('text_input', 'text_area', 'selectbox', 'multiselect', 'date_input')
               for item in at.get(kind) if item.key.endswith(f'_{column}{suffix}'))
    at.session_state[key] = typed
    at.run()
    assert not at.exception
    assert not button(at, '💾 Guardar este pedido').disabled
    button(at, '💾 Guardar este pedido').click().run()
    assert at.session_state['saved'][1] == {column: saved}


def test_disabled_save_explains_how_to_finish_typing():
    at = AppTest.from_string(RESTORED.format(root=ROOT)).run()
    assert any('pulsa Enter o toca fuera del cuadro' in item.value for item in at.caption)


def test_client_name_is_shown_as_written_in_the_card_title():
    at = AppTest.from_string(f"""
import sys
sys.path.insert(0, {ROOT!r})
import order_detail as detail
detail.render_header('demo', detail.order_title({{'NOMBRE DOCTOR': 'Ana *VIP* [sucursal_2] $5'}}), [])
""").run()
    assert at.subheader[0].value == r'Pedido · Ana \*VIP\* \[sucursal\_2\] \$5'


def test_compact_selection_opens_last_checked_order_and_retains_manual_choice():
    at = AppTest.from_string(APPARATUS_SCRIPT, default_timeout=15).run()
    key = at.session_state['workbench_editor_key']
    component = at.get('component_instance')[0].proto.id
    for identifiers, active, customer in [(['001'], '001', 'Cliente A'),
            (['001', '002'], '002', 'Cliente B'), (['001'], None, 'Cliente A'),
            ([], None, None), (['002'], '002', 'Cliente B')]:
        at.session_state[key] = {'selectedIds': identifiers, 'activeId': active, 'editedRows': []}
        at.run()
        assert not at.exception
        assert at.get('component_instance')[0].proto.id == component
        assert not at.text_input(key='workbench_search').disabled
        assert at.session_state['workbench_selected_ids'] == [i for i in ['002', '001'] if i in identifiers]
        if customer:
            assert any(item.value == 'Pedido · ' + customer for item in at.subheader)
        else:
            assert not any(item.value.startswith('Pedido · ') for item in at.subheader)
    at.session_state[key] = {'selectedIds': ['001', '002'], 'activeId': '001', 'editedRows': []}
    at.run()
    field(at, 'Pedido para editar').select('002').run()
    assert any(item.value == 'Pedido · Cliente B' for item in at.subheader)
    # La respuesta de la tabla sigue trayendo activeId=001 en corridas ajenas;
    # no debe deshacer la elección manual del selector de fichas.
    at.run()
    assert any(item.value == 'Pedido · Cliente B' for item in at.subheader)


def test_the_card_stays_in_its_place_when_another_order_is_unmarked():
    """Si cambia de lugar, el navegador la monta otra vez y olvida que lo escrito en ella no se ha guardado."""
    at = apparatus_app(('001', '002'))
    key = at.session_state['workbench_editor_key']

    def place():
        """Posición de la ficha entre lo que dibuja la página, de fuera hacia dentro."""
        def path(block):
            for position, child in block.children.items():
                if getattr(child, 'value', None) == 'Pedido · Cliente A':
                    return [position]
                if hasattr(child, 'children') and (inside := path(child)):
                    return [position, *inside]
        return path(at.main)

    at.session_state[key] = {'selectedIds': ['001', '002'], 'activeId': '001', 'editedRows': []}
    before = at.run() and place()
    assert before and any(item.label.startswith('Etapa para todos') for item in at.selectbox)
    at.session_state[key] = {'selectedIds': ['001'], 'activeId': None, 'editedRows': []}
    after = at.run() and place()
    assert not any(item.label.startswith('Etapa para todos') for item in at.selectbox) and after == before


def test_selecting_planning_order_does_not_fetch_closed_sections():
    script = APPARATUS_SCRIPT.replace('app.main()', '''
app.render_estefano_shipping_tab = lambda *a, **k: (_ for _ in ()).throw(AssertionError("Sección cerrada"))
app.render_pagos_tab = lambda *a, **k: (_ for _ in ()).throw(AssertionError("Sección cerrada"))
def read_counted(name):
    st.session_state['reads'] = st.session_state.get('reads', 0) + 1
    return pd.DataFrame(st.session_state.demo_rows) if name == app.SHEET_ESTATUS else pd.DataFrame()
app.read_sheet_df = read_counted
app.main()
''').replace('"REVISIÓN DE ARCHIVOS"', '"EN PLANEACIÓN"')
    originals = lab.render_estefano_shipping_tab, lab.render_pagos_tab
    try:
        at = AppTest.from_string(script, default_timeout=15).run()
        reads = at.session_state['reads']
        key = at.session_state['workbench_editor_key']
        for identifier in ['001', '002', '001']:
            at.session_state[key] = {'selectedIds': [identifier], 'editedRows': []}
            at.run()
            assert not at.exception
        assert at.session_state['reads'] == reads
    finally:
        lab.render_estefano_shipping_tab, lab.render_pagos_tab = originals


@pytest.mark.parametrize('sheet', [align.SHEET_ORDERS, align.SHEET_POLANCO])
def test_files_form_adds_and_removes_options_without_overwriting_other_fields(sheet):
    script = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import streamlit as st
import alineadores_pg as app
st.session_state['aligners_order_sheet'] = {sheet!r}
st.session_state.setdefault('row', {{app.ID_COLUMN: '001', app.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS',
    app.PRODUCT_COLUMN: 'GRAPHY', 'NOMBRE DOCTOR': 'Cliente demo', 'ARCHIVOS RECIBIDOS': 'STLs, TOMO',
    'VENDEDOR': 'JIMENA'}})
app.get_order_form_catalog = lambda: {{'ARCHIVOS RECIBIDOS': ['STLs', 'TOMO', 'FOTO INTRA'], 'VENDEDOR': ['JIMENA', 'MICHELLE']}}
def save(source, baseline, edited, user, definitions, **kwargs):
    changes = app.grid_changes(baseline, edited, definitions)
    st.session_state['attempt'] = changes
    st.session_state.row.update(dict(changes)['001'])
    return ['001'], []
app.save_workbench_changes = save
app.render_aligner_order_editor(pd.Series(st.session_state.row), 'Jime', {{}})
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    files = next(item for item in at.multiselect if 'ARCHIVOS RECIBIDOS' in item.label)
    assert files.value == ['STLs', 'TOMO']
    files.select('FOTO INTRA').unselect('TOMO').run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['attempt'] == [('001', {'ARCHIVOS RECIBIDOS': 'STLs, FOTO INTRA'})]
    field(at, 'VENDEDOR').select('MICHELLE').run()
    button(at, '💾 Guardar este pedido').click().run()
    assert at.session_state['attempt'] == [('001', {'VENDEDOR': 'MICHELLE'})]
    assert at.session_state['row']['ARCHIVOS RECIBIDOS'] == 'STLs, FOTO INTRA'


def test_apparatus_primary_fields_and_combination_save_with_secondary_fields():
    at = apparatus_app()
    sections = [item for item in at.expander if item.label in {
        '📋 Servicio y archivos', '📅 Fechas y entrega', '📝 Notas', '💳 Pagos', '📦 Otros datos'}]
    assert sections and all(not item.proto.expanded for item in sections)
    assert not any('NOMBRE DOCTOR' in widget.label for section in sections for widget in section.text_input)
    doctor = next(item for item in at.text_input if 'NOMBRE DOCTOR' in item.label)
    doctor.input('Cliente corregido').run()
    apparatus = next(item for item in at.multiselect if 'APARATO' in item.label)
    apparatus.select('TIGER').run()
    field(at, 'VENDEDOR').select('MICHELLE').run()
    assert not at.exception
    combination = lab.canonical_apparatus_value('MSE + TIGER')
    candidate = pd.Series({lab.ID_COLUMN: '001', lab.APARATO_COLUMN: combination,
                          lab.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS'})
    expected = lab.workbench_stage_options(candidate, 'Jime')
    assert field(at, 'STATUS').options == [*[lab.workbench_form_option_label(lab.STATUS_COLUMN, lab.normalize_status_alias(value)) for value in expected], detail.MORE_STAGES_LABEL]
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['attempt'] == [('001', {
        'APARATO': combination, 'NOMBRE DOCTOR': 'Cliente corregido', 'VENDEDOR': 'MICHELLE'})]
    assert any(item.value == 'Pedido · Cliente corregido' for item in at.subheader)


@pytest.mark.parametrize('sheet', [align.SHEET_ORDERS, align.SHEET_POLANCO])
def test_aligner_primary_product_and_status_follow_the_new_product_flow(sheet):
    matrix = [['Graphy', '', 'CONVENC.', ''], ['Fases', 'Tiempo', 'Fases', 'Tiempo'],
              ['REVISIÓN DE ARCHIVOS', '1 día', 'REVISIÓN DE ARCHIVOS', '1 día'],
              ['EN PLANEACIÓN', '1 día', 'POR HACER SETUP', '1 día']]
    script = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import streamlit as st
import alineadores_pg as app
st.session_state['aligners_order_sheet'] = {sheet!r}
definitions = app.parse_process_matrix({matrix!r})
st.session_state.setdefault('row', {{app.ID_COLUMN: '001', app.STATUS_COLUMN: 'REVISIÓN DE ARCHIVOS',
    app.PRODUCT_COLUMN: 'GRAPHY', 'NOMBRE DOCTOR': 'Cliente demo', 'NOMBRE PACIENTE': 'Paciente demo',
    'TIPO': 'ARTTDLAB', 'ETAPA SOLICITUD': 'NUEVO', 'DETALLE COMENTARIOS': '',
    'ARCHIVOS RECIBIDOS': 'STLs', 'FECHA OBJETIVO ENVÍO': ''}})
app.get_order_form_catalog = lambda: {{'PRODUCTO': ['GRAPHY', 'CONVENC.'], 'TIPO': ['ARTTDLAB', 'MARCA BLANCA'],
    'ETAPA SOLICITUD': ['NUEVO', 'REFIN'], 'ARCHIVOS RECIBIDOS': ['STLs', 'TOMO']}}
def save(source, baseline, edited, user, definitions, **kwargs):
    changes = app.grid_changes(baseline, edited, definitions)
    errors = app.validate_delta(source.iloc[0], dict(changes)['001'], definitions)
    if errors:
        return [], errors
    st.session_state['attempt'] = changes
    st.session_state.row.update(dict(changes)['001'])
    return ['001'], []
app.save_workbench_changes = save
app.render_aligner_order_editor(pd.Series(st.session_state.row), 'Jime', definitions)
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    assert len(at.expander) == 2 and all(not item.proto.expanded for item in at.expander)
    field(at, 'STATUS').select('EN PLANEACIÓN').run()
    field(at, 'PRODUCTO').select('CONVENC.').run()
    assert not at.exception
    assert field(at, 'STATUS').value == 'REVISIÓN DE ARCHIVOS'
    assert not any('EN PLANEACIÓN' in option for option in field(at, 'STATUS').options)
    field(at, 'STATUS').select('POR HACER SETUP').run()
    next(item for item in at.text_input if 'NOMBRE PACIENTE' in item.label).input('Paciente corregido').run()
    next(item for item in at.multiselect if 'ARCHIVOS RECIBIDOS' in item.label).select('TOMO').run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception and not at.error
    assert at.session_state['row']['PRODUCTO'] == 'CONVENC.'
    assert at.session_state['row']['STATUS'] == 'POR HACER SETUP'
    assert at.session_state['row']['NOMBRE PACIENTE'] == 'Paciente corregido'
    assert at.session_state['row']['ARCHIVOS RECIBIDOS'] == 'STLs, TOMO'


ALIGNER_MANUAL_SCRIPT = f'''
import sys
sys.path.insert(0, {ROOT!r})
import pandas as pd
import streamlit as st
import alineadores_pg as app
definitions = app.parse_process_matrix([["GRAPHY", ""], ["Fases", "Tiempo"],
    ["REVISIÓN DE ARCHIVOS", "1 día"], ["EN PLANEACIÓN", "1 día"], ["EN IMPRESIÓN", "1 día"],
    ["ENVIADO", ""], ["IMPRESIÓN EN PAUSA", ""]])
st.session_state.setdefault("row", {{app.ID_COLUMN: "0001", app.STATUS_COLUMN: "REVISIÓN DE ARCHIVOS",
    app.PRODUCT_COLUMN: "GRAPHY", "NOMBRE DOCTOR": "Cliente demo", "NOMBRE PACIENTE": "Paciente demo"}})
app.get_order_form_catalog = lambda: {{}}
def save(source, baseline, edited, user, definitions, **kwargs):
    st.session_state["attempt"] = app.grid_changes(baseline, edited, definitions)
    st.session_state["manual_targets"] = edited.attrs.get("manualStageTargets", {{}})
    st.session_state.row.update(dict(st.session_state["attempt"])["0001"])
    return ["0001"], []
app.save_workbench_changes = save
app.render_case_actions(pd.DataFrame([st.session_state.row]), pd.DataFrame(),
                        st.session_state.get("demo_user", "Jime"), definitions, False)
'''


@pytest.mark.parametrize('user', ['Admin', 'Jime', 'Lesly'])
def test_aligner_all_stages_opens_from_status_and_uses_the_usual_save(user):
    at = AppTest.from_string(ALIGNER_MANUAL_SCRIPT, default_timeout=15)
    at.session_state['demo_user'] = user
    at.run()
    assert not at.exception
    assert detail.MORE_STAGES_LABEL in field(at, 'STATUS').options
    assert not any('EN IMPRESIÓN' in option for option in field(at, 'STATUS').options)
    field(at, 'STATUS').select(detail.MORE_STAGES).run()
    assert not at.exception
    assert field(at, 'STATUS').value == 'REVISIÓN DE ARCHIVOS'
    assert button(at, '💾 Guardar este pedido').disabled
    field(at, 'Etapa del flujo').select('EN IMPRESIÓN').run()
    button(at, '💾 Guardar este pedido').click().run()
    assert not at.exception
    assert at.session_state['attempt'] == [('0001', {align.STATUS_COLUMN: 'EN IMPRESIÓN'})]
    assert at.session_state['manual_targets'] == {'0001': 'EN IMPRESIÓN'}


def test_aligner_all_stages_hidden_for_users_without_manual_permission():
    at = AppTest.from_string(ALIGNER_MANUAL_SCRIPT, default_timeout=15)
    at.session_state['demo_user'] = 'Vero'
    at.run()
    assert not at.exception
    assert detail.MORE_STAGES_LABEL not in field(at, 'STATUS').options
