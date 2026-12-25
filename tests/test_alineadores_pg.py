"""Pruebas puras de la app de alineadores; no acceden a Sheets."""

from datetime import datetime, timedelta
from itertools import zip_longest
import re
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import alineadores_pg as app


NOW = datetime(2026, 9, 9, 12)


PROCESS_VALUES = [
    [
        "Convencional", "", "Graphy", "", "Retenedores", "", "Modelos", "",
        "Setup", "", "Guarda", "", "Guía", "",
    ],
    ["Fases", "Tiempo"] * 7,
    ["REVISIÓN DE ARCHIVOS", "<1 dia"] * 7,
    [
        "POR HACER SETUP", "<1 dia", "POR HACER SETUP", "<1 dia",
        "CASO APROBADO", "<1 dia", "CASO APROBADO", "<1 dia",
        "POR HACER SETUP", "<1 dia", "POR HACER SETUP", "<1 dia",
        "POR HACER SETUP", "<1 dia",
    ],
    [
        "BORRADOR TITAN", "", "BORRADOR TITAN", "",
        "LISTO STL PARA IMPRESIÓN", "<2 dias", "LISTO STL PARA IMPRESIÓN", "<2 dias",
        "BORRADOR TITAN", "", "EN PLANEACIÓN", "<4 dias", "EN PLANEACIÓN", "<4 dias",
    ],
    [
        "EN PLANEACIÓN", "<4 dias", "EN PLANEACIÓN", "<4 dias",
        "EN IMPRESIÓN", "<4 dias", "EN IMPRESIÓN", "<4 dias",
        "EN PLANEACIÓN", "<4 dias", "REVISIÓN DEL SETUP POR DR", "<15 dias",
        "REVISIÓN DEL SETUP POR DR", "<15 dias",
    ],
    [
        "REVISIÓN DEL SETUP POR DR", "<15 dias", "REVISIÓN DEL SETUP POR DR", "<15 dias",
        "LISTO P/ENVÍO", "<2 dias", "LISTO P/ENVÍO", "<2 dias",
        "REVISIÓN DEL SETUP POR DR", "<15 dias", "SOLICITUD DE CAMBIOS", "<2 dias",
        "SOLICITUD DE CAMBIOS", "<2 dias",
    ],
    [
        "SOLICITUD DE CAMBIOS", "<2 dias", "SOLICITUD DE CAMBIOS", "<2 dias",
        "ENVIADO", "", "ENVIADO", "", "SOLICITUD DE CAMBIOS", "<2 dias",
        "CASO APROBADO", "<1 dia", "CASO APROBADO", "<1 dia",
    ],
    [
        "CASO APROBADO", "<1 dia", "CASO APROBADO", "<1 dia",
        "IMPRESIÓN EN PAUSA", "", "IMPRESIÓN EN PAUSA", "",
        "CASO APROBADO", "<1 dia", "LISTO STL PARA IMPRESIÓN", "<2 dias",
        "LISTO STL PARA IMPRESIÓN", "<2 dias",
    ],
    [
        "LISTO STL PARA IMPRESIÓN", "<2 dias", "LISTO STL PARA IMPRESIÓN", "<2 dias",
        "CANCELADO", "", "CANCELADO", "", "ENVIADO", "",
        "EN IMPRESIÓN", "<4 dias", "EN IMPRESIÓN", "<4 dias",
    ],
    [
        "EN IMPRESIÓN", "<4 dias", "EN IMPRESIÓN", "<4 dias", "", "", "", "",
        "IMPRESIÓN EN PAUSA", "", "LISTO P/ENVÍO", "<2 dias", "LISTO P/ENVÍO", "<2 dias",
    ],
    [
        "LISTO P/ENVÍO", "<2 dias", "LISTO P/ENVÍO", "<2 dias", "", "", "", "",
        "CANCELADO", "", "ENVIADO", "", "ENVIADO", "",
    ],
    [
        "ENVIADO", "", "ENVIADO", "", "", "", "", "", "", "",
        "IMPRESIÓN EN PAUSA", "", "IMPRESIÓN EN PAUSA", "",
    ],
    [
        "IMPRESIÓN EN PAUSA", "", "IMPRESIÓN EN PAUSA", "", "", "", "", "", "", "",
        "CANCELADO", "", "CANCELADO", "",
    ],
    ["CANCELADO", "", "CANCELADO", ""],
]


@pytest.fixture
def definitions():
    return app.parse_process_matrix(PROCESS_VALUES)


def test_legacy_log_missing_leading_zero_keeps_original_start(definitions):
    result = app.build_tracking_table(pd.DataFrame([order(identifier='00012345')]),
        pd.DataFrame([log(identifier='12345')]), definitions, now=NOW)
    assert result.iloc[0]['SEMÁFORO'] == '🟢 En tiempo'
    assert result.iloc[0]['HORAS EN ETAPA'] == 2


def test_ambiguous_numeric_folios_are_not_merged(definitions):
    result = app.build_tracking_table(pd.DataFrame([order(identifier='001'), order(identifier='01')]),
        pd.DataFrame([log(identifier='1')]), definitions, now=NOW)
    assert set(result['SEMÁFORO']) == {'⚪ Sin medición'}


def order(identifier="001", status="REVISIÓN DE ARCHIVOS", product="CONVENC.", **extra):
    return {
        app.ID_COLUMN: identifier,
        app.STATUS_COLUMN: status,
        app.PRODUCT_COLUMN: product,
        "NOMBRE DOCTOR": "Doctora ejemplo",
        "NOMBRE PACIENTE": "Paciente ejemplo",
        **extra,
    }


def log(identifier="001", status="REVISIÓN DE ARCHIVOS", hours=2, maximum="24", **extra):
    start = NOW - timedelta(hours=hours)
    return {
        app.ID_COLUMN: identifier,
        app.STATUS_COLUMN: status,
        "FECHA_INICIO": start.strftime("%Y-%m-%d"),
        "HORA_INICIO": start.strftime("%H:%M:%S"),
        "FECHA_FIN": "",
        "TIEMPO_MAXIMO_HORAS": maximum,
        **extra,
    }


@pytest.mark.parametrize("start,configured,maximum,expected", [
    # El sábado y domingo cuentan desde el lunes a las 00:00.
    (datetime(2026, 12, 26, 15), "<5 hrs", "5", "2026-12-28 05:00:00"),
    (datetime(2026, 12, 27, 9), "<2 dias", "48", "2026-12-30 00:00:00"),
    (datetime(2026, 12, 26, 15), "<5 dias", "120", "2027-01-02 00:00:00"),
    (datetime(2026, 12, 25, 20), "<1,5 dias", "36", "2026-12-29 08:00:00"),
])
def test_shown_limit_is_the_moment_the_light_turns_red(definitions, start, configured, maximum, expected):
    moment = datetime.strptime(expected, "%Y-%m-%d %H:%M:%S")
    assert app.add_business_time(start, configured) == (expected[:10], expected[11:])
    # Un límite guardado antes del arreglo (lunes a la hora del sábado) tampoco engaña.
    stored = {"FECHA_INICIO": start.strftime("%Y-%m-%d"), "HORA_INICIO": start.strftime("%H:%M:%S"),
              "FECHA_LIMITE": expected[:10], "HORA_LIMITE": "23:59:59" if start.weekday() > 4 else expected[11:]}
    for now, red in ((moment - timedelta(minutes=1), False), (moment, True)):
        row = app.build_tracking_table(pd.DataFrame([order()]), pd.DataFrame([log(maximum=maximum, **stored)]),
                                       definitions, now=now).iloc[0]
        assert (row["SEMÁFORO"] == "🔴 Atrasado") is red
        assert row["LÍMITE ETAPA"] == expected


def test_process_matrix_separates_optional_pauses_from_normal_flow(definitions):
    conventional = definitions["CONVENCIONAL"]
    assert conventional.normal_statuses == (
        "REVISIÓN DE ARCHIVOS",
        "POR HACER SETUP",
        "EN PLANEACIÓN",
        "REVISIÓN DEL SETUP POR DR",
        "CASO APROBADO",
        "LISTO STL PARA IMPRESIÓN",
        "EN IMPRESIÓN",
        "LISTO P/ENVÍO",
        "ENVIADO",
    )
    assert conventional.pauses == (
        "BORRADOR TITAN",
        "SOLICITUD DE CAMBIOS",
        "IMPRESIÓN EN PAUSA",
    )
    assert "CANCELADO" not in conventional.normal_statuses


def test_product_alias_matches_convencional_abbreviation(definitions):
    assert app.get_process_definition("CONVENC.", definitions).name == "Convencional"
    assert app.get_process_definition("Convencional", definitions).name == "Convencional"


def test_current_drive_matrix_builds_all_seven_product_flows(definitions):
    assert {definition.name for definition in definitions.values()} == {
        "Convencional",
        "Graphy",
        "Retenedores",
        "Modelos",
        "Setup",
        "Guarda",
        "Guía",
    }
    assert definitions["GRAPHY"].normal_statuses == definitions["CONVENCIONAL"].normal_statuses
    assert definitions["MODELOS"].normal_statuses == definitions["RETENEDORES"].normal_statuses
    assert definitions["SETUP"].normal_statuses[-1] == "ENVIADO"
    assert definitions["GUARDA"].normal_statuses[-1] == "ENVIADO"
    assert definitions["GUIA"].normal_statuses[-1] == "ENVIADO"


def test_normal_stage_only_offers_next_stage_pauses_and_cancel(definitions):
    options = app.get_allowed_next_statuses(
        "CONVENC.", "POR HACER SETUP", definitions
    )
    assert options[:2] == ["POR HACER SETUP", "EN PLANEACIÓN"]
    assert options[2:-1] == [*definitions["CONVENCIONAL"].pauses, app.PAUSED_STATUS]
    assert options[-1] == "CANCELADO"
    assert "CASO APROBADO" not in options


def test_pause_can_resume_at_any_real_stage_without_becoming_a_flow_step(definitions):
    options = app.get_allowed_next_statuses(
        "CONVENC.", "SOLICITUD DE CAMBIOS", definitions
    )
    assert options[0] == "SOLICITUD DE CAMBIOS"
    assert "REVISIÓN DE ARCHIVOS" in options
    assert "EN PLANEACIÓN" in options
    assert "CASO APROBADO" in options
    assert options[-1] == "CANCELADO"


def test_pause_options_are_specific_to_each_product(definitions):
    options = app.get_allowed_next_statuses(
        "RETENEDORES", "REVISIÓN DE ARCHIVOS", definitions
    )
    assert "IMPRESIÓN EN PAUSA" in options
    assert "BORRADOR TITAN" not in options
    assert "SOLICITUD DE CAMBIOS" not in options


@pytest.mark.parametrize("pause", [
    "FALTA DE PAGO DE PLANEACIÓN",
    "FALTA DE PAGO DE IMPRESIÓN",
])
def test_payment_holds_are_optional_product_pauses(pause):
    values = [*PROCESS_VALUES, [pause, "<1 dia"], [pause.lower(), "<2 dias"]]
    definitions = app.parse_process_matrix(values)
    conventional = definitions["CONVENCIONAL"]
    assert conventional.pauses.count(pause) == 1
    assert pause not in conventional.normal_statuses
    assert app.next_normal_status("CONVENC.", "POR HACER SETUP", definitions) == "EN PLANEACIÓN"
    assert pause in app.get_allowed_next_statuses("CONVENC.", "POR HACER SETUP", definitions)
    assert pause in app.get_manual_stage_statuses("CONVENC.", "POR HACER SETUP", definitions, "Jime")
    assert pause not in app.get_allowed_next_statuses("RETENEDORES", "REVISIÓN DE ARCHIVOS", definitions)
    assert app.get_time_limit("CONVENC.", pause, definitions) is None
    assert app.process_phase_order("CONVENC.", pause, definitions) == "PAUSA"

    resumed = app.get_allowed_next_statuses("CONVENC.", pause, definitions)
    assert "EN PLANEACIÓN" in resumed
    assert "EN IMPRESIÓN" in resumed
    assert app.get_allowed_next_statuses("CONVENC.", "ENVIADO", definitions) == ["ENVIADO"]

    table = app.build_tracking_table(
        pd.DataFrame([order(status=pause)]),
        pd.DataFrame([log(status=pause, hours=5)]),
        definitions,
        now=NOW,
    )
    assert table.iloc[0]["SEMÁFORO"] == "🟣 En pausa"
    assert table.iloc[0]["PLAZO HORAS"] is None
    assert table.iloc[0]["HORAS EN ETAPA"] == 5
    assert app.status_display_value(pause, definitions) == f"⏸️ {pause}"
    assert app.status_palette_value(pause) == app.status_palette_value("BORRADOR TITAN")
    normal, pauses = app.board_stage_order(definitions)
    assert pause not in normal
    assert pause in pauses


@pytest.mark.parametrize("product,has_planning", [
    ("Convencional", True),
    ("Graphy", True),
    ("Retenedores", False),
    ("Modelos", False),
    ("Setup", True),
    ("Guarda", True),
    ("Guía", True),
])
def test_payment_pauses_follow_planning_and_printing_product_scope(product, has_planning):
    planning = "FALTA DE PAGO DE PLANEACIÓN"
    printing = "FALTA DE PAGO DE IMPRESIÓN"
    values = [*PROCESS_VALUES, [
        planning, "", planning, "", "", "", "", "",
        planning, "", planning, "", planning, "",
    ], [printing, ""] * 7]
    definitions = app.parse_process_matrix(values)
    definition = app.get_process_definition(product, definitions)
    assert (planning in definition.pauses) == has_planning
    assert printing in definition.pauses
    assert planning not in definition.normal_statuses
    assert printing not in definition.normal_statuses
    for options in (
        app.get_allowed_next_statuses(product, "REVISIÓN DE ARCHIVOS", definitions),
        app.get_manual_stage_statuses(product, "REVISIÓN DE ARCHIVOS", definitions, "Jime"),
        app.get_reactivation_statuses(product, "ENVIADO", definitions),
    ):
        assert (planning in options) == has_planning
        assert printing in options


def test_cancel_alias_and_sent_orders_are_archived(definitions):
    frame = pd.DataFrame(
        [
            order("1", "ENVIADO"),
            order("2", "CANCELO"),
            order("3", "CANCELADO"),
            order("4", "EN PLANEACIÓN"),
        ]
    )
    result = app.active_orders(frame, definitions)
    assert list(result[app.ID_COLUMN]) == ["4"]
    assert app.canonical_status("CANCELO") == "CANCELADO"


@pytest.mark.parametrize(
    "hours,signal",
    [(19.19, "🟢 En tiempo"), (19.2, "🟡 Por vencer"), (23.99, "🟡 Por vencer"), (24, "🔴 Atrasado")],
)
def test_alert_thresholds_use_configured_business_hours(definitions, hours, signal):
    table = app.build_tracking_table(
        pd.DataFrame([order()]),
        pd.DataFrame([log(hours=hours)]),
        definitions,
        now=NOW,
    )
    assert table.iloc[0]["SEMÁFORO"] == signal


def test_pause_has_named_pause_alert_and_no_sla(definitions):
    table = app.build_tracking_table(
        pd.DataFrame([order(status="BORRADOR TITAN")]),
        pd.DataFrame([log(status="BORRADOR TITAN", hours=5, maximum="")]),
        definitions,
        now=NOW,
    )
    assert table.iloc[0]["SEMÁFORO"] == "🟣 En pausa"
    assert "Pausa: BORRADOR TITAN" in table.iloc[0]["DETALLE SEMÁFORO"]
    assert table.iloc[0]["PLAZO HORAS"] is None


def test_missing_or_mismatched_log_is_never_green(definitions):
    missing = app.build_tracking_table(
        pd.DataFrame([order()]), pd.DataFrame(), definitions, now=NOW
    )
    mismatched = app.build_tracking_table(
        pd.DataFrame([order()]),
        pd.DataFrame([log(status="EN PLANEACIÓN")]),
        definitions,
        now=NOW,
    )
    assert missing.iloc[0]["SEMÁFORO"] == "⚪ Sin medición"
    assert mismatched.iloc[0]["SEMÁFORO"] == "⚪ Sin medición"


def test_weekends_do_not_add_elapsed_hours():
    start = datetime(2026, 9, 4, 23, 30)  # viernes
    end = datetime(2026, 9, 7, 0, 30)  # lunes
    assert app.business_hours_elapsed(start, end) == 1


def test_grid_changes_are_compared_by_order_not_visual_position(definitions):
    original = pd.DataFrame(
        [order("001"), order("002")]
    )
    original["DETALLE COMENTARIOS"] = ""
    displayed = app.display_workbench_df(original, definitions)
    edited = displayed.iloc[::-1].copy()
    edited.loc[edited[app.ID_COLUMN] == "001", "DETALLE COMENTARIOS"] = "Revisar STL"
    assert app.grid_changes(displayed, edited, definitions) == [
        ("001", {"DETALLE COMENTARIOS": "Revisar STL"})
    ]


def test_visual_status_roundtrips_without_false_change(definitions):
    original = pd.DataFrame([order()])
    displayed = app.display_workbench_df(original, definitions)
    assert displayed.iloc[0][app.STATUS_COLUMN].startswith("🔵 ")
    assert app.grid_changes(displayed, displayed.copy(), definitions) == []


def test_all_sheet_columns_except_order_are_editable(definitions):
    original = pd.DataFrame([order(**{
        "FECHA OBJETIVO ENVÍO": "2026/09/20",
        "TIPO": "Inicial",
    })])
    displayed = app.display_workbench_df(original, definitions)
    edited = displayed.copy()
    edited.loc[0, "NOMBRE DOCTOR"] = "Doctor corregido"
    edited.loc[0, app.PRODUCT_COLUMN] = app.product_display_value("GRAPHY")
    edited.loc[0, "FECHA OBJETIVO ENVÍO"] = "2026/09/21"
    edited.loc[0, "TIPO"] = "Refinamiento"

    assert app.grid_changes(displayed, edited, definitions) == [("001", {
        app.PRODUCT_COLUMN: "GRAPHY",
        "NOMBRE DOCTOR": "Doctor corregido",
        "TIPO": "Refinamiento",
        "FECHA OBJETIVO ENVÍO": "2026/09/21",
    })]


@pytest.mark.parametrize("column", [app.ID_COLUMN, "SEMÁFORO", "HORAS EN ETAPA"])
def test_fixed_and_computed_aligner_columns_remain_protected(column, definitions):
    row = pd.Series(order(**{"SEMÁFORO": "⚪ Sin medición", "HORAS EN ETAPA": 1}))
    assert app.validate_delta(row, {column: "cambio"}, definitions)


def test_grid_marks_automatic_sheet_date_as_editable(definitions):
    source = pd.DataFrame([order(**{"FECHA OBJETIVO ENVÍO": "2026/09/20"})])
    source["SEMÁFORO"] = "⚪ Sin medición"
    grid = app.display_workbench_df(source, definitions)
    grid.insert(0, "SELECCIONAR", False)
    options = app.build_grid_configuration(grid, source, definitions)
    columns = {item["field"]: item for item in options["columnDefs"]}

    assert columns[app.ID_COLUMN]["editable"] is False
    assert columns["SEMÁFORO"]["editable"] is False
    assert columns["FECHA OBJETIVO ENVÍO"]["editable"] is True
    assert columns["FECHA OBJETIVO ENVÍO"]["headerClass"] == "lab-header-auto-editable"
    assert columns["FECHA OBJETIVO ENVÍO"]["cellEditorParams"]["withTime"] is False


def test_primary_aligner_columns_are_ordered_pinned_and_content_sized(definitions):
    source = pd.DataFrame([order(**{
        "TIPO": "Inicial",
        "ETAPA SOLICITUD": "Primera fase",
        "DETALLE COMENTARIOS": "Revisar el setup",
    })])
    source["SEMÁFORO"] = "⚪ Sin medición"
    grid = app.display_workbench_df(source, definitions)
    grid.insert(0, "SELECCIONAR", False)
    options = app.build_grid_configuration(grid, source, definitions)
    fields = [item["field"] for item in options["columnDefs"]]

    expected = [
        "SELECCIONAR",
        app.ID_COLUMN,
        "SEMÁFORO",
        app.STATUS_COLUMN,
        "TIPO",
        app.PRODUCT_COLUMN,
        "ETAPA SOLICITUD",
        "NOMBRE DOCTOR",
        "NOMBRE PACIENTE",
        "DETALLE COMENTARIOS",
    ]
    assert fields[:len(expected)] == expected
    columns = {item["field"]: item for item in options["columnDefs"]}
    for column in expected:
        assert columns[column]["pinned"] == "left"
        assert columns[column]["suppressMovable"] is True
    assert options["autoSizeStrategy"]["type"] == "fitCellContents"
    assert options["suppressColumnVirtualisation"] is True


def test_aligner_sheet_id_never_reuses_apparatus_sheet_id():
    source = {
        "gsheets": {
            "sheet_id": "aparatos",
            "alineadores_sheet_id": "alineadores",
        }
    }
    assert app.configured_spreadsheet_id(source) == "alineadores"
    assert app.configured_spreadsheet_id({"gsheets": {"sheet_id": "aparatos"}}) == app.DEFAULT_SPREADSHEET_ID


def test_existing_password_hash_format_is_reused():
    stored = "pbkdf2_sha256$1$salt$8fa3d7592a7aedf30af5a656525188ac17c254fbc8cab1c56610278639fb64e2"
    assert app.password_matches("prueba", stored)
    assert not app.password_matches("incorrecta", stored)


def test_remembered_url_user_is_signed_and_cannot_be_renamed():
    passwords = {"Admin": "admin-secret", "Jime": "jime-secret"}
    signature = app.login_url_signature("Admin", passwords)
    assert app.valid_url_login("Admin", signature, passwords)
    assert not app.valid_url_login("Jime", signature, passwords)
    assert not app.valid_url_login("Admin", "altered", passwords)


def test_main_dashboard_renders_with_sheet_snapshot():
    from streamlit.testing.v1 import AppTest

    repository_root = str(Path(__file__).resolve().parents[1])
    script = f'''
import sys
sys.path.insert(0, {repository_root!r})
import pandas as pd
import alineadores_pg as app

definitions = app.parse_process_matrix({PROCESS_VALUES!r})
orders = pd.DataFrame([{order()!r}])
times = pd.DataFrame([{log()!r}])
table = app.build_tracking_table(orders, times, definitions, now=app.datetime(2026, 9, 9, 12))
snapshot = {{
    "user": "Admin", "definitions": definitions, "orders": orders,
    "times": times, "table": table, "at": app.datetime(2026, 9, 9, 12),
}}
from unittest.mock import patch
with (
    patch.object(app, "require_authenticated_user", lambda: "Admin"),
    patch.object(app, "ensure_times_headers", lambda: None),
    patch.object(app, "get_snapshot", lambda _: snapshot),
):
    app.main()
'''
    at = AppTest.from_string(script, default_timeout=15)
    # La vista general abre primero; aquí se prueba la pestaña de Seguimiento.
    at.session_state["aligners_primary_tabs_Admin"] = "📋 Seguimiento"
    at.run()
    assert not at.exception
    assert any("Control de alineadores" in markdown.value for markdown in at.markdown)
    assert at.button(key="aligners_signal_card_total").label.startswith("🦷 Pedidos activos")
    assert all(item.key != "aligners_signal" for item in at.selectbox)
    at.button(key="aligners_signal_card_green").click().run()
    assert at.session_state[app.ALIGNERS_SIGNAL_FILTER_KEY] == "🟢 En tiempo"


def test_only_selected_aligners_tab_executes():
    from streamlit.testing.v1 import AppTest

    repository_root = str(Path(__file__).resolve().parents[1])
    script = f'''
import sys
sys.path.insert(0, {repository_root!r})
import streamlit as st
import alineadores_pg as app
from unittest.mock import patch
with (
    patch.object(app, "require_authenticated_user", lambda: "Admin"),
    patch.object(app, "ensure_times_headers", lambda: None),
    patch.object(app, "render_workbench", lambda _: st.write("seguimiento ejecutado")),
    patch.object(app, "render_general_workbench", lambda _: st.write("general ejecutado")),
    patch.object(app, "render_aligners_forms_tab", lambda: st.write("forms ejecutados")),
    patch.object(app, "render_alerts", lambda _: st.write("alertas ejecutadas")),
    patch.object(app, "render_processes", lambda _: st.write("procesos ejecutados")),
    patch.object(app, "render_case_search", lambda _: st.write("buscador ejecutado")),
):
    app.main()
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    # Alertas y pausas / Procesos y plazos están ocultas. La vista general va primero.
    assert [tab.label for tab in at.tabs] == [
        "🗂️ Seguimiento General", "📋 Seguimiento", "🏢 Polanco", "🌬️ AERIS",
        "🔎 Buscar casos", "📥 Recibidos de Forms", "📺 Tablero"
    ]
    assert [item.value for item in at.tabs[0].markdown] == ["general ejecutado"]
    assert not at.tabs[1].markdown and not at.tabs[3].markdown

    at.session_state["aligners_primary_tabs_Admin"] = "📋 Seguimiento"
    at.run()
    assert not at.exception
    assert [item.value for item in at.tabs[1].markdown] == ["seguimiento ejecutado"]
    assert not at.tabs[0].markdown

    at.session_state["aligners_primary_tabs_Admin"] = "📥 Recibidos de Forms"
    at.run()
    assert not at.exception
    assert not at.tabs[0].markdown and not at.tabs[1].markdown
    assert [item.value for item in at.tabs[5].markdown] == ["forms ejecutados"]

    at.session_state["aligners_primary_tabs_Admin"] = "🔎 Buscar casos"
    at.run()
    assert not at.exception
    assert [item.value for item in at.tabs[4].markdown] == ["buscador ejecutado"]
    assert not at.tabs[0].markdown and not at.tabs[5].markdown

    # Una sesión que tenía abierta una pestaña oculta vuelve a la primera.
    at.session_state["aligners_primary_tabs_Admin"] = "🚨 Alertas y pausas"
    at.run()
    assert not at.exception
    assert [item.value for item in at.tabs[0].markdown] == ["general ejecutado"]
    assert not at.tabs[5].markdown

    # Una sesión con el nombre anterior de Polanco sigue en Polanco.
    at.session_state["aligners_primary_tabs_Admin"] = "🏢 Seguimiento Polanco"
    at.run()
    assert not at.exception
    assert at.session_state["aligners_primary_tabs_Admin"] == "🏢 Polanco"
    assert [item.value for item in at.tabs[2].markdown] == ["seguimiento ejecutado"]


def test_hidden_individual_tracking_tabs_leave_only_general_view():
    from streamlit.testing.v1 import AppTest

    repository_root = str(Path(__file__).resolve().parents[1])
    script = f'''
import sys
sys.path.insert(0, {repository_root!r})
import streamlit as st
import alineadores_pg as app
from unittest.mock import patch
with (
    patch.object(app, "require_authenticated_user", lambda: "Admin"),
    patch.object(app, "ensure_times_headers", lambda: None),
    patch.object(app, "render_workbench", lambda _: st.write("seguimiento ejecutado")),
    patch.object(app, "render_general_workbench", lambda _: st.write("general ejecutado")),
):
    app.main()
'''
    at = AppTest.from_string(script, default_timeout=15)
    # El enlace recuerda que se ocultaron; la sesión venía de la pestaña de Polanco.
    at.query_params["seguimiento"] = "general"
    at.session_state["aligners_primary_tabs_Admin"] = "🏢 Seguimiento Polanco"
    at.run()
    assert not at.exception
    assert [tab.label for tab in at.tabs] == [
        "🗂️ Seguimiento General", "🔎 Buscar casos", "📥 Recibidos de Forms", "📺 Tablero"
    ]
    assert at.session_state["aligners_primary_tabs_Admin"] == "🗂️ Seguimiento General"
    assert [item.value for item in at.tabs[0].markdown] == ["general ejecutado"]


def test_embedded_workspace_reuses_parent_session(monkeypatch):
    calls = []
    monkeypatch.setattr(app, "ensure_times_headers", lambda: calls.append("headers"))
    monkeypatch.setattr(app, "render_app_tabs", lambda user: calls.append(user))

    app.render_embedded_workspace("Jime")

    assert calls == ["Jime"]


def test_sent_orders_form_their_own_archive(definitions):
    frame = pd.DataFrame(
        [
            order("1", "ENVIADO"),
            order("2", "CANCELADO"),
            order("3", "EN PLANEACIÓN"),
            order("4", "🚚 ENVIADO"),
        ]
    )
    assert list(app.sent_orders(frame, definitions)[app.ID_COLUMN]) == ["1", "4"]
    assert list(app.active_orders(frame, definitions)[app.ID_COLUMN]) == ["3"]
    assert app.sent_orders(pd.DataFrame(), definitions).empty


def test_sent_order_can_return_to_any_active_stage_of_its_product(definitions):
    options = app.get_reactivation_statuses("CONVENC.", "ENVIADO", definitions)
    assert options[0] == "ENVIADO"
    assert options[1:] == [
        *[
            status
            for status in definitions["CONVENCIONAL"].normal_statuses
            if status != "ENVIADO"
        ],
        *definitions["CONVENCIONAL"].pauses,
    ]
    assert "CANCELADO" not in options

    retainers = app.get_reactivation_statuses("RETENEDORES", "ENVIADO", definitions)
    assert "IMPRESIÓN EN PAUSA" in retainers
    assert "BORRADOR TITAN" not in retainers
    # Sólo los enviados usan esta ruta; los demás conservan su flujo normal.
    assert app.get_reactivation_statuses("CONVENC.", "EN PLANEACIÓN", definitions) == ["EN PLANEACIÓN"]
    assert app.get_reactivation_statuses("DESCONOCIDO", "ENVIADO", definitions) == ["ENVIADO"]


def test_reactivation_only_accepts_an_active_stage(definitions):
    row = pd.Series(order(status="ENVIADO"))
    assert not app.validate_delta(
        row, {app.STATUS_COLUMN: "EN PLANEACIÓN"}, definitions, reactivate=True
    )
    assert not app.validate_delta(
        row, {app.STATUS_COLUMN: "⏸️ SOLICITUD DE CAMBIOS"}, definitions, reactivate=True
    )
    assert app.validate_delta(
        row, {app.STATUS_COLUMN: "CANCELADO"}, definitions, reactivate=True
    )
    assert app.validate_delta(
        row,
        {app.STATUS_COLUMN: "EN PLANEACIÓN", "NOMBRE DOCTOR": "Otro"},
        definitions,
        reactivate=True,
    )
    # Fuera del histórico, un enviado sigue sin poder moverse.
    assert app.validate_delta(row, {app.STATUS_COLUMN: "EN PLANEACIÓN"}, definitions)


def test_sent_grid_only_edits_stage_with_reactivation_options(definitions):
    source = pd.DataFrame([order("1", "ENVIADO", TIPO="Inicial"), order("2", "ENVIADO"), order("2", "ENVIADO")])
    grid = app.display_workbench_df(source, definitions)
    options = app.build_grid_configuration(grid, source, definitions, reactivate=True)
    columns = {item["field"]: item for item in options["columnDefs"]}

    assert columns["NOMBRE DOCTOR"]["editable"] is False
    assert columns["TIPO"]["editable"] is False
    assert columns[app.STATUS_COLUMN]["editable"] is not False
    stages = options["context"]["stageOptions"]
    assert app.status_display_value("EN PLANEACIÓN", definitions) in stages["1"]
    assert app.status_display_value("CANCELADO", definitions) not in stages["1"]
    # Un folio repetido se ve, pero no se puede reactivar.
    assert stages["2"] == [app.status_display_value("ENVIADO", definitions)]


def test_repeated_sent_folios_do_not_block_other_reactivations(definitions, monkeypatch):
    baseline = app.display_workbench_df(
        pd.DataFrame([order("1", "ENVIADO"), order("2", "ENVIADO"), order("2", "ENVIADO")]),
        definitions,
    )
    edited = baseline.copy()
    edited.loc[0, app.STATUS_COLUMN] = app.status_display_value("EN IMPRESIÓN", definitions)
    with pytest.raises(ValueError):
        app.grid_changes(baseline, edited, definitions)
    assert app.grid_changes(*app.without_repeated_orders(baseline, edited), definitions) == [
        ("1", {app.STATUS_COLUMN: "EN IMPRESIÓN"})
    ]

    monkeypatch.setattr(app.st, "session_state", {
        "aligners_sent_editor_key": "sent_grid",
        "aligners_sent_editor_baseline": baseline,
        "sent_grid": {"rows": edited.to_dict("records")},
    })
    assert app.sent_change_count(definitions) == 1
    assert app.pending_change_count(definitions) == 1
    app.discard_sent_changes()
    assert app.pending_change_count(definitions) == 0


def test_sent_archive_opens_with_search_and_product_filters():
    from streamlit.testing.v1 import AppTest

    repository_root = str(Path(__file__).resolve().parents[1])
    script = f'''
import sys
sys.path.insert(0, {repository_root!r})
import streamlit as st
import pandas as pd
import alineadores_pg as app

definitions = app.parse_process_matrix({PROCESS_VALUES!r})
orders = pd.DataFrame([{order()!r}, {order("900", "ENVIADO", "GRAPHY")!r}])
times = pd.DataFrame([{log()!r}])
snapshot = {{
    "user": "Admin", "definitions": definitions, "orders": orders, "times": times,
    "table": app.build_tracking_table(orders, times, definitions, now=app.datetime(2026, 9, 9, 12)),
    "sent": app.sent_orders(orders, definitions), "at": app.datetime(2026, 9, 9, 12),
}}
from unittest.mock import patch
with patch.object(app, "get_snapshot", lambda _: snapshot):
    if st.session_state.get("test_open"):
        st.session_state["aligners_sent_expander"] = True
    app.render_workbench("Admin")
'''
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    assert any(item.label == "🚚 Enviados · 1 pedido(s)" for item in at.expander)
    assert all(item.key != "aligners_sent_search" for item in at.text_input)

    at.session_state["test_open"] = True
    at.run()
    assert not at.exception
    search = at.text_input(key="aligners_sent_search")
    assert search.label == "Buscar pedido"
    assert search.placeholder == "Orden, doctor, paciente o producto"
    products = at.multiselect(key="aligners_sent_products")
    assert products.label == "Producto"
    assert products.options == ["GRAPHY"]
    assert at.button(key="aligners_sent_save").disabled


FORM_JSON = {
    "info": {"title": "Alineadores"},
    "items": [
        {"title": "Asesor:", "questionItem": {}},
        {"title": "Prescripción", "pageBreakItem": {}},
        {"title": "Relación Izquierda:", "questionItem": {}},
        {"title": "Método para mejorar la relación izquierda:", "questionItem": {}},
        {"title": "Foto de referencia", "imageItem": {}},
        {"title": "Comentarios:", "questionItem": {}},
        {"title": "Sólo texto", "pageBreakItem": {}},
        {"title": "Cuadrícula", "pageBreakItem": {}},
        {
            "title": "Dientes",
            "questionGroupItem": {
                "questions": [
                    {"rowQuestion": {"title": "Superior"}},
                    {"rowQuestion": {"title": "Inferior"}},
                ]
            },
        },
    ],
}


def test_form_sections_follow_current_form_and_expand_grids():
    assert app.parse_form_sections(FORM_JSON) == [
        {"title": "Datos capturados", "questions": ["Asesor:"]},
        {
            "title": "Prescripción",
            "questions": [
                "Relación Izquierda:",
                "Método para mejorar la relación izquierda:",
                "Comentarios:",
            ],
        },
        {"title": "Cuadrícula", "questions": ["Dientes [Superior]", "Dientes [Inferior]"]},
    ]


def test_form_details_follow_form_even_when_sheet_appends_new_questions():
    sections = app.parse_form_sections(FORM_JSON)
    # Google agrega al final del Sheet las preguntas nuevas y conserva las borradas.
    columns = [
        "Respuesta #",
        "Marca temporal",
        "Asesor:",
        "Relación Izquierda:",
        "Línea Media",
        "Comentarios:",
        "Método para mejorar la relación izquierda:",
        "Dientes [Superior]",
    ]
    mapping = app.map_forms_columns(columns, sections)
    assert app.order_forms_columns(columns, mapping) == [
        "Respuesta #",
        "Marca temporal",
        "Asesor:",
        "Relación Izquierda:",
        "Método para mejorar la relación izquierda:",
        "Comentarios:",
        "Dientes [Superior]",
        "Línea Media",
    ]

    details = [(column, f"valor {index}") for index, column in enumerate(columns[1:])]
    assert app.group_forms_details(details, sections, mapping) == [
        ("Datos capturados", [("Marca temporal", "valor 0"), ("Asesor:", "valor 1")]),
        (
            "Prescripción",
            [
                ("Relación Izquierda:", "valor 2"),
                ("Método para mejorar la relación izquierda:", "valor 5"),
                ("Comentarios:", "valor 4"),
            ],
        ),
        ("Cuadrícula", [("Dientes [Superior]", "valor 6")]),
        (app.FORMS_OTHER_ANSWERS_TITLE, [("Línea Media", "valor 3")]),
    ]


def test_repeated_sheet_titles_use_the_current_question_label():
    sections = [
        {
            "title": "Datos capturados",
            "questions": ["Nombre completo del paciente:", "Tipo de alineadores\n(Material):"],
        }
    ]
    columns = [
        "Nombre completo del paciente:",
        "TIPO DE ALINEADORES (material):",
        "Nombre completo del paciente:_2",
    ]
    mapping = app.map_forms_columns(columns, sections)
    assert mapping == {
        "Nombre completo del paciente:": (0, 0),
        "TIPO DE ALINEADORES (material):": (0, 1),
        "Nombre completo del paciente:_2": (0, 0),
    }
    details = [("Nombre completo del paciente:_2", "Regina"), ("TIPO DE ALINEADORES (material):", "Graphy")]
    assert app.group_forms_details(details, sections, mapping) == [
        (
            "Datos capturados",
            [("Nombre completo del paciente:", "Regina"), ("Tipo de alineadores\n(Material):", "Graphy")],
        )
    ]


def test_without_form_structure_details_keep_sheet_order():
    details = [("Comentarios:", "na"), ("Relación Izquierda:", "Mantener")]
    assert app.group_forms_details(details, [], {}) == [("Datos capturados", details)]
    assert app.group_forms_details([], [], {}) == []


class FakeFormsResponse:
    def __init__(self, ok, payload, status_code=200, reason="OK"):
        self.ok = ok
        self.payload = payload
        self.status_code = status_code
        self.reason = reason

    def json(self):
        return self.payload


def fake_forms_session(response, calls):
    class FakeSession:
        def __init__(self, credentials):
            pass

        def get(self, url, timeout):
            calls.append(url)
            return response

    return FakeSession


def test_form_structure_is_read_from_forms_api(monkeypatch):
    calls = []
    monkeypatch.setattr(app, "_get_service_account_credentials", lambda: object())
    monkeypatch.setattr(app, "AuthorizedSession", fake_forms_session(FakeFormsResponse(True, FORM_JSON), calls))
    app.read_form_sections.clear()

    assert app.read_form_sections("form-123") == (app.parse_form_sections(FORM_JSON), "")
    assert calls == ["https://forms.googleapis.com/v1/forms/form-123"]


def test_form_structure_error_keeps_forms_api_message(monkeypatch):
    message = "Google Forms API has not been used in project 1 before or it is disabled."
    response = FakeFormsResponse(False, {"error": {"message": message}}, 403, "Forbidden")
    monkeypatch.setattr(app, "_get_service_account_credentials", lambda: object())
    monkeypatch.setattr(app, "AuthorizedSession", fake_forms_session(response, []))
    app.read_form_sections.clear()

    assert app.read_form_sections("form-sin-permiso") == ([], f"403 {message}")
    assert app.read_form_sections("") == ([], "No hay form_id configurado.")


def test_each_aligner_form_points_to_its_google_form(monkeypatch):
    monkeypatch.setattr(app.st, "secrets", {"google_forms_alineadores": {"td": {"form_id": "otro"}}})
    configs = {form["key"]: app.get_aligners_form_config(form) for form in app.ALIGNERS_FORMS}
    assert configs["td"]["form_id"] == "otro"
    assert configs["marca_blanca"]["form_id"] == "1alX8OXw_iSvrBnYzPLI1Sy5CDg0XiMMIhm-bMJ0G_lI"
    assert configs["otros_productos"]["form_id"] == "1iMRjp1eaHDEvqbUA165fax6_3wlJJVXwY3wDiq87ZFs"
    assert configs["aeris"]["form_id"] == ""
    assert configs["aeris"]["sheet_id"] == ""
    assert configs["aeris"]["worksheet"] == "Respuestas de formulario 1"


def test_form_pdf_builds_one_block_per_section():
    pdf = app.build_form_response_pdf(
        form_label="🔵 Prescripción Alineadores TD",
        response_number=42,
        sections=[
            ("Datos capturados", [("Asesor:", "Jimena")]),
            ("Prescripción", [("Relación Izquierda:", "Mantener")]),
        ],
        links=["https://drive.google.com/open?id=abc"],
    )
    assert pdf.startswith(b"%PDF")
    empty_pdf = app.build_form_response_pdf(
        form_label="📦 Otros Productos", response_number=3, sections=[], links=[]
    )
    assert empty_pdf.startswith(b"%PDF")


def test_forms_review_cards_follow_current_form():
    from streamlit.testing.v1 import AppTest

    repository_root = str(Path(__file__).resolve().parents[1])
    script = f'''
import sys
sys.path.insert(0, {repository_root!r})
import pandas as pd
import streamlit as st
import alineadores_pg as app
from unittest.mock import patch

responses = pd.DataFrame([{{
    "Marca temporal": "2/10/2026 12:52:50",
    "Relación Izquierda:": "Mantener",
    "Comentarios:": "na",
    "Método para mejorar la relación izquierda:": "Otro",
    "Favor de subir archivos en formato ZIP": "https://drive.google.com/open?id=abc",
}}])
structure = (app.parse_form_sections({FORM_JSON!r}), st.session_state.get("form_error", ""))
form = {{"key": "td", "label": "TD", "sheet_id": "sheet", "worksheet": "Respuestas", "form_id": "form"}}
with patch.object(app, "read_forms_responses_df", lambda *_: responses), \\
        patch.object(app, "read_form_sections", lambda _: structure if not structure[1] else ([], structure[1])):
    app.render_aligners_forms_inbox([form])
'''

    def card_titles(at):
        # Las fichas se reparten en dos columnas: 1ª, 3ª... a la izquierda.
        left, right = (
            [re.search(r"align-forms-label'>\S+ (.*?)</div>", item.value).group(1)
             for item in column.markdown if "align-forms-label" in item.value]
            for column in at.columns[:2]
        )
        return [title for pair in zip_longest(left, right) for title in pair if title]

    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    assert card_titles(at) == [
        "Marca temporal",
        "Relación Izquierda:",
        "Método para mejorar la relación izquierda:",
        "Comentarios:",
    ]
    assert not [item for item in at.caption if "Google Forms API" in item.value]

    at.session_state["form_error"] = "403 Forbidden"
    at.run()
    assert not at.exception
    assert card_titles(at) == [
        "Marca temporal",
        "Relación Izquierda:",
        "Comentarios:",
        "Método para mejorar la relación izquierda:",
    ]
    assert [item for item in at.caption if "403 Forbidden" in item.value]


def test_forms_attachments_come_from_every_upload_question():
    # Mismo caso que Marca Blanca: el formulario se editó y la respuesta nueva
    # trae sus archivos en la pregunta nueva, no en la vieja "formato ZIP".
    logo = "Por favor sube el archivo de la imagen de tu logo:"
    new_upload = "Favor de subir archivos:\n\n- Escaneos STL superior e inferior."
    old_upload = "Favor de subir archivos en formato ZIP:\n\n- Escaneos STL."
    renamed_upload = "Escaneos del paciente"
    review_df = app.build_forms_review_df(pd.DataFrame([
        {"Marca temporal": "5/8/2026", logo: "https://drive.google.com/open?id=logo1",
         new_upload: "", old_upload: "https://drive.google.com/open?id=zip1",
         renamed_upload: "", "Comentarios:": "https://drive.google.com/open?id=x es mi caso"},
        {"Marca temporal": "19/10/2026",
         logo: "https://drive.google.com/open?id=logo2, https://drive.google.com/open?id=logo3",
         new_upload: "https://drive.google.com/open?id=stl1, https://drive.google.com/open?id=stl2",
         old_upload: "", renamed_upload: "https://drive.google.com/open?id=ren1",
         "Comentarios:": "na"},
    ]))

    file_columns = app.get_forms_file_columns(review_df)
    assert file_columns == [logo, new_upload, old_upload, renamed_upload]
    assert app.get_forms_row_file_links(review_df.iloc[1], file_columns) == [
        "https://drive.google.com/open?id=logo2",
        "https://drive.google.com/open?id=logo3",
        "https://drive.google.com/open?id=stl1",
        "https://drive.google.com/open?id=stl2",
        "https://drive.google.com/open?id=ren1",
    ]
    assert app.get_forms_row_file_links(review_df.iloc[0], file_columns) == [
        "https://drive.google.com/open?id=logo1",
        "https://drive.google.com/open?id=zip1",
    ]


# --- Cambio manual de etapa («Ver todas las etapas…»), igual que en Aparatos ---

@pytest.mark.parametrize("user", ["Admin", "Jime", "Lesly"])
def test_manual_stage_offers_whole_product_flow(definitions, user):
    options = app.get_manual_stage_statuses("CONVENC.", "REVISIÓN DE ARCHIVOS", definitions, user)
    assert options[0] == "REVISIÓN DE ARCHIVOS"
    assert {"EN IMPRESIÓN", "LISTO P/ENVÍO", "BORRADOR TITAN", "CANCELADO"} <= set(options)
    # La lista habitual sólo ofrece el siguiente paso, las pausas y Cancelado.
    assert "EN IMPRESIÓN" not in app.get_allowed_next_statuses("CONVENC.", "REVISIÓN DE ARCHIVOS", definitions)


@pytest.mark.parametrize("user,status,product", [
    ("Vero", "REVISIÓN DE ARCHIVOS", "CONVENC."), ("Admin", "ENVIADO", "CONVENC."),
    ("Admin", "CANCELADO", "CONVENC."), ("Admin", "REVISIÓN DE ARCHIVOS", "DESCONOCIDO"),
])
def test_manual_stage_not_offered_without_permission_or_for_closed_orders(definitions, user, status, product):
    assert app.get_manual_stage_statuses(product, status, definitions, user) == [status]


def test_manual_stage_validation_requires_explicit_choice_and_permission(definitions):
    row = pd.Series(order())
    jump = {app.STATUS_COLUMN: "EN IMPRESIÓN"}
    assert app.validate_delta(row, jump, definitions)
    assert not app.validate_delta(row, jump, definitions, manual_stage=True, current_user="Jime")
    assert app.validate_delta(row, jump, definitions, manual_stage=True, current_user="Vero")
    assert app.validate_delta(pd.Series(order(status="ENVIADO")), jump, definitions,
                              manual_stage=True, current_user="Admin", reactivate=True)


def test_grid_offers_all_stages_menu_only_to_manual_users(definitions):
    source = pd.DataFrame([order("1"), order("2", "ENVIADO")])
    grid = app.display_workbench_df(source, definitions)
    admin = app.build_grid_configuration(grid, source, definitions, current_user="Admin")["context"]
    assert app.status_display_value("EN IMPRESIÓN", definitions) in admin["manualStageOptions"]["1"]
    assert admin["manualStageOptions"]["2"] == [app.status_display_value("ENVIADO", definitions)]
    vero = app.build_grid_configuration(grid, source, definitions, current_user="Vero")["context"]
    assert vero["manualStageOptions"]["1"] == [app.status_display_value("REVISIÓN DE ARCHIVOS", definitions)]
    sent = app.build_grid_configuration(grid, source, definitions, reactivate=True, current_user="Admin")
    assert sent["context"]["manualStageOptions"] == {}


def test_save_accepts_manual_jump_and_logs_it(definitions, monkeypatch):
    writes, logs = [], []
    monkeypatch.setattr(app, "update_order_row", lambda identifier, delta, **kwargs:
                        writes.append((identifier, delta)) or {"success": True, "error": ""})
    monkeypatch.setattr(app, "register_status_change", lambda **kwargs: logs.append(kwargs))
    monkeypatch.setattr(app, "read_times_log", lambda: [app.TIMES_HEADERS])
    monkeypatch.setattr(app, "clear_sheet_data_cache", lambda: None)
    monkeypatch.setattr(app, "reset_workbench", lambda: None)
    source = pd.DataFrame([order()])
    baseline = app.display_workbench_df(source, definitions)
    target = app.status_display_value("EN IMPRESIÓN", definitions)
    edited = baseline.copy()
    edited.loc[0, app.STATUS_COLUMN] = target

    # Sin elegirlo desde «Ver todas las etapas…», el salto se rechaza.
    saved, errors = app.save_workbench_changes(source, baseline, edited, "Jime", definitions)
    assert not saved and errors and not writes

    edited.attrs["manualStageTargets"] = {"001": target}
    saved, errors = app.save_workbench_changes(source, baseline, edited, "Jime", definitions)
    assert saved == ["001"] and not errors
    assert writes == [("001", {app.STATUS_COLUMN: "EN IMPRESIÓN"})]
    assert logs[0]["comment"] == app.MANUAL_STAGE_COMMENT

    writes.clear()
    saved, errors = app.save_workbench_changes(source, baseline, edited, "Vero", definitions)
    assert not saved and any("manualmente" in error for error in errors) and not writes
