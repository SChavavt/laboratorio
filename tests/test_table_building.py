"""Armar las tablas de una pantalla lee la bitácora una vez y no interpreta celdas iguales."""
from types import SimpleNamespace

import pandas as pd
import pytest

import alineadores_pg as align
import lab_pg as lab
import order_activity
from order_activity import HISTORY_ACTIVITY_COLUMN
from test_aeris import definitions

ORDERS = 30
LOG_DATES = 2  # FECHA_REGISTRO_LOG y FECHA_INICIO


def frames(app):
    # Uno de cada tres pedidos ya se envió; el folio "007" quedó como "7" en la bitácora.
    sent = "ENVIADO" if app is align else lab.WORKBENCH_SENT_STATUSES[0]
    orders = pd.DataFrame([{
        app.ID_COLUMN: f"{number:03}", "STATUS": "REVISIÓN DE ARCHIVOS" if number % 3 else sent,
        "APARATO": "MSE", "PRODUCTO": "Graphy",
        "NOMBRE DOCTOR": "Fernanda", "NOMBRE PACIENTE": f"Paciente {number}",
        "FECHA DE RECEPCIÓN": "nan" if number == 4 else "2026/10/01"} for number in range(ORDERS)])
    times = pd.DataFrame([{
        app.ID_COLUMN: "7" if number == 7 and app is align else f"{number:03}", "STATUS": "REVISIÓN DE ARCHIVOS",
        "FECHA_INICIO": f"2026-10-{1 + number % 28:02}", "HORA_INICIO": "09:00:00", "FECHA_FIN": "",
        "FECHA_REGISTRO_LOG": f"2026-10-{1 + number % 28:02} 09:00:00"} for number in range(ORDERS)])
    return orders, times


@pytest.fixture
def dates_read(monkeypatch):
    read = []
    original = order_activity.activity_timestamp
    monkeypatch.setattr(order_activity, "activity_timestamp", lambda value: read.append(value) or original(value))
    return read


def check_activity(app, tables, times):
    """Cada tabla lleva la misma actividad que si se calculara aparte."""
    ids = [value for table in tables for value in table[app.ID_COLUMN]]
    assert len(ids) == ORDERS
    for table in tables:
        alone = order_activity.with_history_activity(table, times, app.ID_COLUMN, order_ids=ids,
                                                     resolve_legacy=app is align)
        assert table[HISTORY_ACTIVITY_COLUMN].tolist() == alone[HISTORY_ACTIVITY_COLUMN].tolist()
        assert table[HISTORY_ACTIVITY_COLUMN].notna().all()


def test_aligners_screen_reads_each_log_date_once(monkeypatch, dates_read):
    orders, times = frames(align)
    monkeypatch.setattr(align, "read_process_definitions", definitions)
    monkeypatch.setattr(align, "read_orders_df", lambda *_: orders)
    monkeypatch.setattr(align, "read_times_df", lambda *_: times)
    monkeypatch.setattr(align, "ensure_times_headers", lambda: None)
    monkeypatch.setattr(align, "order_titles_problem", lambda _: "")
    monkeypatch.setattr(align.st, "session_state", {})
    snapshot = align.get_snapshot("Jime")
    assert len(dates_read) == ORDERS * LOG_DATES
    check_activity(align, [snapshot[key] for key in ("table", "sent")], times)


def test_apparatus_screen_reads_each_log_date_once(monkeypatch, dates_read):
    orders, times = frames(lab)
    monkeypatch.setattr(lab, "read_sheet_df", {lab.SHEET_ESTATUS: orders, lab.SHEET_TIEMPOS: times}.__getitem__)
    monkeypatch.setattr(lab, "initialize_recent_order", lambda *_, **__: (_ for _ in ()).throw(RuntimeError("stop")))
    monkeypatch.setattr(lab, "workbench_pending_count", lambda: 0)
    state = {}
    monkeypatch.setattr(lab, "st", SimpleNamespace(session_state=state))
    with pytest.raises(RuntimeError, match="stop"):
        lab.render_workbench("Jime")
    assert len(dates_read) == ORDERS * LOG_DATES
    check_activity(lab, [state["workbench_snapshot"][key] for key in ("table", "sent_table")], times)


def test_equal_cells_are_not_interpreted_again(monkeypatch):
    grid = pd.DataFrame([{lab.ID_COLUMN: "001", "STATUS": "EN CONFECCIÓN", "FECHA DE RECEPCIÓN": "3 septiembre 2026"}])
    edited = grid.assign(**{"FECHA DE RECEPCIÓN": "04/09/2026"})
    assert lab.workbench_changes(grid, edited) == [("001", {"FECHA DE RECEPCIÓN": lab.workbench_cell_value(
        "FECHA DE RECEPCIÓN", "04/09/2026")})]
    # La misma fecha escrita de otra forma sigue sin contar como cambio.
    assert lab.workbench_changes(grid, grid.assign(**{"FECHA DE RECEPCIÓN": "2026/09/03"})) == []
    monkeypatch.setattr(lab, "parse_simple_date", lambda _: pytest.fail("no hacía falta leer la fecha"))
    assert lab.workbench_changes(grid, grid.copy()) == []


@pytest.mark.parametrize("app,normalize", [
    (lab, lab.canonical_workbench_df), (align, align.canonical_times_df),
    (align, lambda frame: align.canonical_orders_df(frame, definitions())),
])
def test_clean_text_columns_are_not_cleaned_cell_by_cell(monkeypatch, app, normalize):
    frame = pd.DataFrame({
        app.ID_COLUMN: ["001", "002", "003"], "NOTA": ["a", "", "b "], "TIPO": ["Fernanda", " NaN ", "x"],
        "PRECIO": [1.5, float("nan"), 2], "DOCTOR": [None, "Ana", "nan"]})
    cleaned, original = [], app.clean_cell
    monkeypatch.setattr(app, "clean_cell", lambda value: cleaned.append(value) or original(value))
    result = normalize(frame)
    assert result["NOTA"].tolist() == ["a", "", "b "]
    assert result["TIPO"].tolist() == ["Fernanda", "", "x"]
    assert result["PRECIO"].tolist() == ["1.5", "", "2.0"]
    assert result["DOCTOR"].tolist() == ["", "Ana", ""]
    assert "b " not in cleaned and " NaN " in cleaned
