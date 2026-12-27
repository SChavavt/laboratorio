"""Pruebas de Solicitudes de guía; no acceden a Sheets ni S3."""
from datetime import date, datetime
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import gspread
import pandas as pd
import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import guias_pg as guides
import lab_pg as app


NOW = datetime(2026, 9, 24, 12)
ROOT = str(Path(__file__).resolve().parents[1])
ADDRESS = {
    "nombre": " JUAN MEJIA ", "calle_numero": "Av. Reforma 10", "colonia": "Centro",
    "codigo_postal": "06000", "ciudad": "CDMX", "estado": "CDMX", "pais": "México",
    "telefono": "5512345678", "interior": "", "municipio": "Cuauhtémoc", "correo": "",
    "referencias": "Portón negro",
}
ORDER_HEADERS = [
    "ID_Pedido", "Hora_Registro", "id_vendedor", "Vendedor_Registro", "Cliente", "Folio_Factura",
    "Tipo_Envio", "Turno", "Fecha_Entrega", "Comentario", "Estado", "Estado_Pago",
    "Aplica_Pago", "Monto_Comprobante", "Adjuntos", "TD_Leal_Etapa", "Tipo_Venta",
    "Direccion_Guia_Retorno", "Adjuntos_Guia",
]


def test_request_row_matches_what_app_v_saves_for_arttd_jimena():
    row = dict(zip(ORDER_HEADERS, guides.build_guide_request_values(
        ORDER_HEADERS, pedido_id="PED-1", hora_registro="2026-09-24 12:00:00", cliente="JUAN MEJIA",
        folio_factura="F1234", comentario="Urgente", direccion_guia="Nombre: JUAN MEJIA",
        fecha_entrega=date(2026, 9, 24),
    )))
    assert row == {
        "ID_Pedido": "PED-1", "Hora_Registro": "2026-09-24 12:00:00", "id_vendedor": "ARTTDJIM01",
        "Vendedor_Registro": "ARTTD JIMENA", "Cliente": "JUAN MEJIA", "Folio_Factura": "F1234",
        "Tipo_Envio": "📋 Solicitudes de Guía", "Turno": "", "Fecha_Entrega": "2026-09-24",
        "Comentario": "Urgente", "Estado": "🟡 Pendiente", "Estado_Pago": "", "Aplica_Pago": "No",
        "Monto_Comprobante": "", "Adjuntos": "", "TD_Leal_Etapa": "NO APLICA", "Tipo_Venta": "Venta TD",
        "Direccion_Guia_Retorno": "Nombre: JUAN MEJIA", "Adjuntos_Guia": "",
    }


def test_text_that_looks_like_a_formula_is_saved_as_text():
    def saved(text):
        return dict(zip([*ORDER_HEADERS, "RegistroCliente"], guides.build_guide_request_values(
            [*ORDER_HEADERS, "RegistroCliente"], pedido_id="PED-1", hora_registro="2026-09-24 12:00:00",
            cliente=text, folio_factura=text, comentario=text, direccion_guia="Nombre: X",
            fecha_entrega=date(2026, 9, 24))))

    typed = ("Cliente", "RegistroCliente", "Folio_Factura", "Comentario")
    for text in ("- 2 cajas\n- Mandar por Estafeta", "= urgente", "+ 1 bolsa"):
        row = saved(text)
        assert [row[name] for name in typed] == [f"'{text}"] * 4
        assert row["Fecha_Entrega"] == "2026-09-24" and row["Estado"] == "🟡 Pendiente"
    # Lo demás queda igual que en app_v, también un folio con ceros.
    assert [saved("00123")[name] for name in typed] == ["00123"] * 4


def test_dhl_address_uses_app_v_labels_and_skips_empty_fields():
    assert guides.build_dhl_mexico_address_payload(ADDRESS) == "\n".join([
        "Nombre: JUAN MEJIA", "Calle y número: Av. Reforma 10", "Colonia: Centro",
        "Código Postal: 06000", "Ciudad: CDMX", "Estado: CDMX", "País: México",
        "Teléfono: 5512345678", "Municipio / Alcaldía: Cuauhtémoc",
        "Referencias de dirección: Portón negro",
    ])
    assert guides.get_missing_dhl_mexico_required_fields({**ADDRESS, "colonia": " ", "telefono": ""}) == [
        "Colonia", "Teléfono",
    ]


def test_submission_identity_uses_app_v_format():
    pedido_id, hora_registro = guides.build_submission_identity(datetime(2026, 9, 24, 8, 5, 9))
    assert pedido_id.startswith("PED-20260924080509-") and len(pedido_id) == 27
    assert hora_registro == "2026-09-24 08:05:09"


def test_sheet_id_and_credentials_come_from_secrets():
    assert guides.configured_spreadsheet_id({}) == guides.DEFAULT_SPREADSHEET_ID
    assert guides.configured_spreadsheet_id({"gsheets": {"ventas_sheet_id": " abc "}}) == "abc"
    assert guides.configured_spreadsheet_id({"ventas_sheet_id": "root"}) == "root"
    lab_only = {"gsheets": {"google_credentials": '{"private_key": "a\\\\nb"}'}}
    assert guides.configured_credentials_info(lab_only)["private_key"] == "a\nb"
    own = {"gsheets": {"google_credentials": "{}", "ventas_google_credentials": {"client_email": "v@x"}}}
    assert guides.configured_credentials_info(own) == {"client_email": "v@x"}


def api_error(status):
    body = {"error": {"code": status, "message": f"error {status}", "status": "X"}}
    return gspread.exceptions.APIError(SimpleNamespace(status_code=status, text=str(body), json=lambda: body))


class FakeWorksheet:
    def __init__(self, ids, updated_range="'data_pedidos'!A5:C5", left=None):
        self.ids, self.updated_range, self.left = list(ids), updated_range, left or []
        self.appended, self.updates, self.cleared = [], [], []

    def col_values(self, _):
        return self.ids

    def append_row(self, values, **_):
        self.appended.append(values)
        self.ids.append(values[0])
        return {"updates": {"updatedRange": self.updated_range}}

    def get(self, _):
        return self.left

    def update(self, cell_range, values, **_):
        self.updates.append((cell_range, values))

    def batch_clear(self, ranges):
        self.cleared.extend(ranges)


def test_append_is_skipped_when_the_same_id_was_already_written():
    worksheet = FakeWorksheet(["ID_Pedido", "PED-1"])
    guides.append_row_with_confirmation(worksheet, ["PED-1", "x"], "PED-1", 0, base_delay=0)
    assert worksheet.appended == []
    guides.append_row_with_confirmation(worksheet, ["PED-2", "x"], "PED-2", 0, base_delay=0)
    assert worksheet.appended == [["PED-2", "x"]]


class RereadFails(FakeWorksheet):
    """Google agrega el renglón y después no deja releer la columna de ID."""

    def __init__(self, failure, **kwargs):
        super().__init__(["ID_Pedido"], **kwargs)
        self.failure = failure

    def col_values(self, column):
        if self.appended:
            raise self.failure
        return super().col_values(column)


@pytest.mark.parametrize("failure", [
    api_error(429), api_error(503), requests.exceptions.ReadTimeout("read timed out")])
def test_answered_append_counts_as_saved_when_google_does_not_let_reread(failure):
    worksheet = RereadFails(failure)
    guides.append_row_with_confirmation(worksheet, ["PED-1", "x"], "PED-1", 0, base_delay=0)
    assert worksheet.appended == [["PED-1", "x"]]


def test_append_is_not_trusted_without_its_row_or_when_the_reread_does_not_show_it():
    for worksheet in (RereadFails(api_error(503), updated_range=""), RereadFails(api_error(403))):
        with pytest.raises(RuntimeError, match="No se pudo confirmar"):
            guides.append_row_with_confirmation(worksheet, ["PED-1"], "PED-1", 0, base_delay=0)
    lost = FakeWorksheet(["ID_Pedido"])
    lost.append_row = lambda values, **_: {"updates": {"updatedRange": "'data_pedidos'!A5:C5"}}
    with pytest.raises(RuntimeError, match="La escritura no se confirmó"):
        guides.append_row_with_confirmation(lost, ["PED-1"], "PED-1", 0, base_delay=0)


def test_shifted_append_is_moved_back_to_column_a():
    worksheet = FakeWorksheet(["ID_Pedido"], updated_range="'data_pedidos'!AF53:AH53")
    guides.append_row_with_confirmation(worksheet, ["PED-3", "b", "c"], "PED-3", 0, base_delay=0)
    assert guides.appended_range_start({"updates": {"updatedRange": "'x'!AF53:AH53"}}) == (53, 32)
    cell_range, values = worksheet.updates[0]
    assert cell_range == "A53:AH53"
    assert values[0][:3] == ["PED-3", "b", "c"] and len(values[0]) == 34


def sources():
    guia = "📋 Solicitudes de Guía"
    pedidos = pd.DataFrame([
        {"ID_Pedido": "PED-A", "Cliente": "JUAN MEJIA", "Vendedor_Registro": "ARTTD JIMENA",
         "Tipo_Envio": guia, "Hora_Registro": "2026-09-24 09:00:00",
         "Fecha_Entrega": "2026-09-24", "id_vendedor": "arttdjim01",
         "Adjuntos_Guia": "https://b/g1.pdf, https://b/g2.pdf", "Folio_Factura": ""},
        {"ID_Pedido": "PED-B", "Cliente": "OTRO", "Vendedor_Registro": "SCHAVA", "Tipo_Envio": guia,
         "Hora_Registro": "2026-09-22 09:00:00", "Adjuntos_Guia": "https://b/g3.pdf", "id_vendedor": "SCHAVA"},
        {"ID_Pedido": "PED-C", "Cliente": "SIN GUIA", "Vendedor_Registro": "ARTTD JIMENA", "Tipo_Envio": guia,
         "Hora_Registro": "2026-09-24 10:00:00", "id_vendedor": "ARTTDJIM01"},
        {"ID_Pedido": "PED-D", "Cliente": "LIMPIADO", "Vendedor_Registro": "ARTTD JIMENA", "Tipo_Envio": guia,
         "Hora_Registro": "2026-09-24 10:00:00", "id_vendedor": "ARTTDJIM01",
         "Adjuntos_Guia": "https://b/g4.pdf", "Completados_Limpiado": "sí"},
        # Un pedido de venta con guía no es una solicitud: no aparece en esta vista.
        {"ID_Pedido": "PED-E", "Cliente": "VENTA", "Vendedor_Registro": "SCHAVA",
         "Tipo_Envio": "🚚 Pedido Foráneo", "Hora_Registro": "2026-09-24 11:00:00",
         "Adjuntos_Guia": "https://b/g5.pdf", "id_vendedor": "ARTTDJIM01"},
        {"ID_Pedido": "PED-F", "Cliente": "OTRA VENDEDORA", "Vendedor_Registro": "BLANCA BRASILIA",
         "Tipo_Envio": guia, "Hora_Registro": "2026-09-23 09:00:00", "Adjuntos_Guia": "https://b/g6.pdf"},
        # Sin nada en Adjuntos_Guia sigue en espera aunque diga Completado o tenga otras columnas.
        {"ID_Pedido": "PED-G", "Cliente": "COMPLETADA", "Vendedor_Registro": "ARTTD JIMENA", "Tipo_Envio": guia,
         "Hora_Registro": "2026-09-24 08:00:00", "Estado": "🟢 Completado", "Adjuntos_Guia": "  "},
        {"ID_Pedido": "PED-H", "Cliente": "DE SCHAVA", "Vendedor_Registro": "SCHAVA", "Tipo_Envio": guia,
         "Hora_Registro": "2026-09-21 09:30:00", "Estado": "🟡 Pendiente", "Folio_Factura": "F77"},
        {"ID_Pedido": "PED-I", "Cliente": "SOLO HOJA DE RUTA", "Vendedor_Registro": "ARTTD JIMENA",
         "Tipo_Envio": guia, "Hora_Registro": "2026-09-23 12:00:00", "Hoja_Ruta_Mensajero": "https://b/r.pdf",
         "Completados_Limpiado": "sí"},
        {"ID_Pedido": "PED-J", "Cliente": "VENTA SIN GUIA", "Vendedor_Registro": "ARTTD JIMENA",
         "Tipo_Envio": "🚚 Pedido Foráneo", "Hora_Registro": "2026-09-24 11:00:00"},
    ])
    viejo = pd.DataFrame([
        {"ID_Pedido": "PED-OLD", "Cliente": "VIEJO", "Vendedor_Registro": "SCHAVA", "Tipo_Envio": guia,
         "Hora_Registro": "2026-07-01 09:00:00", "Adjuntos_Guia": "https://b/old.pdf"},
        {"ID_Pedido": "PED-OLD2", "Cliente": "ARCHIVADO", "Vendedor_Registro": "ARTTD JIMENA",
         "Tipo_Envio": guia, "Hora_Registro": "2026-09-20 09:00:00"},
        {"ID_Pedido": "PED-OLD3", "Cliente": "DE HACE MESES", "Vendedor_Registro": "ARTTD JIMENA",
         "Tipo_Envio": guia, "Hora_Registro": "2026-07-02 09:00:00"},
    ])
    return {guides.SHEET_PEDIDOS_OPERATIVOS: pedidos, guides.SHEET_PEDIDOS_HISTORICOS: viejo}


@pytest.mark.parametrize("typed", ["2026-09-24T17:00:00Z", "2026-09-24 11:00-06:00", "2026-09-24T11:00:00.000-0600"])
def test_one_time_with_zone_does_not_break_the_lists(typed):
    book = sources()
    orders = book[guides.SHEET_PEDIDOS_OPERATIVOS]
    orders.loc[orders["ID_Pedido"].eq("PED-A"), "Hora_Registro"] = typed
    dataset = guides.build_guides_dataset(book)
    # Queda en hora de México y en su lugar, entre las demás.
    assert dataset["ID_Pedido"].tolist() == ["PED-A", "PED-D", "PED-F", "PED-B", "PED-OLD"]
    assert dataset.loc[0, "Hora_Registro_dt"] == datetime(2026, 9, 24, 11)
    assert guides.recent_guides(dataset, now=NOW)["ID_Pedido"].tolist()[0] == "PED-A"


def test_dataset_keeps_only_guide_requests_that_already_have_a_guide():
    dataset = guides.build_guides_dataset(sources())
    assert dataset["ID_Pedido"].tolist() == ["PED-D", "PED-A", "PED-F", "PED-B", "PED-OLD"]
    first = dataset.set_index("ID_Pedido").loc["PED-A"]
    assert first["Ultima_Guia"] == "https://b/g2.pdf" and first["Folio_O_ID"] == "PED-A"
    assert dataset.set_index("ID_Pedido").loc["PED-D", "Adjuntos_Guia"] == "https://b/g4.pdf"
    assert guides.guide_display_label(first) == "📋 PED-A – JUAN MEJIA – ARTTD JIMENA · 24/09/26"


@pytest.mark.parametrize("cell, expected", [
    ("https://b/g1.pdf, https://b/g2.pdf", ["https://b/g1.pdf", "https://b/g2.pdf"]),
    ("https://b/g1.pdf, ", ["https://b/g1.pdf"]),
    ("https://b/g1.pdf\nHTTPS://b/g2.pdf;https://b/g3.pdf",
     ["https://b/g1.pdf", "HTTPS://b/g2.pdf", "https://b/g3.pdf"]),
    ("https://b/Guia Lopez, Ana.pdf", ["https://b/Guia Lopez, Ana.pdf"]),
    ("https://b/g1.pdf, https://b/g2.pdf, https://b/g1.pdf", ["https://b/g2.pdf", "https://b/g1.pdf"]),
    ("guia1.pdf, guia2.pdf", ["guia1.pdf", "guia2.pdf"]),
    (" , ", []),
])
def test_guide_cell_is_split_only_where_another_link_starts(cell, expected):
    book = sources()
    orders = book[guides.SHEET_PEDIDOS_OPERATIVOS]
    orders.loc[orders["ID_Pedido"].eq("PED-A"), "Adjuntos_Guia"] = cell
    row = guides.build_guides_dataset(book).set_index("ID_Pedido").loc["PED-A"]
    assert row["Ultima_Guia"] == (expected[-1] if expected else "")
    assert guides.split_guide_urls(row["URLs_Guia"]) == expected


def test_guide_link_still_opens_after_a_working_day(monkeypatch):
    # Firma real de boto3 (no usa la red) con credenciales inventadas.
    monkeypatch.setattr(guides, "_aws_config", lambda: {
        "aws_access_key_id": "demo", "aws_secret_access_key": "demo", "aws_region": "us-east-1", "s3_bucket_name": "b"})
    guides.guide_browser_url.clear()
    before = time.time()
    signed = parse_qs(urlsplit(guides.guide_browser_url("https://b.s3.us-east-1.amazonaws.com/PED-A/g1.pdf")).query)
    guides.guide_browser_url.clear()
    # Según la versión de la firma trae la hora en que vence o los segundos que dura.
    lasts = int(signed["X-Amz-Expires"][0]) if "X-Amz-Expires" in signed else int(signed["Expires"][0]) - before
    assert lasts == pytest.approx(12 * 3600, abs=60)


def test_notice_counts_recent_uncleared_guides_of_arttd_jimena():
    summary = guides.summarize_session_guides(guides.build_guides_dataset(sources()), now=NOW)
    assert summary["total"] == 1 and summary["clientes"] == ["JUAN MEJIA"]
    assert guides.format_clients_preview(["A", "B", "C", "D"]) == "A, B y 2 más"
    assert guides.summarize_session_guides(pd.DataFrame(columns=guides.GUIDE_COLUMNS)) == {
        "total": 0, "clientes": [], "keys": []}


@pytest.mark.parametrize("registro, completado, hora, avisa", [
    ("2026-09-22 17:00:00", "2026-09-24 09:00:00", 12, True),  # se pidió anteayer, la subieron hoy
    ("2026-09-22 17:00:00", "24/09/2026 09:00:00", 12, True),
    ("2026-09-22 17:00:00", "2026-09-24 09:00:00", 22, False),
    ("2026-09-22 17:00:00", "2026-09-24 12:20:00", 12, True),  # el reloj de almacén va adelantado
    ("2026-09-09 17:00:00", "10/09/2026 09:00:00", 12, False),  # es 10 de septiembre, no 9 de octubre
    # Sin saber cuándo se completó, desde que se solicitó, como antes.
    ("2026-09-24 08:00:00", "", 12, True),
    ("2026-09-22 17:00:00", "", 12, False),
    ("2026-09-22 17:00:00", "pendiente", 12, False),
    # Una celda que sólo trae la hora no dice de qué día es; no se toma como de hoy.
    ("2026-09-22 17:00:00", "00:08:54", 12, False),
    ("2026-09-22 17:00:00", "9:30 a. m.", 12, False),
    ("2026-09-24 08:00:00", "09:30", 12, True),
    ("2026-09-24 08:00:00", "30/12/1899 9:30:00", 12, True),
    # Con fecha y hora se usa tal cual, aunque la de solicitud se lea después (10/09 como 9 de octubre).
    ("10/09/2026 09:00:00", "2026-09-11 15:00:00", 12, False),
    # Una fecha sin hora vale desde las 00:00, pero nunca antes de haberse solicitado.
    ("2026-09-22 17:00:00", "2026-09-24", 11, True),
    ("2026-09-22 17:00:00", "2026-09-24", 13, False),
    ("2026-09-24 09:00:00", "2026-09-24", 18, True),
])
def test_notice_counts_from_the_moment_the_guide_was_completed(registro, completado, hora, avisa):
    book = sources()
    orders = book[guides.SHEET_PEDIDOS_OPERATIVOS]
    orders.loc[orders["ID_Pedido"].eq("PED-A"), ["Hora_Registro", "Fecha_Completado"]] = [registro, completado]
    dataset = guides.build_guides_dataset(book)
    summary = guides.summarize_session_guides(dataset, now=datetime(2026, 9, 24, hora))
    assert summary["clientes"] == (["JUAN MEJIA"] if avisa else [])
    # Filtros, orden y textos siguen con la fecha en que se solicitó.
    assert dataset.set_index("ID_Pedido").loc["PED-A", "Fecha_Filtro_Referencia"] == pd.Timestamp(registro)


def test_loaded_tab_shows_last_month_of_jimena_and_schava_only():
    dataset = guides.build_guides_dataset(sources())
    visible = guides.visible_vendor_guides(guides.recent_guides(dataset, now=NOW))
    assert visible["ID_Pedido"].tolist() == ["PED-D", "PED-A", "PED-B"]
    today = NOW.date()
    assert guides.apply_guides_filters(visible, date_mode="day", day=date(2026, 9, 22), today=today)[
        "ID_Pedido"].tolist() == ["PED-B"]
    assert guides.apply_guides_filters(visible, vendor="SCHAVA", today=today)["ID_Pedido"].tolist() == ["PED-B"]
    # Un rango invertido no filtra fechas, igual que app_v.
    assert len(guides.apply_guides_filters(visible, date_mode="range", start=today, end=date(2026, 9, 1))) == 3


def test_adjuntos_guia_alone_decides_loaded_or_pending():
    loaded = set(guides.build_guides_dataset(sources())["ID_Pedido"])
    pending = set(guides.build_pending_dataset(sources())["ID_Pedido"])
    assert loaded == {"PED-A", "PED-B", "PED-D", "PED-F", "PED-OLD"}
    assert pending == {"PED-C", "PED-G", "PED-H", "PED-I", "PED-OLD2", "PED-OLD3"}


def test_pending_tab_rows_are_last_month_requests_without_guide():
    pending = guides.recent_guides(guides.build_pending_dataset(sources()), now=NOW)
    assert pending["ID_Pedido"].tolist() == ["PED-C", "PED-G", "PED-I", "PED-H", "PED-OLD2"]
    assert pending.set_index("ID_Pedido").loc["PED-H", "Folio_O_ID"] == "F77"
    table = guides.pending_table(pending, now=NOW)
    assert list(table.columns) == list(guides.PENDING_TABLE_COLUMNS.values())
    assert table["En espera"].tolist() == ["2 h", "4 h", "1 día", "3 días", "4 días"]
    assert table.to_dict("records")[:2] == [
        {"Folio / ID": "PED-C", "Destinatario": "SIN GUIA", "Solicitó": "ARTTD JIMENA", "Estado": "",
         "Solicitada": "24/09/26 10:00", "En espera": "2 h"},
        {"Folio / ID": "PED-G", "Destinatario": "COMPLETADA", "Solicitó": "ARTTD JIMENA",
         "Estado": "🟢 Completado", "Solicitada": "24/09/26 08:00", "En espera": "4 h"},
    ]
    assert guides.own_pending(pending)["ID_Pedido"].tolist() == ["PED-C", "PED-G", "PED-I", "PED-OLD2"]
    assert guides.recent_guides(guides.build_pending_dataset({}), now=NOW).empty


def test_waiting_time_format():
    assert guides.format_waiting_time(datetime(2026, 9, 24, 11, 35), NOW) == "25 min"
    assert guides.format_waiting_time(datetime(2026, 9, 23, 11, 0), NOW) == "1 día"
    assert guides.format_waiting_time(datetime(2026, 9, 24, 12, 5), NOW) == "0 min"
    assert guides.format_waiting_time(pd.NaT, NOW) == ""


def test_guides_view_is_part_of_the_workspace_switch():
    assert app.LAB_VIEW_GUIDES in app.LAB_WORKSPACE_VIEWS
    assert app.normalize_workspace_view("guias") == app.LAB_VIEW_GUIDES
    assert app.normalize_workspace_view(app.LAB_VIEW_GUIDES) == app.LAB_VIEW_GUIDES
    assert app.normalize_workspace_view("alineadores") == app.LAB_VIEW_ALIGNERS
    assert app.normalize_workspace_view("") == app.LAB_VIEW_APPARATUS
    assert app.LAB_WORKSPACE_URL_VALUES[app.LAB_VIEW_GUIDES] == "guias"
    palettes = app.LAB_SHELL_PALETTES
    assert palettes[app.LAB_VIEW_GUIDES].keys() == palettes[app.LAB_VIEW_APPARATUS].keys()


def test_unified_app_switches_to_guides_without_loading_apparatus():
    from streamlit.testing.v1 import AppTest

    script = f"""
import sys
sys.path.insert(0, {ROOT!r})
import streamlit as st
import lab_pg as app
from unittest.mock import patch

st.session_state[app.LAB_WORKSPACE_STATE_KEY] = app.LAB_VIEW_GUIDES
st.session_state["apparatus_loaded"] = False
with (
    patch.object(app, "require_authenticated_user", lambda: "Jime"),
    patch.object(app, "ensure_tiempos_headers", lambda: st.session_state.__setitem__("apparatus_loaded", True)),
    patch.object(app.guias_pg, "render_embedded_workspace",
                 lambda user: st.session_state.__setitem__("guides_loaded", user)),
):
    app.main()
"""
    at = AppTest.from_string(script, default_timeout=15).run()
    assert not at.exception
    assert at.session_state["guides_loaded"] == "Jime"
    assert at.session_state["apparatus_loaded"] is False
    assert any("Solicitudes de guía" in markdown.value for markdown in at.markdown)


GUIDES_SCRIPT = f"""
import sys
sys.path.insert(0, {ROOT!r})
from datetime import datetime
from unittest.mock import patch
import pandas as pd
import streamlit as st
import guias_pg as guides

SOURCES = {{
    guides.SHEET_PEDIDOS_OPERATIVOS: pd.DataFrame([{{
        "ID_Pedido": "PED-A", "Cliente": "JUAN MEJIA", "Vendedor_Registro": "ARTTD JIMENA",
        "Tipo_Envio": "📋 Solicitudes de Guía", "Hora_Registro": "2026-09-24 09:00:00",
        "Fecha_Entrega": "2026-09-24", "id_vendedor": "ARTTDJIM01", "Adjuntos_Guia": "https://b/g1.pdf",
    }}, {{
        "ID_Pedido": "PED-W", "Cliente": "ANA ESPERA", "Vendedor_Registro": "ARTTD JIMENA",
        "Tipo_Envio": "📋 Solicitudes de Guía", "Hora_Registro": "2026-09-24 10:30:00",
        "Fecha_Entrega": "2026-09-24", "id_vendedor": "ARTTDJIM01", "Estado": "🟡 Pendiente",
    }}, {{
        # Venta foránea con guía: su dirección alimenta el buscador de clientes anteriores.
        "ID_Pedido": "PED-V", "Cliente": "CLINICA DENTAL SUR", "Vendedor_Registro": "SCHAVA",
        "Tipo_Envio": "🚚 Pedido Foráneo", "Hora_Registro": "2026-09-10 12:38:00", "Folio_Factura": "F9001",
        "Direccion_Guia_Retorno": "Nombre: HILDA TORRE MARTÍNEZ\\nCalle y número: Octavio Paz 940\\n"
            "Colonia: Ladrón de Guevara\\nCódigo Postal: 44600\\nCiudad: Guadalajara\\nEstado: Jalisco\\n"
            "País: México\\nTeléfono: 3312345678\\nInterior / Depto: 3B",
    }}]),
}}

def fake_register(request):
    st.session_state["registered"] = request
    return request["direccion"]["nombre"].strip(), "PED-TEST"

# patch.object restaura el módulo compartido al terminar cada ejecución.
with (
    patch.object(guides, "app_now", lambda: datetime(2026, 9, 24, 12)),
    patch.object(guides, "read_guides_sources", lambda token=None: SOURCES),
    patch.object(guides, "guide_browser_url", lambda url: url),
    patch.object(guides, "register_guide_request", fake_register),
):
    guides.apply_custom_css()
    guides.render_embedded_workspace("Jime")
"""


def test_the_browser_question_knows_the_names_the_guides_form_draws():
    """Todo lo que no trae la app empieza vacío: si algo más llegara lleno, la recarga preguntaría sin motivo."""
    from streamlit.testing.v1 import AppTest
    from test_cambios_sin_guardar import browser_asks_for

    at = AppTest.from_string(GUIDES_SCRIPT, default_timeout=15).run()
    given = ["guides_vendedor_", "guides_fecha_", "guides_pais_"]
    assert not at.exception and browser_asks_for(at, "guides_quick_fill_", "guides_primary_tabs_", *given)
    form = [item for item in [*at.text_input, *at.text_area] if item.proto.form_id]
    assert len(form) > 12 and [item.key[:-1] for item in form if item.value] == given


def fill_address(at, version=0):
    for key, value in ADDRESS.items():
        if key != "referencias":
            at.text_input(key=f"guides_{key}_{version}").input(value)
    at.text_area(key=f"guides_referencias_{version}").input(ADDRESS["referencias"])


def test_request_form_registers_guide_like_app_v():
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_string(GUIDES_SCRIPT, default_timeout=15).run()
    assert not at.exception
    assert [tab.label for tab in at.tabs] == guides.GUIDES_TAB_LABELS
    assert any("tienes 1 solicitud(es) con guía cargada. Destinatarios: JUAN MEJIA." in item.value
               for item in at.info)
    assert any("Tienes 1 solicitud(es) en espera" in item.value for item in at.info)
    assert not any("pedido" in item.value.lower()
                   for item in [*at.markdown, *at.info, *at.caption, *at.subheader])
    assert at.text_input(key="guides_vendedor_0").value == "ARTTD JIMENA"
    assert at.text_input(key="guides_vendedor_0").disabled
    assert at.text_input(key="guides_fecha_0").value == "24/09/2026"
    assert at.text_input(key="guides_pais_0").value == "México"

    at.text_input(key="guides_nombre_0").input("JUAN MEJIA")
    at.button(key="guides_submit_0").click().run()
    assert "registered" not in at.session_state
    assert any("La solicitud no se registró" in item.value for item in at.warning)

    fill_address(at)
    at.text_input(key="guides_folio_0").input(" F999 ")
    at.text_area(key="guides_comentario_0").input("Enviar hoy")
    at.button(key="guides_submit_0").click().run()
    assert not at.exception
    request = at.session_state["registered"]
    assert request["folio_factura"] == " F999 " and request["comentario"] == "Enviar hoy"
    assert request["direccion"]["codigo_postal"] == "06000"
    assert str(request["fecha_entrega"]) == "2026-09-24"
    assert any("Solicitud de guía registrada para JUAN MEJIA (ID PED-TEST)." in item.value
               for item in at.success)
    assert any(guides.GUIDES_PENDING_LOCATION in item.value for item in at.caption)
    # Se vuelven a leer las hojas para que la solicitud nueva ya salga en espera.
    assert guides.GUIDES_REFRESH_TOKEN_KEY in at.session_state
    at.button(key="guides_request_clear").click().run()
    assert not any("Solicitud de guía registrada" in item.value for item in at.success)
    # El formulario se limpia con una nueva versión de claves.
    assert at.text_input(key="guides_nombre_1").value == ""


def test_loaded_tab_lists_the_guide_and_its_link():
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_string(GUIDES_SCRIPT, default_timeout=15)
    at.session_state["guides_primary_tabs_Jime"] = guides.GUIDES_TAB_LOADED
    at.run()
    assert not at.exception
    assert at.selectbox(key="guides_filter_vendor").value == "ARTTD JIMENA"
    assert at.selectbox(key="guides_selected_order").options == ["📋 PED-A – JUAN MEJIA – ARTTD JIMENA · 24/09/26"]
    # La primera tabla es la de solicitudes en espera, dentro del expander.
    table = at.dataframe[1].value
    assert list(table.columns) == list(guides.TABLE_COLUMNS.values())
    assert table["Destinatario"].tolist() == ["JUAN MEJIA"] and table["Registro"].tolist() == ["En curso"]
    texts = [item.value for item in [*at.markdown, *at.info, *at.caption, *at.subheader]]
    assert texts and not any("pedido" in text.lower() for text in texts)


def test_loaded_tab_folds_pending_requests_in_an_expander():
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_string(GUIDES_SCRIPT, default_timeout=15)
    at.session_state["guides_primary_tabs_Jime"] = guides.GUIDES_TAB_LOADED
    at.run()
    assert not at.exception
    assert [tab.label for tab in at.tabs] == [guides.GUIDES_TAB_REQUEST, guides.GUIDES_TAB_LOADED]
    expander = at.expander[0]
    assert expander.label == "⏳ En espera de guía: 1"
    assert at.selectbox(key="guides_pending_vendor").value == "ARTTD JIMENA"
    table = expander.dataframe[0].value
    assert list(table.columns) == list(guides.PENDING_TABLE_COLUMNS.values())
    assert table["Destinatario"].tolist() == ["ANA ESPERA"] and table["En espera"].tolist() == ["1 h"]
    assert any("La más antigua lleva 1 h" in item.value for item in expander.markdown)
    texts = [item.value for item in [*at.markdown, *at.info, *at.caption, *at.subheader]]
    assert not any("pedido" in text.lower() for text in texts)

    at.selectbox(key="guides_pending_vendor").select("SCHAVA").run()
    expander = at.expander[0]
    assert expander.label == "⏳ En espera de guía: 0" and not expander.dataframe
    assert any("No hay solicitudes en espera" in item.value for item in expander.success)


def test_pending_expander_shows_even_without_loaded_guides():
    from streamlit.testing.v1 import AppTest

    script = GUIDES_SCRIPT.replace('"Adjuntos_Guia": "https://b/g1.pdf"', '"Adjuntos_Guia": ""')
    assert script != GUIDES_SCRIPT
    at = AppTest.from_string(script, default_timeout=15)
    at.session_state["guides_primary_tabs_Jime"] = guides.GUIDES_TAB_LOADED
    at.run()
    assert not at.exception
    assert at.expander[0].label == "⏳ En espera de guía: 2"
    assert any("Todavía no hay solicitudes de guía con la guía cargada." in item.value for item in at.info)


def test_cancelled_requests_are_listed_but_do_not_count_as_waiting(book):
    book.current.add("PED-X", "2026-09-10 09:00:00", Cliente="LA MAS VIEJA", Estado="🟣 Cancelado")
    book.current.add("PED-Y", "2026-09-24 11:00:00", Cliente="LA MAS NUEVA", Estado="CANCELADO")
    book.current.add("PED-W", "2026-09-24 09:00:00", Cliente="EN ESPERA", Estado="🟡 Pendiente")
    at = open_guides(guides.GUIDES_TAB_LOADED)
    expander = at.expander[0]
    assert not at.exception and expander.label == "⏳ En espera de guía: 1"
    assert any("Tienes 1 solicitud(es) en espera" in item.value for item in at.info)
    assert any("La más antigua lleva 3 h" in item.value for item in expander.markdown)
    table = expander.dataframe[0].value
    assert table[["Destinatario", "Estado", "En espera"]].values.tolist() == [
        ["EN ESPERA", "🟡 Pendiente", "3 h"], ["LA MAS NUEVA", "CANCELADO", ""], ["LA MAS VIEJA", "🟣 Cancelado", ""]]
    assert any("incluye 2 solicitudes canceladas, que no cuentan" in item.value for item in expander.caption)

    # Sólo quedan canceladas: no hay pendientes y la lista se sigue viendo.
    book.current.values = book.current.values[:2]
    guides.st.cache_data.clear()
    on_tab(at, guides.GUIDES_TAB_LOADED).run()
    expander = at.expander[0]
    assert not at.exception and expander.label == "⏳ En espera de guía: 0"
    assert "Tienes" not in screen_texts(at) and "La más antigua" not in screen_texts(at)
    assert [item.value for item in expander.success] == [
        "No hay solicitudes en espera: almacén ya subió la guía de todas las que no se cancelaron."]
    assert expander.dataframe[0].value["Destinatario"].tolist() == ["LA MAS VIEJA"]
    assert any("incluye 1 solicitud cancelada, que no cuenta" in item.value for item in expander.caption)


class FakeOrdersSheet(FakeWorksheet):
    def __init__(self, headers):
        super().__init__(["ID_Pedido"])
        self.headers = list(headers)

    def row_values(self, _):
        return self.headers

    def update(self, cell_range, values, **kwargs):
        super().update(cell_range, values, **kwargs)
        if cell_range == "A1":
            self.headers = list(values[0])


def test_register_adds_missing_columns_and_writes_one_row(monkeypatch):
    sheet = FakeOrdersSheet(["ID_Pedido", "Hora_Registro", "id_vendedor", "Vendedor_Registro", "Cliente",
                             "Tipo_Envio", "Comentario", "Estado"])
    monkeypatch.setattr(guides, "get_worksheet", lambda name: sheet)
    monkeypatch.setattr(guides, "app_now", lambda: NOW)
    monkeypatch.setattr(guides.st, "session_state", {})
    request = {"folio_factura": "", "comentario": " hola ", "direccion": ADDRESS, "fecha_entrega": NOW.date()}

    destinatario, pedido_id = guides.register_guide_request(request)
    assert destinatario == "JUAN MEJIA" and pedido_id.startswith("PED-20260924120000-")
    assert sheet.headers[-len(guides.REQUIRED_ORDER_HEADERS):] == guides.REQUIRED_ORDER_HEADERS
    row = dict(zip(sheet.headers, sheet.appended[0]))
    assert row["id_vendedor"] == "ARTTDJIM01" and row["Cliente"] == "JUAN MEJIA"
    assert row["Comentario"] == "hola" and row["Hora_Registro"] == "2026-09-24 12:00:00"
    assert row["Direccion_Guia_Retorno"].startswith("Nombre: JUAN MEJIA\nCalle y número: Av. Reforma 10")
    assert guides.st.session_state == {}


def test_retry_of_same_request_reuses_the_order_id(monkeypatch):
    monkeypatch.setattr(guides.st, "session_state", {})
    clock = [datetime(2026, 9, 24, 23, 59, 50)]
    monkeypatch.setattr(guides, "app_now", lambda: clock[0])
    request = {"folio_factura": "", "comentario": "", "direccion": ADDRESS, "fecha_entrega": clock[0].date()}
    first, hour = guides.submission_identity_for(request)
    assert hour == "2026-09-24 23:59:50" and guides.submission_identity_for(request) == (first, hour)
    # Pasada la medianoche es la misma solicitud, con la hora en que de verdad se escribe.
    clock[0] = datetime(2026, 9, 25, 0, 0, 30)
    again = guides.submission_identity_for({**request, "fecha_entrega": clock[0].date()})
    assert again == (first, "2026-09-25 00:00:30")
    assert guides.submission_identity_for({**request, "comentario": "otro"})[0] != first


# ---------------------------------------------------------------------------
# La vista completa contra un libro en memoria
# ---------------------------------------------------------------------------
GUIA = "📋 Solicitudes de Guía"
BOOK_HEADERS = [*ORDER_HEADERS, *(name for name in guides.REQUIRED_ORDER_HEADERS if name not in ORDER_HEADERS),
                "Fecha_Completado"]


class BookSheet:
    """Hoja en memoria; ``failures`` son las respuestas de las siguientes lecturas completas."""

    def __init__(self):
        self.values, self.reads, self.failures = [BOOK_HEADERS], 0, []

    def add(self, pedido, hora="2026-09-24 09:00:00", **cells):
        row = {"ID_Pedido": pedido, "Hora_Registro": hora, "Tipo_Envio": GUIA, "Cliente": "JUAN MEJIA",
               "Vendedor_Registro": "ARTTD JIMENA", "id_vendedor": "ARTTDJIM01", **cells}
        self.values = [*self.values, [row.get(name, "") for name in BOOK_HEADERS]]

    def rows(self):
        return [dict(zip(BOOK_HEADERS, row)) for row in self.values[1:]]

    def get_all_values(self):
        self.reads += 1
        if self.failures:
            raise self.failures.pop(0)
        return [list(row) for row in self.values]

    def row_values(self, number):
        return list(self.values[number - 1])

    def col_values(self, number):
        return [row[number - 1] for row in self.values]

    def append_row(self, values, **_):
        self.values = [*self.values, list(values)]
        return {"updates": {"updatedRange": f"'data_pedidos'!A{len(self.values)}:T{len(self.values)}"}}


@pytest.fixture
def book(monkeypatch):
    sheets = {guides.SHEET_PEDIDOS_OPERATIVOS: BookSheet(), guides.SHEET_PEDIDOS_HISTORICOS: BookSheet()}
    monkeypatch.setattr(guides, "get_worksheet", sheets.__getitem__)
    monkeypatch.setattr(guides, "app_now", lambda: NOW)
    monkeypatch.setattr(guides, "guide_browser_url", lambda url: url)
    guides.st.cache_data.clear()
    yield SimpleNamespace(current=sheets[guides.SHEET_PEDIDOS_OPERATIVOS],
                          history=sheets[guides.SHEET_PEDIDOS_HISTORICOS])
    guides.st.cache_data.clear()


def open_guides(tab=None):
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_string(f"""
import sys
sys.path.insert(0, {ROOT!r})
import guias_pg as guides
guides.render_embedded_workspace("Jime")
""", default_timeout=15)
    return on_tab(at, tab).run()


def on_tab(at, tab):
    """AppTest no recuerda la pestaña abierta: hay que decirla antes de cada ejecución."""
    if tab:
        at.session_state["guides_primary_tabs_Jime"] = tab
    return at


def button(at, label):
    return next(item for item in at.button if item.label == label)


def test_registering_rereads_only_the_sheet_it_changed(book):
    at = open_guides()
    assert (book.current.reads, book.history.reads) == (1, 1)
    fill_address(at)
    at.button(key="guides_submit_0").click().run()
    assert not at.exception and len(book.current.rows()) == 1
    assert any("Tienes 1 solicitud(es) en espera" in item.value for item in at.info)
    assert (book.current.reads, book.history.reads) == (2, 1)

    # El botón sí renueva las dos: el histórico también lo corrigen a mano.
    book.history.add("PED-VIEJO", Adjuntos_Guia="https://b/g.pdf")
    on_tab(at, guides.GUIDES_TAB_LOADED).run()
    button(on_tab(at, guides.GUIDES_TAB_LOADED), "🔄 Actualizar guías").click().run()
    assert (book.current.reads, book.history.reads) == (3, 2)
    assert at.dataframe[1].value["Folio / ID"].tolist() == ["PED-VIEJO"]


def test_registered_request_is_seen_at_once_by_every_session(book, monkeypatch):
    assert guides.read_guides_sources()[guides.SHEET_PEDIDOS_OPERATIVOS].empty
    monkeypatch.setattr(guides.st, "session_state", {})
    guides.register_guide_request({"folio_factura": "", "comentario": "", "direccion": ADDRESS,
                                   "fecha_entrega": NOW.date()})
    # Quien recargó la página o usa otra computadora lee sin la marca de esa sesión.
    waiting = guides.build_pending_dataset(guides.read_guides_sources())
    assert waiting["Cliente"].tolist() == ["JUAN MEJIA"]


def test_leaving_the_view_while_registering_still_tells_that_it_was_saved(book):
    from streamlit.runtime.scriptrunner import get_script_run_ctx
    from streamlit.runtime.scriptrunner_utils.script_requests import RerunData

    append = book.current.append_row

    def append_and_leave(values, **kwargs):
        # La persona pulsa otra cosa a la mitad: Streamlit pide volver a correr la página.
        get_script_run_ctx().script_requests.request_rerun(RerunData())
        return append(values, **kwargs)

    book.current.append_row = append_and_leave
    at = open_guides()
    fill_address(at)
    at.button(key="guides_submit_0").click().run()
    assert not at.exception and len(book.current.rows()) == 1
    assert any("Solicitud de guía registrada para JUAN MEJIA" in item.value for item in at.success)
    assert at.text_input(key="guides_nombre_1").value == ""  # no queda lista para registrarse otra vez


def test_sending_the_same_form_again_while_it_is_being_saved_adds_one_row(book, monkeypatch):
    monkeypatch.setattr(guides.st, "session_state", {})
    append, arrived, google = book.current.append_row, threading.Event(), threading.Event()

    def slow_append(values, **kwargs):
        arrived.set()
        google.wait(5)
        return append(values, **kwargs)

    book.current.append_row = slow_append
    request = {"folio_factura": "", "comentario": "", "direccion": ADDRESS, "fecha_entrega": NOW.date()}
    first, second = (threading.Thread(target=guides.save_guide_request, args=(request, 0)) for _ in range(2))
    first.start()
    assert arrived.wait(5)
    second.start()
    second.join(0.3)  # alcanza a comprobar que el ID todavía no está en la hoja
    google.set()
    first.join(5), second.join(5)
    assert len(book.current.rows()) == 1 and guides.st.session_state["guides_form_version"] == 1


def test_failed_registration_is_explained_and_pressing_again_does_not_duplicate(book, monkeypatch):
    monkeypatch.setattr(guides.time, "sleep", lambda seconds: None)
    at = open_guides()
    fill_address(at)
    answers = [api_error(503)] * 5  # Google no contesta ninguna de las comprobaciones.
    ids = book.current.col_values
    book.current.col_values = lambda column: (_ for _ in ()).throw(answers.pop()) if answers else ids(column)
    at.button(key="guides_submit_0").click().run()
    assert not at.exception and book.current.rows() == []
    assert "Google Sheets no contestó" in at.error[0].value and "APIError" not in at.error[0].value
    assert at.text_input(key="guides_calle_numero_0").value == ADDRESS["calle_numero"]
    at.button(key="guides_submit_0").click().run()
    assert not at.error and [row["Cliente"] for row in book.current.rows()] == ["JUAN MEJIA"]


def screen_texts(at):
    return "\n".join(item.value for item in [
        *at.error, *at.warning, *at.info, *at.success, *at.caption, *at.markdown, *at.subheader])


@pytest.mark.parametrize("sheet", ["current", "history"])
def test_failed_lists_do_not_take_away_the_form_nor_the_request(book, sheet):
    at = open_guides()
    fill_address(at)
    guides.st.cache_data.clear()  # pasó más de un minuto llenando la solicitud
    getattr(book, sheet).failures = [api_error(503), api_error(503)]
    at.button(key="guides_submit_0").click().run()
    # Las listas fallan antes y después de registrar: ni se pierde ni se deja de avisar.
    assert not at.exception and [row["Cliente"] for row in book.current.rows()] == ["JUAN MEJIA"]
    texts = screen_texts(at)
    assert "Solicitud de guía registrada para JUAN MEJIA" in texts
    assert "No se pudieron leer las listas de solicitudes. Google Sheets no contestó." in texts
    assert "No se pudo leer la lista de clientes anteriores" in texts
    assert "Todavía no hay clientes" not in texts and "APIError" not in texts


def test_loaded_tab_says_it_could_not_read_and_offers_to_retry(book):
    book.current.add("PED-A", Adjuntos_Guia="https://b/g1.pdf")
    book.current.failures = [requests.exceptions.ReadTimeout("HTTPSConnectionPool")]
    at = open_guides(guides.GUIDES_TAB_LOADED)
    assert not at.exception and "No se pudo cargar la lista de guías. Google Sheets no contestó." in screen_texts(at)
    # No haber leído no es lo mismo que no tener solicitudes.
    assert "No hay solicitudes en espera" not in screen_texts(at) and not at.dataframe
    button(on_tab(at, guides.GUIDES_TAB_LOADED), "🔄 Reintentar").click().run()
    assert not at.error and at.dataframe[0].value["Destinatario"].tolist() == ["JUAN MEJIA"]


def test_a_table_that_cannot_be_built_does_not_take_away_the_form(book, monkeypatch):
    monkeypatch.setattr(guides, "build_pending_dataset", lambda sources: 1 / 0)
    at = open_guides()
    assert not at.exception and at.text_input(key="guides_nombre_0").value == ""
    assert "No se pudieron leer las listas de solicitudes. Lo que escribiste sigue aquí" in screen_texts(at)


def test_looking_at_loaded_guides_keeps_the_half_written_request(book):
    at = open_guides()
    fill_address(at)
    at.text_area(key="guides_comentario_0").input("Mandar con seguro")
    on_tab(at, guides.GUIDES_TAB_LOADED).run()
    assert any(item.value == "📦 Solicitudes con guía cargada por almacén" for item in at.subheader)
    on_tab(at, guides.GUIDES_TAB_REQUEST).run()
    assert not at.exception
    assert at.text_input(key="guides_calle_numero_0").value == ADDRESS["calle_numero"]
    assert at.text_area(key="guides_comentario_0").value == "Mandar con seguro"


def offered_guide(at):
    return at.get("link_button")[0].proto.url


def test_two_equal_requests_open_each_one_its_own_guide(book):
    same = {"Folio_Factura": "F777", "Cliente": "DOS CAJAS"}
    book.current.add("PED-20260924-AAAA1111", "2026-09-24 09:00:00", Adjuntos_Guia="https://b/caja1.pdf", **same)
    book.current.add("PED-20260924-BBBB2222", "2026-09-24 10:30:00", Adjuntos_Guia="https://b/caja2.pdf", **same)
    book.current.add("PED-20260924-CCCC3333", "2026-09-24 10:30:40", Adjuntos_Guia="https://b/caja3.pdf", **same)
    book.current.add("PED-OTRA", "2026-09-24 08:00:00", Adjuntos_Guia="https://b/otra.pdf", Folio_Factura="F1")
    at = open_guides(guides.GUIDES_TAB_LOADED)
    picker = at.selectbox(key="guides_selected_order")
    label = "📋 F777 – DOS CAJAS – ARTTD JIMENA · 24/09/26"
    assert picker.options == [f"{label} · 10:30 · …CC3333", f"{label} · 10:30 · …BB2222", f"{label} · 09:00",
                              "📋 F1 – JUAN MEJIA – ARTTD JIMENA · 24/09/26"]
    opened = []
    for option in range(4):
        on_tab(at, guides.GUIDES_TAB_LOADED).selectbox(key="guides_selected_order").select_index(option).run()
        opened.append(offered_guide(at))
    assert opened == ["https://b/caja3.pdf", "https://b/caja2.pdf", "https://b/caja1.pdf", "https://b/otra.pdf"]


def test_the_marked_request_stays_open_when_the_list_changes(book, monkeypatch):
    # AppTest no marca renglones: igual que el navegador, la marca es un número guardado en la key.
    marks, drawn, dataframe = {}, [], guides.st.dataframe

    def table(data, key=None, on_select="ignore", **kwargs):
        dataframe(data, key=key, on_select=on_select, **kwargs)
        drawn.append(key)
        return SimpleNamespace(selection=SimpleNamespace(rows=marks.get(key, [])))

    monkeypatch.setattr(guides.st, "dataframe", table)
    book.current.add("PED-A", "2026-09-24 09:00:00", Cliente="ANA", Adjuntos_Guia="https://b/ana.pdf")
    book.current.add("PED-B", "2026-09-24 08:00:00", Cliente="BETO", Adjuntos_Guia="https://b/beto.pdf")
    at = open_guides(guides.GUIDES_TAB_LOADED)

    def mark(*rows):
        marks[drawn[-1]] = list(rows)
        on_tab(at, guides.GUIDES_TAB_LOADED).run()
        return offered_guide(at)

    assert offered_guide(at) == "https://b/ana.pdf" and mark(1) == "https://b/beto.pdf"
    # Llega otra guía, igual a la elegida y más reciente: todos bajan un renglón.
    book.current.add("PED-C", "2026-09-24 11:00:00", Cliente="CARLA", Adjuntos_Guia="https://b/carla.pdf")
    guides.st.cache_data.clear()
    on_tab(at, guides.GUIDES_TAB_LOADED).run()
    assert not at.exception and offered_guide(at) == "https://b/beto.pdf"
    # El selector se mueve aparte y volver a marcar el mismo renglón sí lo trae de regreso.
    on_tab(at, guides.GUIDES_TAB_LOADED).selectbox(key="guides_selected_order").select_index(0).run()
    assert offered_guide(at) == "https://b/carla.pdf"
    assert mark(2) == "https://b/beto.pdf"


def test_every_guide_of_a_request_can_be_opened(book):
    book.current.add("PED-A", "2026-09-24 09:00:00", Adjuntos_Guia="https://b/caja1.pdf, https://b/caja2.pdf")
    book.current.add("PED-B", "2026-09-24 08:00:00", Adjuntos_Guia="https://b/sola.pdf")
    at = open_guides(guides.GUIDES_TAB_LOADED)
    links = [(item.proto.label, item.proto.url) for item in at.get("link_button")]
    assert links == [("📄 caja2.pdf", "https://b/caja2.pdf"),  # la última sigue siendo el botón principal
                     ("📄 1. caja1.pdf", "https://b/caja1.pdf"), ("📄 2. caja2.pdf", "https://b/caja2.pdf")]
    assert at.expander[1].label == "Ver todas las guías (2)"
    on_tab(at, guides.GUIDES_TAB_LOADED).selectbox(key="guides_selected_order").select_index(1).run()
    assert len(at.expander) == 1 and offered_guide(at) == "https://b/sola.pdf"


def test_filters_without_requests_say_so(book):
    book.current.add("PED-A", "2026-09-10 09:00:00", Adjuntos_Guia="https://b/g1.pdf")
    at = open_guides(guides.GUIDES_TAB_LOADED)  # sólo se ven los últimos 7 días
    assert not at.exception and "No hay solicitudes con los filtros seleccionados." in screen_texts(at)


def test_every_announced_guide_is_in_the_list(book):
    def add(pedido, hora, completado):
        book.current.add(pedido, hora, Cliente=pedido, Adjuntos_Guia="https://b/g.pdf", Fecha_Completado=completado)

    add("PEDIDA HACE 40 DIAS", "2026-08-15 09:00:00", "2026-09-24 11:00:00")  # la página sólo llega a un mes
    at = open_guides(guides.GUIDES_TAB_LOADED)
    assert not at.exception and "guía cargada. Destinatarios" not in screen_texts(at)
    assert "Todavía no hay solicitudes de guía con la guía cargada." in screen_texts(at)

    add("PEDIDA HACE 9 DIAS", "2026-09-15 09:00:00", "2026-09-24 11:00:00")
    add("LISTA HACE 2 DIAS", "2026-09-15 10:00:00", "2026-09-22 11:00:00")
    add("DE AYER", "2026-09-23 09:00:00", "2026-09-23 10:00:00")
    guides.st.cache_data.clear()
    on_tab(at, guides.GUIDES_TAB_LOADED).run()
    # Los dos avisos cuentan lo mismo y la guía se encuentra sin mover los filtros.
    assert "tienes 1 solicitud(es) con guía cargada. Destinatarios: PEDIDA HACE 9 DIAS." in screen_texts(at)
    assert "Tienes 1 solicitud(es) con guía cargada en las últimas 12 h." in screen_texts(at)
    listed = lambda: at.dataframe[-1].value["Destinatario"].tolist()
    assert not at.exception and listed() == ["DE AYER", "PEDIDA HACE 9 DIAS"]

    # Un rango o una fecha muestran sólo lo solicitado esos días.
    on_tab(at, guides.GUIDES_TAB_LOADED).checkbox(key="guides_filter_range").check().run()
    assert listed() == ["DE AYER"]
    on_tab(at, guides.GUIDES_TAB_LOADED).checkbox(key="guides_filter_range").uncheck().run()
    on_tab(at, guides.GUIDES_TAB_LOADED).date_input(key="guides_filter_day").set_value(date(2026, 9, 23)).run()
    assert not at.exception and listed() == ["DE AYER"]


def test_two_saved_addresses_that_only_change_in_the_postal_code_can_be_chosen(book):
    wrong = guides.build_dhl_mexico_address_payload({**ADDRESS, "codigo_postal": "06001"})
    right = guides.build_dhl_mexico_address_payload(ADDRESS)
    book.current.add("PED-1", "2026-09-24 09:00:00", Direccion_Guia_Retorno=wrong)
    book.current.add("PED-2", "2026-09-24 09:20:00", Direccion_Guia_Retorno=right)
    at = open_guides()
    picker = at.selectbox(key="guides_saved_client_0")
    label = "JUAN MEJIA — Av. Reforma 10 · CDMX, CDMX — último envío 24/09/26"
    assert picker.options == [f"{label} — C.P. 06000", f"{label} — C.P. 06001"]
    picker.select_index(0).run()
    assert at.text_input(key="guides_codigo_postal_0").value == "06000"


CORREO_GUIA = """REMITENTE
JUAN MEJIA
Acapulco 36,
Roma Norte
06700 Cuauhtémoc

DESTINATARIO
ANA LÓPEZ RUIZ
CALLE: Reforma
NO. EXTERIOR: 10
NO. INTERIOR:
COLONIA: Juárez
C.P.: 06600
CIUDAD: Ciudad de México
ESTADO: CDMX
TELÉFONO: 55 9876 5432"""


HILDA_KEY = "hilda torre martinez::octaviopaz940|44600"


def autofill_note(at):
    return "\n".join(item.value for item in at.caption if "Llenado con" in item.value or "⚠️" in item.value)


def test_saved_client_fills_the_whole_address_and_registers_it():
    from streamlit.testing.v1 import AppTest

    guides.cached_client_directory.clear()  # otras pruebas pueden haberlo llenado

    at = AppTest.from_string(GUIDES_SCRIPT, default_timeout=15).run()
    assert not at.exception
    picker = at.selectbox(key="guides_saved_client_0")
    assert picker.value is None
    assert picker.options == ["HILDA TORRE MARTINEZ — Octavio Paz 940 · Guadalajara, Jalisco — "
                              "cliente CLINICA DENTAL SUR — último envío 10/09/26"]
    # Lo que ya estaba escrito y la dirección guardada no trae se limpia.
    at.text_area(key="guides_referencias_0").input("Dato de otro cliente")
    picker.select(HILDA_KEY).run()
    assert not at.exception
    values = {key: at.text_input(key=f"guides_{key}_0").value for key in (
        "nombre", "calle_numero", "colonia", "codigo_postal", "ciudad", "estado", "pais", "telefono", "interior")}
    assert values == {
        "nombre": "HILDA TORRE MARTÍNEZ", "calle_numero": "Octavio Paz 940", "colonia": "Ladrón de Guevara",
        "codigo_postal": "44600", "ciudad": "Guadalajara", "estado": "Jalisco", "pais": "México",
        "telefono": "3312345678", "interior": "3B",
    }
    assert at.text_area(key="guides_referencias_0").value == ""
    note = autofill_note(at)
    assert "Llenado con su último envío" in note and "Falta" not in note
    assert any("Último envío 10/09/26 (F9001)" in item.value for item in at.caption)

    at.button(key="guides_submit_0").click().run()
    assert not at.exception
    assert at.session_state["registered"]["direccion"]["interior"] == "3B"
    assert at.selectbox(key="guides_saved_client_1").value is None  # formulario nuevo, buscador vacío


def test_pasted_email_fills_the_recipient_and_replaces_another_client():
    from streamlit.testing.v1 import AppTest

    guides.cached_client_directory.clear()  # otras pruebas pueden haberlo llenado

    at = AppTest.from_string(GUIDES_SCRIPT, default_timeout=15).run()
    at.button(key="guides_paste_fill_0").click().run()
    assert "Pega primero" in autofill_note(at)

    at.selectbox(key="guides_saved_client_0").select(HILDA_KEY).run()
    at.text_area(key="guides_paste_0").input(CORREO_GUIA)
    at.button(key="guides_paste_fill_0").click().run()
    assert not at.exception
    form = {key: at.text_input(key=f"guides_{key}_0").value for key in (
        "nombre", "calle_numero", "colonia", "codigo_postal", "ciudad", "estado", "telefono", "interior")}
    assert form == {
        "nombre": "ANA LÓPEZ RUIZ", "calle_numero": "Reforma 10", "colonia": "Juárez", "codigo_postal": "06600",
        "ciudad": "Ciudad de México", "estado": "CDMX", "telefono": "5598765432", "interior": "",
    }
    # Es otra destinataria: el interior de Hilda no se queda y el buscador se limpia.
    assert at.selectbox(key="guides_saved_client_0").value is None
    assert "Llenado con el texto pegado" in autofill_note(at)

    at.text_area(key="guides_paste_0").input("Gracias, saludos")
    at.button(key="guides_paste_fill_0").click().run()
    assert "No se reconoció una dirección de envío en el texto pegado" in autofill_note(at)
    assert at.text_input(key="guides_nombre_0").value == "ANA LÓPEZ RUIZ"  # no borra lo ya llenado


def test_reading_files_fills_folio_and_address(monkeypatch):
    from pdf_prueba import factura_pdf

    # AppTest no sube archivos: se prueba el botón con la función que llama.
    state = {"guides_files_0": [SimpleNamespace(name="F200101.pdf", getvalue=factura_pdf)],
             "guides_nombre_0": "", "guides_pais_0": "México"}
    monkeypatch.setattr(guides.st, "session_state", state)
    guides.on_files_fill(0)
    assert (state["guides_nombre_0"], state["guides_folio_0"], state["guides_calle_numero_0"]) == (
        "ANA LUCÍA PÉREZ SOTO", "F200101", "Av. Colón # 450")
    note = state["guides_autofill_note_0"]
    assert note["source"] == "la factura F200101" and "Folio de factura" in note["filled"]
    assert note["missing"] == [] and note["warnings"] == []

    state["guides_files_0"] = []
    guides.on_files_fill(0)
    assert state["guides_autofill_note_0"]["warnings"] == ["Sube primero la factura, nota de venta o captura."]


PEGADO = "Nombre: JUAN MEJIA\nCalle: {calle}\nColonia: Sur\nC.P.: {cp}\nCiudad: Toluca\nEstado: Edo. Mex.\nTel: 5512345678"


@pytest.mark.parametrize("calle, cp, anterior, quedaron", [
    ("Calle Nueva 55", "50000", {}, "Municipio / Alcaldía, Referencias de dirección"),
    ("Calle Nueva 55", "50000", {"municipio": ""}, "Referencias de dirección"),
    # La misma calle con otro C.P. también es otra dirección.
    ("Av. Reforma 10", "50000", {"interior": "3B"}, "Interior / Depto, Municipio / Alcaldía, Referencias de dirección"),
    # Si el mensaje nuevo no trae C.P., el que quedó es de la otra dirección.
    ("Calle Nueva 55", "", {}, "Código Postal, Municipio / Alcaldía, Referencias de dirección"),
    ("AVENIDA REFÓRMA No. 10", "06000", {}, None),  # sólo está escrita de otra forma
    ("Av. Reforma N° 10 Int. 3-B", "06000", {"interior": "Consultorio 3B"}, None),  # el interior viene con la calle
    ("Av. Reforma 10 Int. 5", "06000", {"interior": "3B"}, "Interior / Depto, Municipio / Alcaldía, Referencias de dirección"),
    ("Calle Nueva 55", "50000", {"municipio": "", "referencias": ""}, None),  # no quedó nada
    ("Calle Nueva 55", "50000", {"calle_numero": "", "codigo_postal": ""}, None),  # no había dirección
    ("Calle Nueva 55", "50000", {"nombre": "OTRA PERSONA"}, None),  # se reemplaza todo
])
def test_data_left_from_the_previous_address_is_kept_and_named(monkeypatch, calle, cp, anterior, quedaron):
    state = {f"guides_{key}_0": value for key, value in {**ADDRESS, **anterior}.items()}
    state["guides_paste_0"] = PEGADO.format(calle=calle, cp=cp)
    monkeypatch.setattr(guides.st, "session_state", state)
    guides.on_paste_fill(0)
    assert state["guides_calle_numero_0"] == calle and state["guides_colonia_0"] == "Sur"
    # La misma frase sirve para uno o varios datos, sean masculinos o femeninos.
    assert guides.previous_address_warning(0) == (
        [f"Quedaron datos de la dirección anterior: {quedaron}. Revísalos."] if quedaron else [])
    if quedaron:
        assert state["guides_referencias_0"] == ADDRESS["referencias"]


def test_the_warning_stays_until_the_old_data_is_changed_or_replaced(book):
    at = open_guides()
    fill_address(at)
    at.text_input(key="guides_interior_0").input("Consultorio 204")
    fill = lambda text: (at.text_area(key="guides_paste_0").input(text),
                         at.button(key="guides_paste_fill_0").click().run())
    new = PEGADO.format(calle="Calle Nueva 55", cp="50000")
    fill(new)
    both = "Quedaron datos de la dirección anterior: Interior / Depto, Municipio / Alcaldía, Referencias de dirección."
    assert both in autofill_note(at)
    # Un segundo clic, otro botón sin nada que leer o la misma dirección escrita distinto no lo quitan.
    fill(new)
    assert both in autofill_note(at)
    button(at, "🪄 Leer archivos").click().run()
    assert "Sube primero la factura" in autofill_note(at) and both in autofill_note(at)
    # Lo que ya trae la lectura deja de ser de la anterior.
    fill(PEGADO.format(calle="CALLE NUEVA #55", cp="50000") + "\nMunicipio: Toluca")
    assert "anterior: Interior / Depto, Referencias de dirección." in autofill_note(at)
    # Lo corregido a mano tampoco se vuelve a nombrar, ni al leer otra vez.
    at.text_input(key="guides_interior_0").input("3B")
    at.text_input(key="guides_telefono_0").input("")
    at.button(key="guides_submit_0").click().run()
    assert "anterior: Referencias de dirección." in autofill_note(at)
    at.text_area(key="guides_referencias_0").input("")
    fill(new)
    assert not at.exception and "dirección anterior" not in autofill_note(at)

    # Con otro destinatario se reemplaza todo.
    at.text_area(key="guides_referencias_0").input("Plaza Vieja")
    fill(PEGADO.format(calle="Otra 1", cp="60000"))
    assert "anterior: Interior / Depto, Municipio / Alcaldía, Referencias de dirección." in autofill_note(at)
    fill(new.replace("JUAN MEJIA", "ANA LÓPEZ"))
    assert "Llenado con" in autofill_note(at) and "dirección anterior" not in autofill_note(at)
