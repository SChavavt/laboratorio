"""Paneles de la ficha y la pestaña de Vero: pago, planeación, lote de impresión, archivos e inicio del conteo."""
import threading
from types import SimpleNamespace
from urllib.parse import quote

import pandas as pd
import pytest
from botocore.exceptions import EndpointConnectionError
from streamlit.runtime.memory_uploaded_file_manager import MemoryUploadedFileManager
from streamlit.testing.v1 import AppTest

import alineadores_pg
import case_invoices
import google_access
import lab_pg as app
import save_guard
import test_apparatus_saves
from order_activity import LAST_EDIT_COLUMN
from test_apparatus_saves import ESTATUS, HEADERS, PAGE_STATE, ROOT, TIEMPOS, api_error, log, open_stages, order

book, page = test_apparatus_saves.book, test_apparatus_saves.page  # El libro en memoria y Seguimiento (fixtures).

SECRETS = {"aws": {"aws_access_key_id": "demo", "aws_secret_access_key": "demo", "aws_region": "us-east-1",
                   "s3_bucket_name": "archivos"}}


class Storage:
    """S3 en memoria; ``problem`` es la excepción de la siguiente subida."""

    def __init__(self):
        self.objects, self.problem = {}, None

    def put_object(self, *, Bucket, Key, Body, **_):
        if self.problem:
            raise self.problem
        self.objects[Key] = Body

    def generate_presigned_url(self, _, *, Params, ExpiresIn):
        return f"https://firmado.invalid/{quote(Params['Key'])}?{ExpiresIn}"


@pytest.fixture
def storage(monkeypatch):
    made = Storage()
    monkeypatch.setattr(app.st, "secrets", SECRETS)
    monkeypatch.setattr(case_invoices.boto3, "client", lambda *_, **__: made)
    case_invoices.get_store.clear()
    yield made
    case_invoices.get_store.clear()


@pytest.fixture
def panel(book, storage, monkeypatch):
    """La ficha de un pedido con la fotografía que Seguimiento conserva hasta guardar o actualizar."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    app.ensure_tiempos_headers()
    book.calls.clear()

    def show(function, *folios):
        call = {"render_estefano_shipping_tab": "app.render_estefano_shipping_tab('Jime', True, selected_row=rows.iloc[0])",
                "render_pagos_tab": "app.render_pagos_tab('Jime', selected_row=rows.iloc[0])",
                "render_lesly_tab": "app.render_lesly_tab('Jime', selected_cases=rows)"}[function]
        return AppTest.from_string(f"""
import sys
sys.path.insert(0, {ROOT!r})
import streamlit as st
import lab_pg as app
if "workbench_snapshot" not in st.session_state:
    st.session_state["workbench_snapshot"] = app.canonical_workbench_df(app.read_sheet_df(app.SHEET_ESTATUS))
table = st.session_state["workbench_snapshot"]
rows = table[table[app.ID_COLUMN].isin({list(folios)!r})]
{call}
""", default_timeout=20).run()
    return show


def press(at, label):
    next(button for button in at.button if label in button.label).click().run()
    assert not at.exception
    return at


def errors(at):
    saved, problems = at.session_state["workbench_feedback"] if "workbench_feedback" in at.session_state else ([], [])
    return " | ".join([*(error.value for error in at.error), *problems])


# ==============================
# Archivos de planeación
# ==============================
PLAN = ("plan.stl", b"solid demo", "model/stl")


@pytest.fixture
def planning(book, panel):
    """002 en una etapa de planeación cuya siguiente etapa también lo es."""
    book.rows[ESTATUS][3] = order("002", "STL PSM ENVIADO", APARATO="TIGER")
    book.rows[TIEMPOS][2] = log(2, "002", "STL PSM ENVIADO", APARATO="TIGER")
    return lambda: panel("render_estefano_shipping_tab", "002")


def test_planning_files_travel_with_the_stage(book, planning, storage):
    at = planning()
    at.file_uploader[0].set_value([PLAN])
    book.calls.clear()
    press(at, "Guardar cambio de planeación")
    [key] = storage.objects
    before, after = book.all("002", TIEMPOS)
    assert book.find("002")["STATUS"] == "EN DISEÑO" and open_stages(book, "002") == ["EN DISEÑO"]
    assert before["ARCHIVOS_ESTEFANO_URL"] == after["ARCHIVOS_ESTEFANO_URL"] == key
    assert key in after["COMENTARIOS_CAMBIO"]
    # Lo que gastaba antes: 4 lecturas y 6 escrituras, más volver a leer la tabla.
    assert book.count("write", "append", "colour") <= 4


def test_an_old_planning_form_uploads_nothing(book, planning, storage):
    at = planning()
    at.file_uploader[0].set_value([PLAN])
    book.rows[ESTATUS][3][2] = "CANCELO"
    press(at, "Guardar cambio de planeación")
    assert "Otro usuario cambió STATUS" in errors(at)
    assert not storage.objects and not book.count("write", "append")
    assert not book.find("002", TIEMPOS)["ARCHIVOS_ESTEFANO_URL"]


def test_planning_files_that_were_not_linked_are_told(book, planning, storage):
    at = planning()
    at.file_uploader[0].set_value([PLAN])
    book.plan["write", TIEMPOS] = [api_error(400)]
    press(at, "Guardar cambio de planeación")
    assert storage.objects and book.find("002")["STATUS"] == "EN DISEÑO"
    assert "sí quedó en EN DISEÑO" in errors(at) and "vuelve a subirlos" in errors(at)


def test_a_second_press_never_skips_a_planning_stage(book, planning, storage):
    at = planning()
    again = next(button for button in at.button if "planeación" in button.label)
    press(at, "Guardar cambio de planeación")
    # El segundo clic se quedó esperando y llega con la ficha ya en la etapa nueva.
    assert next(button for button in at.button if "planeación" in button.label).id != again.id
    assert book.find("002")["STATUS"] == "EN DISEÑO"


def test_storage_failure_is_told_in_plain_words_and_keeps_the_stage(book, planning, storage):
    storage.problem = EndpointConnectionError(endpoint_url="https://archivos.invalid")
    at = planning()
    at.file_uploader[0].set_value([PLAN])
    press(at, "Guardar cambio de planeación")
    assert "no se guardó" in errors(at).lower() and "endpoint" not in errors(at)
    assert book.find("002")["STATUS"] == "STL PSM ENVIADO" and not book.count("write", "append")


# ==============================
# Pago
# ==============================
RECEIPT = ("recibo.pdf", b"%PDF-1.4 demo", "application/pdf")


@pytest.fixture
def payment(book, panel):
    """002 espera el pago de confección y tiene un anticipo registrado."""
    book.rows[ESTATUS][3] = order("002", "PAGO CONFECCIÓN", PAGO="ANTICIPO")
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", **app.get_payment_defaults("PAGO CONFECCIÓN"))

    def open_panel(receipt=False):
        at = panel("render_pagos_tab", "002")
        at.selectbox[0].select("TOTAL").run()
        if receipt:
            at.file_uploader[0].set_value(RECEIPT).run()
        book.calls.clear()
        return at
    return open_panel


def test_payment_is_saved_in_the_order_and_then_in_its_time(book, payment, storage):
    press(payment(receipt=True), "Guardar estado del pago")
    [key] = storage.objects
    timed = book.find("002", TIEMPOS)
    assert book.find("002")["PAGO"] == "TOTAL"
    assert (timed["PAGO_ESTADO"], timed["PUEDE_AVANZAR"], timed["PAGO_COMPROBANTE"]) == ("Aprobado", "Sí", key)
    # Se dibuja con una lectura de tiempos, comprueba el pedido antes de subir y otra vez al escribir.
    assert book.calls[:6] == [("read", TIEMPOS), ("read", ESTATUS), ("read", ESTATUS), ("write", ESTATUS),
                              ("colour", ESTATUS), ("write", TIEMPOS)]


def test_a_second_press_does_not_upload_the_receipt_again(book, payment, storage):
    at = press(payment(receipt=True), "Guardar estado del pago")
    press(at, "Guardar estado del pago")
    assert len(storage.objects) == 1 and not errors(at)


@pytest.mark.parametrize("receipt", [True, False])
@pytest.mark.parametrize("column, value", [("STATUS", "PAGO PLANEACIÓN"), ("PAGO", "SIN PAGO")])
def test_an_old_payment_panel_changes_and_uploads_nothing(book, payment, storage, receipt, column, value):
    at = payment(receipt)
    book.rows[ESTATUS][3][HEADERS.index(column)] = value
    press(at, "Guardar estado del pago")
    assert f"Otro usuario cambió {column}" in errors(at)
    assert not storage.objects and not book.count("write")
    assert book.find("002")[column] == value and book.find("002", TIEMPOS)["PAGO_ESTADO"] == "Pendiente"


def test_payment_without_its_time_is_told_and_can_be_repeated(book, payment):
    book.plan["write", TIEMPOS] = [api_error(400)]
    at = press(payment(), "Guardar estado del pago")
    assert book.find("002")["PAGO"] == "TOTAL" and book.find("002", TIEMPOS)["PUEDE_AVANZAR"] == "No"
    assert "ya quedó en el pedido, pero falta en su registro de tiempo" in errors(at)
    at.session_state["workbench_feedback"] = ([], [])
    press(at, "Guardar estado del pago")
    assert not errors(at) and book.find("002", TIEMPOS)["PUEDE_AVANZAR"] == "Sí"


@pytest.mark.parametrize("paid, state, advances, change, saved", [
    # Sólo el comprobante: es el mismo pago.
    ("ANTICIPO", "Anticipo autorizado", "Sí", None, ("Anticipo autorizado", "Sí", "Vero", "2026-12-10", "2026/12/10")),
    ("TOTAL", "Aprobado", "Sí", None, ("Aprobado", "Sí", "Vero", "2026-12-10", "2026/12/10")),
    ("ANTICIPO", "Anticipo registrado", "No", None, ("Anticipo registrado", "No", "Vero", "2026-12-10", "")),
    # Cambió el pago: cuenta desde hoy.
    ("ANTICIPO", "Anticipo autorizado", "Sí", "TOTAL", ("Aprobado", "Sí", "Jime", "2026-12-24", "2026/12/24")),
    ("ANTICIPO", "Anticipo registrado", "No", "authorize", ("Anticipo autorizado", "Sí", "Jime", "2026-12-24", "2026/12/24")),
    ("TOTAL", "Pendiente", "No", None, ("Aprobado", "Sí", "Jime", "2026-12-24", "2026/12/24"))])
def test_the_payment_date_moves_only_with_the_payment(book, panel, storage, paid, state, advances, change, saved):
    before = {"PAGO_FECHA": "2026-12-10 09:00:00", "PAGO_VALIDADO_POR": "Vero"} if state != "Pendiente" else {}
    book.rows[ESTATUS][1].append("FECHA PAGO CONFECCION")
    book.rows[ESTATUS][3] = [*order("002", "PAGO CONFECCIÓN", PAGO=paid),
                             "2026/12/10" if state != "Pendiente" and advances == "Sí" else ""]
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", **{
        **app.get_payment_defaults("PAGO CONFECCIÓN"), "PAGO_ESTADO": state, "PUEDE_AVANZAR": advances, **before})
    at = panel("render_pagos_tab", "002")
    assert [box.value for box in at.checkbox] == ([advances == "Sí"] if paid == "ANTICIPO" else [])
    if change == "TOTAL":
        at.selectbox[0].select("TOTAL").run()
    elif change:
        at.checkbox[0].check().run()
    at.file_uploader[0].set_value(RECEIPT).run()
    press(at, "Guardar estado del pago")
    timed, [key] = book.find("002", TIEMPOS), storage.objects
    assert not errors(at) and timed["PAGO_COMPROBANTE"] == key
    assert (timed["PAGO_ESTADO"], timed["PUEDE_AVANZAR"], timed["PAGO_VALIDADO_POR"], timed["PAGO_FECHA"][:10],
            book.find("002")["FECHA PAGO CONFECCION"]) == saved
    assert book.find("002")[LAST_EDIT_COLUMN]  # Lo recién guardado sube al principio de la tabla.
    book.rows[ESTATUS][3][HEADERS.index(LAST_EDIT_COLUMN)] = ""
    press(at, "Guardar estado del pago")
    assert not book.find("002")[LAST_EDIT_COLUMN]  # Guardar sin cambios no lo mueve.


def test_the_receipt_is_added_although_someone_else_filled_the_payment_date(book, panel, storage):
    book.rows[ESTATUS][1].append("FECHA PAGO CONFECCION")
    book.rows[ESTATUS][3] = [*order("002", "PAGO CONFECCIÓN", PAGO="TOTAL"), ""]
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", PAGO_REQUERIDO="Sí", PAGO_ESTADO="Aprobado",
                                PUEDE_AVANZAR="Sí", PAGO_FECHA="2026-12-10", PAGO_VALIDADO_POR="Vero")
    at = panel("render_pagos_tab", "002")
    book.rows[ESTATUS][3][-1] = "2026/12/11"
    at.file_uploader[0].set_value(RECEIPT).run()
    press(at, "Guardar estado del pago")
    assert not errors(at) and book.find("002")["FECHA PAGO CONFECCION"] == "2026/12/11"
    assert [book.find("002", TIEMPOS)["PAGO_COMPROBANTE"]] == list(storage.objects)


@pytest.mark.parametrize("timed", ["PAGO PLANEACIÓN", "REVISIÓN DE ARCHIVOS"])
def test_what_another_stage_authorised_does_not_authorise_this_payment(book, panel, storage, timed):
    """El registro de tiempo se quedó en otra etapa: cambiaron STATUS a mano en la hoja."""
    book.rows[ESTATUS][1].append("FECHA PAGO CONFECCION")
    book.rows[ESTATUS][3] = [*order("002", "PAGO CONFECCIÓN", PAGO="ANTICIPO"), ""]
    book.rows[TIEMPOS][2] = log(2, "002", timed, PAGO_REQUERIDO="Sí", PAGO_ESTADO="Anticipo autorizado", PUEDE_AVANZAR="Sí")
    at = panel("render_pagos_tab", "002")
    assert not at.checkbox[0].value
    at.file_uploader[0].set_value(RECEIPT).run()
    press(at, "Guardar estado del pago")
    saved = book.find("002", TIEMPOS)
    assert (saved["PAGO_ESTADO"], saved["PUEDE_AVANZAR"]) == ("Anticipo registrado", "No")
    assert not errors(at) and not book.find("002")["FECHA PAGO CONFECCION"]


@pytest.mark.parametrize("mine, theirs, saved", [
    (True, {"PAGO_ESTADO": "Anticipo registrado", "PUEDE_AVANZAR": "No", "PAGO_COMPROBANTE": "https://example.invalid/r"}, "Jime"),
    (False, {"PAGO_ESTADO": "Anticipo autorizado", "PUEDE_AVANZAR": "Sí"}, "Lesly")])
def test_a_payment_saved_meanwhile_is_told_and_what_was_captured_stays(book, payment, storage, mine, theirs, saved):
    at = payment()
    at.selectbox[0].select("ANTICIPO").run()
    if mine:
        at.checkbox[0].check().run()
    at.file_uploader[0].set_value(RECEIPT).run()
    theirs = {**theirs, "PAGO_VALIDADO_POR": "Lesly", "PAGO_FECHA": "2026-12-23"}
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", **{**app.get_payment_defaults("PAGO CONFECCIÓN"), **theirs})
    press(at, "Guardar estado del pago")
    assert any("Este pago cambió" in warning.value for warning in at.warning)
    assert not storage.objects and not book.count("write") and "workbench_feedback" not in at.session_state
    # Lo que marcó sigue marcado; lo que no tocó ya es lo de Lesly.
    assert at.checkbox[0].value and at.text_input[0].value == theirs.get("PAGO_COMPROBANTE", "")
    press(at, "Guardar estado del pago")
    timed, [key] = book.find("002", TIEMPOS), storage.objects
    assert not errors(at) and not any("Este pago cambió" in warning.value for warning in at.warning)
    assert (timed["PAGO_ESTADO"], timed["PUEDE_AVANZAR"], timed["PAGO_VALIDADO_POR"], timed["PAGO_COMPROBANTE"]) == (
        "Anticipo autorizado", "Sí", saved, key)


@pytest.mark.parametrize("first", ["timer", "payment"])
def test_a_payment_and_the_timer_of_the_same_order_wait_for_each_other(book, panel, first):
    """Se guardaba en el registro que «Iniciar conteo» estaba cerrando, y la persona leía «Guardado»."""
    book.rows[ESTATUS][3] = order("002", "PAGO CONFECCIÓN", PAGO="ANTICIPO")
    book.rows[TIEMPOS][2:3] = [log(20 + number, "002", "PAGO CONFECCIÓN", **app.get_payment_defaults("PAGO CONFECCIÓN"))
                               for number in range(2)]
    at = panel("render_pagos_tab", "002")
    at.checkbox[0].check().run()
    at.text_input[0].input("https://example.invalid/r").run()
    row = app.canonical_workbench_df(app.read_sheet_df(ESTATUS)).iloc[1]
    replies, arrived, go = [], threading.Event(), threading.Event()
    timer = threading.Thread(target=lambda: replies.append(
        app.initialize_stage_timer(identifier="002", row=row, current_user="Jime")))
    if first == "timer":  # Ya leyó los tiempos; el pago llega antes de que termine.
        book.plan["append", TIEMPOS] = [lambda _: arrived.set() or go.wait(5)]
        timer.start()
        assert arrived.wait(5)
        threading.Timer(.5, go.set).start()
    else:
        book.plan["write", ESTATUS] = [lambda _: timer.start() or timer.join(.5)]
    press(at, "Guardar estado del pago")
    timer.join(5)
    assert replies == [""] and not errors(at)
    [opened] = [entry for entry in book.all("002", TIEMPOS) if not entry["FECHA_FIN"]]
    assert (opened["PAGO_ESTADO"], opened["PUEDE_AVANZAR"], opened["PAGO_COMPROBANTE"]) == (
        "Anticipo autorizado", "Sí", "https://example.invalid/r")


def test_payment_panel_says_the_order_was_moved(book, payment):
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", PAGO_REQUERIDO="Sí", PAGO_COMPROBANTE="https://example.invalid/r")
    at = payment()
    book.rows[TIEMPOS][2] = log(2, "002", "EN PLANEACIÓN", PAGO_REQUERIDO="No")
    at.run()
    assert any("EN PLANEACIÓN" in warning.value and "Actualizar datos" in warning.value for warning in at.warning)
    # Ese aviso basta: el del pago que cambió pide pulsar un botón que aquí está apagado.
    assert not any("Este pago cambió" in warning.value for warning in at.warning)


@pytest.mark.parametrize("stage", ["LISTO P/CONFECCIÓN", "PAGO PLANEACIÓN", "CANCELO"])
def test_a_payment_of_an_order_that_just_changed_stage_says_it_was_not_saved(book, payment, stage):
    """Lo movieron entre que el panel leyó los tiempos y el guardado: el aviso del pago que cambió no aplica."""
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", PAGO_REQUERIDO="Sí", PAGO_ESTADO="Anticipo autorizado",
                                PUEDE_AVANZAR="Sí", PAGO_COMPROBANTE="https://example.invalid/r")
    at = payment()
    row = app.canonical_workbench_df(app.read_sheet_df(ESTATUS)).iloc[1]
    moved = {}
    other = threading.Thread(target=lambda: app.advance_case_status(
        identifier="002", row=row, new_status=stage, current_user="Jime", manual_stage=True, outcome=moved))
    book.plan["read", TIEMPOS] = [lambda _: other.start() or other.join(5)]
    press(at, "Guardar estado del pago")
    assert not moved.get("error") and book.find("002")["STATUS"] == stage
    assert "Otro usuario cambió STATUS" in errors(at) and book.find("002")["PAGO"] == "ANTICIPO"
    at.run()  # Ya redibujado, un solo aviso: el pago del que habla es de otra etapa.
    assert not any("Este pago cambió" in warning.value for warning in at.warning)


def test_payment_panel_that_cannot_be_read_lets_retry(book, payment):
    at = payment()
    book.plan["read", TIEMPOS] = [api_error(503)]
    at.run()
    assert not at.exception and google_access.DOWN_TEXT in errors(at)
    press(at, "Reintentar")
    assert not errors(at) and any("Guardar estado del pago" in button.label for button in at.button)


@pytest.mark.parametrize("function, label, args", [
    ("payment", "Guardar estado del pago", []), ("planning", "Guardar cambio de planeación", []),
    ("batch", "Cambiar STATUS de seleccionados", ["Cambiar STATUS de seleccionados"]),
    ("batch", "Marcar seleccionados como impresión", ["Marcar seleccionados como impresión"])])
def test_a_started_panel_save_never_runs_in_the_page_thread(request, book, function, label, args):
    """Streamlit corta el hilo de la página al recargar; todo el guardado va en otro."""
    at = request.getfixturevalue(function)(*args)
    threads = []
    note = [lambda _: threads.append(save_guard.threading.current_thread())] * 9
    book.plan = {("write", ESTATUS): list(note), ("write", TIEMPOS): list(note)}
    press(at, label)
    assert len(threads) >= 2 and len(set(threads)) == 1 and threads[0].name == "guardado"


# ==============================
# Archivos elegidos
# ==============================
@pytest.mark.parametrize("function, file, label, folder", [
    ("payment", RECEIPT, "Guardar estado del pago", "pagos/"),
    ("planning", [PLAN, ("otro.stl", b"solid otro", "model/stl")], "Guardar cambio de planeación", "estefano/")])
def test_a_file_lost_while_reconnecting_stops_the_save(request, book, storage, monkeypatch,
                                                       function, file, label, folder):
    """El servidor se reinició: el nombre sigue en pantalla, pero el archivo ya no existe."""
    at = request.getfixturevalue(function)()
    at.file_uploader[0].set_value(file)
    book.calls.clear()
    with monkeypatch.context() as restarted:
        kept = MemoryUploadedFileManager.get_files
        restarted.setattr(MemoryUploadedFileManager, "get_files", lambda *a, **k: kept(*a, **k)[1:])
        press(at, label)
    assert "El archivo se perdió al reconectarse la página" in errors(at)
    assert not book.count("write", "append") and not storage.objects
    at.file_uploader[0].set_value(file)
    press(at, label)
    assert not errors(at) and book.count("write") and all(key.startswith(folder) for key in storage.objects)
    assert len(storage.objects) == (1 if function == "payment" else 2)


def test_two_files_with_the_same_name_are_both_kept(planning, storage):
    at = planning()
    at.file_uploader[0].set_value([("arco.stl", b"superior", "model/stl"), ("arco.stl", b"inferior", "model/stl")])
    press(at, "Guardar cambio de planeación")
    assert sorted(storage.objects.values()) == [b"inferior", b"superior"]


@pytest.mark.parametrize("saved, shown", [
    ("https://example.invalid/plan.stl", ["https://example.invalid/plan.stl"]),
    ("estefano/002/plan.stl\npagos/002/recibo.pdf", ["https://firmado.invalid/estefano/002/plan.stl?1800",
                                                     "https://firmado.invalid/pagos/002/recibo.pdf?1800"]),
    ("facturas/aparatos/001/ajena.pdf\nen la USB", [])])
def test_files_stored_by_the_app_can_be_opened_from_the_order(book, storage, monkeypatch, saved, shown):
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "render_workbench_order_editor", lambda *_: None)
    book.rows[TIEMPOS][2] = log(2, "002", "EN PLANEACIÓN", ARCHIVOS_ESTEFANO_URL=saved)
    at = AppTest.from_string(f"""
import sys
sys.path.insert(0, {ROOT!r})
import streamlit as st
import lab_pg as app
st.session_state["workbench_snapshot"] = {{"times": app.read_sheet_df(app.SHEET_TIEMPOS)}}
table = app.canonical_workbench_df(app.read_sheet_df(app.SHEET_ESTATUS))
app.render_workbench_case_actions(table[table[app.ID_COLUMN] == "002"], "Jime", False)
""", default_timeout=20).run()
    assert not at.exception
    assert [link.proto.url for link in at.get("link_button")] == shown


def test_saved_receipt_can_be_opened(book, payment):
    at = payment()
    book.rows[TIEMPOS][2] = log(2, "002", "PAGO CONFECCIÓN", PAGO_REQUERIDO="Sí", PAGO_COMPROBANTE="pagos/002/a b.pdf")
    at.run()
    assert any("[Abrir comprobante](https://firmado.invalid/pagos/002/a%20b.pdf" in text.value for text in at.markdown)


# ==============================
# Iniciar conteo de la etapa
# ==============================
LAB, START_TIMER = "LISTO P/CONFECCIÓN", "Iniciar conteo de esta etapa desde ahora"


@pytest.fixture
def card(book, monkeypatch):
    """La ficha de 002 en ``stage`` con esos registros de tiempo, como la dibuja Seguimiento."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "render_workbench_order_editor", lambda *_: None)

    def show(stage, *logs, user="Jime"):
        monkeypatch.setattr(app, "get_current_user", lambda: user)
        book.rows[ESTATUS][3][2] = stage
        book.rows[TIEMPOS][2:3] = [log(20 + number, "002", **{"status": stage, **cells}) for number, cells in enumerate(logs)]
        at = AppTest.from_string(f"""
import sys
sys.path.insert(0, {ROOT!r})
import streamlit as st
import lab_pg as app
if "workbench_snapshot" not in st.session_state:
    orders, times = app.read_sheet_df(app.SHEET_ESTATUS), app.read_sheet_df(app.SHEET_TIEMPOS)
    ids = orders[app.ID_COLUMN].tolist()
    st.session_state["workbench_snapshot"] = {{
        "table": app.build_workbench_table(orders, times), "times": times,
        "repeated_folios": {{one for one in ids if ids.count(one) > 1}}}}
table = st.session_state["workbench_snapshot"]["table"]
app.render_workbench_case_actions(table[table[app.ID_COLUMN] == "002"], {user!r}, False)
""", default_timeout=20).run()
        assert not at.exception
        return at
    return show


def has_timer(at):
    return any(START_TIMER in button.label for button in at.button)


@pytest.mark.parametrize("user, stage, logs, payment", [
    ("Vero", LAB, [], {}),
    ("Lesly", LAB, [{"FECHA_INICIO": "", "HORA_INICIO": "", "TIEMPO_MAXIMO_HORAS": "24"}], {}),
    ("Admin", LAB, [{"ARCHIVOS_ESTEFANO_URL": "estefano/002/p.stl"}, {}], {}),
    ("Jime", LAB, [{"status": "ARENADO (EN CONFECCIÓN)"}], {}),
    # Lo ya cobrado de esta etapa pasa al registro nuevo; lo de otra, no.
    ("Jime", "PAGO CONFECCIÓN", [
        {"PAGO_ESTADO": "Pendiente", "PUEDE_AVANZAR": "No", "MOTIVO_BLOQUEO": "Pendiente", "PAGO_COMPROBANTE": "pagos/002/r.pdf"},
        {"PAGO_ESTADO": "Anticipo autorizado", "PUEDE_AVANZAR": "Sí", "PAGO_FECHA": "2026-12-10", "PAGO_VALIDADO_POR": "Lesly"}],
     {"PAGO_ESTADO": "Anticipo autorizado", "PUEDE_AVANZAR": "Sí", "PAGO_FECHA": "2026-12-10",
      "PAGO_VALIDADO_POR": "Lesly", "MOTIVO_BLOQUEO": "", "PAGO_COMPROBANTE": "pagos/002/r.pdf"}),
    ("Jime", "PAGO CONFECCIÓN", [{"status": "PAGO PLANEACIÓN", "PAGO_ESTADO": "Aprobado", "PUEDE_AVANZAR": "Sí"}],
     {"PAGO_ESTADO": "Pendiente", "PUEDE_AVANZAR": "No"})])
def test_the_card_starts_the_missing_time_of_the_stage(book, card, user, stage, logs, payment):
    at = card(stage, *logs, user=user)
    book.calls.clear()
    press(at, START_TIMER)
    assert not errors(at) and any("Medición iniciada" in success.value for success in at.success) and not has_timer(at)
    row = at.session_state["workbench_snapshot"]["table"].set_index(app.ID_COLUMN).loc["002"]
    assert row["STATUS"] == stage and open_stages(book, "002") == [stage] and ("write", ESTATUS) not in book.calls
    assert row["SEMÁFORO"] == ("🟢 En tiempo" if stage == LAB else "⚪ Sin medición")
    opened = book.all("002", TIEMPOS)[-1]
    assert (opened["USUARIO"], opened["FECHA_INICIO"], opened["HORA_INICIO"]) == (user, "2026-12-24", "10:00:00")
    assert "iniciada o reparada manualmente" in opened["COMENTARIOS_CAMBIO"]
    assert {column: opened[column] for column in payment} == payment
    if "ARCHIVOS_ESTEFANO_URL" in (logs or [{}])[0]:  # Se busca en todo el historial: no hace falta copiarlo.
        assert app.get_latest_estefano_files("002") == "estefano/002/p.stl"


@pytest.mark.parametrize("case, stage, logs", [
    ("bien medida", LAB, [{}]), ("sin permiso", LAB, []), ("ficha con cambios", LAB, []), ("folio repetido", LAB, []),
    ("espera al doctor", "REVISIÓN DISEÑO DOCTOR", [{}, {}]), ("etapa sin tiempo", "ORDEN RECIBIDA", [])])
def test_the_card_offers_to_start_the_time_only_when_it_helps(book, card, monkeypatch, case, stage, logs):
    if case == "folio repetido":
        book.rows[ESTATUS].append(order("002", "CANCELO"))
    if case == "ficha con cambios":
        monkeypatch.setattr(app.order_detail, "pending_count", lambda *_: 1)
    assert not has_timer(card(stage, *logs, user="Juan" if case == "sin permiso" else "Jime"))


def test_the_time_never_starts_twice_nor_in_a_stage_already_left(book, monkeypatch):
    book.rows[ESTATUS][3][2] = LAB
    book.rows[TIEMPOS].pop(2)
    row = app.canonical_workbench_df(app.read_sheet_df(ESTATUS)).iloc[1]
    start = lambda: app.initialize_stage_timer(identifier="002", row=row, current_user="Jime")
    replies = []
    people = [threading.Thread(target=lambda: replies.append(start())) for _ in range(2)]
    book.plan["append", TIEMPOS] = [lambda _: people[1].start() or people[1].join(.3)]
    people[0].start(), people[0].join(5), people[1].join(5)
    assert replies == ["", ""] and open_stages(book, "002") == [LAB] and book.count("append") == 1
    before = [list(entry) for entry in book.rows[TIEMPOS]]
    app.st.session_state.clear()
    assert not start() and "ya estaba en marcha desde" in app.st.session_state["stage_timer_note"][1]
    # No se escribió nada: el aviso flotante no dice «Guardado».
    assert "ya estaba" in app.st.session_state["status_change_notes"][0] and "workbench_feedback" not in app.st.session_state
    book.rows[ESTATUS][3][2] = "ARENADO (EN CONFECCIÓN)"
    assert "002 ya no está en LISTO P/CONFECCIÓN: ahora está en ARENADO" in start()
    book.rows[ESTATUS].append(order("002", LAB))
    assert "002 ya no aparece una sola vez" in start()
    book.plan["read", TIEMPOS] = [api_error(503)]
    book.rows[ESTATUS].pop()
    assert google_access.DOWN_TEXT in start()
    assert "no tiene permiso" in app.initialize_stage_timer(identifier="002", row=row, current_user="Juan")
    assert book.rows[TIEMPOS] == before


@pytest.mark.parametrize("step, status", [("append", 503), ("write", 400)])
def test_a_timer_that_google_left_halfway_keeps_the_payment(book, card, step, status):
    paid = {"PAGO_ESTADO": "Anticipo autorizado", "PUEDE_AVANZAR": "Sí", "PAGO_VALIDADO_POR": "Lesly", "PAGO_COMPROBANTE": "pagos/002/r.pdf"}
    at = card("PAGO CONFECCIÓN", paid, {"PAGO_ESTADO": "Pendiente", "PUEDE_AVANZAR": "No"}, user="Vero")
    book.plan[step, TIEMPOS] = [api_error(status)]
    press(at, START_TIMER)
    assert "No se terminó de iniciar el conteo de 002" in errors(at)
    assert errors(at).count("Actualizar datos") == (status == 503)  # Una vez: ya lo dice el motivo.
    press(at.run(), START_TIMER)
    assert not errors(at) and open_stages(book, "002") == ["PAGO CONFECCIÓN"]
    opened = book.all("002", TIEMPOS)[-1]
    assert not opened["FECHA_FIN"] and {column: opened[column] for column in paid} == paid


def test_a_payment_withdrawn_after_a_timer_left_halfway_is_not_authorised_again(book, card):
    """Quedaron abiertos el registro donde se retiró el pago y su copia, todavía autorizada."""
    withdrawn = {"PAGO_ESTADO": "No autorizado", "PUEDE_AVANZAR": "No"}
    at = card("PAGO CONFECCIÓN", withdrawn, {"PAGO_ESTADO": "Anticipo autorizado", "PUEDE_AVANZAR": "Sí"})
    press(at, START_TIMER)
    opened = book.all("002", TIEMPOS)[-1]
    assert open_stages(book, "002") == ["PAGO CONFECCIÓN"] and {column: opened[column] for column in withdrawn} == withdrawn


def test_a_timer_left_halfway_again_keeps_the_last_payment(book, card):
    """Quedaron abiertos el registro donde se autorizó el anticipo y su copia anterior; Google vuelve a fallar al cerrar."""
    paid = {"PAGO_ESTADO": "Anticipo autorizado", "PUEDE_AVANZAR": "Sí"}
    at = card("PAGO CONFECCIÓN", paid, {"PAGO_ESTADO": "Anticipo registrado", "PUEDE_AVANZAR": "No"})
    book.plan["write", TIEMPOS] = [None, api_error(400)]
    press(at, START_TIMER)
    assert "No se terminó de iniciar el conteo de 002" in errors(at) and len(open_stages(book, "002")) == 2
    press(at.run(), START_TIMER)
    opened = book.all("002", TIEMPOS)[-1]
    assert open_stages(book, "002") == ["PAGO CONFECCIÓN"] and {column: opened[column] for column in paid} == paid


@pytest.mark.parametrize("logs", [[], [{"status": "PAGO PLANEACIÓN", "PAGO_REQUERIDO": "Sí"}], [{"status": LAB}]])
def test_a_payment_without_its_time_says_how_to_start_it(book, card, logs):
    """«Actualizar datos» no lo arregla: falta el registro de esta etapa en la hoja."""
    at = card("PAGO CONFECCIÓN", *logs)
    at.session_state["detail_payment_002"] = True
    warned = [warning.value for warning in at.run().warning]
    assert any(START_TIMER in text for text in warned)
    assert not any("Actualizar datos" in text or "solicitud de pago nueva" in text for text in warned)
    press(at, START_TIMER)
    at.session_state["detail_payment_002"] = True  # AppTest no recuerda qué desplegable estaba abierto.
    assert not any(START_TIMER in warning.value for warning in at.run().warning)
    assert not next(button for button in at.button if "Guardar estado del pago" in button.label).disabled


def test_the_notice_of_the_timer_never_waits_for_another_stage(book, page):
    book.rows[ESTATUS][3][2] = LAB
    book.rows[TIEMPOS].pop(2)
    at = page()

    def look(signal):
        at.session_state[app.WORKBENCH_SIGNAL_FILTER_KEY] = signal
        at.session_state["workbench_selected_ids"] = ["002"]
        return at.run()

    press(look("⚪ Sin medición"), START_TIMER)
    assert open_stages(book, "002") == [LAB] and not has_timer(at)  # Ya se mide: salió del filtro y no hay ficha.
    assert any("Medición iniciada" in toast.value for toast in at.toast)
    look("Todos")
    assert not at.exception and any("Historial" in one.label for one in at.expander) and not at.success


# ==============================
# Pestaña de Vero
# ==============================
ARENADO, NEXT = "ARENADO (EN CONFECCIÓN)", "CONTROL DE CALIDAD Y FOTOEVIDENCIA"


@pytest.fixture
def vero(book, monkeypatch):
    """La pestaña de Vero con cuatro pedidos en la misma etapa.

    ``mark`` marca un renglón: como en el navegador, la marca es un número de
    renglón que dura mientras la tabla conserve su clave.
    """
    for number, row in enumerate(book.rows[ESTATUS][2:], start=1):
        row[2] = ARENADO
        book.rows[TIEMPOS][number] = log(number, row[0], ARENADO)
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "get_current_user", lambda: "Vero")
    marks, drawn = {}, []

    def table(_, *, key, **__):
        drawn.append(key)
        return SimpleNamespace(selection=SimpleNamespace(rows=marks.get(key, [])))

    monkeypatch.setattr(app.st, "dataframe", table)
    at = AppTest.from_string(f"import sys\nsys.path.insert(0, {ROOT!r})\nimport lab_pg as app\n"
                             "app.render_vero_tab('Vero')", default_timeout=20).run()

    def mark(position):
        marks.clear()
        marks[drawn[-1]] = [position]
        return at.run()

    at.mark = mark
    return at


def changed_orders(book):
    return {row[0]: row[2] for row in book.rows[ESTATUS][2:] if row[2] != ARENADO}


def someone_changes(book, folio, status):
    next(row for row in book.rows[ESTATUS][2:] if row[0] == folio)[2] = status
    app.st.cache_data.clear()


@pytest.mark.parametrize("cancelled, expected", [("001", {"001": "CANCELO", "002": NEXT}), ("002", {"002": "CANCELO"})])
def test_vero_never_moves_an_order_she_did_not_mark(book, vero, cancelled, expected):
    vero.mark(1)
    assert vero.selectbox[0].value == "002"
    someone_changes(book, cancelled, "CANCELO")
    press(vero, "Cambiar a")
    assert changed_orders(book) == expected
    # Si su pedido salió de la lista, el clic no hace nada y se dice por qué hay otro en pantalla.
    assert any("002 ya no está en esta lista" in warning.value for warning in vero.warning) == (cancelled == "002")


def test_a_hurried_second_press_moves_nothing_else(book, vero):
    vero.mark(1)
    press(vero, "Cambiar a")
    assert changed_orders(book) == {"002": NEXT} and vero.selectbox[0].value == "002"
    [again] = [button for button in vero.button if "Cambiar a" in button.label]
    assert again.disabled and any("Entendido" in caption.value for caption in vero.caption)
    press(vero, "Entendido")
    assert vero.selectbox[0].value == "002" and not vero.success
    assert not next(button for button in vero.button if "Cambiar a" in button.label).disabled


def test_the_order_can_be_changed_while_a_row_is_marked(vero):
    vero.mark(1)
    vero.selectbox[0].select("004").run()
    assert vero.run().selectbox[0].value == "004"
    assert vero.mark(2).selectbox[0].value == "003"


@pytest.mark.parametrize("view", [app, alineadores_pg])
def test_a_marked_row_only_counts_when_it_changes(monkeypatch, view):
    """Las dos vistas tienen la misma función para sus tablas con lista desplegable."""
    state = {}
    monkeypatch.setattr(view.st, "session_state", state)
    rows = pd.DataFrame({"Folio": ["001", "002", "003"]})

    def draw(*marked):
        event = SimpleNamespace(selection=SimpleNamespace(rows=list(marked)))
        view.apply_single_row_selection_to_selectbox(event, rows, "Folio", "elegido")
        return state["elegido"]

    assert draw(1) == "002"
    state["elegido"] = "003"  # Lo eligió en la lista; el navegador reenvía la misma marca.
    assert draw(1) == "003" and draw() == "003"
    assert draw(1) == "002"


def test_vero_comment_stays_with_its_order(book, vero):
    vero.mark(0)
    vero.text_area[0].set_value("Se rompió la platina").run()
    vero.mark(1)
    press(vero, "Cambiar a")
    assert all("platina" not in entry["COMENTARIOS_CAMBIO"] for entry in book.all("002", TIEMPOS))


def test_vero_button_never_offers_to_pause(book, vero):
    """Desde su última etapa el pedido pasa a otra área: ahí sólo quedaba la pausa."""
    vero.mark(1)
    someone_changes(book, "002", "LISTO P/EMPAQUETADO")
    press(vero.run(), "Cambiar a GENERACIÓN DE GUÍA")
    press(vero, "Entendido")
    assert vero.selectbox[0].value == "002" and not [button for button in vero.button if "Cambiar a" in button.label]
    assert any("No hay un siguiente STATUS permitido para Vero" in info.value for info in vero.info)
    assert changed_orders(book) == {"002": "GENERACIÓN DE GUÍA"}
    # Pausar sigue disponible para ella en la tabla y en la ficha.
    row = pd.Series({"APARATO": "MSE", "STATUS": "GENERACIÓN DE GUÍA"})
    assert any(app.PAUSED_STATUS in option for option in app.workbench_stage_options(row, "Vero"))


# ==============================
# Impresión y avance por lote
# ==============================
@pytest.fixture
def batch(book, panel):
    """Tres pedidos marcados; ``button`` elige el formulario y todos sus pedidos."""
    def choose(button):
        printing = "impresión" in button
        status, printed = ("LISTO P/SINTERIZADO", "") if printing else ("ELABORACIÓN PLATINA", "23/12/2026")
        for number, row in enumerate(book.rows[ESTATUS][2:5], start=1):
            row[2], row[HEADERS.index("FECHA IMPRESIÓN")] = status, printed
            book.rows[TIEMPOS][number] = log(number, row[0], status)
        at = panel("render_lesly_tab", "001", "002", "003")
        at.multiselect[0 if printing else 1].set_value(["001", "002", "003"])
        book.calls.clear()
        return at
    return choose


BATCHES = [("Cambiar STATUS de seleccionados", {"001", "003"}, "→ EN SINTERIZADO Y HORNEADO"),
           ("Marcar seleccionados como impresión", {"001", "003"}, "")]


@pytest.mark.parametrize("button, kept, shown", BATCHES)
def test_batch_tells_why_an_order_was_rejected_and_saves_the_rest(book, batch, button, kept, shown):
    at = batch(button)
    book.rows[ESTATUS][3][2] = "CANCELO"
    press(at, button)
    saved, problems = at.session_state["workbench_feedback"]
    assert {text.split(" ")[0] for text in saved} == kept and all(text.endswith(shown) for text in saved)
    assert len(problems) == 1 and "002: Otro usuario cambió STATUS" in problems[0]
    assert book.find("002")["STATUS"] == "CANCELO"


@pytest.mark.parametrize("button, kept, shown", BATCHES)
def test_batch_stops_when_google_fails_and_names_what_was_not_tried(book, batch, button, kept, shown):
    at = batch(button)
    book.plan["write", ESTATUS] = [None, *[api_error(429)] * 99]
    press(at, button)
    saved, problems = at.session_state["workbench_feedback"]
    assert [text.split(" ")[0] for text in saved] == ["001"]
    assert problems[0].startswith("002: ") and google_access.QUOTA_TEXT in problems[0]
    assert "No se intentó guardar: 003" in problems[1] and len(problems) == 2


@pytest.mark.parametrize("button, kept, shown", BATCHES)
def test_batch_waits_for_the_quota_and_finishes_alone(book, batch, button, kept, shown):
    at = batch(button)
    book.plan["write", ESTATUS] = [None, *[api_error(429)] * 9]
    press(at, button)
    saved, problems = at.session_state["workbench_feedback"]
    assert [text.split(" ")[0] for text in saved] == ["001", "002", "003"] and not problems


@pytest.mark.parametrize("archive", ["sent", "paused", ""])
@pytest.mark.parametrize("status, folios, action", [
    ("ELABORACIÓN PLATINA", ["001", "002"], "Cambiar etapa de los seleccionados"),
    ("ELABORACIÓN PLATINA", ["001", "002"], "Impresión y avance por lote"),
    ("LISTO P/SINTERIZADO", ["002"], "Registrar impresión"),
    ("EN PLANEACIÓN", ["002"], "Archivos de planeación y diseño"),
    ("PAGO CONFECCIÓN", ["002"], "Registrar y autorizar pago")])
def test_card_actions_wait_for_the_stages_chosen_in_the_archives(book, monkeypatch, archive, status,
                                                                 folios, action):
    """Todas vuelven a armar las tablas: borrarían lo elegido y sin guardar en Enviados o Pausados."""
    monkeypatch.setattr(app.st, "session_state", PAGE_STATE)
    monkeypatch.setattr(app, "get_workbench_form_catalog", lambda: {})
    monkeypatch.setattr(app, "workbench_sent_pending_count", lambda: int(archive == "sent"))
    monkeypatch.setattr(app, "workbench_paused_pending_count", lambda: int(archive == "paused"))
    for row in book.rows[ESTATUS][2:]:
        row[2] = status
    at = AppTest.from_string(f"""
import sys
sys.path.insert(0, {ROOT!r})
import streamlit as st
import lab_pg as app
table = app.build_workbench_table(app.read_sheet_df(app.SHEET_ESTATUS), app.read_sheet_df(app.SHEET_TIEMPOS))
app.render_workbench_case_actions(table[table[app.ID_COLUMN].isin({folios!r})], "Jime", False)
""", default_timeout=20).run()
    assert not at.exception
    offered = [button.label for button in at.button if not button.disabled] + [item.label for item in at.expander]
    assert any(action in label for label in offered) == (not archive)
    assert any("Guarda o descarta primero" in caption.value for caption in at.caption) == bool(archive)
