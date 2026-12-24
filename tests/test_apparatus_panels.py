"""Paneles de la ficha y la pestaña de Vero: pago, planeación, lote de impresión y archivos."""
import pandas as pd
import pytest
from botocore.exceptions import EndpointConnectionError
from streamlit.testing.v1 import AppTest

import case_invoices
import google_access
import lab_pg as app
import save_guard
from test_apparatus_saves import (  # noqa: F401 (book es un fixture)
    ESTATUS, HEADERS, ID, PAGE_STATE, ROOT, TIEMPOS, api_error, book, log, open_stages, order, seen)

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


@pytest.fixture
def storage(monkeypatch):
    made = Storage()
    monkeypatch.setattr(app.st, "secrets", SECRETS)
    monkeypatch.setattr(case_invoices.boto3, "client", lambda *_, **__: made)
    case_invoices.get_store.clear()
    yield made
    case_invoices.get_store.clear()


@pytest.fixture
def panel(book, storage, monkeypatch):  # noqa: F811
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
def planning(book, panel):  # noqa: F811
    """002 en una etapa de planeación cuya siguiente etapa también lo es."""
    book.rows[ESTATUS][3] = order("002", "STL PSM ENVIADO", APARATO="TIGER")
    book.rows[TIEMPOS][2] = log(2, "002", "STL PSM ENVIADO", APARATO="TIGER")
    return lambda: panel("render_estefano_shipping_tab", "002")


def test_planning_files_travel_with_the_stage(book, planning, storage):  # noqa: F811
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


def test_an_old_planning_form_uploads_nothing(book, planning, storage):  # noqa: F811
    at = planning()
    at.file_uploader[0].set_value([PLAN])
    book.rows[ESTATUS][3][2] = "CANCELO"
    press(at, "Guardar cambio de planeación")
    assert "Otro usuario cambió STATUS" in errors(at)
    assert not storage.objects and not book.count("write", "append")
    assert not book.find("002", TIEMPOS)["ARCHIVOS_ESTEFANO_URL"]


def test_a_second_press_never_skips_a_planning_stage(book, planning, storage):  # noqa: F811
    at = planning()
    again = next(button for button in at.button if "planeación" in button.label)
    press(at, "Guardar cambio de planeación")
    # El segundo clic se quedó esperando y llega con la ficha ya en la etapa nueva.
    assert next(button for button in at.button if "planeación" in button.label).id != again.id
    assert book.find("002")["STATUS"] == "EN DISEÑO"


def test_storage_failure_is_told_in_plain_words_and_keeps_the_stage(book, planning, storage):  # noqa: F811
    storage.problem = EndpointConnectionError(endpoint_url="https://archivos.invalid")
    at = planning()
    at.file_uploader[0].set_value([PLAN])
    press(at, "Guardar cambio de planeación")
    assert "no se guardó" in errors(at).lower() and "endpoint" not in errors(at)
    assert book.find("002")["STATUS"] == "STL PSM ENVIADO" and not book.count("write", "append")
