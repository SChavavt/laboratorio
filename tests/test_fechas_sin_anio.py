"""Fechas escritas sin año («29 diciembre»): en enero son del año que terminó, no de diciembre próximo."""
from datetime import date, datetime

import pandas as pd
import pytest

import alineadores_pg
import lab_pg
from test_alineadores_pg import PROCESS_VALUES
from test_board import log, order

JANUARY = datetime(2027, 1, 4, 10)  # lunes


@pytest.fixture
def clock(monkeypatch):
    def set_to(moment):
        monkeypatch.setattr(lab_pg, "app_now", lambda: moment)
        monkeypatch.setattr(alineadores_pg, "app_now", lambda: moment)
    set_to(JANUARY)
    return set_to


@pytest.mark.parametrize("today, text, expected", [
    (date(2027, 1, 4), "29 diciembre", date(2026, 12, 29)),
    (date(2027, 1, 4), "29 DICIEMBRE 9:00 AM", date(2026, 12, 29)),
    (date(2027, 1, 4), "6 marzo", date(2026, 3, 6)),    # Faltan 61 días: ya pasó.
    (date(2027, 1, 4), "5 marzo", date(2027, 3, 5)),    # Faltan 60: puede estar programada.
    (date(2027, 1, 4), "2 enero", date(2027, 1, 2)),
    (date(2026, 12, 27), "10 junio", date(2026, 6, 10)),
    (date(2026, 12, 31), "2 enero", date(2026, 1, 2)),  # Igual que antes: no se adelanta al año próximo.
    (date(2028, 1, 1), "29 febrero", date(2028, 2, 29)),
    (date(2027, 1, 4), "29 febrero", None),
    # Un número raro o enorme deja sin fecha a esa celda; no detiene toda la tabla.
    *((date(2027, 1, 4), text, None) for text in ("➊ diciembre", "5512345678 enero")),
    (date(2027, 1, 4), "29 diciembre 2027", date(2027, 12, 29)),  # Con año, se respeta.
    (date(2027, 1, 4), "2027-12-29", date(2027, 12, 29))])
def test_a_date_without_year_is_never_far_in_the_future(clock, today, text, expected):
    clock(datetime.combine(today, datetime.min.time()))
    assert lab_pg.parse_simple_date(text) == alineadores_pg.parse_simple_date(text) == expected
    moment = lab_pg.parse_spanish_datetime(text)
    assert (moment and moment.date()) == expected
    assert not moment or moment.hour == (9 if "9:00" in text else 0)


def test_the_board_keeps_the_age_of_an_order_received_in_december(clock):
    orders = pd.DataFrame([order("X-1", "EN PLANEACIÓN", "28 diciembre"), order("X-2", "EN PLANEACIÓN", "2026-12-30")])
    times = pd.DataFrame([log(one, "EN PLANEACIÓN", JANUARY, "96") for one in ("X-1", "X-2")])
    board = alineadores_pg.build_board_table(
        [("Alineadores", orders, times)], alineadores_pg.parse_process_matrix(PROCESS_VALUES), now=JANUARY)
    # Con diciembre de 2027 daba 0 días y quedaba al final de los más antiguos.
    assert list(zip(board[alineadores_pg.ID_COLUMN], board["DÍAS ACTIVO"])) == [("X-1", 5), ("X-2", 3)]


def test_a_december_payment_still_warns_that_it_is_late(clock):
    paid = {lab_pg.ID_COLUMN: "001", "APARATO": "TIGER", "STATUS": "EN PLANEACIÓN", "FECHA PAGO PLANEACION": "10 diciembre"}
    assert "Atrasado - Pago planeación" in lab_pg.get_special_payment_sla_alert_state(pd.Series(paid), {"001": paid})


def test_a_december_send_to_stefano_and_shipment_keep_their_day(clock):
    started = {"FECHA_INICIO": "2026-12-31", "HORA_INICIO": "12:00:00"}
    timing = lab_pg.current_stage_timing("MSE", "EN PLANEACIÓN", started, "29 diciembre 9:00 AM", now=JANUARY)
    assert timing["start"] == datetime(2026, 12, 29, 9)  # Como fecha futura, contaba desde el cambio de etapa.
    assert lab_pg.estimated_delivery_label("MSE", "PRODUCTO ENVIADO", timing, JANUARY, "29 diciembre") == "Enviado mar 29/12"
