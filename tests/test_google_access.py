"""Límites de espera, reintentos y comprobación del renglón en Google Sheets."""
import gspread
import pytest
import requests

import google_access as access
from google_access import ChangeRejected, RowChanged, UnconfirmedWrite, write_row


class Reply:
    def __init__(self, status, text=""):
        self.status_code = status
        self.text = text or f"error {status}"

    def json(self):
        return {"error": {"code": self.status_code, "message": self.text, "status": "X"}}


def api_error(status, text=""):
    return gspread.exceptions.APIError(Reply(status, text))


class Book:
    """Libro mínimo: aplica values.update por número de renglón, como Google."""
    client = None

    def __init__(self, rows):
        self.rows = [list(row) for row in rows]
        self.before = []  # Lo que ocurre en la hoja justo antes de cada escritura.
        self.reads = self.writes = 0
        self.text_columns = set()  # Con formato de texto: guardan lo que llega, sin interpretarlo.
        self.reply = lambda data: data

    def values_update(self, range_name, params, body):
        self.writes += 1
        if self.before:
            step = self.before.pop(0)
            if isinstance(step, Exception):
                raise step
            step(self.rows)
        start = range_name.split("!")[1].split(":")[0]
        top, left = gspread.utils.a1_to_rowcol(start)
        shown = []
        for row, values in enumerate(body["values"], start=top):
            while len(self.rows) < row:
                self.rows.append([])
            line = self.rows[row - 1]
            for column, value in enumerate(values, start=left):
                line.extend([""] * (column - len(line)))
                if value is not None:
                    line[column - 1] = value if column in self.text_columns else value.removeprefix("'")
            shown.append(line[left - 1:left - 1 + len(values)])
        assert params["includeValuesInResponse"] == "true"
        return self.reply({"updatedData": {"values": shown}})


class Tab(gspread.Worksheet):
    def __init__(self, book):
        super().__init__(book, {"title": "ESTATUS", "sheetId": 1, "index": 0,
                                "gridProperties": {"rowCount": 50, "columnCount": 10}})

    def get_all_values(self, **_):
        self.spreadsheet.reads += 1
        return [list(row) for row in self.spreadsheet.rows]


ROWS = [["", ""], ["Columna 1", "STATUS", "PACIENTE"],
        ["001", "A", "Uno"], ["002", "B", "Dos"], ["003", "C", "Tres"]]


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(access.time, "sleep", lambda _: None)


def save(book, cells={2: "NUEVO"}, **options):
    tab = Tab(book)
    values = tab.get_all_values()
    book.reads = 0
    return write_row(tab, 4, cells, key={1: "002"}, values=values, first_row=3, **options)


def test_normal_write_takes_one_request_and_leaves_the_folio_alone():
    book = Book(ROWS)
    assert save(book) == (4, "")
    assert (book.reads, book.writes) == (0, 1)
    assert book.rows[3] == ["002", "NUEVO", "Dos"]


@pytest.mark.parametrize("move, landed", [
    (lambda rows: rows.pop(2), "003"),
    (lambda rows: rows.insert(2, ["000", "Z", "Cero"]), "001"),
])
def test_row_moved_between_read_and_write_is_corrected_and_reported(move, landed):
    book = Book(ROWS)
    book.before = [move]
    row_number, warning = save(book)
    found = {row[0]: row[1:] for row in book.rows[2:]}
    assert found["002"] == ["NUEVO", "Dos"]
    assert found[landed] == next(row[1:] for row in ROWS if row[0] == landed)
    assert book.rows[row_number - 1][0] == "002"
    assert "002" in warning and landed in warning


@pytest.mark.parametrize("failure", [api_error(503), requests.exceptions.ConnectionError("x")])
def test_returning_the_values_of_the_other_order_is_tried_again(failure):
    book = Book(ROWS)
    # Falla la devolución, y antes del siguiente intento alguien vuelve a mover renglones.
    book.before = [lambda rows: rows.pop(2), failure]
    assert "003" in save(book)[1]
    assert book.rows[2:] == [["002", "NUEVO", "Dos"], ["003", "C", "Tres"]]


def test_rows_moved_twice_never_leave_a_third_order_unnamed():
    book = Book([*ROWS, ["004", "D", "Cuatro"]])
    book.before = [lambda rows: rows.pop(2), lambda rows: rows.pop(2)]
    with pytest.raises(RowChanged, match="002 quedó en 003.*Revisa también 004"):
        save(book)
    assert ["004", "D", "Cuatro"] in book.rows


def test_rows_that_never_stop_moving_leave_the_sheet_as_it_was():
    book = Book(ROWS)
    # Alguien mueve renglones antes de cada intento; la devolución de cada uno sí llega a su lugar.
    book.before = [lambda rows: rows.insert(2, ["", ""]), lambda rows: None] * 3
    with pytest.raises(ChangeRejected, match="se están moviendo y 002 no se guardó"):
        save(book)
    assert [row for row in book.rows[2:] if any(row)] == ROWS[2:]


def test_lost_reply_when_rows_moved_corrects_the_other_order():
    book = Book(ROWS)
    book.before = [lambda rows: rows.pop(2)]
    replies = [requests.exceptions.ReadTimeout("x")]

    def lost_once(data):
        if replies:
            raise replies.pop()
        return data

    book.reply = lost_once
    row_number, warning = save(book, was_saved=lambda row: row[1:2] == ["NUEVO"])
    assert (row_number, book.rows[2:]) == (3, [["002", "NUEVO", "Dos"], ["003", "C", "Tres"]])
    assert "003" in warning


@pytest.mark.parametrize("second_write", [None, api_error(400)])
def test_apostrophe_never_stays_visible_in_a_text_cell(second_write):
    """En una celda con formato de texto Google guarda el apóstrofo como una letra más."""
    book = Book(ROWS)
    book.text_columns = {3}
    book.before = [lambda rows: None, second_write or (lambda rows: None)]
    assert save(book, {2: "NUEVO", 3: "'3/7"}) == (4, "")
    assert book.rows[3] == ["002", "NUEVO", "3/7" if second_write is None else "'3/7"]
    book.text_columns = set()
    book.writes = 0
    assert save(book, {2: "OTRO", 3: "'5/8"}) == (4, "")
    assert book.rows[3] == ["002", "OTRO", "5/8"] and book.writes == 1


@pytest.mark.parametrize("move", [lambda rows: rows.pop(2), lambda rows: rows.insert(2, ["000", "Z", "Cero"])])
def test_the_write_that_removes_the_apostrophe_also_checks_the_order(move):
    book = Book(ROWS)
    book.text_columns = {3}
    book.before = [lambda rows: None, move]
    row_number, warning = save(book, {2: "NUEVO", 3: "'Falta 1 pieza"})
    found = {row[0]: row[1:] for row in book.rows[2:]}
    assert found["002"] == ["NUEVO", "Falta 1 pieza"] and book.rows[row_number - 1][0] == "002"
    others = {row[0]: row[1:] for row in ROWS[2:] if row[0] != "002"}
    assert {folio: found[folio] for folio in others if folio in found} == {
        folio: values for folio, values in others.items() if folio in found}
    assert "002" in warning and "revisa los dos" in warning


def test_a_new_order_that_covered_another_is_corrected_even_if_the_first_try_fails():
    """El alta escribe hasta el folio: el renglón tapado se busca por el folio nuevo."""
    book = Book(ROWS)
    cells = {1: "009", 2: "ALTA", 3: "Nuevo"}
    book.rows[4] = ["009", "ALTA", "Nuevo"]
    book.before = [api_error(503)]
    access.give_back(Tab(book), 5, cells, {1: "003"}, ROWS, 3, "009")
    assert book.rows[4] == ["003", "C", "Tres"]


def test_change_that_lands_on_a_blank_row_is_cleared():
    book = Book(ROWS[:4])
    book.before = [lambda rows: rows.pop(2)]
    row_number, warning = save(book)
    assert (row_number, book.rows[2]) == (3, ["002", "NUEVO", "Dos"])
    assert not any(book.rows[3]) and "renglón vacío" in warning


def test_dates_and_texts_return_to_the_other_order_as_they_were():
    book = Book([*ROWS[:4], ["003", "24/12/2026", "- urgente"]])
    book.before = [lambda rows: rows.pop(2)]
    save(book, {2: "2026-01-01", 3: "Otro"})
    assert book.rows[3] == ["003", "2026-12-24", "- urgente"]


def test_unknown_order_in_the_row_is_never_guessed():
    book = Book(ROWS)
    book.before = [lambda rows: rows.insert(3, ["NUEVO-9", "X", "Nueve"])]
    with pytest.raises(RowChanged, match="002.*NUEVO-9"):
        save(book)


def test_quota_retry_looks_for_the_folio_again():
    book = Book(ROWS)

    def busy(rows):
        rows.pop(2)
        raise api_error(429)

    book.before = [busy]
    assert save(book) == (3, "")
    assert book.rows[2][:2] == ["002", "NUEVO"]
    assert book.rows[3] == ["003", "C", "Tres"]


def test_quota_retry_respects_what_another_person_wrote():
    book = Book(ROWS)

    def busy(rows):
        rows[3][1] = "DE OTRA PERSONA"
        raise api_error(429)

    book.before = [busy]
    with pytest.raises(RowChanged, match="Otra persona cambió 002"):
        save(book)
    assert book.rows[3][1] == "DE OTRA PERSONA"


@pytest.mark.parametrize("failure", [api_error(503), requests.exceptions.ReadTimeout("x"),
                                     requests.exceptions.ConnectionError("x")])
def test_lost_reply_is_checked_and_never_sent_twice(failure):
    book = Book(ROWS)

    def lost(_):
        raise failure

    book.reply = lost
    assert save(book, was_saved=lambda row: row[1] == "NUEVO") == (4, "")
    assert book.writes == 1

    book = Book(ROWS)
    book.before = [failure]
    with pytest.raises(UnconfirmedWrite, match="no se pudo confirmar"):
        save(book, was_saved=lambda row: row[1] == "NUEVO")
    assert book.writes == 1 and book.rows[3][1] == "B"


def test_rejected_write_keeps_googles_reason():
    book = Book(ROWS)
    book.before = [api_error(400)]
    with pytest.raises(gspread.exceptions.APIError):
        save(book)
    assert book.writes == 1


def test_client_has_a_limit_and_repeats_only_reads():
    class Client:
        session = requests.Session()

        def set_timeout(self, timeout):
            self.timeout = timeout

    client = access.limit_client(Client())
    retry = client.session.get_adapter(access.SHEETS_HOST + "v4").max_retries
    assert client.timeout == access.REQUEST_TIMEOUT
    assert retry.is_retry("GET", 503) and not retry.is_retry("POST", 503) and not retry.is_retry("PUT", 503)
    assert not retry.is_retry("GET", 429)  # La cuota la espera run_gsheets_request.


def test_error_text_survives_streamlit_wrapping():
    from streamlit.errors import FragmentHandledException

    assert access.google_error_text(FragmentHandledException(api_error(429))) == access.QUOTA_TEXT
    assert access.google_error_text(api_error(503)) == access.DOWN_TEXT
    assert access.google_error_text(requests.exceptions.ReadTimeout("x")) == access.DOWN_TEXT
    assert "acceso" in access.google_error_text(api_error(403))
    assert "«TIEMPOS»" in access.google_error_text(gspread.exceptions.WorksheetNotFound("TIEMPOS"))
    for wanted in ("TIEMPOS", "'TIEMPOS'", "'TIEMPOS'!A1:B2"):  # La quitaron con la app abierta.
        assert "«TIEMPOS»" in access.google_error_text(api_error(400, f"Unable to parse range: {wanted}"))
    assert access.google_error_text(ValueError("El folio está duplicado")) == ""


@pytest.mark.parametrize("text", ["- falta una pieza", "+ 2 tornillos", "=/ no llegó"])
def test_free_text_is_not_a_formula(text):
    assert access.literal_text(text) == "'" + text
    assert access.literal_text("5/10 piezas") == "5/10 piezas"
    assert access.literal_text("") == ""
