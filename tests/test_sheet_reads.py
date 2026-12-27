"""Cuántas lecturas de Google cuesta abrir la app y qué pasa si una pestaña o la campana fallan."""
import importlib.util
import sys

import gspread
import pytest
import requests

import google_access as access


def fresh(name):
    """Copia propia del módulo: otras pruebas dejan cambiadas las lecturas del compartido."""
    spec = importlib.util.spec_from_file_location(f"{name}_reads", importlib.util.find_spec(name).origin)
    module = sys.modules[spec.name] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


lab, align = fresh("lab_pg"), fresh("alineadores_pg")


class Reply:
    ok = True
    status_code = 200

    def __init__(self, data):
        self.data = data

    def json(self):
        return self.data


class Refusal(Reply):
    ok = False
    status_code = 400

    @property
    def text(self):
        return str(self.data)


class Google:
    """Cliente mínimo: libros con pestañas {título: (id, valores)} y registro de lecturas."""

    def __init__(self, **books):
        self.books, self.calls, self.failure = books, [], None

    def open_by_key(self, key):
        return gspread.Spreadsheet(self, {"id": key})

    def request(self, method, url, params=None, **_):
        book, _, rest = url.split("/spreadsheets/")[1].partition("/")
        self.calls.append((book, rest or "descripción"))
        if self.failure:
            raise self.failure
        tabs = self.books[book]
        if not rest:
            return Reply({"properties": {"title": book}, "sheets": [
                {"properties": {"title": title, "sheetId": number, "index": 0,
                                "gridProperties": {"rowCount": 9, "columnCount": 9}}}
                for title, (number, _) in tabs.items()]})
        if rest == "values:batchGet":
            return Reply({"valueRanges": [self.values(tabs, name) for name in params["ranges"]]})
        return Reply(self.values(tabs, requests.utils.unquote(rest).removeprefix("values/")))

    @staticmethod
    def values(tabs, name):
        title = name.split("!")[0].strip("'")
        if title not in tabs:
            raise gspread.exceptions.APIError(Refusal({"error": {
                "code": 400, "message": f"Unable to parse range: {title}", "status": "INVALID_ARGUMENT"}}))
        # Como Google: una pestaña vacía viene sin "values" y los renglones, sin sus celdas vacías del final.
        rows = {"values": tabs[title][1]} if tabs[title][1] else {}
        return {"range": f"'{title}'!A1:Z9", "majorDimension": "ROWS", **rows}


@pytest.fixture
def google(monkeypatch):
    fake = Google(
        lab={lab.SHEET_ESTATUS: (1, [["a"]]), lab.SHEET_TIEMPOS: (2, []), lab.SHEET_PROCESOS: (3, []),
             lab.SHEET_USER_PREFERENCES: (4, [lab.USER_PREFERENCE_HEADERS, ["Jime", '["STATUS"]', "x"]]),
             lab.SHEET_FORMS_NOTICES: (5, [lab.FORMS_NOTICE_HEADERS])},
        ali={title: (number, []) for number, title in enumerate([*align.ORDER_TIME_SHEETS, align.SHEET_PROCESSES])},
        f1={"Respuestas de formulario 1": (1, [["Marca temporal"], ["1/1/2026 10:00:00"]])},
        f2={"Respuestas de formulario 1": (1, [["Marca temporal"], ["1/1/2026 10:00:00"]])})
    secrets = {"gsheets": {"sheet_id": "lab", "alineadores_sheet_id": "ali"}}
    for module in (lab, align):
        monkeypatch.setattr(module.st, "secrets", secrets)
        monkeypatch.setattr(module, "_get_gs_client", lambda **_: fake)
        monkeypatch.setitem(access.forget_tabs, module.__name__, module.forget_worksheets)
    monkeypatch.setattr(access, "_extras_resume_at", 0.0, raising=False)
    monkeypatch.setattr(access.time, "sleep", lambda _: None)
    clear()
    yield fake
    clear()


def clear():
    lab.st.cache_resource.clear()
    lab.st.cache_data.clear()


def test_each_workbook_is_described_once_for_all_its_tabs(google):
    for title in (lab.SHEET_ESTATUS, lab.SHEET_TIEMPOS, lab.SHEET_PROCESOS):
        assert lab.get_worksheet(title).title == title
    assert lab.get_spreadsheet_by_id("lab") is lab.get_spreadsheet()
    for title in (*align.ORDER_TIME_SHEETS, align.SHEET_PROCESSES):
        assert align.get_worksheet(title).title == title
    assert google.calls == [("lab", "descripción"), ("ali", "descripción")]


def test_a_tab_created_after_opening_is_found_and_a_missing_one_is_reported(google):
    lab.get_worksheet(lab.SHEET_ESTATUS)
    google.books["lab"]["NUEVA"] = (9, [])
    assert lab.get_worksheet("NUEVA").id == 9
    with pytest.raises(gspread.WorksheetNotFound):
        lab.get_worksheet("NO EXISTE")


@pytest.mark.parametrize("module,sheet,book", [
    (lab, lab.SHEET_ESTATUS, "lab"), (align, align.SHEET_ORDERS, "ali")])
def test_a_replaced_tab_is_opened_again_when_asked(google, monkeypatch, module, sheet, book):
    """Alguien guarda la pestaña como respaldo y deja una copia con el mismo nombre."""
    now = [1000.0]
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    old = module.get_worksheet(sheet)
    google.books[book]["RESPALDO"] = google.books[book].pop(sheet)
    google.books[book][sheet] = (77, [])
    now[0] += 600
    assert module.get_worksheet(sheet) is old
    module.get_worksheet.clear()  # Lo que hace "Actualizar datos".
    assert module.get_worksheet(sheet).id == 77


@pytest.mark.parametrize("message", ["Invalid requests[0].repeatCell: No grid with id: 1", "Unable to parse range: X"])
def test_when_google_says_the_tab_is_gone_the_next_try_opens_the_new_one(google, monkeypatch, message):
    now = [1000.0]
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    lab.get_worksheet(lab.SHEET_ESTATUS), align.get_worksheet(align.SHEET_ORDERS)
    google.books["lab"][lab.SHEET_ESTATUS] = google.books["ali"][align.SHEET_ORDERS] = (77, [])
    now[0] += 600

    def color():
        raise gspread.exceptions.APIError(Refusal({"error": {"code": 400, "message": message, "status": "X"}}))
    with pytest.raises(gspread.exceptions.APIError):
        access.run_gsheets_request(color)
    assert lab.get_worksheet(lab.SHEET_ESTATUS).id == align.get_worksheet(align.SHEET_ORDERS).id == 77


def test_renamed_tab_is_named_in_the_message_instead_of_an_internal_error(google, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    lab.read_sheet_values(lab.SHEET_ESTATUS)
    google.books["lab"]["ESTATUS 2"] = google.books["lab"].pop(lab.SHEET_ESTATUS)
    lab.clear_sheet_data_cache()
    now[0] += 600
    with pytest.raises(gspread.exceptions.APIError):
        lab.read_sheet_values(lab.SHEET_ESTATUS)
    with pytest.raises(gspread.WorksheetNotFound) as missing:
        lab.read_sheet_values(lab.SHEET_ESTATUS)
    assert "«ESTATUS APARATOS»" in access.google_error_text(missing.value)


@pytest.mark.parametrize("once_open", [True, False])
@pytest.mark.parametrize("module, book, log", [
    (lab, "lab", lab.SHEET_TIEMPOS), *((align, "ali", log) for log in align.ORDER_TIME_SHEETS.values())])
def test_missing_time_log_is_named_and_never_replaced_by_an_empty_one(google, monkeypatch, module, book, log, once_open):
    """La renombraron con la app abierta, o ya no estaba cuando arrancó."""
    now = [1000.0]
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    created = []
    monkeypatch.setattr(access.Workbook, "add_worksheet", lambda self, title, **_: created.append(title))
    google.books[book].setdefault(log, (8, []))
    if once_open:
        module.get_worksheet(log)
    google.books[book]["RESPALDO"] = google.books[book].pop(log)
    module.get_worksheet.clear()
    now[0] += 600
    with pytest.raises(gspread.WorksheetNotFound) as missing:
        module.get_worksheet(log)
    assert f"«{log}»" in access.google_error_text(missing.value) and not created


def test_column_order_is_read_once_for_everybody_and_again_after_saving(google, monkeypatch):
    columns = ["STATUS", "APARATO"]
    reads = lambda: sum(call[1].startswith("values/") for call in google.calls)
    assert lab.read_user_column_order("Jime", columns) == columns
    assert lab.read_user_column_order("Lesly", columns) == []
    assert reads() == 1

    sheet = google.books["lab"][lab.SHEET_USER_PREFERENCES][1]
    monkeypatch.setattr(gspread.Spreadsheet, "values_update", lambda _, __, params, body:
                        sheet[1].__setitem__(slice(1, None), body["values"][0][1:]))
    assert lab.save_user_column_order("Jime", ["APARATO", "STATUS"], columns)[0]
    assert lab.read_user_column_order("Jime", columns) == ["APARATO", "STATUS"]


def test_without_a_preferences_tab_nobody_repeats_the_search(google):
    del google.books["lab"][lab.SHEET_USER_PREFERENCES]
    assert lab.read_user_column_order("Jime", ["STATUS"]) == []
    before = len(google.calls)
    assert lab.read_user_column_order("Lesly", ["STATUS"]) == []
    assert len(google.calls) == before


@pytest.mark.parametrize("module", [lab, align])
def test_forms_tab_finds_its_responses_sheet_only_once(google, module):
    for _ in range(2):
        assert len(module.read_forms_responses_df("f1", "Respuestas de formulario 1")) == 1
        module.read_forms_responses_df.clear()
    assert [kind for _, kind in google.calls].count("descripción") == 1


def board_sheets(google):
    tabs = google.books["ali"]
    headers = [align.ID_COLUMN, align.STATUS_COLUMN, align.PRODUCT_COLUMN, "NOMBRE PACIENTE", "TIPO"]
    for number, (orders, times) in enumerate(align.ORDER_TIME_SHEETS.items()):
        tabs[orders] = (number, [["título"], headers, [f"00{number}", "EN PLANEACIÓN", "Graphy", "Ana"]])
        tabs[times] = (number + 10, [align.TIMES_HEADERS, ["1", f"{number}", "Graphy"]])
    return tabs


def test_the_board_reads_all_its_tabs_at_once_with_the_same_result(google, monkeypatch):
    shown = []
    monkeypatch.setattr(align, "build_board_table", lambda sources, *_, **__: shown.append(sources))
    monkeypatch.setattr(align, "board_week_activity", lambda *_, **__: {})
    monkeypatch.setattr(align, "board_view_model", lambda *_, **__: None)
    board_sheets(google)
    for source_filter, tabs in ((align.BOARD_ALL_SOURCES, 7), ("Polanco", 3)):
        clear()
        one_by_one = align.read_board_sources(source_filter)
        assert len(one_by_one) == (tabs - 1) / 2
        clear()
        google.calls.clear()
        align.load_board_model(source_filter, screen=True)
        assert google.calls == [("ali", "descripción"), ("ali", "values:batchGet")]
        for (label, *frames), (same_label, *same_frames) in zip(one_by_one, shown.pop(), strict=True):
            assert label == same_label
            for frame, same in zip(frames, same_frames, strict=True):
                align.pd.testing.assert_frame_equal(frame, same)
        # Lo leído sirve a las otras vistas y al revés: nada se pide dos veces.
        assert align.read_order_values(align.SHEET_POLANCO)[2][0] == "001"
        align.load_board_model(source_filter, screen=True)
        assert len(google.calls) == 2


def test_the_board_skips_a_tab_that_does_not_exist(google):
    del board_sheets(google)[align.SHEET_AERIS]
    with align.read_tabs_together([align.SHEET_PROCESSES, *align.ORDER_TIME_SHEETS, *align.ORDER_TIME_SHEETS.values()]):
        assert [label for label, _, _ in align.read_board_sources(align.BOARD_ALL_SOURCES)] == ["Alineadores", "Polanco"]
    assert [kind for _, kind in google.calls].count("values:batchGet") == 1


def after_a_minute(now):
    for cache in (align.read_order_values, align.read_times_values):
        cache.clear()
    now[0] += 600


@pytest.mark.parametrize("once_open", [True, False])
@pytest.mark.parametrize("gone, shown", [([align.SHEET_AERIS_TIMES], ["Alineadores", "Polanco"]),
                                         ([align.SHEET_TIMES, align.SHEET_POLANCO_TIMES], ["AERIS"])])
def test_the_board_names_a_missing_time_log_and_keeps_showing_the_other_sheets(
        google, monkeypatch, gone, shown, once_open):
    """La borraron con el tablero abierto, o ya no estaba cuando arrancó."""
    now = [1000.0]
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    read = lambda: align.load_board_model(align.BOARD_ALL_SOURCES, screen=True)
    tabs = board_sheets(google)
    if once_open:
        assert read()["total"] == 3 and not read()["stale"]
        align.read_order_values.clear(), align.read_times_values.clear()
    for log in gone:
        del tabs[log]
    for _ in range(3):
        model = read()
        assert model["sources"] == [(label, 1) for label in shown] and model["total"] == len(shown)
        assert all(f"«{log}»" in model["stale"] for log in gone)
        after_a_minute(now)
    for log in align.ORDER_TIME_SHEETS.values():
        tabs.pop(log, None)
    with pytest.raises(gspread.WorksheetNotFound) as missing:  # Sin ninguna no hay nada que mostrar.
        read()
    assert f"«{align.SHEET_TIMES}»" in access.google_error_text(missing.value)


def test_the_board_never_counts_zero_for_a_renamed_tab(google, monkeypatch):
    now, renamed = [1000.0], align.SHEET_POLANCO
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    read = lambda: align.load_board_model(align.BOARD_ALL_SOURCES, screen=True)
    tabs = board_sheets(google)
    read()
    tabs["RENOMBRADA"] = tabs.pop(renamed)
    for _ in range(3):  # El primer ciclo descubre el cambio; los siguientes ya no la encuentran.
        after_a_minute(now)
        with pytest.raises((gspread.exceptions.APIError, access.TabMissing)) as failure:
            read()
    assert f"«{renamed}»" in access.google_error_text(failure.value)


def test_the_search_names_a_renamed_tab_and_still_finds_the_other_cases(google, monkeypatch):
    now, searches, notices = [1000.0], [], []
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(align.case_search, "render", lambda *_, load_cases, **__: searches.append(load_cases))
    monkeypatch.setattr(align.st, "warning", notices.append)
    align.render_case_search("Jime")
    tabs = board_sheets(google)
    assert len(searches[0]()) == 3 and not notices
    tabs["RENOMBRADA"] = tabs.pop(align.SHEET_POLANCO)
    after_a_minute(now)
    with pytest.raises(gspread.exceptions.APIError):
        searches[0]()
    after_a_minute(now)
    assert len(searches[0]()) == 2 and f"«{align.SHEET_POLANCO}»" in notices[0]


# --- La campana de Forms es un extra: nunca detiene a nadie ---

def test_bell_client_waits_little_and_never_repeats(monkeypatch):
    clear()
    monkeypatch.setattr(lab.st, "secrets", {"gsheets": {"google_credentials": "{}"}})
    monkeypatch.setattr(lab.Credentials, "from_service_account_info", lambda *_, **__: None)
    monkeypatch.setattr(gspread, "authorize", lambda _: gspread.Client(None, requests.Session()))
    bell, normal = lab._get_gs_client(for_notices=True), lab._get_gs_client()
    retries = lambda client: client.session.get_adapter(access.SHEETS_HOST).max_retries.total
    assert (bell.timeout, retries(bell)) == ((5, 10), 0)
    assert (normal.timeout, retries(normal)) == (access.REQUEST_TIMEOUT, 2)
    clear()


@pytest.mark.parametrize("failure", [requests.exceptions.ReadTimeout(), requests.exceptions.ConnectionError()])
def test_bell_stops_at_the_first_silence_and_everybody_waits_for_the_next_cycle(google, monkeypatch, failure):
    import forms_notices
    now = [1000.0]
    monkeypatch.setattr(access.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(forms_notices.st, "session_state", {})
    sources = [{"key": key, "read": lambda key=key: lab.read_forms_notice_responses(key, "Respuestas de formulario 1")}
               for key in ("f1", "f2")]
    assert set(forms_notices._read_frames(sources)) == {"f1", "f2"}
    lab.read_forms_notice_responses.clear()
    google.calls.clear()
    google.failure = failure
    # Conserva lo último que leyó y sólo una petición esperó respuesta.
    assert set(forms_notices._read_frames(sources)) == {"f1", "f2"}
    assert len(google.calls) == 1
    # Otra persona, en el mismo minuto, ya no espera.
    with pytest.raises(access.ExtraPaused):
        lab.read_forms_notice_rows()
    assert len(google.calls) == 1
    # Los pedidos no dependen de la pausa de la campana.
    google.failure = None
    assert lab.read_sheet_values(lab.SHEET_ESTATUS) == [["a"]]
    now[0] += 60
    lab.read_forms_notice_rows()
    assert lab.read_forms_notice_responses("f2", "Respuestas de formulario 1").shape == (1, 1)


def test_a_refused_form_does_not_silence_the_others(google):
    """Un 400/403/5xx se contesta enseguida: no hace esperar a nadie."""
    with pytest.raises(gspread.exceptions.APIError):
        lab.extra_request(lambda: google.request("get", "https://x/spreadsheets/lab/values/NO"))
    assert len(lab.read_forms_notice_responses("f1", "Respuestas de formulario 1")) == 1
