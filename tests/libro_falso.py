"""Libro de Sheets en memoria para pruebas: el gspread real encima, sin red ni datos reales."""
import re
import threading
from datetime import date

import gspread
import requests
from gspread.utils import a1_to_rowcol


class Reply:
    def __init__(self, status):
        self.status_code = status
        self.text = f"error {status}"

    def json(self):
        return {"error": {"code": self.status_code, "message": self.text, "status": "X"}}


def api_error(status):
    return gspread.exceptions.APIError(Reply(status))


LOST = requests.exceptions.ConnectionError("Connection aborted")


def typed(value):
    """Lo que Sheets entiende al teclear ``value`` (USER_ENTERED)."""
    if not isinstance(value, str):
        return value
    if value.startswith("'"):
        return value[1:]
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return date.fromisoformat(value)
    if re.fullmatch(r"-?\d+(\.\d+)?", value):
        return float(value)
    if re.fullmatch(r"\d{1,2}\s*-\s*\d{1,2}", value):
        day, month = map(int, value.split("-"))
        return date(2026, month, day)
    return "#ERROR!" if value[:1] in {"=", "+", "-"} else value


def shown(value):
    if isinstance(value, date):
        return f"{value:%d/%m/%Y}"
    return f"{value:g}" if isinstance(value, float) else str(value)


class WatchedLock:
    """El candado de todos, que también hace de reloj: anota cuánto se esperó cada vez que alguien lo tuvo."""

    def __init__(self):
        self.lock, self.held, self.total = threading.RLock(), [], 0

    def __enter__(self):
        self.lock.acquire()
        self.held.append(0)

    def __exit__(self, *_):
        self.lock.release()

    def sleep(self, seconds):
        self.total += seconds
        if self.lock._is_owned():
            self.held[-1] += seconds

    def monotonic(self):
        return self.total


class Book:
    """Aplica cada petición por número de renglón, como Google, y las cuenta."""
    client = None

    def __init__(self, tabs):
        self.tabs = {name: [list(row) for row in rows] for name, rows in tabs.items()}
        self.formulas = {}  # {(pestaña, renglón, columna): fórmula}
        self.calls = []
        self.rules = []

    def worksheet(self, name):
        if name not in self.tabs:
            raise gspread.exceptions.WorksheetNotFound(name)
        return gspread.Worksheet(self, {"title": name, "sheetId": list(self.tabs).index(name), "index": 0,
                                        "gridProperties": {"rowCount": 999, "columnCount": 99}})

    def on(self, op, sheet, *, error=None, after=False, do=None, times=1, skip=0):
        """En las siguientes ``times`` peticiones: ``do`` cambia la hoja y ``error`` falla (antes o tras aplicar)."""
        self.rules.append(dict(op=op, sheet=sheet, error=error, after=after, do=do, times=times, skip=skip))

    def count(self, *ops):
        return sum(op in ops for op, _ in self.calls)

    def column(self, sheet, column, key):
        """Valor guardado de ``column`` en el pedido ``key`` (fila 2 de encabezados; bitácora, fila 1)."""
        header = 0 if self.tabs[sheet][0] and self.tabs[sheet][0][0] else 1
        headers = self.tabs[sheet][header]
        row, = [row for row in self.tabs[sheet][header + 1:] if row and str(row[headers.index("No. Orden")]) == key]
        return row[headers.index(column)] if headers.index(column) < len(row) else ""

    def _request(self, op, sheet, apply):
        self.calls.append((op, sheet))
        failure = None
        for rule in self.rules:
            if (rule["op"], rule["sheet"]) != (op, sheet) or not rule["times"]:
                continue
            if rule["skip"]:
                rule["skip"] -= 1
                continue
            rule["times"] -= 1
            if rule["do"]:
                rule["do"](self.tabs[sheet])
            if rule["error"] and not rule["after"]:
                raise rule["error"]
            failure = rule["error"]
            break
        result = apply()
        if failure:
            raise failure
        return result

    def _place(self, range_name):
        sheet, _, cells = range_name.partition("!")
        return sheet.strip("'"), cells

    def _put(self, sheet, row, column, values):
        rows = self.tabs[sheet]
        while len(rows) < row:
            rows.append([])
        line = rows[row - 1]
        for position, value in enumerate(values, start=column):
            line.extend([""] * (position - len(line)))
            if value is not None:
                line[position - 1] = value

    def values_get(self, range, params=None):
        sheet, cells = self._place(range)
        reply = {"range": range, "majorDimension": "ROWS"}

        def read():
            rows = self.tabs[sheet]
            if not cells:
                return {**reply, "values": [[shown(value) for value in row] for row in rows]}
            number = int(re.search(r"\d+", cells)[0])
            row = [shown(value) for value in rows[number - 1]] if number <= len(rows) else []
            if (params or {}).get("valueRenderOption") == "FORMULA":
                row = [self.formulas.get((sheet, number, position), value) for position, value in enumerate(row, 1)]
            return {**reply, "values": [row] if row else []}
        return self._request("read", sheet, read)

    def values_update(self, range, params=None, body=None):
        sheet, cells = self._place(range)
        top, left = a1_to_rowcol(cells.split(":")[0])

        def write():
            convert = typed if params["valueInputOption"] == "USER_ENTERED" else lambda value: value
            width = max(map(len, body["values"]))
            for number, values in enumerate(body["values"], start=top):
                self._put(sheet, number, left, [None if value is None else convert(value) for value in values])
            after = [[shown(value) for value in self.tabs[sheet][number - 1][left - 1:left - 1 + width]]
                     for number, _ in enumerate(body["values"], start=top)]
            return {"updatedData": {"values": after}}
        return self._request("write", sheet, write)

    def values_append(self, range, params, body):
        sheet, _ = self._place(range)
        return self._request("append", sheet, lambda: self.tabs[sheet].extend(map(list, body["values"])) or {})

    def batch_update(self, body):
        request, = {next(iter(item)) for item in body["requests"]}
        first = body["requests"][0][request]
        number = first.get("sheetId", first.get("range", {}).get("sheetId", first.get("properties", {}).get("sheetId")))
        sheet = list(self.tabs)[number]

        def apply():
            for item in body["requests"]:
                if request == "appendCells":
                    for row in item[request]["rows"]:
                        self.tabs[sheet].append([cell["userEnteredValue"]["stringValue"] for cell in row["values"]])
            return {}
        return self._request({"appendCells": "append", "repeatCell": "color"}.get(request, "resize"), sheet, apply)
