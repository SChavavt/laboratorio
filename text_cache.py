"""Normalización de texto con memoria: el módulo se importa una vez y sobrevive a los reruns."""
import unicodedata
from datetime import date, timedelta
from functools import lru_cache


@lru_cache(maxsize=50_000)
def normalize_key(text: str) -> str:
    normalized = unicodedata.normalize("NFKD", text.strip())
    return "".join(char for char in normalized if not unicodedata.combining(char)).upper()


def clean_column(column, clean_cell):
    """Igual que ``column.map(clean_cell)``, sin llamar una vez por celda si ya es texto limpio."""
    values = column.tolist()
    if set(map(type, values)) == {str} and "nan" not in "\n".join(values).lower():
        return column
    return column.map(clean_cell)


def date_without_year(day, month, today):
    """La fecha de un texto sin año («29 diciembre»): la de este año, o la del pasado si faltan más de 60 días.

    Son días de algo que ya pasó o está por pasar (recepción, pago, envío): en
    enero, «29 diciembre» fue hace unos días.
    """
    this_year = date(today.year, month, day)
    return this_year.replace(year=today.year - 1) if this_year > today + timedelta(days=60) else this_year
