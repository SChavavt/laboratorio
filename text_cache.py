"""Normalización de texto con memoria: el módulo se importa una vez y sobrevive a los reruns."""
import unicodedata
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
