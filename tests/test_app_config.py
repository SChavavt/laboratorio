"""La configuración que viaja con la app: Streamlit la reconoce y la aplica."""
import tomllib
from pathlib import Path

from streamlit import config

ROOT = Path(__file__).resolve().parents[1]


def test_tables_travel_compressed_and_every_option_exists():
    options = tomllib.loads((ROOT / ".streamlit" / "config.toml").read_text(encoding="utf-8"))
    for section, values in options.items():
        for name in values:
            config.get_option(f"{section}.{name}")  # un nombre mal escrito falla aquí
    assert options["server"]["enableWebsocketCompression"] is True
