"""Cada prueba deja los módulos de la app como los encontró."""
import sys

import pytest

APP_MODULES = ("lab_pg", "alineadores_pg", "guias_pg", "case_invoices", "case_search", "forms_notices", "order_detail")


@pytest.fixture(autouse=True)
def restore_app_modules():
    """Las páginas de prueba reemplazan funciones (``app.read_sheet_df = …``) sin devolverlas."""
    before = {name: dict(vars(sys.modules[name])) for name in APP_MODULES if name in sys.modules}
    yield
    for name, original in before.items():
        module = vars(sys.modules[name])
        for attribute, value in original.items():
            if module.get(attribute) is not value:
                module[attribute] = value
