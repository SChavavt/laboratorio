"""Una falla de Google se explica con palabras y deja reintentar en la misma pantalla."""
from streamlit.testing.v1 import AppTest


def broken_page():
    import requests
    import streamlit as st
    from page_errors import show_load_error

    @st.fragment
    def table():
        try:
            st.session_state["intentos"] = st.session_state.get("intentos", 0) + 1
            if st.session_state["intentos"] == 1:
                raise requests.exceptions.ReadTimeout("HTTPSConnectionPool(host='sheets.googleapis.com')")
            st.write("tabla")
        except Exception as exc:
            show_load_error(exc, "la tabla")

    table()


def test_failure_is_plain_text_and_retry_brings_the_table_back():
    app = AppTest.from_function(broken_page).run()
    assert not app.exception
    assert app.error[0].value == ("No se pudo cargar la tabla. Google Sheets no contestó. "
                                  "Espera unos segundos y vuelve a intentar.")
    app.button[0].click().run()
    assert not app.error and app.markdown[0].value == "tabla"
