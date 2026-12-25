"""Aviso único cuando una vista no se puede cargar."""

import logging

import streamlit as st

from google_access import google_error_kind, google_error_text


def show_load_error(exc: Exception, view: str, *, source: str = "") -> None:
    """Dice con palabras sencillas qué pasó y deja reintentar sin recargar la página.

    El detalle técnico va al registro del servidor. Úsese dentro de cada
    fragmento: el botón vuelve a correr sólo la parte que falló.
    """
    logging.getLogger("laboratorio").error("No se pudo cargar %s", view, exc_info=exc)
    if source and google_error_kind(exc) == "access":
        st.error(f"La cuenta de servicio no tiene acceso a {source}. "
                 "Comparte ese archivo con el client_email de google_credentials.")
    else:
        st.error(f"No se pudo cargar {view}. " + (
            google_error_text(exc)
            or f"Pulsa Reintentar; si se repite, avisa a quien da soporte ({type(exc).__name__})."))
    st.button("🔄 Reintentar", key=f"retry_load_{view}")
