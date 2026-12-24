"""Un guardado empezado termina aunque la persona recargue, cierre, cambie de vista o Google pida esperar."""

import contextvars
import functools
import threading
import time

import streamlit as st
from streamlit.runtime.scriptrunner import add_script_run_ctx, get_script_run_ctx

from google_access import is_google_sheets_rate_limit_error


# Segundos de espera entre intentos. Google cuenta por minuto: hay que pasar de uno.
QUOTA_WAITS = (15, 20, 20, 20)
_worker = threading.local()


def uninterrupted(function):
    """Corre el guardado completo en un hilo que Streamlit no puede detener.

    Streamlit corta el hilo de la página en cualquier acceso a la sesión cuando
    se recarga, se pierde la señal o se cambia de vista; entre la etapa y su
    reloj, eso dejaba el pedido a medias. La página espera a que termine.

    Va por FUERA de ``serialized_order_write``: su candado pertenece al hilo que
    lo toma. Un guardado dentro de otro sigue en el mismo hilo.
    """
    @functools.wraps(function)
    def run(*args, **kwargs):
        page = get_script_run_ctx(suppress_warning=True)
        if page is None or getattr(_worker, "saving", False):
            return function(*args, **kwargs)
        outcome = {}
        context = contextvars.copy_context()

        def work():
            _worker.saving = True
            try:
                outcome["value"] = context.run(function, *args, **kwargs)
            except BaseException as exc:
                outcome["error"] = exc

        thread = threading.Thread(target=work, name="guardado")
        add_script_run_ctx(thread, page)
        thread.start()
        thread.join()
        if "error" in outcome:
            raise outcome["error"]
        return outcome["value"]
    return run


def wait_out_quota(attempt):
    """Repite un paso de un guardado mientras Google sólo pida esperar por su límite por minuto.

    ``attempt`` avisa con un 429 o con un resultado con ``quota``, y sólo si no
    escribió nada; cada intento vuelve a leer y a comprobar el pedido. Se llama
    SIN el candado de todos: puede esperar más de un minuto.
    """
    notice, started = None, time.monotonic()
    try:
        for seconds in (*QUOTA_WAITS, None):
            # Un intento que ya esperó por su cuenta también gasta paciencia.
            last = seconds is None or time.monotonic() - started > sum(QUOTA_WAITS)
            try:
                result = attempt()
                if last or not (isinstance(result, dict) and result.get("quota")):
                    return result
            except Exception as exc:
                if last or not is_google_sheets_rate_limit_error(exc):
                    raise
            notice = notice or st.empty()
            notice.info("⏳ Google pidió esperar un momento; el guardado continúa solo.")
            time.sleep(seconds)
    finally:
        if notice:
            notice.empty()
