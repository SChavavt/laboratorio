"""Un guardado empezado termina aunque la persona recargue, cierre, cambie de vista o Google pida esperar."""

import contextvars
import copy
import functools
import threading
import time

import streamlit as st
from streamlit.runtime.scriptrunner import add_script_run_ctx, get_script_run_ctx

from google_access import is_google_sheets_rate_limit_error


# Segundos de espera entre intentos. Google cuenta por minuto: hay que pasar de uno.
QUOTA_WAITS = (15, 20, 20, 20)
_worker = threading.local()
# Lo que se escribe mientras se guarda se pierde al reconstruir la página: se bloquea hasta que termine.
SAVING_VEIL = """<style>
[data-testid="stMainBlockContainer"], [data-testid="stSidebarUserContent"] {pointer-events: none; cursor: progress;}
</style><div role="status">⏳ Guardando… Espera a que termine para seguir editando.</div>"""


# Guardados en curso de todas las sesiones: {hilo: (persona, sesión)}.
_running: dict[threading.Thread, tuple[str, str]] = {}


def wait_previous_save(user):
    """Espera el guardado que quedó en curso al recargar, cambiar de vista o perder la señal.

    Leer la hoja antes mostraría etapas viejas y el siguiente guardado culparía a
    otra persona. Una página recién abierta no sabe cuál era la suya: espera a
    los de esa persona. Después sólo cuentan los de su propia sesión.
    """
    just_opened = "previous_save_checked" not in st.session_state
    st.session_state["previous_save_checked"] = True
    session = getattr(get_script_run_ctx(suppress_warning=True), "session_id", "")
    running = [thread for thread, (who, where) in list(_running.items())
               if who == user and (just_opened or where == session)]
    if running:
        with st.spinner("Terminando de guardar lo anterior…"):
            for thread in running:
                thread.join(sum(QUOTA_WAITS) + 15)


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
            finally:
                _running.pop(thread, None)

        thread = threading.Thread(target=work, name="guardado")
        add_script_run_ctx(thread, page)
        veil = st.empty()
        veil.markdown(SAVING_VEIL, unsafe_allow_html=True)
        _running[thread] = (st.session_state.get("authenticated_user", ""), getattr(page, "session_id", ""))
        thread.start()
        thread.join()
        veil.empty()
        if "error" in outcome:
            raise outcome["error"]
        return outcome["value"]
    return run


def one_press(key, changes, save):
    """Guarda ``changes`` una sola vez aunque se pulse de nuevo antes de terminar.

    Si se cambia de vista o regresa la señal a medio guardado, Streamlit dibuja
    otra página con los datos de antes y el mismo botón. Ese segundo clic espera
    y recibe el resultado del primero, en vez de decir que otra persona cambió
    el pedido. Se llama dentro de ``uninterrupted``.
    """
    lock = st.session_state.setdefault(f"{key}_saving", threading.Lock())
    pressed_again = not lock.acquire(blocking=False)
    if pressed_again:
        lock.acquire()
    try:
        saved_changes, result = st.session_state.get(f"{key}_last_save", (None, None))
        if pressed_again and saved_changes == changes:
            return result
        changes = copy.deepcopy(changes)  # Guardar puede ajustar los valores.
        result = save()
        st.session_state[f"{key}_last_save"] = (changes, result)
        return result
    finally:
        lock.release()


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
