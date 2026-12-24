"""Un guardado empezado termina aunque la persona recargue, cierre o cambie de vista."""

import contextvars
import functools
import threading

from streamlit.runtime.scriptrunner import add_script_run_ctx, get_script_run_ctx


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
