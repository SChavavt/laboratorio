"""El guardado termina completo aunque Streamlit detenga la página."""
import threading

import pytest
from streamlit.testing.v1 import AppTest

from save_guard import one_press, uninterrupted


def test_without_a_page_it_is_the_same_call():
    assert uninterrupted(lambda value: (value, threading.current_thread()))(3) == (3, threading.current_thread())


def interrupted_app():
    import streamlit as st
    from save_guard import uninterrupted
    from streamlit.runtime.scriptrunner_utils.script_requests import RerunData
    from streamlit.runtime.scriptrunner import get_script_run_ctx

    log = st.session_state.setdefault("log", [])

    def save():
        log.append("etapa")
        # La persona pulsa otra cosa a la mitad: Streamlit pide volver a correr.
        get_script_run_ctx().script_requests.request_rerun(RerunData())
        st.session_state["paso"] = 1  # Aquí se cortaba el hilo de la página.
        log.append("reloj")

    if not log:
        (uninterrupted(save) if st.session_state["protegido"] else save)()


@pytest.mark.parametrize("guarded, expected", [(False, ["etapa"]), (True, ["etapa", "reloj"])])
def test_a_started_save_is_never_left_half_way(guarded, expected):
    app = AppTest.from_function(interrupted_app)
    app.session_state["protegido"] = guarded
    app.run()
    assert not app.exception
    assert app.session_state["log"] == expected


def test_errors_and_nested_saves_reach_the_caller():
    def script():
        import streamlit as st
        from order_activity import serialized_order_write
        from save_guard import uninterrupted

        @uninterrupted
        @serialized_order_write
        def inner():
            return "hecho"

        @uninterrupted
        @serialized_order_write
        def outer():
            st.write(inner())
            raise ValueError("folio duplicado")

        try:
            outer()
        except ValueError as exc:
            st.error(str(exc))

    app = AppTest.from_function(script).run(timeout=10)
    assert app.markdown[0].value == "hecho" and app.error[0].value == "folio duplicado"


def test_a_second_press_during_the_save_gets_the_first_result(monkeypatch):
    """Otra página de la misma sesión, dibujada a medio guardado, ofrece el mismo botón."""
    monkeypatch.setattr("save_guard.st.session_state", {})
    started, finish, saves, results = threading.Event(), threading.Event(), [], []

    def save():
        saves.append(1)
        started.set()
        finish.wait(5)
        return ["001"], []

    def press(changes):
        results.append(one_press("tabla", changes, save))

    presses = [threading.Thread(target=press, args=([("001", {"STATUS": "ENVIADO"})],)) for _ in range(2)]
    presses[0].start()
    assert started.wait(5)
    presses[1].start()
    presses[1].join(.2)
    assert presses[1].is_alive()
    finish.set()
    [thread.join(5) for thread in presses]
    assert saves == [1] and results == [(["001"], [])] * 2
    press([("001", {"STATUS": "ENVIADO"})])  # Ya terminó: es otro guardado y se vuelve a intentar.
    assert len(saves) == 2
