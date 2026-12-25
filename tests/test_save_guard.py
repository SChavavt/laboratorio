"""El guardado termina completo aunque Streamlit detenga la página."""
import json
import threading

import pytest
from streamlit.testing.v1 import AppTest

import save_guard
from grid_interactions import pressed_with_last_cell
from save_guard import one_press, uninterrupted, wait_previous_save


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


def test_the_page_is_blocked_only_while_it_saves():
    """Lo que se escribiera a medio guardado se perdería al volver a dibujar la tabla."""
    def script():
        from unittest.mock import patch
        import streamlit as st
        import save_guard

        class Place:
            def markdown(self, body, **_):
                steps.append("bloqueada" if "pointer-events: none" in body else body)

            def empty(self):
                steps.append("libre")

        def save(fails):
            steps.append("guarda")
            if fails:
                raise ValueError("folio duplicado")

        steps = []
        with patch.object(save_guard.st, "empty", Place):
            for fails in (False, True):
                try:
                    save_guard.uninterrupted(save)(fails)
                except ValueError:
                    pass
        st.write(steps)

    app = AppTest.from_function(script).run(timeout=10)
    assert not app.exception
    assert json.loads(app.json[0].value) == ["bloqueada", "guarda", "libre"] * 2
    assert not save_guard._running  # Nadie se queda esperando un guardado que ya acabó.


def test_the_last_cell_typed_on_a_phone_is_part_of_the_save(monkeypatch):
    state, reruns, now = {}, [], [100.0]
    monkeypatch.setattr("grid_interactions.st.session_state", state)
    monkeypatch.setattr("grid_interactions.st.markdown", lambda *_, **__: None)
    monkeypatch.setattr("grid_interactions.time.monotonic", lambda: now[0])
    press = lambda pressed: pressed_with_last_cell(pressed, "guardar", lambda: reruns.append(1))
    assert not press(False) and not reruns
    assert not press(True) and reruns == [1]  # Aún no guarda: la celda llega en la corrida siguiente.
    assert press(False) and not press(False)  # Y se guarda una sola vez.
    press(True)
    now[0] += 60
    assert not press(False)  # Un toque viejo que nunca llegó a guardar no guarda después.


def test_a_reloaded_page_waits_for_the_save_it_left_running(monkeypatch):
    finish, session = threading.Event(), {"id": "nueva"}
    thread = threading.Thread(target=finish.wait, args=(5,))
    thread.start()
    monkeypatch.setattr(save_guard, "_running", {thread: ("Jime", "anterior")})
    monkeypatch.setattr(save_guard, "get_script_run_ctx", lambda **_: type("Page", (), {"session_id": session["id"]}))
    waits = []

    class Join:
        def __enter__(self):
            waits.append(thread.is_alive())
            finish.set()

        def __exit__(self, *_):
            pass

    monkeypatch.setattr(save_guard.st, "spinner", lambda _: Join())
    monkeypatch.setattr(save_guard.st, "session_state", {})
    wait_previous_save("Lesly")
    assert not waits  # No espera a otra persona.
    monkeypatch.setattr(save_guard.st, "session_state", {"previous_save_checked": True})
    wait_previous_save("Jime")
    assert not waits  # Ni una página ya abierta espera a otra computadora.
    monkeypatch.setattr(save_guard.st, "session_state", {})
    wait_previous_save("Jime")
    assert waits == [True] and not thread.is_alive()
