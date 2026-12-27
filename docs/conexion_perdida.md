# App congelada tras mucho tiempo abierta

Si una app se deja abierta mucho rato (computadora suspendida, celular con la app en segundo plano, cambio de red), la conexión en vivo con el servidor de Streamlit puede morir sin que el navegador se entere. Streamlit sigue creyendo que está conectado: los botones, incluido "Recargar" de la propia app, no hacen nada hasta recargar la página desde el navegador.

`install_connection_watchdog()` (en `connection_watchdog.py`) se llama justo después de `set_page_config` en cada app y agrega un vigilante a la página:

- Si un clic no recibe respuesta en 3 s, o la pantalla lleva 1 min sin noticias del servidor, manda un latido (`app_heartbeat`). El servidor lo contesta al instante aunque el script esté ocupado, así que un script lento no dispara avisos.
- Si el latido no regresa en 6 s, la conexión está muerta: el vigilante hace que Streamlit se reconecte y muestra "🔄 Reconectando…". Si la sesión sigue viva, lo escrito en pantalla se conserva. Al reconectar avisa "✅ Conexión restablecida" y pide volver a presionar el botón que no respondió (ese clic se pierde, nunca se repite solo).
- Si en 15 s no logra reconectar, o Streamlit lleva 20 s sin conexión, muestra "⚠️ La app perdió la conexión" con el botón "🔄 Recargar página". Sin internet, el aviso lo dice. Si la conexión vuelve sola, el aviso se quita.
- Al volver a la pestaña o al regresar la red se revisa la conexión de inmediato.

## Cuando la página vuelve con otra sesión

Si el servidor se reinició o pasaron más de unos dos minutos sin conexión, Streamlit abre una sesión nueva. Lo editado en la tabla regresa y cuenta como cambio pendiente, también si antes se había guardado algo en esa página. Si mientras tanto otra persona cambió esa misma celda, o el pedido ya no está en la tabla (se movió, ya se había guardado o su hoja no cargó), la app no lo guarda encima: debajo de la tabla dice qué se había capturado y qué dice ahora la hoja; lo demás sí se puede guardar.

Lo editado vive en la página (`window.labTables`, ver `TABLE_MEMORY` en `grid_interactions.py`). Se olvida al guardar o descartar, aunque la tabla quede vacía y no se vuelva a dibujar, y cuando alguien entra con contraseña.

Lo escrito en una ficha sólo regresa en Aparatos y en Seguimiento General, y no si alguien cambió ese pedido o si en esa página ya se había guardado algo o pulsado Actualizar datos; en Seguimiento, Polanco y AERIS no regresa. Lo de los formularios también puede perderse. Al recargar la página, o al entrar otra vez con contraseña, no se recupera nada. Por eso `render_new_session_notice()` (en `lab_pg.py`) recuerda en la página la clave de su sesión y, si cambia, muestra abajo "La app se reinició o estuvo varios minutos sin conexión…" hasta pulsar **Entendido**. No sale al recargar la página ni en el modo pantalla del Tablero.

Como recargar no recupera nada, el navegador pregunta antes de recargar (F5) o cerrar la página, con su propio texto, y sólo si algo se perdería: celdas editadas, fichas con cambios, o algo escrito en Nuevo pedido, Nueva orden o Solicitar guía (ahí cuenta también lo que llenó la app desde un texto, un archivo o un cliente anterior), en los archivos de planeación y diseño o en el comentario de Vero, o un link o archivo de comprobante sin guardar. En el pago no cuentan el estado elegido en la lista ni la casilla. No pregunta por lo que la tabla aún recuerda si la app ya vio que no falta guardarlo: quedó en la hoja justo antes de un reinicio, o el folio está repetido. También pregunta con el botón "🔄 Recargar página": si se cancela, lo editado sigue ahí por si la conexión vuelve sola. Lo decide `ASK_BEFORE_LEAVING` (en `grid_interactions.py`); en la consola del navegador, `labUnsaved()` dice qué contestaría. En iPhone y iPad el navegador no hace esta pregunta.

## El vigilante

El vigilante se instala una sola vez por página, no dibuja nada mientras todo está bien y su iframe no deja hueco. En la consola del navegador, `__tdConnWatchdog.status()` muestra su estado.

`connection_watchdog.py` y su prueba son iguales en app-ventas-td, app_almacen_TD y laboratorio; un cambio va en las tres. Las pruebas confirman que el latido coincide con el protobuf de la versión de Streamlit instalada y que el frontend sigue exponiendo `data-test-connection-state`; si fallan al actualizar Streamlit, revisar el vigilante antes de publicar.
