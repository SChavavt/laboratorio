# Mesa de trabajo de laboratorio

`lab_pg.py` mantiene el flujo de procesos y muestra una sola tabla operativa en
**Seguimiento**, seguida de **Buscar casos** y **Recibidos de Forms**. **Nuevo pedido**
se abre desde Seguimiento. Admin, Jime, Lesly, Vero, Juan y Paula pueden consultar Buscar casos;
Vero conserva también su pestaña **Confección y Calidad**.
Jime también atiende las etapas de planeación y diseño que antes correspondían a
Estefano; Estefano ya no aparece como usuario de acceso.
Usa las mismas credenciales de Sheets/S3 y la misma entrada de Streamlit.
Las credenciales de acceso se leen exclusivamente desde Streamlit Secrets; no
se publica ninguna contraseña ni hash en el repositorio.

## Configuración de acceso en Streamlit Cloud

Antes de desplegar esta versión, abre la app en Streamlit Cloud y entra a
**Settings → Secrets**. Conserva las secciones existentes de Google Sheets y
AWS, y configura los hashes con esta estructura:

```toml
[auth.passwords]
Admin = "HASH_PBKDF2_DE_ADMIN"
Jime = "HASH_PBKDF2_DE_JIME"
Lesly = "HASH_PBKDF2_DE_LESLY"
Vero = "HASH_PBKDF2_DE_VERO"
Juan = "HASH_PBKDF2_DE_JUAN"
Paula = "HASH_PBKDF2_DE_PAULA"
```

Conserva los hashes PBKDF2 completos de los usuarios existentes y agrega los de
las contraseñas que defina el administrador para Juan y Paula. Los valores del
ejemplo son marcadores: no deben guardarse literalmente como credenciales.
También se aceptan contraseñas directamente en Streamlit Secrets. En la sección
`[auth.passwords]` existente puedes agregar las siguientes dos líneas, cambiando
el texto entre comillas por las contraseñas que elijas:

```toml
Juan = "TU_CONTRASEÑA_PARA_JUAN"
Paula = "TU_CONTRASEÑA_PARA_PAULA"
```

Guarda los Secrets desde la configuración de la app. Conserva las entradas de
Admin, Jime, Lesly y Vero, y no repitas el encabezado `[auth.passwords]` si ya
existe. Los nombres `Juan` y `Paula` distinguen mayúsculas de minúsculas.

Si falta alguno, el acceso muestra qué usuario falta configurar; los usuarios
que ya tienen contraseña pueden seguir entrando. Un usuario sin contraseña
configurada no aparece en el selector ni puede iniciar sesión.
`Estefano` no debe agregarse porque dejó de ser usuario de la app.

Juan y Paula tienen acceso de **consulta y alta de pedidos** en Aparatos,
Alineadores y Polanco. Pueden buscar casos, consultar Forms, archivos, facturas,
historiales y Guías, y registrar pedidos nuevos con su etapa y medición iniciales.
Los pedidos existentes son de sólo lectura: no pueden editar campos, cambiar
etapas, pausar, cancelar, reactivar, registrar impresión, autorizar pagos,
reparar mediciones, adjuntar archivos/facturas ni solicitar guías. La aplicación
valida este permiso antes de escribir, además de bloquear los controles.

## Operación

1. Busca por folio, doctor, paciente o aparato. Puedes filtrar por responsable,
   semáforo, aparato, etapa, vendedor y pago. El orden predeterminado es
   **Última edición primero**; también puedes elegir el orden de la hoja o la urgencia.
2. Edita las celdas habilitadas. **Guardar cambios** valida todos los pedidos
   modificados antes de comenzar las escrituras. Para los usuarios con edición, el
   selector muestra la etapa actual, la siguiente y las alternativas previstas
   para esa etapa en el flujo del aparato. También ofrece cancelar o pausar
   cuando el usuario tiene permiso. Se rechazan saltos a otras etapas sin haberlas
   elegido mediante la opción de cambio manual.
   `ESCANEO MAL (EN REPETICIÓN)` y `SOLICITUD DE CAMBIOS` son alternativas
   opcionales: se ofrecen junto con la siguiente etapa normal de la hoja. Así,
   si Revisión de archivos va seguida de Escaneo mal y Pago planeación, se puede
   elegir repetición o avanzar directamente a Pago planeación.
   Admin, Jime y Lesly también pueden pasar de **Revisión de archivos** a
   **En planeación** cuando esa etapa existe en el flujo del aparato, para
   iniciar la planeación de casos nuevos sin esperar las etapas de solicitud o pago.
   Para correcciones, esos tres usuarios disponen de **Ver todas las etapas…**
   dentro de **STATUS**, tanto en la tabla como en la ficha. En la tabla abre
   el segundo nivel del mismo menú y permite volver a las etapas sugeridas.
   En la ficha abre **Etapa del flujo** justo debajo de STATUS. Muestra el flujo
   completo del aparato, incluidas las etapas que no aparecen en la lista habitual;
   al cambiar el aparato, también cambian esas opciones.
   Abrir la lista no modifica el pedido. Se guarda la etapa elegida, junto con los
   demás campos editados, con **Guardar cambios** en la tabla o **Guardar este pedido**
   en la ficha. Se validan datos recientes, permisos y reglas de impresión, y los
   cambios manuales se distinguen en la bitácora. La ficha se bloquea mientras
   haya cambios pendientes en las tablas de Enviados y Pausados.
   Admin, Jime y Lesly conservan acceso a todas las áreas y su excepción de pagos;
   Vero conserva sus permisos limitados a sus propias transiciones; el botón de su
   pestaña sólo avanza, y para pausar se usa la tabla o la ficha. Reactivar
   pedidos pausados o enviados sigue siendo una acción del histórico. Las fechas
   editables abren calendario y, cuando corresponde, hora; **Ahora** registra
   el momento de Ciudad de México y los valores antiguos se conservan al cancelar.
   En **FECHA/HORA ENVÍO STEFANO** sólo se elige el día: la app registra la hora
   de Ciudad de México al guardar, sin pedirla manualmente. Normalmente no hace
   falta capturarla: se registra sola al cambiar de etapa (ver
   [Envío y entrega de Stefano](#envío-y-entrega-de-stefano)).
3. La columna **Abrir** selecciona pedidos sin guardarlos ni modificar Sheets.
   Con un pedido seleccionado se muestran archivos, historial y las acciones
   de pago o diseño correspondientes. Con pedidos de impresión seleccionados,
   Admin/Lesly pueden marcarlos o avanzar por lote en la misma pantalla.
   Con un solo pedido, la etapa se cambia desde **STATUS** en su ficha y se
   confirma con **Guardar este pedido**. **Registrar impresión** aparece en esa
   ficha sólo para pedidos en `LISTO P/SINTERIZADO` sin impresión registrada y
   usuarios con permiso. **Impresión y avance por lote** aparece cerrado sólo al
   seleccionar varios pedidos de producción.
4. Buscar casos y Recibidos de Forms tienen sus propias pestañas.
   Las etapas de los pedidos permanecen juntas en Seguimiento.
5. **Actualizar datos** vuelve a leer los pedidos, los procesos y las respuestas de
   Forms, y calcula el semáforo. También vuelve a buscar las pestañas, por si alguien
   reemplazó una en Google Sheets por una copia con el mismo nombre.
   La hora de consulta es visible. Los filtros y las acciones quedan bloqueados
   mientras hay celdas pendientes, para no perder cambios sin guardarlos.
6. Con cambios sin guardar (tabla activa, Pausados, Enviados o fichas) la app no
   cambia de pestaña ni de vista: se queda donde estaba y dice a dónde regresar.
   La campana de Forms hace lo mismo. **Cerrar sesión** avisa primero y ofrece
   **Descartar cambios y cerrar sesión**. Un pedido nuevo a medio escribir se
   conserva mientras se edita la tabla; su botón se activa al guardar o descartar.

## Orden de los casos por última edición

En Aparatos y Alineadores, **Última edición primero** muestra arriba el último
caso guardado, tanto al crear una orden como al corregir campos, registrar fechas
o cambiar de etapa. También se aplica en Polanco, AERIS y Seguimiento General;
los archivos de Pausados y Enviados se consultan con los últimos guardados arriba.
El selector **Orden** permite volver a **Orden de la hoja** o priorizar urgentes.

La fecha se conserva en cada hoja de pedidos, en la columna interna
`_ULTIMA_EDICION_APP`, que la app agrega al primer guardado. La columna se coloca
después de la cuadrícula existente para conservar las fórmulas y los datos sin
encabezado. No se muestra ni se edita en la tabla o ficha. Una corrección y su
fecha se escriben juntas; abrir, filtrar, actualizar, descartar o guardar sin
cambios no altera la fecha. Los renglones físicos de Sheets conservan su posición.

Los pedidos anteriores se ordenan automáticamente en la primera lectura usando
su última actividad registrada en la bitácora (registros, inicios y cierres de
etapa, pagos e impresión), combinada con las fechas de edición nuevas. Se usa
el momento más reciente de cada caso en su hoja de origen; nunca una fecha
límite o de entrega prevista. Esta recuperación se calcula sólo para mostrar
la tabla: no cambia datos, fechas de edición ni renglones de Sheets, y no requiere
abrir y guardar cada caso.

Los casos sin actividad registrada quedan al final, ordenados por recepción
reciente; si tampoco tienen fecha de recepción, mantienen entre ellos el orden
de la hoja. En sesiones que ya estaban abiertas se activa una vez el orden nuevo
y se reconstruye la tabla cuando no hay cambios pendientes. Después se respeta
la opción de Orden que el usuario elija.

Las correcciones antiguas que no dejaron ninguna fecha o bitácora no se pueden
reconstruir con exactitud. Las correcciones hechas directamente en Sheets no
actualizan la fecha de edición de la app. El Tablero para pantalla conserva su
orden operativo por antigüedad y prioridad.

## Facturas PDF y buscador de casos

La ficha incluye **Adjuntar facturas PDF** dentro de **📋 Servicio y archivos**.
Permite elegir varios PDFs y pulsar **Guardar facturas**, así como añadir más
facturas después. Las selecciones de campos de la ficha se conservan mientras
se guardan los archivos. Dos facturas con el mismo nombre se almacenan por
separado; reintentar una carga parcialmente fallida conserva un solo objeto por
archivo de esa selección. Se valida la extensión y la cabecera PDF de todo el
lote, y se comprueba que la orden siga existiendo con un folio único antes de subir.

**🔎 Buscar casos** encuentra órdenes por folio, paciente, doctor o aparato,
sin distinguir mayúsculas ni acentos. Incluye pedidos activos, enviados,
cancelados y pausados. Al elegir una orden muestra el resumen y sus facturas,
con **Abrir PDF**, **Descargar PDF** y **Actualizar facturas**. También permite
adjuntar facturas desde ese buscador para órdenes archivadas. Los folios duplicados
requieren corregir la hoja antes de consultar o añadir sus facturas.

Las facturas se guardan en el bucket S3 existente bajo `facturas/aparatos/<folio>/`.
Cada carga tiene su propia clave de archivo; los nombres se codifican para
conservar espacios y caracteres especiales. **No hay que agregar columnas a
Google Sheets.** El vínculo se conserva por vista y folio, independientemente
de la etapa del pedido. Los enlaces para abrir y descargar son temporales
(30 minutos); **Actualizar facturas** genera enlaces nuevos.

Se utilizan las claves AWS existentes, en la raíz de Streamlit Secrets o en
`[aws]`: `aws_access_key_id`, `aws_secret_access_key`, `aws_region` y
`s3_bucket_name`. La cuenta debe poder listar objetos (`s3:ListBucket`) y
leer/escribir archivos (`s3:GetObject`, `s3:PutObject`) bajo el prefijo `facturas/`.
No se habilitan permisos públicos al subir las facturas. Estos permisos y la
configuración real del bucket se comprueban en el entorno desplegado.

Los archivos de planeación (`estefano/<folio>/`) y los comprobantes de pago
(`pagos/<folio>/`) usan el mismo bucket y los mismos dos permisos sobre los
objetos de esos prefijos: `s3:PutObject` para subirlos y `s3:GetObject` para
**Abrir archivo del pedido** y **Abrir comprobante**, que también son enlaces
temporales de 30 minutos. Los enlaces `http` pegados a mano se abren tal cual.

Si S3 no contesta, la app espera como máximo 5 segundos para conectarse y 20 por
respuesta, con tres intentos (dos al consultar las facturas), y lo dice. Un
archivo que no se pudo subir detiene el guardado: ni el pago ni la etapa cambian.

### Si no se pueden consultar las facturas

Un fallo de consulta **no confirma que haya una factura subida ni que se haya
perdido**. La app diferencia una lista vacía de una consulta fallida y conserva
la confirmación de los archivos que S3 sí aceptó. Si el cliente S3 está
configurado, se puede adjuntar aunque falle la consulta: guardar y listar son
operaciones con permisos distintos. Para ver archivos ya guardados hay que
restablecer la consulta y pulsar **Actualizar facturas**.

El aviso identifica configuración incompleta, permisos denegados, credenciales
rechazadas, bucket inexistente, región incorrecta, conexión fallida o un fallo
de la caché de la app. **Admin** ve también la clave, permiso o tipo de error
que hay que revisar; no se muestran valores de Secrets ni la respuesta completa
de AWS.

La caché de 30 segundos guarda los metadatos de las facturas como valores
básicos y reconstruye los objetos de presentación al leerlos. Así, recargar
el módulo no impide mostrar una consulta que S3 sí completó por un error de
serialización de `Invoice` (`UnserializableReturnValueError`). Guardar y
**Actualizar facturas** invalidan la caché sólo de la orden correspondiente.
Esta corrección actúa sobre la presentación; no cambia las claves ni los PDFs
almacenados en S3.

1. En el despliegue de Streamlit, abrir **Settings → Secrets** y comprobar las
   cuatro claves anteriores en la raíz o en `[aws]`. Las claves vacías en la raíz
   no ocultan valores válidos de `[aws]`. Si se usan credenciales temporales,
   añadir también `aws_session_token`. Confirmar que `aws_region` corresponde al
   bucket. Tras cambiar Secrets, reiniciar la app para renovar el cliente S3.
2. Si aparece **AccessDenied** al consultar, revisar la política de la identidad
   IAM cuyas claves usa la app y cualquier restricción de la política del bucket.
   Subir comprobantes bajo `pagos/` o archivos bajo `estefano/` no garantiza
   permiso para listar o leer `facturas/`. `s3:ListBucket` se concede sobre el
   ARN del **bucket**; `s3:GetObject` y `s3:PutObject`, sobre los **objetos**.
   Una política adicional limitada a facturas puede ser:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": "s3:ListBucket",
         "Resource": "arn:aws:s3:::NOMBRE_DEL_BUCKET",
         "Condition": {"StringLike": {"s3:prefix": ["facturas/*"]}}
       },
       {
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject"],
         "Resource": "arn:aws:s3:::NOMBRE_DEL_BUCKET/facturas/*"
       }
     ]
   }
   ```

   Sustituir `NOMBRE_DEL_BUCKET` por el bucket configurado y añadir esta política
   a la identidad existente, conservando sus otros permisos. No habilitar
   acceso público. Si hay un `Deny` explícito, un `Allow` adicional no lo anula.
   Si los objetos usan una clave KMS propia, revisar también los permisos sobre
   esa clave para subir y abrir los PDFs.
3. Para confirmar una factura concreta, buscar en la consola S3 el prefijo
   `facturas/aparatos/<folio>/` (o `alineadores`/`polanco` según su origen).
   Usar el folio exacto; no el nombre del doctor o paciente. Después, con la
   identidad de la app, verificar la lista y abrir/descargar un PDF mediante
   sus enlaces temporales, firmados con Signature Version 4. Generar un enlace
   no prueba por sí solo que AWS autorice `s3:GetObject`.

La configuración del despliegue y la política IAM no viven en este repositorio:
las pruebas locales simuladas no confirman los permisos reales ni la existencia
de una factura en producción.

La interfaz usa acentos morados y turquesa, contadores con los colores del
semáforo y las etiquetas originales con emojis en las etapas y desplegables.
Los emojis son sólo presentación: Sheets recibe siempre el valor canónico.
La ficha del pedido reúne en una sola línea el doctor, la etapa (con su color
configurado) y el semáforo; el motivo del semáforo sólo aparece cuando agrega
algo, así que no se repite «En tiempo». Cada selector de la ficha se pinta con el
color de su opción, sin repetir el valor debajo, y lo que el usuario puede hacer
con la etapa se consulta en el ícono (?) de STATUS.
El menú de etapa pinta cada opción con el mismo color de su celda. Los encabezados
distinguen las columnas manuales de las que la app llena o calcula
automáticamente. Sólo **Folio** y **Semáforo** son columnas fijas de consulta (la
casilla **Abrir** es únicamente un control); todas las demás columnas provenientes
de Sheets se pueden corregir. Las columnas automáticas se pueden ocultar en grupo.

Si las columnas que no se mueven dejan menos de 100 píxeles para recorrer las
demás (celular, laptop), la tabla suelta algunas: **Abrir** y el folio siempre
quedan a la vista. Pasa igual en Alineadores.

Las columnas no fijas se pueden arrastrar desde su encabezado. **Guardar orden**
se activa después de mover una columna y persiste el acomodo por usuario en
`PREFERENCIAS APP`, dentro del mismo archivo de Google Sheets configurado para
la app, por lo que se recupera en otra sesión o equipo (en una sesión nueva puede
tardar hasta un minuto si la hoja se cambió a mano). El historial de cada
pedido ya muestra `USUARIO`, que se registra en `TIEMPOS_APARATOS` al cambiar de
etapa.

Todos los usuarios autenticados pueden corregir las columnas provenientes de
`ESTATUS APARATOS`, incluidas doctor, paciente, aparato y las fechas que la app
autollena. Folio, semáforo y los cálculos exclusivos de la vista permanecen
protegidos. **Fecha para entrega** también es sólo de lectura (en la tabla y en
la ficha): la calcula una fórmula de la hoja (`FECHA/HORA ENVÍO STEFANO` + 6
días hábiles) y escribir en su rango la rompería, así que la app nunca la
escribe, ni al guardar pagos ni al crear pedidos. El filtro Responsable
elige inicialmente al usuario activo cuando su nombre existe en los datos; en
caso contrario comienza en Todos y siempre permite cambiar la selección.

La edición se ejecuta en un fragmento de Streamlit y conserva la misma clave,
posición y tamaño del editor. La barra de cambios ocupa siempre 40 px; el mensaje
de pendientes ya no inserta un bloque encima de la tabla. Las confirmaciones de
guardado se muestran como avisos flotantes y los efectos visuales son de color
y sombra al pasar el cursor, sin animaciones que desplacen las filas.
La cuadrícula conserva su posición al editar y la navegación por filtros sólo se
bloquea cuando hay cambios reales. El botón Guardar deshabilitado mantiene texto
oscuro sobre morado claro para que su estado siga siendo legible.

## Semáforo

| Color | Condición |
| --- | --- |
| Verde | Menos del 80% del plazo de la etapa |
| Amarillo | Desde 80% y antes de alcanzar el plazo |
| Rojo | Plazo agotado o alerta especial de pago atrasada |
| Gris | Sin inicio, sin plazo válido, esperando al doctor, folio duplicado o registro de tiempo inconsistente |

Si falta el inicio de la etapa o los registros de tiempo se contradicen, la ficha
ofrece a Admin, Jime, Lesly y Vero **Historial y opciones avanzadas › Iniciar
conteo de esta etapa desde ahora**. No cambia `STATUS`: cierra los tiempos abiertos
de ese pedido y abre uno nuevo, que queda en el historial con quién y cuándo; no
recupera el tiempo anterior. Comprueba antes que el pedido siga en esa etapa y que
nadie lo haya iniciado ya, y conserva la autorización y el comprobante capturados
en el registro abierto de esa etapa de pago. No aparece con un folio repetido, con
cambios sin guardar ni en etapas que no se miden (esperas del doctor o sin tiempo
configurado, salvo las de pago, que necesitan su registro para capturarlo).

El detalle muestra el motivo del color. Se conservan las alertas especiales de
pagos para Tiger, Leone y Distalizador; se muestra la más urgente entre la alerta
de etapa y la alerta especial, salvo mientras se espera al doctor
(`REVISIÓN PLAN DOCTOR`, `REVISIÓN DISEÑO DOCTOR`, `VOBO/ACEPTACIÓN PLANEACIÓN`,
`ESPERANDO STL PSM DOCTOR`, `ESCANEO MAL (EN REPETICIÓN)`): entonces el pedido
queda gris aunque la hoja les asigne un tiempo, y la alerta especial sólo
aparece en el motivo. En las etapas de Stefano (`EN PLANEACIÓN`,
`SOLICITUD DE CAMBIOS`, `EN DISEÑO`) el plazo cuenta desde
`FECHA/HORA ENVÍO STEFANO`, aunque sea anterior al inicio de la etapa (un envío
capturado con otro día); una fecha sin hora del mismo día en que empezó la etapa
cuenta desde ese inicio. Se ignora, y se cuenta desde el inicio del registro
activo, si no se entiende, es futura o es de una ronda anterior: anterior al
cierre del último registro de una etapa de Stefano del pedido en
`TIEMPOS_APARATOS`, con 5 minutos de tolerancia. Semáforo, horas, plazo y límite
de la fila usan ese mismo inicio. Los plazos cuentan lunes a viernes, 24 horas por
día hábil, como el modelo existente; no representan un turno laboral de 8 horas.

El flujo y sus plazos se leen de `PROCESOS POR APARATO` (misma hoja horizontal
Fases/Tiempo por aparato que usa `PROCESOS POR PRODUCTO` en alineadores) y se
combinan sobre `PROCESS_CONFIG`: un aparato que ya está programado en el código
sigue funcionando si Sheets falla o todavía no lo tiene ahí. Un aparato con
columna en la hoja usa la lista completa de esa columna (nombres, orden y
tiempos), que reemplaza la programada. Un aparato con columna propia (p. ej. Hyrax o Trampa Lingual) usa
esa columna; sólo si no la tiene toma el flujo de `PIEZA SINTERIZADA`. Se relee cada hora (no en cada actualización de 30 s de los
pedidos) o al pulsar **Actualizar datos**, para no afectar el rendimiento. La
tabla usa la duración guardada en el registro activo de `TIEMPOS_APARATOS`. No
se inventan fechas iniciales para pedidos antiguos ni se escribe una columna de
semáforo en Google Sheets. Los registros nuevos respetan el orden real de sus
encabezados.

## Envío y entrega de Stefano

Las dos fechas de Stefano se registran solas en cada cambio de etapa (tabla,
ficha, cambio manual, reactivación desde Enviados o pausa), con la hora de
Ciudad de México y para cualquier usuario:

- Entrar a `EN PLANEACIÓN`, `SOLICITUD DE CAMBIOS` o `EN DISEÑO` desde otra
  etapa registra **FECHA/HORA ENVÍO STEFANO**: estar en esas etapas significa
  que el trabajo ya se envió a Stefano, y desde ahí se cuenta su regreso.
- Salir de esas etapas a cualquier otra registra **FECHA/HORA ENTREGA
  STEFANO** (Stefano entregó), salvo al pausar o cancelar, que no son una
  entrega. Pasar de una etapa de Stefano a otra registra ambas: regresó y se
  volvió a enviar.
- Cada ronda reemplaza la fecha anterior, así que **Fecha para entrega** (la
  fórmula de la hoja) sigue al último envío. Entrar a `STL PSM ENVIADO` ya no
  registra la entrega de Stefano.
- Si en el mismo guardado se captura alguna de las dos, manda lo capturado: del
  envío se toma el día elegido con la hora del guardado (para registrar un envío
  hecho antes) y la entrega se guarda tal cual. Un día capturado en un guardado
  anterior al cambio de etapa se reemplaza; después del cambio se puede corregir
  sin que se pierda. El envío no puede ser una fecha futura.

La confirmación del cambio de etapa dice lo registrado, p. ej. «Envío a Stefano
registrado: mié 07/10 16:00 · regresa lun 12/10 16:00» (el regreso suma el
tiempo de la nueva etapa) o «Entrega de Stefano registrada: …»; en Seguimiento
aparece como un solo aviso flotante aunque se cambien varios pedidos a la vez.
Si el día elegido para el envío es de una ronda anterior (p. ej. al pasar de
`EN PLANEACIÓN` a `SOLICITUD DE CAMBIOS` con un día pasado), la confirmación lo
dice y da el regreso que mostrará la tabla, contado desde el cambio de etapa.
Los encabezados de la tabla y la ayuda (?) de la ficha lo recuerdan.

## Agenda del pedido

Tres columnas calculadas (sólo lectura, se ocultan con las automáticas) van
justo después de **Límite etapa**, también para quien ya guardó un orden de
columnas antes de que existieran. Se recalculan en cada lectura con el flujo del
aparato en `PROCESOS POR APARATO`; no se escriben en Sheets.

| Columna | Qué muestra |
| --- | --- |
| Siguiente etapa | La siguiente etapa obligatoria del flujo (sin las opcionales `ESCANEO MAL` y `SOLICITUD DE CAMBIOS`). |
| Próxima fecha | Etapas de Stefano: «Regresa Stefano: vie 09/10 13:56», contado desde el envío registrado. Espera del doctor: «Esperando doctor desde lun 05/10 (2 días hábiles)». Pagos: «Esperando pago desde …». Otras etapas con tiempo: «Vence: …». Es el momento en que el semáforo se pone rojo, siempre con su hora; lo que empieza en sábado o domingo cuenta desde el lunes a las 00:00. |
| Entrega estimada | Día en que el pedido entraría a `PRODUCTO ENVIADO`: parte del vencimiento de la etapa actual (o de ahora, si ya pasó o la etapa no tiene tiempo) y suma el tiempo de cada etapa obligatoria pendiente. |

El pago nunca detiene la entrega estimada (las etapas de pago suman cero, porque
hay doctores que trabajan antes de pagar). Las esperas del doctor también suman
cero; como la columna se recalcula, la fecha se recorre sola mientras el doctor
no responde y lo indica con «(+ revisión doctor)». La ficha del pedido muestra
la próxima fecha y la entrega estimada junto al semáforo.

## Pedidos visibles y guardado

- Se ocultan `ENVIADO` histórico, `PRODUCTO ENVIADO`, `ENVÍO DE ENCUESTA` y `CANCELO`.
- Los pedidos se archivan desde `PRODUCTO ENVIADO`; la encuesta se registra desde el histórico.
- Debajo de **🚫 Confección en pausa** está el desplegable
  **🚚 Enviados · N pedido(s)**, histórico de los pedidos en `ENVIADO`, `PRODUCTO ENVIADO` y
  `ENVÍO DE ENCUESTA` (los `CANCELO` permanecen archivados en la hoja). Tiene
  buscador (folio, doctor, paciente o aparato) y filtro por aparato. Sólo se
  edita la etapa: se ofrece `ENVÍO DE ENCUESTA` y las etapas de trabajo del flujo.
  Al pulsar **Guardar etapas**, los pedidos en `PRODUCTO ENVIADO` o
  `ENVÍO DE ENCUESTA` permanecen archivados. Si se elige una etapa de trabajo,
  el pedido vuelve a la tabla principal. `TIEMPOS_APARATOS` registra el cambio
  como actualización del histórico o reactivación, según corresponda. Admin,
  Jime y Lesly pueden cambiar las etapas; Vero sólo consulta el histórico.
- Mientras haya etapas elegidas sin guardar en Enviados o Confección en pausa no
  se puede actualizar datos, filtrar ni guardar la tabla principal; lo mismo al
  revés. Tampoco se ofrecen el cambio de etapa por lote, la impresión, la
  planeación ni el pago: borrarían lo elegido. Cada tabla tiene su propio
  **Descartar cambios**, que no toca las otras.
- Un folio repetido en `ESTATUS APARATOS` no detiene a los demás pedidos: un aviso
  dice cuál es y que lo cambiado en esos renglones no se guarda. Se corrige en
  Google Sheets y se pulsa **Actualizar datos**.
- Se omiten folios reservados que no tienen datos de un pedido.
- Todos ven la tabla activa; sus permisos existentes controlan las escrituras.
- Los pagos y la impresión se capturan con sus acciones, no editando sus fechas
  directamente en la cuadrícula. Se conservan autorización de anticipo,
  comprobantes, fechas automáticas, archivos S3 y bitácora de transiciones.
  Agregar sólo el comprobante a un pago ya registrado cuenta como última edición
  del pedido, pero conserva la fecha del primer guardado, quién lo validó y la
  autorización del anticipo; la fecha cambia cuando cambia el pago (de anticipo a
  total o al autorizarlo). Lo que se
  autorizó en otra etapa no aparece marcado en ésta. Si el comprobante o la
  autorización cambian mientras el panel está abierto, no se guarda: el panel lo
  dice, enseña cómo quedó y conserva lo capturado para volver a guardar. Un pago
  y un **Iniciar conteo** del mismo pedido se esperan uno al otro. Si falta el
  tiempo de la etapa no se puede guardar el pago; el panel lo dice y manda a
  **Iniciar conteo**.
  Pago, planeación, impresión y la pestaña de Vero sólo guardan si el pedido
  sigue en la etapa que se ve (el pago, también con el mismo `PAGO`); si alguien
  lo cambió, no se guarda ni se sube nada y se pide **Actualizar datos**.
- Si la página se reconecta y el servidor ya no tiene el archivo elegido, el
  guardado se detiene y pide quitarlo y volver a elegirlo.
- Se vuelven a leer los datos antes de guardar y se actualizan sólo las celdas
  modificadas, identificadas por folio. En un lote, un pedido que otra persona
  cambió (antes de guardar o mientras se guarda) o que tiene un dato que no se
  acepta no se guarda, y los demás sí. La tabla se vuelve a leer: el aviso dice cuál
  pedido faltó, por qué y qué se había capturado, para revisarlo y capturarlo otra
  vez. Si ninguno se puede guardar, los cambios siguen en la tabla: pulsa
  **Descartar cambios**, revisa el pedido y vuelve a capturarlo.
- Un pedido sólo avanza desde la etapa que se ve en pantalla. Con una pantalla
  vieja se avisa qué columna cambió, en vez de regresar la etapa.
- Una fecha, un aparato, una lista o un comentario ya elegidos cuentan aunque se
  pulse **Guardar cambios** sin **Aplicar**. Antes de cambiar de pestaña sí hay
  que terminar la celda con Enter.
- Si Google falla a la mitad, el lote se detiene. El aviso dice qué se guardó,
  qué falló y qué **no se intentó guardar**; esos cambios se capturan otra vez.
- Si Google sólo pide esperar porque hubo demasiadas consultas en un minuto, el
  lote no se detiene: lo dice en pantalla, espera sin bloquear a los demás,
  vuelve a revisar el pedido y continúa con él. Si tras poco más de un minuto
  sigue igual, se detiene como con cualquier otra falla.
- Si alguien borra, inserta u ordena renglones en Sheets mientras se guarda, la
  app busca el folio, corrige el renglón y avisa cuáles pedidos conviene revisar.
  Con las columnas no puede hacerlo: no muevas, insertes ni borres columnas mientras
  otros guardan.
- `TIEMPOS_APARATOS` se lee antes de cambiar la etapa. Si no se puede leer, o le
  falta (o está repetido) el título del folio, `STATUS`, inicio o fin, no se guarda
  nada y se dice cuál título corregir. Si alguien borró la pestaña o le cambió el
  nombre, la app lo dice, no guarda etapas ni pedidos nuevos y no crea otra vacía;
  Buscar casos y Recibidos de Forms siguen abriendo, porque no la usan.
  Al cambiar de etapa se cierran todos los tiempos abiertos de ese pedido. `ENVÍO DE
  ENCUESTA` y `CANCELO` no abren otro tiempo: quedan anotados con quién y cuándo en el
  registro que se cierra (o en uno ya cerrado, si el pedido no tenía ninguno abierto).
- Sheets no ofrece una transacción entre las dos hojas. Si después de guardar la
  etapa falla su registro de tiempo, la app lo dice: no captures otra vez la
  etapa, el tiempo vuelve a contarse en la siguiente o con **Iniciar conteo** en la ficha.
- Mientras guarda, la página se bloquea y dice «Guardando… Espera a que termine»:
  lo que se escribiera en ese momento se perdería al redibujar la tabla.
- Recargar o cambiar de vista no corta un guardado que ya empezó; una página recién
  abierta espera a que termine el de esa persona antes de leer. Si sólo cambiaste
  de vista, el resultado aparece al volver a la tabla; pulsar otra vez **Guardar
  cambios** mientras tanto no lo repite.
- Los colores de un lote se aplican juntos al final. Son sólo un adorno: si Google
  no los aplica, los datos quedaron guardados igual.

### Pedido nuevo

- El folio es `DDMMAAAA-NNN` y no se repite aunque dos personas guarden a la vez.
  Tampoco se reutiliza el de un pedido borrado que sigue en `TIEMPOS_APARATOS`,
  así que la numeración puede tener huecos.
- Se usa el primer renglón sin folio, aparato, doctor, paciente ni otro dato de
  alta. Un renglón que alguien captura a mano sin folio todavía no se toca.
- Cuando `ESTATUS APARATOS` se llena, la app agrega 100 renglones. Revisa que los
  nuevos tengan las listas y formatos de los demás, y que la fórmula de `FECHA
  PARA ENTREGA` los incluya (su rango termina en un renglón fijo).
- Si Google no contesta y no se sabe si quedó, vuelve a pulsar **Guardar nuevo
  pedido** sin cambiar los datos: primero se busca ese pedido y no se duplica. Su
  renglón y su folio quedan apartados 10 minutos para los demás, por si Google lo
  escribe tarde.
- Si la página se recarga a medio guardado y se vuelve a enviar el mismo
  formulario, la app espera al primero y no crea otro pedido.

## Validación

```sh
python -m pip install -r requirements.txt pytest
python -m pytest -q
python -m streamlit run lab_pg.py
```

Las pruebas usan datos ficticios, sin conexión a Sheets ni S3. Incluyen colores,
fines de semana, estados históricos, encabezados, permisos, pagos, impresión,
concurrencia y renderizado/guardado del editor para los cuatro usuarios.
La revisión visual en el despliegue real debe comprobar el desplazamiento,
las columnas fijas y los adjuntos con las credenciales de ese entorno.
