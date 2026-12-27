import html
import hashlib
import hmac
import itertools
import json
import logging
import math
import re
import threading
import time
from collections import Counter
from functools import lru_cache
from pathlib import PurePosixPath
from datetime import date, datetime, timedelta
from uuid import uuid4
from zoneinfo import ZoneInfo
from typing import Any
from urllib.parse import quote

import gspread
import pandas as pd
from google_access import (EXTRA_TIMEOUT, ChangeRejected, RowChanged, UnconfirmedWrite, confirmed_request,
                           drop_apostrophes, extra_request, forget_tabs, give_back, google_error_text,
                           is_google_sheets_rate_limit_error, limit_client, open_workbook, run_gsheets_request,
                           send_cells, write_row)
from order_identifiers import identifier_resolver, matches_identifier
from page_errors import show_load_error
from save_guard import one_press, uninterrupted, wait_out_quota, wait_previous_save
from text_cache import clean_column, date_without_year, normalize_key
import streamlit as st
import streamlit.components.v1 as components
from connection_watchdog import install_connection_watchdog
from google.oauth2.service_account import Credentials
from gspread.cell import Cell
from gspread.utils import rowcol_to_a1
from streamlit.errors import StreamlitAPIException

import alineadores_pg
import forms_notices
import guias_pg
import order_detail
from order_activity import (UNCONFIRMED_ORDER_SECONDS, one_stage_at_a_time, stage_saves, unconfirmed_orders, LAST_EDIT_COLUMN, ORDER_MODES, RECENT_FIRST, URGENT_FIRST,
                            ACTIVITY_ORDER_VERSION, edit_timestamp, initialize_recent_order,
                            latest_history_activity, prepare_activity_column, recent_first, reserve_log_id,
                            serialized_order_write, with_history_activity)
from grid_interactions import (ASK_BEFORE_LEAVING, captured, forget_saved_tables, forget_tables, held, nothing_left,
                               password_session, pressed_with_last_cell, response_frame)
import dropdown_fields
from copy import deepcopy
from workbench_grid import BUSINESS_ORDER, STEFANO_COLUMN_HELP, build_grid_options, render_grid
import case_invoices
import case_search
from user_permissions import APP_USERS, VIEW_AND_CREATE_USERS, can_edit_orders

# ==============================
# 🔧 CONFIGURACIÓN
# ==============================
SCOPE = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

SHEET_ESTATUS = "ESTATUS APARATOS"
SHEET_TIEMPOS = "TIEMPOS_APARATOS"
SHEET_USER_PREFERENCES = "PREFERENCIAS APP"
# Qué respuestas de Forms ya vio cada usuario (campana de avisos).
SHEET_FORMS_NOTICES = "AVISOS FORMS"
FORMS_NOTICE_HEADERS = ["USUARIO", "FORMULARIOS_VISTOS", "ACTUALIZADO"]
FORMS_NOTICE_APPARATUS_KEY = "aparatos"
# Un poco menos que el ciclo de la campana (60 s): una lectura por ciclo como mucho.
FORMS_NOTICE_READ_TTL_SECONDS = 55
SHEET_PROCESOS = "PROCESOS POR APARATO"
DEFAULT_FORMS_WORKSHEET = "Respuestas de formulario 1"
FORMS_WORKSHEET_FALLBACKS = ["Respuestas de formulario 1", "Form_Responses"]
FORMS_FILE_COLUMN_HINT = "Favor de adjuntar archivos STL"
FORMS_EXCLUDED_COLUMN_HINTS = [
    "Acepto que he leído los Términos y Condiciones",
    "Estoy de acuerdo con el resguardo de mis datos personales",
    "El llenado de esta prescripción es importante",
    "El plan de tratamiento esta basado",
    "El resultado del tratamiento es responsabilidad",
    "Al aceptar el médico tratante ha comprendido",
]
ID_COLUMN = "Columna 1"
APARATO_COLUMN = "APARATO"
STATUS_COLUMN = "STATUS"
ESTATUS_PRINT_DATE_COLUMN = "FECHA IMPRESIÓN"
APP_TIMEZONE_NAME = "America/Mexico_City"
APP_TIMEZONE_LABEL = "Ciudad de México"
APP_TIMEZONE = ZoneInfo(APP_TIMEZONE_NAME)

TIEMPOS_HEADERS = [
    "ID_LOG",
    "Columna 1",
    "APARATO",
    "FASE_ORDEN",
    "STATUS",
    "STATUS_SIGUIENTE",
    "RESPONSABLE",
    "USUARIO",
    "FECHA_INICIO",
    "HORA_INICIO",
    "FECHA_LIMITE",
    "HORA_LIMITE",
    "FECHA_FIN",
    "HORA_FIN",
    "DURACION_HORAS",
    "TIEMPO_CONFIGURADO",
    "TIEMPO_MAXIMO_HORAS",
    "ESTADO_ALERTA",
    "COMENTARIOS_CAMBIO",
    "FECHA_REGISTRO_LOG",
    "PAGO_REQUERIDO",
    "TIPO_PAGO_REQUERIDO",
    "PAGO_ESTADO",
    "PAGO_FECHA",
    "PAGO_COMPROBANTE",
    "PAGO_VALIDADO_POR",
    "PUEDE_AVANZAR",
    "MOTIVO_BLOQUEO",
    "ARCHIVOS_ESTEFANO_URL",
    "FECHA_IMPRESION",
    "HORA_IMPRESION",
    "USUARIO_IMPRESION",
]
# Sin ellas no se puede saber qué tiempo sigue abierto.
TIEMPOS_REQUIRED_COLUMNS = ("Columna 1", "STATUS", "FECHA_INICIO", "HORA_INICIO", "FECHA_FIN", "HORA_FIN")
# Los tiempos se escriben fuera del candado de todos: ante la cuota de Google
# pueden esperar alrededor de un minuto en vez de dejar la etapa sin reloj.
TIEMPOS_RETRIES = 6

ACTIVE_USER_LABEL = "Usuario Streamlit"
LAB_VIEW_APPARATUS = "⚙️ Aparatos"
LAB_VIEW_ALIGNERS = "🦷 Alineadores"
LAB_VIEW_GUIDES = "📋 Guías"
LAB_WORKSPACE_VIEWS = (LAB_VIEW_APPARATUS, LAB_VIEW_ALIGNERS, LAB_VIEW_GUIDES)
LAB_WORKSPACE_STATE_KEY = "lab_workspace_view"
LAB_WORKSPACE_DETAILS = {
    LAB_VIEW_APPARATUS: {
        "title": "Control de aparatos",
        "subtitle": "Cada pedido, cada etapa. Todo a la vista.",
        "badge": "⚙️ FLUJO DE APARATOS",
    },
    LAB_VIEW_ALIGNERS: {
        "title": "Control de alineadores",
        "subtitle": "Flujos por producto, pausas visibles y tiempos bajo control.",
        "badge": "🦷 FLUJO DE ALINEADORES",
    },
    LAB_VIEW_GUIDES: {
        "title": "Solicitudes de guía",
        "subtitle": "Solicita guías DHL como ARTTD JIMENA, revisa las que siguen en espera "
                    "y consulta las que ya cargó almacén.",
        "badge": "📋 GUÍAS DE ENVÍO",
    },
}
USER_VISIBLE_TABS = {
    "Admin": ["nuevo", "estefano"],
    "Jime": ["nuevo", "estefano"],
    "Lesly": ["nuevo", "estefano"],
    "Vero": ["vero"],
    "Juan": ["nuevo", "estefano"],
    "Paula": ["nuevo", "estefano"],
}
PAYMENT_STATUSES = {"PAGO PLANEACIÓN", "PAGO CONFECCIÓN"}
PAYMENT_CHANGED = ("Este pago cambió mientras lo tenías abierto y lo tuyo todavía no se guarda. Arriba ves cómo quedó; "
                   "el archivo, el link y la casilla que cambiaste siguen aquí. Revisa y pulsa Guardar estado del pago.")
PAYMENT_LOG_COLUMNS = ("PAGO_ESTADO", "PAGO_FECHA", "PAGO_COMPROBANTE", "PAGO_VALIDADO_POR", "PUEDE_AVANZAR",
                       "MOTIVO_BLOQUEO")
# Los perfiles globales conservan acceso a todas las áreas y excepción de pagos.
# Perfiles con acceso global: ven todos los pedidos y tienen los mismos permisos
# operativos que Admin. Una sola fuente de verdad evita restricciones accidentales.
ADMIN_ACCESS_USERS = frozenset({"Admin", "Jime", "Lesly"})
UNRESTRICTED_STAGE_USERS = ADMIN_ACCESS_USERS
PLANNING_STATUSES = ["EN PLANEACIÓN", "SOLICITUD DE CAMBIOS", "STL PSM ENVIADO", "EN DISEÑO"]
USER_TAB_STATUSES = {
    "Jime": [
        *PLANNING_STATUSES,
        "ORDEN RECIBIDA",
        "REVISIÓN DE ARCHIVOS",
        "ESCANEO MAL (EN REPETICIÓN)",
        "REALIZAR SOLICITUD PAGO",
        "REALIZAR SOLICITUD PAGO PLANEACIÓN",
        "PAGO PLANEACIÓN",
        "PAGO CONFECCIÓN",
        "REVISIÓN DISEÑO DOCTOR",
        "VOBO/ACEPTACIÓN PLANEACIÓN",
        "SOLICITUD GUÍA PSM + PSM",
        "PDTE ENVIAR GUÍA PSM + PSM",
        "GUÍA PSM + PSM ENVIADA",
        "ESPERANDO STL PSM DOCTOR",
        "GENERACIÓN DE GUÍA",
        "EMPACADO/LISTO P/ENVÍO",
        "PRODUCTO ENVIADO",
    ],
    "Pagos": ["PAGO PLANEACIÓN", "PAGO CONFECCIÓN"],
    "Lesly": ["LISTO P/SINTERIZADO", "ELABORACIÓN PLATINA", "EN SINTERIZADO Y HORNEADO"],
    "Vero": [
        "LISTO P/CONFECCIÓN",
        "PULIDO (EN CONFECCIÓN)",
        "SOLDADURA (EN CONFECCIÓN)",
        "ARENADO (EN CONFECCIÓN)",
        "CONTROL DE CALIDAD Y FOTOEVIDENCIA",
        "LISTO P/EMPAQUETADO",
    ],
}
APP_TAB_OPTIONS = {
    "nuevo": "➕ Nuevo pedido",
    "estefano": "📥 Recibidos de Forms",
    "jime": "📋 Recepción y Seguimiento",
    "pagos": "💳 Control de Pagos",
    "lesly": "🖨️ Impresión y Sinterizado",
    "vero": "🛠️ Confección y Calidad",
    "alertas": "⏱️ Alertas",
    "todos": "📋 Todos los Procesos",
    "procesos": "⚙️ Procesos por Aparato",
}
USER_ALLOWED_TRANSITIONS = {
    "Jime": {
        "EN PLANEACIÓN": ["REVISIÓN DISEÑO DOCTOR"],
        "SOLICITUD DE CAMBIOS": ["EN PLANEACIÓN", "REVISIÓN DISEÑO DOCTOR"],
        "STL PSM ENVIADO": ["EN DISEÑO"],
        "EN DISEÑO": ["PAGO CONFECCIÓN"],
        "ORDEN RECIBIDA": ["REVISIÓN DE ARCHIVOS"],
        "REVISIÓN DE ARCHIVOS": ["ESCANEO MAL (EN REPETICIÓN)", "REALIZAR SOLICITUD PAGO", "REALIZAR SOLICITUD PAGO PLANEACIÓN"],
        "ESCANEO MAL (EN REPETICIÓN)": ["REVISIÓN DE ARCHIVOS", "REALIZAR SOLICITUD PAGO", "REALIZAR SOLICITUD PAGO PLANEACIÓN"],
        "REALIZAR SOLICITUD PAGO": ["PAGO CONFECCIÓN"],
        "REALIZAR SOLICITUD PAGO PLANEACIÓN": ["PAGO PLANEACIÓN"],
        "PAGO PLANEACIÓN": ["EN PLANEACIÓN"],
        "REVISIÓN DISEÑO DOCTOR": ["SOLICITUD DE CAMBIOS", "VOBO/ACEPTACIÓN PLANEACIÓN"],
        "VOBO/ACEPTACIÓN PLANEACIÓN": ["PAGO CONFECCIÓN", "SOLICITUD GUÍA PSM + PSM"],
        "PAGO CONFECCIÓN": [],
        "SOLICITUD GUÍA PSM + PSM": ["PDTE ENVIAR GUÍA PSM + PSM"],
        "PDTE ENVIAR GUÍA PSM + PSM": ["GUÍA PSM + PSM ENVIADA"],
        "GUÍA PSM + PSM ENVIADA": ["ESPERANDO STL PSM DOCTOR"],
        "ESPERANDO STL PSM DOCTOR": ["STL PSM ENVIADO"],
        "GENERACIÓN DE GUÍA": ["EMPACADO/LISTO P/ENVÍO"],
        "EMPACADO/LISTO P/ENVÍO": ["PRODUCTO ENVIADO"],
        "PRODUCTO ENVIADO": ["ENVÍO DE ENCUESTA"],
        "ENVÍO DE ENCUESTA": [],
    },
    "Pagos": {
        "PAGO PLANEACIÓN": ["EN PLANEACIÓN"],
        "PAGO CONFECCIÓN": [],
    },
    "Lesly": {
        "LISTO P/SINTERIZADO": ["ELABORACIÓN PLATINA"],
        "ELABORACIÓN PLATINA": ["EN SINTERIZADO Y HORNEADO"],
        "EN SINTERIZADO Y HORNEADO": ["LISTO P/CONFECCIÓN"],
    },
    "Vero": {
        "LISTO P/CONFECCIÓN": ["PULIDO (EN CONFECCIÓN)"],
        "PULIDO (EN CONFECCIÓN)": ["SOLDADURA (EN CONFECCIÓN)"],
        "SOLDADURA (EN CONFECCIÓN)": ["ARENADO (EN CONFECCIÓN)"],
        "ARENADO (EN CONFECCIÓN)": ["CONTROL DE CALIDAD Y FOTOEVIDENCIA"],
        "CONTROL DE CALIDAD Y FOTOEVIDENCIA": ["LISTO P/EMPAQUETADO"],
        "LISTO P/EMPAQUETADO": ["GENERACIÓN DE GUÍA"],
    },
}


APARATO_OPTIONS = [
    "MSE",
    "TIGER",
    "REVERSE",
    "HYRAX",
    "TRAMPA LINGUAL",
    "LEONE",
    "DISTALIZADOR",
]

PIEZA_SINTERIZADA_FLOW = [
    ("ORDEN RECIBIDA", None),
    ("REVISIÓN DE ARCHIVOS", "<5 hrs"),
    ("ESCANEO MAL (EN REPETICIÓN)", None),
    ("REALIZAR SOLICITUD PAGO", None),
    ("PAGO CONFECCIÓN", None),
    ("EN PLANEACIÓN", "<3 dias"),
    ("LISTO P/SINTERIZADO", "<1 dia"),
    ("ELABORACIÓN PLATINA", "<1 hr"),
    ("EN SINTERIZADO Y HORNEADO", "<1 dia"),
    ("LISTO P/CONFECCIÓN", "<1 dia"),
    ("PULIDO (EN CONFECCIÓN)", "<3 hrs"),
    ("SOLDADURA (EN CONFECCIÓN)", "<3 hrs"),
    ("ARENADO (EN CONFECCIÓN)", "<1 hr"),
    ("CONTROL DE CALIDAD Y FOTOEVIDENCIA", "<1 hr"),
    ("LISTO P/EMPAQUETADO", "<1 hr"),
    ("GENERACIÓN DE GUÍA", "<1 hr"),
    ("EMPACADO/LISTO P/ENVÍO", "<1 hr"),
    ("PRODUCTO ENVIADO", "<1 hr"),
    ("ENVÍO DE ENCUESTA", "<3 dias"),
]

MSE_FLOW = [
    ("ORDEN RECIBIDA", None),
    ("REVISIÓN DE ARCHIVOS", "<5 hrs"),
    ("ESCANEO MAL (EN REPETICIÓN)", None),
    ("REALIZAR SOLICITUD PAGO PLANEACIÓN", None),
    ("PAGO PLANEACIÓN", None),
    ("EN PLANEACIÓN", "<3 dias"),
    ("REVISIÓN DISEÑO DOCTOR", None),
    ("SOLICITUD DE CAMBIOS", "<3 dias"),
    ("VOBO/ACEPTACIÓN PLANEACIÓN", None),
    ("PAGO CONFECCIÓN", None),
    ("LISTO P/SINTERIZADO", "<1 dia"),
    ("ELABORACIÓN PLATINA", "<1 hr"),
    ("EN SINTERIZADO Y HORNEADO", "<1 dia"),
    ("LISTO P/CONFECCIÓN", "<1 dia"),
    ("PULIDO (EN CONFECCIÓN)", "<3 hrs"),
    ("SOLDADURA (EN CONFECCIÓN)", "<3 hrs"),
    ("ARENADO (EN CONFECCIÓN)", "<1 hr"),
    ("CONTROL DE CALIDAD Y FOTOEVIDENCIA", "<1 hr"),
    ("LISTO P/EMPAQUETADO", "<1 hr"),
    ("GENERACIÓN DE GUÍA", "<1 hr"),
    ("EMPACADO/LISTO P/ENVÍO", "<1 hr"),
    ("PRODUCTO ENVIADO", "<1 hr"),
    ("ENVÍO DE ENCUESTA", "<3 dias"),
]

DISTALIZADOR_FLOW = [
    *MSE_FLOW[:9],
    ("SOLICITUD GUÍA PSM + PSM", "<2 hrs"),
    ("PDTE ENVIAR GUÍA PSM + PSM", "<1 dia"),
    ("GUÍA PSM + PSM ENVIADA", "<1 hr"),
    ("ESPERANDO STL PSM DOCTOR", None),
    ("STL PSM ENVIADO", None),
    ("EN DISEÑO", "<3 dias"),
    *MSE_FLOW[9:],
]

PROCESS_CONFIG = {
    "PIEZA SINTERIZADA": PIEZA_SINTERIZADA_FLOW,
    "MSE": MSE_FLOW,
    "DISTALIZADOR": DISTALIZADOR_FLOW,
    "TIGER": DISTALIZADOR_FLOW,
    "LEONE": DISTALIZADOR_FLOW,
    "REVERSE": MSE_FLOW,
}

PROCESS_RESPONSIBLES = {
    "ORDEN RECIBIDA": "JIME",
    "REVISIÓN DE ARCHIVOS": "JIME",
    "ESCANEO MAL (EN REPETICIÓN)": "JIME",
    "REALIZAR SOLICITUD PAGO": "JIME",
    "REALIZAR SOLICITUD PAGO PLANEACIÓN": "JIME",
    "PAGO PLANEACIÓN": "JIME",
    "PAGO CONFECCIÓN": "JIME",
    "REVISIÓN DISEÑO DOCTOR": "JIME",
    "VOBO/ACEPTACIÓN PLANEACIÓN": "JIME",
    "SOLICITUD GUÍA PSM + PSM": "JIME",
    "PDTE ENVIAR GUÍA PSM + PSM": "JIME",
    "GUÍA PSM + PSM ENVIADA": "JIME",
    "ESPERANDO STL PSM DOCTOR": "JIME",
    "GENERACIÓN DE GUÍA": "JIME",
    "EMPACADO/LISTO P/ENVÍO": "JIME",
    "PRODUCTO ENVIADO": "JIME",
    "ENVÍO DE ENCUESTA": "JIME",
    "EN PLANEACIÓN": "JIME",
    "SOLICITUD DE CAMBIOS": "JIME",
    "STL PSM ENVIADO": "JIME",
    "EN DISEÑO": "JIME",
    "LISTO P/SINTERIZADO": "LESLY",
    "ELABORACIÓN PLATINA": "LESLY",
    "EN SINTERIZADO Y HORNEADO": "LESLY",
    "LISTO P/CONFECCIÓN": "VERO",
    "PULIDO (EN CONFECCIÓN)": "VERO",
    "SOLDADURA (EN CONFECCIÓN)": "VERO",
    "ARENADO (EN CONFECCIÓN)": "VERO",
    "CONTROL DE CALIDAD Y FOTOEVIDENCIA": "VERO",
    "LISTO P/EMPAQUETADO": "VERO",
}

PROCESS_ALIASES = {"HYRAX": "PIEZA SINTERIZADA", "TRAMPA LINGUAL": "PIEZA SINTERIZADA"}
STATUS_ALIASES = {
    "REVISION DE ARCHIVOS": "REVISIÓN DE ARCHIVOS",
    "REVISIÓN DEL DISEÑO POR DR": "REVISIÓN DISEÑO DOCTOR",
    "ELABORACIÓN PLATINA BANDAS": "ELABORACIÓN PLATINA",
    "PDTE ENVIO PSM + GUIA": "PDTE ENVIAR GUÍA PSM + PSM",
    "SOLICITUD GUIA PSM + PSM": "SOLICITUD GUÍA PSM + PSM",
    "PDTE ENVIAR GUIA PSM + PSM": "PDTE ENVIAR GUÍA PSM + PSM",
    "GUIA PSM + PSM ENVIADA": "GUÍA PSM + PSM ENVIADA",
    "PULIDO / EN CONFECCIÓN": "PULIDO (EN CONFECCIÓN)",
    "SOLDADURA / EN CONFECCIÓN": "SOLDADURA (EN CONFECCIÓN)",
    "ARENADO / EN CONFECCIÓN": "ARENADO (EN CONFECCIÓN)",
    "EMPACADO/LISTO P/ENVIO": "EMPACADO/LISTO P/ENVÍO",
    "ENVIO DE ENCUESTA": "ENVÍO DE ENCUESTA",
    "LISTO P/ENVÍO": "EMPACADO/LISTO P/ENVÍO",
    # ENVIADO ya no se trata como PRODUCTO ENVIADO: debe quedar fuera de Jime
    # hasta que el status sea exactamente PRODUCTO ENVIADO para enviar encuesta.
    "ESPERANDO STL PSM": "ESPERANDO STL PSM DOCTOR",
}
TERMINAL_STATUSES = {"ENVÍO DE ENCUESTA", "CANCELO"}
PAUSED_STATUS = "CONFECCION EN PAUSA"
PROCESS_STATUS_VALUES = [
    *list(dict.fromkeys(status for flow in PROCESS_CONFIG.values() for status, _ in flow)),
    "CANCELO",
]

VENDEDOR_OPTIONS = list(dropdown_fields.APP_VENDORS)

SERVICIO_OPTIONS = [
    "PLANEACIÓN COMPLETA",
    "CONFECCIÓN",
    "PLANEACIÓN & CONFECCIÓN",
    "DISEÑO & CONFECCIÓN",
    "PLANEACION",
]

ARCHIVOS_RECIBIDOS_OPTIONS = [
    "STL",
    "TOMOGRAFÍA",
    "STL+TOMO",
]

PAGO_OPTIONS = [
    "ANTICIPO",
    "TOTAL",
    "SIN PAGO",
    "CANCELO",
]

APARATO_DISPLAY = {
    "MSE": "🟤 MSE",
    "TIGER": "🟡 TIGER",
    "REVERSE": "🟢 REVERSE",
    "HYRAX": "🟠 HYRAX",
    "TRAMPA LINGUAL": "⚪ TRAMPA LINGUAL",
    "LEONE": "🔵 LEONE",
    "DISTALIZADOR": "⚫ DISTALIZADOR",
}

STATUS_DISPLAY = {
    "ORDEN RECIBIDA": "📥 ORDEN RECIBIDA",
    "REALIZAR SOLICITUD PAGO": "🧾 REALIZAR SOLICITUD PAGO",
    "REALIZAR SOLICITUD PAGO PLANEACIÓN": "🧾 REALIZAR SOLICITUD PAGO PLANEACIÓN",
    "REVISIÓN DE ARCHIVOS": "🔵 REVISIÓN DE ARCHIVOS",
    "ESCANEO MAL (EN REPETICIÓN)": "🔴 ESCANEO MAL (EN REPETICIÓN)",
    "PAGO PLANEACIÓN": "💳 PAGO PLANEACIÓN",
    "EN PLANEACIÓN": "🟡 EN PLANEACIÓN",
    "REVISIÓN DISEÑO DOCTOR": "⚪ REVISIÓN DISEÑO DOCTOR",
    "SOLICITUD DE CAMBIOS": "🟤 SOLICITUD DE CAMBIOS",
    "VOBO/ACEPTACIÓN PLANEACIÓN": "✅ VOBO/ACEPTACIÓN PLANEACIÓN",
    "SOLICITUD GUÍA PSM + PSM": "📩 SOLICITUD GUÍA PSM + PSM",
    "PDTE ENVIAR GUÍA PSM + PSM": "🔴 PDTE ENVIAR GUÍA PSM + PSM",
    "GUÍA PSM + PSM ENVIADA": "📤 GUÍA PSM + PSM ENVIADA",
    "ESPERANDO STL PSM DOCTOR": "🟨 ESPERANDO STL PSM DOCTOR",
    "STL PSM ENVIADO": "📁 STL PSM ENVIADO",
    "EN DISEÑO": "🎨 EN DISEÑO",
    "PAGO CONFECCIÓN": "💳 PAGO CONFECCIÓN",
    "LISTO P/SINTERIZADO": "⚪ LISTO P/SINTERIZADO",
    "ELABORACIÓN PLATINA": "🟣 ELABORACIÓN PLATINA",
    "EN SINTERIZADO Y HORNEADO": "⚫ EN SINTERIZADO Y HORNEADO",
    "LISTO P/CONFECCIÓN": "🌸 LISTO P/CONFECCIÓN",
    "PULIDO (EN CONFECCIÓN)": "✨ PULIDO (EN CONFECCIÓN)",
    "SOLDADURA (EN CONFECCIÓN)": "🔥 SOLDADURA (EN CONFECCIÓN)",
    "ARENADO (EN CONFECCIÓN)": "💨 ARENADO (EN CONFECCIÓN)",
    "PULIDO (EN CONFECCIÓN)": "✨ PULIDO (EN CONFECCIÓN)",
    "SOLDADURA (EN CONFECCIÓN)": "🔥 SOLDADURA / EN CONFECCIÓN",
    "ARENADO (EN CONFECCIÓN)": "💨 ARENADO / EN CONFECCIÓN",
    "CONTROL DE CALIDAD Y FOTOEVIDENCIA": "📸 CONTROL DE CALIDAD Y FOTOEVIDENCIA",
    "LISTO P/EMPAQUETADO": "📦 LISTO P/EMPAQUETADO",
    "GENERACIÓN DE GUÍA": "🧾 GENERACIÓN DE GUÍA",
    "EMPACADO/LISTO P/ENVÍO": "🟢 EMPACADO/LISTO P/ENVÍO",
    "PRODUCTO ENVIADO": "✅ PRODUCTO ENVIADO",
    "ENVÍO DE ENCUESTA": "📝 ENVÍO DE ENCUESTA",
    "FALTA PAGO COMPLETO": "🟣 FALTA PAGO COMPLETO",
    "CONFECCION EN PAUSA": "🚫 CONFECCION EN PAUSA",
    "CANCELO": "🔵 CANCELO",
}


VENDEDOR_DISPLAY = {
    "ALEJANDRO": "👨 ALEJANDRO",
    "ANA KAREN": "👩 " + dropdown_fields.vendor_display_name("ANA KAREN"),
    "BLANCA": "👩 BLANCA",
    "CASSANDRA": "👩 CASSANDRA",
    "DANIELA": "👩 DANIELA",
    "SOFI": "👩 SOFI",
    "MICHELLE": "👩 MICHELLE",
    "KAREN JACQUIE": "👩 " + dropdown_fields.vendor_display_name("KAREN JACQUIE"),
    "NORMA": "👩 NORMA",
    "PAULINA": "👩 PAULINA",
    # Sólo para mostrar pedidos históricos; no se ofrece en el catálogo activo.
    "SANTIAGO": "👨 SANTIAGO",
    "JIME": "👩 JIME",
    "LESLY": "👩 LESLY",
}

SERVICIO_DISPLAY = {
    "PLANEACIÓN COMPLETA": "📋 PLANEACIÓN COMPLETA",
    "CONFECCIÓN": "🦷 CONFECCIÓN",
    "PLANEACIÓN & CONFECCIÓN": "🔵 PLANEACIÓN & CONFECCIÓN",
    "DISEÑO & CONFECCIÓN": "🟣 DISEÑO & CONFECCIÓN",
    "DISEÑO & CONFECCION": "🟣 DISEÑO & CONFECCION",
    "PLANEACION": "📄 PLANEACION",
}

ARCHIVOS_RECIBIDOS_DISPLAY = {
    "STL": "📁 STL",
    "TOMOGRAFÍA": "🩻 TOMOGRAFÍA",
    "STL+TOMO": "📁🩻 STL+TOMO",
}

PAGO_DISPLAY = {
    "ANTICIPO": "🔴 ANTICIPO",
    "TOTAL": "🟢 TOTAL",
    "SIN PAGO": "⚪ SIN PAGO",
    "CANCELO": "🔵 CANCELO",
}

DISPLAY_OPTIONS_BY_COLUMN = {
    APARATO_COLUMN: APARATO_DISPLAY,
    STATUS_COLUMN: STATUS_DISPLAY,
    "VENDEDOR": VENDEDOR_DISPLAY,
    "SERVICIO": SERVICIO_DISPLAY,
    "ARCHIVOS RECIBIDOS": ARCHIVOS_RECIBIDOS_DISPLAY,
    "PAGO": PAGO_DISPLAY,
}

SHEET_STYLE_COLORS = {
    APARATO_COLUMN: {
        "MSE": ("#7B3F0A", "#FFFFFF"),
        "TIGER": ("#C99A2E", "#FFFFFF"),
        "REVERSE": ("#A8B94B", "#FFFFFF"),
        "HYRAX": ("#FF6A2A", "#FFFFFF"),
        "TRAMPA LINGUAL": ("#E6E6E6", "#333333"),
        "LEONE": ("#2D6373", "#FFFFFF"),
        "DISTALIZADOR": ("#444444", "#FFFFFF"),
    },
    STATUS_COLUMN: {
        "ORDEN RECIBIDA": ("#DDEBFF", "#123A63"),
        "REALIZAR SOLICITUD PAGO": ("#FFF3CD", "#7A4D00"),
        "REALIZAR SOLICITUD PAGO PLANEACIÓN": ("#FFF3CD", "#7A4D00"),
        "REVISIÓN DE ARCHIVOS": ("#C9E6EC", "#2A5964"),
        "ESCANEO MAL (EN REPETICIÓN)": ("#F8B4B4", "#8A0000"),
        "PAGO PLANEACIÓN": ("#E9D8FD", "#553C9A"),
        "EN PLANEACIÓN": ("#FFE86A", "#000000"),
        "REVISIÓN DISEÑO DOCTOR": ("#E6E6E6", "#333333"),
        "SOLICITUD DE CAMBIOS": ("#6B4B17", "#FFFFFF"),
        "VOBO/ACEPTACIÓN PLANEACIÓN": ("#B7F7C1", "#145A20"),
        "SOLICITUD GUÍA PSM + PSM": ("#BDE7FF", "#005EA8"),
        "PDTE ENVIAR GUÍA PSM + PSM": ("#FFA7A0", "#B00000"),
        "GUÍA PSM + PSM ENVIADA": ("#B7F7C1", "#145A20"),
        "ESPERANDO STL PSM DOCTOR": ("#FAD98A", "#6B4B17"),
        "STL PSM ENVIADO": ("#CDEAFE", "#0B4F6C"),
        "EN DISEÑO": ("#DCC4F4", "#6A3D8E"),
        "PAGO CONFECCIÓN": ("#E9D8FD", "#553C9A"),
        "LISTO P/SINTERIZADO": ("#E6E6E6", "#333333"),
        "ELABORACIÓN PLATINA": ("#DCC4F4", "#6A3D8E"),
        "EN SINTERIZADO Y HORNEADO": ("#444444", "#FFFFFF"),
        "LISTO P/CONFECCIÓN": ("#F7A7C3", "#7A1740"),
        "PULIDO (EN CONFECCIÓN)": ("#D6F5D6", "#1B5E20"),
        "SOLDADURA (EN CONFECCIÓN)": ("#FFCCBC", "#BF360C"),
        "ARENADO (EN CONFECCIÓN)": ("#D7CCC8", "#4E342E"),
        "PULIDO (EN CONFECCIÓN)": ("#D6F5D6", "#1B5E20"),
        "SOLDADURA (EN CONFECCIÓN)": ("#FFCCBC", "#BF360C"),
        "ARENADO (EN CONFECCIÓN)": ("#D7CCC8", "#4E342E"),
        "CONTROL DE CALIDAD Y FOTOEVIDENCIA": ("#B3E5FC", "#01579B"),
        "LISTO P/EMPAQUETADO": ("#C8E6C9", "#1B5E20"),
        "GENERACIÓN DE GUÍA": ("#FFF9C4", "#795548"),
        "EMPACADO/LISTO P/ENVÍO": ("#8FD84A", "#000000"),
        "PRODUCTO ENVIADO": ("#7BE84D", "#000000"),
        "ENVÍO DE ENCUESTA": ("#BBDEFB", "#0D47A1"),
        "FALTA PAGO COMPLETO": ("#5D3B93", "#FFFFFF"),
        "CONFECCION EN PAUSA": ("#B80F0F", "#FFFFFF"),
        "CANCELO": ("#1F6DD1", "#000000"),
    },
    "SERVICIO": {
        "PLANEACIÓN COMPLETA": ("#FAD98A", "#6B4B17"),
        "CONFECCIÓN": ("#F6C09B", "#8A3F16"),
        "PLANEACIÓN & CONFECCIÓN": ("#9DD7FF", "#005EA8"),
        "DISEÑO & CONFECCIÓN": ("#DCC4F4", "#6A3D8E"),
        "DISEÑO & CONFECCION": ("#DCC4F4", "#6A3D8E"),
        "PLANEACION": ("#E6E6E6", "#333333"),
    },
    "ARCHIVOS RECIBIDOS": {
        "STL": ("#B80F0F", "#FFFFFF"),
        "TOMOGRAFÍA": ("#B80F0F", "#FFFFFF"),
        "STL+TOMO": ("#7BE84D", "#000000"),
    },
    "PAGO": {
        "ANTICIPO": ("#B80F0F", "#FFFFFF"),
        "TOTAL": ("#7BE84D", "#000000"),
        "SIN PAGO": ("#E6E6E6", "#333333"),
        "CANCELO": ("#1F6DD1", "#FFFFFF"),
    },
}

STYLE_COLUMNS = set(SHEET_STYLE_COLORS)

# Colores para aparatos que aparecen en PROCESOS POR APARATO pero todavía no
# tienen un color curado en SHEET_STYLE_COLORS. Se asignan en orden, uno
# distinto por aparato nuevo, para que no se vean todos con el mismo gris.
FALLBACK_APARATO_COLOR_PALETTE = [
    ("#6A4C93", "#FFFFFF"),
    ("#1982C4", "#FFFFFF"),
    ("#B5179E", "#FFFFFF"),
    ("#43AA8B", "#FFFFFF"),
    ("#F94144", "#FFFFFF"),
    ("#F9C74F", "#000000"),
    ("#277DA1", "#FFFFFF"),
    ("#9B5DE5", "#FFFFFF"),
]

FIELD_LABEL_DISPLAY = {
    ID_COLUMN: "🆔 Columna 1",
    APARATO_COLUMN: "🦷 APARATO",
    STATUS_COLUMN: "🚦 STATUS",
    "NOMBRE DOCTOR": "👩‍⚕️ NOMBRE DOCTOR",
    "NOMBRE PACIENTE": "🙂 NOMBRE PACIENTE",
    "DETALLE COMENTARIOS": "📝 DETALLE COMENTARIOS",
    "DETALLES & COMENTARIOS FINALES": "🗒️ DETALLES & COMENTARIOS FINALES",
    "VENDEDOR": "🤝 VENDEDOR",
    "SERVICIO": "🛠️ SERVICIO",
    "ARCHIVOS RECIBIDOS": "📁 ARCHIVOS RECIBIDOS",
    "PAGO": "💳 PAGO",
    "DÍAS DE ENTREGA": "📆 DÍAS DE ENTREGA",
    "FECHA DE RECEPCIÓN": "📥 FECHA DE RECEPCIÓN",
    "FECHA PAGO PLANEACION": "💳 FECHA PAGO PLANEACION",
    "FECHA PAGO CONFECCION": "💳 FECHA PAGO CONFECCION",
    "FECHA PARA ENTREGA": "📦 FECHA PARA ENTREGA",
    "FECHA IMPRESIÓN": "🖨️ FECHA IMPRESIÓN",
    "FECHA ENVÍO": "🚚 FECHA ENVÍO",
    "FECHA/HORA ENVÍO STEFANO": "🚚 FECHA/HORA ENVÍO STEFANO",
    "FECHA/HORA ENTREGA STEFANO": "📬 FECHA/HORA ENTREGA STEFANO",
    "ID_LOG": "🔢 ID_LOG",
    "FASE_ORDEN": "🧭 FASE_ORDEN",
    "STATUS_SIGUIENTE": "➡️ STATUS_SIGUIENTE",
    "RESPONSABLE": "🙋 RESPONSABLE",
    "USUARIO": "👤 USUARIO",
    "FECHA_INICIO": "▶️ FECHA_INICIO",
    "HORA_INICIO": "🕒 HORA_INICIO",
    "FECHA_LIMITE": "📅 FECHA_LIMITE",
    "HORA_LIMITE": "⏰ HORA_LIMITE",
    "FECHA_FIN": "🏁 FECHA_FIN",
    "HORA_FIN": "🕔 HORA_FIN",
    "DURACION_HORAS": "⏳ DURACION_HORAS",
    "TIEMPO_CONFIGURADO": "⚙️ TIEMPO_CONFIGURADO",
    "TIEMPO_MAXIMO_HORAS": "⏱️ TIEMPO_MAXIMO_HORAS",
    "ESTADO_ALERTA": "🚨 ESTADO_ALERTA",
    "COMENTARIOS_CAMBIO": "💬 COMENTARIOS_CAMBIO",
    "FECHA_REGISTRO_LOG": "🗓️ FECHA_REGISTRO_LOG",
    "PAGO_REQUERIDO": "💳 PAGO_REQUERIDO",
    "TIPO_PAGO_REQUERIDO": "🏷️ TIPO_PAGO_REQUERIDO",
    "PAGO_ESTADO": "✅ PAGO_ESTADO",
    "PAGO_FECHA": "📅 PAGO_FECHA",
    "PAGO_COMPROBANTE": "🔗 PAGO_COMPROBANTE",
    "PAGO_VALIDADO_POR": "👤 PAGO_VALIDADO_POR",
    "PUEDE_AVANZAR": "➡️ PUEDE_AVANZAR",
    "MOTIVO_BLOQUEO": "⛔ MOTIVO_BLOQUEO",
    "ARCHIVOS_ESTEFANO_URL": "📁 ARCHIVOS PLANEACIÓN / JIME",
    "REGISTRO_ACTIVO": "🟢 REGISTRO_ACTIVO",
    "ESTADO_ALERTA_VISUAL": "🚦 ESTADO_ALERTA_VISUAL",
    "HORAS_TRANSCURRIDAS": "⌛ HORAS_TRANSCURRIDAS",
}

SELECTBOX_OPTIONS_BY_COLUMN = {
    APARATO_COLUMN: APARATO_OPTIONS,
    STATUS_COLUMN: PROCESS_STATUS_VALUES,
    "VENDEDOR": VENDEDOR_OPTIONS,
    "SERVICIO": SERVICIO_OPTIONS,
    "ARCHIVOS RECIBIDOS": ARCHIVOS_RECIBIDOS_OPTIONS,
    "PAGO": PAGO_OPTIONS,
}

DATE_COLUMNS = {
    "FECHA DE RECEPCIÓN",
    "FECHA PAGO PLANEACION",
    "FECHA PAGO CONFECCION",
    "FECHA PARA ENTREGA",
    "FECHA IMPRESIÓN",
    "FECHA ENVÍO",
}

DATETIME_TEXT_COLUMNS = {
    "FECHA/HORA ENVÍO STEFANO",
    "FECHA/HORA ENTREGA STEFANO",
}

TEXT_AREA_COLUMNS = {
    "DETALLE COMENTARIOS",
    "DETALLES & COMENTARIOS FINALES",
}

# FECHA PARA ENTREGA (columna L) es una fórmula matricial de la hoja:
# =MAP(K161:K983, LAMBDA(fecha, IF(fecha="", "", WORKDAY(INT(fecha), 6)))),
# es decir, envío a Stefano + 6 días hábiles. Cualquier valor escrito en su
# rango (incluso con USER_ENTERED) rompe la fórmula (#REF!) y deja en blanco
# todas las fechas de entrega: la app sólo la lee y nunca la escribe.
ESTATUS_FORMULA_COLUMNS = ("FECHA PARA ENTREGA",)
FREE_TEXT_COLUMNS = {"NOMBRE DOCTOR", "NOMBRE PACIENTE", "DETALLE COMENTARIOS", "DETALLES & COMENTARIOS FINALES",
                     "COMENTARIOS_CAMBIO", "MOTIVO_BLOQUEO"}
FORMULA_DELIVERY_HELP = (
    "La calcula la hoja: FECHA/HORA ENVÍO STEFANO + 6 días hábiles. La app no la "
    "modifica; la salida proyectada por etapas está en ENTREGA ESTIMADA."
)
SPECIAL_PAYMENT_SLA_APPARATUSES = {"DISTALIZADOR", "TIGER", "LEONE"}
SPECIAL_PAYMENT_SLA_BUSINESS_DAYS = 10
PLANNING_PAYMENT_SLA_TARGET_STATUS = "GUÍA PSM + PSM ENVIADA"
CONFECTION_PAYMENT_SLA_TARGET_STATUS = "PRODUCTO ENVIADO"

SPANISH_MONTHS = {
    "ENERO": 1,
    "FEBRERO": 2,
    "MARZO": 3,
    "ABRIL": 4,
    "MAYO": 5,
    "JUNIO": 6,
    "JULIO": 7,
    "AGOSTO": 8,
    "SEPTIEMBRE": 9,
    "SETIEMBRE": 9,
    "OCTUBRE": 10,
    "NOVIEMBRE": 11,
    "DICIEMBRE": 12,
}


# ==============================
# 🧰 UTILIDADES GENERALES
# ==============================
def app_now() -> datetime:
    """Devuelve la fecha/hora actual de la app en horario de Ciudad de México.

    Se regresa sin tzinfo para mantener compatibilidad con los valores existentes
    guardados en Google Sheets, pero la fuente siempre es America/Mexico_City.
    """

    return datetime.now(APP_TIMEZONE).replace(tzinfo=None)


def app_today() -> date:
    """Devuelve la fecha actual de Ciudad de México para defaults de formularios."""

    return app_now().date()


def normalize_text(value: Any) -> str:
    """Normaliza texto para comparaciones tolerantes a mayúsculas y acentos."""

    if value is None:
        return ""
    return normalize_key(str(value))


def parse_datetime_text(value: Any, *, dayfirst: bool = True) -> pd.Timestamp:
    """Parsea fechas conocidas evitando warnings de pandas por dayfirst."""

    text = clean_cell(value).strip()
    if not text:
        return pd.NaT

    normalized = " ".join(text.replace("/", "-").split())
    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
        "%d-%m-%Y %H:%M:%S",
        "%d-%m-%Y %H:%M",
        "%d-%m-%Y",
    ]
    for date_format in formats:
        try:
            return pd.Timestamp(datetime.strptime(normalized, date_format))
        except ValueError:
            continue

    return pd.to_datetime(text, errors="coerce", dayfirst=dayfirst)


def parse_simple_date(value: Any) -> date | None:
    """Convierte fechas simples de Sheets a date cuando es seguro hacerlo."""

    text = clean_cell(value).strip()
    if not text:
        return None

    normalized = normalize_text(text).replace("/", "-")
    parts = normalized.split()
    if len(parts) >= 2 and parts[0].isdecimal() and parts[1] in SPANISH_MONTHS:
        day, month = int(parts[0]), SPANISH_MONTHS[parts[1]]
        try:
            if len(parts) >= 3 and parts[2].isdecimal():
                return date(int(parts[2]), month, day)
            return date_without_year(day, month, app_today())
        except (ValueError, OverflowError):
            return None

    parsed = parse_datetime_text(text, dayfirst=True)
    if pd.isna(parsed):
        return None
    return parsed.date()


def parse_spanish_datetime(value: Any) -> datetime | None:
    """Convierte textos como '23 DICIEMBRE 9:00 AM' a datetime cuando sea posible."""

    text = " ".join(clean_cell(value).strip().split())
    if not text:
        return None

    normalized = normalize_text(text).replace("/", "-")
    parts = normalized.split()
    if len(parts) >= 2 and parts[0].isdecimal() and parts[1] in SPANISH_MONTHS:
        day = int(parts[0])
        month = SPANISH_MONTHS[parts[1]]
        year = None
        time_parts = parts[2:]
        if time_parts and time_parts[0].isdecimal() and len(time_parts[0]) == 4:
            year = int(time_parts[0])
            time_parts = time_parts[1:]

        parsed_time = datetime.min.time()
        if time_parts:
            time_text = " ".join(time_parts)
            parsed_time_candidate = pd.to_datetime(
                time_text, errors="coerce"
            )
            if not pd.isna(parsed_time_candidate):
                parsed_time = parsed_time_candidate.time().replace(
                    second=0, microsecond=0
                )

        try:
            written = date(year, month, day) if year is not None else date_without_year(day, month, app_today())
            return datetime.combine(written, parsed_time)
        except (ValueError, OverflowError):
            return None

    parsed = parse_datetime_text(text, dayfirst=True)
    if pd.isna(parsed):
        return None
    moment = plausible_start(parsed.to_pydatetime())
    return moment and moment.replace(second=0, microsecond=0)


def format_sheet_date(value: date) -> str:
    """Formatea fechas como texto YYYY/MM/DD para que Sheets las muestre establemente."""

    return value.strftime("%Y/%m/%d")


def format_sheet_datetime(value: datetime) -> str:
    """Formatea fecha/hora como texto YYYY/MM/DD HH:MM para columnas combinadas."""

    return value.strftime("%Y/%m/%d %H:%M")


SPANISH_WEEKDAY_ABBREVIATIONS = ("lun", "mar", "mié", "jue", "vie", "sáb", "dom")


def format_short_day(value: date) -> str:
    """Formatea un día para la mesa: ``vie 09/10``."""

    return f"{SPANISH_WEEKDAY_ABBREVIATIONS[value.weekday()]} {value:%d/%m}"


def format_short_datetime(value: datetime) -> str:
    """Formatea día y hora (24 h) para la mesa: ``vie 09/10 13:56``."""

    return f"{format_short_day(value)} {value:%H:%M}"

def is_numeric_value(value: Any) -> bool:
    """Indica si un valor de celda puede editarse como número."""

    text = clean_cell(value).strip()
    if not text:
        return False
    try:
        float(text.replace(",", "."))
    except ValueError:
        return False
    return True


def build_selectbox_options(fixed_options: list[str], current_value: str) -> list[str]:
    """Incluye temporalmente valores existentes que no están en el catálogo fijo."""

    options = ["", *fixed_options]
    if current_value and current_value not in options:
        options.append(current_value)
    return options


_VENDOR_BY_LABEL = {label: name for name, label in VENDEDOR_DISPLAY.items()}
_DISPLAY_VALUES = {value for options in DISPLAY_OPTIONS_BY_COLUMN.values() for value in options.values()}


def clean_display_value(value: Any) -> str:
    """Quita el emoji de una opción visual antes de guardar en Google Sheets."""

    text = clean_cell(value).strip()
    if text in _VENDOR_BY_LABEL:
        return _VENDOR_BY_LABEL[text]
    return text.split(" ", 1)[1] if text in _DISPLAY_VALUES and " " in text else text


@lru_cache(maxsize=512)
def _apparatus_components_from_text(text: str) -> tuple[str, ...]:
    """Versión cacheada para no renormalizar cada celda en cada filtro."""

    if not text:
        return ()
    known_values = [*APARATO_OPTIONS, *PROCESS_CONFIG, *PROCESS_ALIASES]
    known_by_normalized = {
        normalize_text(option): option for option in known_values
    }
    components: list[str] = []
    seen: set[str] = set()
    for token in re.split(r"\s*(?:\+|,|;|\n)\s*", text):
        cleaned = clean_display_value(token).strip()
        if not cleaned:
            continue
        normalized = normalize_text(cleaned)
        canonical = known_by_normalized.get(normalized, cleaned)
        canonical_key = normalize_text(canonical)
        if canonical_key not in seen:
            components.append(canonical)
            seen.add(canonical_key)
    return tuple(components)


def apparatus_components(value: Any) -> list[str]:
    """Separa y normaliza una combinación como ``TIGER + DISTALIZADOR``."""

    return list(_apparatus_components_from_text(clean_cell(value).strip()))


@lru_cache(maxsize=512)
def _canonical_apparatus_from_text(text: str) -> str:
    components = list(_apparatus_components_from_text(text))
    catalog_order = {
        normalize_text(option): index for index, option in enumerate(APARATO_OPTIONS)
    }
    components.sort(
        key=lambda option: (
            catalog_order.get(normalize_text(option), len(catalog_order)),
            normalize_text(option),
        )
    )
    return " + ".join(components)


def canonical_apparatus_value(value: Any) -> str:
    """Devuelve una combinación estable, sin emojis y separada por `` + ``."""

    return _canonical_apparatus_from_text(clean_cell(value).strip())


def is_valid_apparatus_combination(value: Any, previous: Any = "") -> bool:
    """Acepta opciones del catálogo y las que el pedido ya tenía, sin texto libre nuevo."""

    components = apparatus_components(value)
    valid = {normalize_text(option) for option in [*APARATO_OPTIONS, *apparatus_components(previous)]}
    return bool(components) and all(normalize_text(option) in valid for option in components)


def apparatus_combination_values() -> list[str]:
    """Catálogo de combinaciones que puede producir el editor múltiple."""

    return [
        " + ".join(selected)
        for size in range(1, len(APARATO_OPTIONS) + 1)
        for selected in itertools.combinations(APARATO_OPTIONS, size)
    ]


def display_selectbox_value(column: str, value: str) -> str:
    """Devuelve el texto visual con emoji para una columna selectbox."""

    canonical_column = canonical_column_name(column)
    cleaned_value = clean_display_value(clean_cell(value).strip())
    if canonical_column == APARATO_COLUMN:
        components = apparatus_components(value)
        display_options = DISPLAY_OPTIONS_BY_COLUMN.get(canonical_column, {})
        return " + ".join(
            display_options.get(component, component) for component in components
        )
    if canonical_column == STATUS_COLUMN:
        cleaned_value = normalize_status_alias(cleaned_value)
    if canonical_column == "VENDEDOR":
        cleaned_value = dropdown_fields.canonical_vendor(cleaned_value)
    if not cleaned_value:
        return ""
    display_options = DISPLAY_OPTIONS_BY_COLUMN.get(canonical_column, {})
    return display_options.get(cleaned_value, cleaned_value)


def build_order_type_label(row: pd.Series) -> str:
    """Construye una etiqueta de pedido basada en APARATO y SERVICIO, no en el ID."""

    apparatus = display_selectbox_value(
        APARATO_COLUMN, clean_cell(row.get(APARATO_COLUMN, "")).strip()
    )
    service = display_selectbox_value("SERVICIO", clean_cell(row.get("SERVICIO", "")).strip())
    label_parts = []
    if apparatus:
        label_parts.append(f"🦷 {apparatus}")
    if service:
        label_parts.append(f"🛠️ {service}")
    return " | ".join(label_parts) or "Sin APARATO / SERVICIO"


def build_display_selectbox_options(
    column: str, fixed_options: list[str], current_value: str
) -> list[str]:
    """Construye opciones visuales con emoji manteniendo valores limpios internos."""

    canonical_column = canonical_column_name(column)
    cleaned_current_value = clean_display_value(clean_cell(current_value).strip())
    clean_options = build_selectbox_options(fixed_options, cleaned_current_value)
    return [display_selectbox_value(canonical_column, option) for option in clean_options]


def display_field_label(column: str, *, required: bool = False) -> str:
    """Devuelve un encabezado de campo más visual sin cambiar el nombre real de columna."""

    canonical_column = canonical_column_name(column)
    label = FIELD_LABEL_DISPLAY.get(canonical_column, clean_cell(column).strip())
    return f"{label} *" if required else label


def build_dataframe_column_config(df: pd.DataFrame) -> dict[str, Any]:
    """Configura encabezados visuales con emoji para tablas sin alterar el DataFrame."""

    return {
        column: st.column_config.Column(display_field_label(column))
        for column in df.columns
        if column in FIELD_LABEL_DISPLAY
    }


def clean_cell(value: Any) -> str:
    """Convierte celdas vacías/NaN en string vacío."""

    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    text = str(value)
    return "" if text.strip().lower() == "nan" else text


def row_cell(row: list[Any], position: int | None) -> str:
    """Texto de una celda por posición (desde 1); "" si el renglón es más corto o falta la columna."""

    return clean_cell(row[position - 1]).strip() if position and position <= len(row) else ""


def prepare_sheet_value(value: Any) -> str:
    """Formatea valores para enviarlos de forma segura a Google Sheets."""

    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value)


def sheet_cell_value(column: str, value: Any) -> str:
    """Valor de una celda; el texto libre queda tal como se escribió.

    Google interpreta lo que recibe como si se tecleara: «3/7» sería una fecha,
    «00123» un número y «- falta STL» un error. El apóstrofo inicial lo evita y
    no se guarda ni se muestra. Fechas, montos, listas y folios van sin él.
    """

    text = prepare_sheet_value(value)
    if canonical_column_name(column) in FREE_TEXT_COLUMNS and not re.fullmatch(r"([^\W\d_]\D*)?", text):
        return f"'{text}"
    return text


def ensure_unique_column_names(columns: list[str]) -> list[str]:
    """Evita columnas duplicadas al mostrar hojas horizontales en DataFrame."""

    counts: dict[str, int] = {}
    unique_columns: list[str] = []
    for index, raw_column in enumerate(columns):
        base = str(raw_column).strip() or f"Columna_{index + 1}"
        count = counts.get(base, 0)
        column = base if count == 0 else f"{base}_{count + 1}"
        while column in unique_columns:
            count += 1
            column = f"{base}_{count + 1}"
        counts[base] = count + 1
        unique_columns.append(column)
    return unique_columns


def canonical_header_key(value: Any) -> str:
    """Normaliza encabezados de Sheets ignorando saltos de línea y espacios extra."""

    return " ".join(normalize_text(value).split())


def build_header_positions(headers: list[str]) -> dict[str, int]:
    """Mapea encabezados a posiciones 1-based con comparación flexible."""

    positions: dict[str, int] = {}
    for index, header in enumerate(headers, start=1):
        cleaned_header = clean_cell(header).strip()
        if cleaned_header and cleaned_header not in positions:
            positions[cleaned_header] = index

        canonical_header = canonical_header_key(header)
        if canonical_header and canonical_header not in positions:
            positions[canonical_header] = index

    return positions


def get_header_position(headers: list[str], column: str) -> int | None:
    """Devuelve la posición 1-based de una columna aceptando encabezados con saltos."""

    positions = build_header_positions(headers)
    return positions.get(column) or positions.get(canonical_header_key(column))


def known_estatus_columns() -> set[str]:
    """Columnas conocidas de ESTATUS APARATOS para tratar encabezados con espacios."""

    return {
        LAST_EDIT_COLUMN,
        *FIELD_LABEL_DISPLAY,
        *SELECTBOX_OPTIONS_BY_COLUMN,
        *DATE_COLUMNS,
        *DATETIME_TEXT_COLUMNS,
        *TEXT_AREA_COLUMNS,
    }


@lru_cache(maxsize=1)
def _known_columns_by_key() -> dict[str, str]:
    return {canonical_header_key(column): column for column in known_estatus_columns()}


def canonical_column_name(column: str) -> str:
    """Devuelve el nombre esperado de una columna aunque Sheets traiga espacios extra."""

    known_column = _known_columns_by_key().get(canonical_header_key(column))
    return known_column if known_column is not None else clean_cell(column).strip()


def values_equivalent_for_column(column: str, old_value: Any, new_value: Any) -> bool:
    """Compara valores editados sin marcar cambios falsos por formato visual de fecha."""

    if isinstance(old_value, str) and old_value == new_value:
        return True  # casi todas las celdas: el mismo texto no necesita interpretarse
    canonical_column = canonical_column_name(column)
    old_text = clean_display_value(clean_cell(old_value)).strip()
    new_text = clean_display_value(clean_cell(new_value)).strip()

    if canonical_column == STATUS_COLUMN:
        return normalize_text(normalize_status_alias(old_text)) == normalize_text(normalize_status_alias(new_text))

    if canonical_column == APARATO_COLUMN:
        return canonical_apparatus_value(old_value) == canonical_apparatus_value(new_value)

    if canonical_column == "VENDEDOR":
        return dropdown_fields.canonical_vendor(old_value) == dropdown_fields.canonical_vendor(new_value)

    if canonical_column in DATE_COLUMNS:
        old_date = parse_simple_date(old_text)
        new_date = parse_simple_date(new_text)
        if old_date is not None and new_date is not None:
            return old_date == new_date

    if canonical_column in DATETIME_TEXT_COLUMNS:
        old_datetime = parse_spanish_datetime(old_text)
        new_datetime = parse_spanish_datetime(new_text)
        if old_datetime is not None and new_datetime is not None:
            return old_datetime == new_datetime

    return old_text == new_text


def get_row_value_by_column(row: pd.Series, column: str, default: Any = "") -> Any:
    """Lee una celda de DataFrame aceptando encabezados con espacios extra."""

    canonical_column = canonical_column_name(column)
    for row_column in row.index:
        if canonical_column_name(row_column) == canonical_column:
            return row.get(row_column, default)
    return default


def build_canonical_changes(changes: dict[str, Any]) -> dict[str, Any]:
    """Mapea cambios por nombre canónico para consultar STATUS/APARATO sin espacios."""

    return {canonical_column_name(column): value for column, value in changes.items()}


def hex_to_sheets_color(hex_color: str) -> dict[str, float]:
    """Convierte color hexadecimal a formato RGB decimal de Google Sheets."""

    cleaned = hex_color.lstrip("#")
    return {
        "red": int(cleaned[0:2], 16) / 255,
        "green": int(cleaned[2:4], 16) / 255,
        "blue": int(cleaned[4:6], 16) / 255,
    }


def build_cell_style(background_hex: str, text_hex: str) -> dict[str, Any]:
    """Construye formato visual para simular chips de colores en Sheets."""

    return {
        "backgroundColor": hex_to_sheets_color(background_hex),
        "textFormat": {
            "foregroundColor": hex_to_sheets_color(text_hex),
            "bold": True,
        },
        "horizontalAlignment": "CENTER",
        "verticalAlignment": "MIDDLE",
    }


def estatus_row_formats(headers: list[str], row_number: int, row_dict: dict[str, Any]) -> list[dict[str, Any]]:
    """Colores de ESTATUS APARATOS que corresponden a los valores guardados en un renglón."""

    formats = []
    for column in STYLE_COLUMNS:
        value = clean_display_value(clean_cell(row_dict.get(column, "")).strip())
        if column == STATUS_COLUMN:
            value = normalize_status_alias(value)
        color_pair = SHEET_STYLE_COLORS[column].get(value)
        column_position = get_header_position(headers, column)
        if not value or color_pair is None or column_position is None:
            continue

        background_hex, text_hex = color_pair
        formats.append(
            {
                "range": rowcol_to_a1(row_number, column_position),
                "format": build_cell_style(background_hex, text_hex),
            }
        )

    return formats


def apply_estatus_row_styles(
    worksheet: gspread.Worksheet,
    headers: list[str],
    row_number: int,
    row_dict: dict[str, Any],
) -> None:
    """Aplica colores en ESTATUS APARATOS según el valor guardado."""

    formats = estatus_row_formats(headers, row_number, row_dict)
    if not formats:
        return
    try:
        # Corre con el candado de todos tomado: un solo reintento breve.
        run_gsheets_request(lambda: worksheet.batch_format(formats), retries=1)
    except Exception as exc:
        # El color es un adorno: nunca invalida datos que ya quedaron guardados.
        logging.getLogger("laboratorio").warning("No se pintó el renglón %s", row_number, exc_info=exc)


def paint_order_batch(styles: dict[str, Any]) -> None:
    """Pinta en una sola petición los pedidos que un lote dejó en ``styles`` (ver update_row_by_columna_1)."""

    rows = styles.get("rows", {})
    formats = [item for folio, changes in styles.get("changes", {}).items() if folio in rows
               for item in estatus_row_formats(styles["headers"], rows[folio], changes)]
    if not formats:
        return
    try:
        run_gsheets_request(lambda: get_worksheet(SHEET_ESTATUS).batch_format(formats))
    except Exception as exc:
        logging.getLogger("laboratorio").warning("No se pintaron los pedidos del lote", exc_info=exc)



def is_business_day(value: datetime | date) -> bool:
    """Indica si la fecha cae en lunes-viernes."""

    current_date = value.date() if isinstance(value, datetime) else value
    return current_date.weekday() < 5


def add_business_days(start_date: date, business_days: int) -> date:
    """Suma días hábiles (lunes-viernes) a una fecha base."""

    current = start_date
    added_days = 0
    while added_days < business_days:
        current += timedelta(days=1)
        if is_business_day(current):
            added_days += 1
    return current


def parse_time_limit_to_business_hours(text: Any) -> float | None:
    """Convierte textos como '<5 hrs' o '<3 dias' a horas hábiles equivalentes."""

    cleaned = normalize_text(clean_cell(text)).replace("<", " ").strip()
    if not cleaned:
        return None
    parts = cleaned.split()
    if not parts:
        return None
    try:
        amount = float(parts[0].replace(",", "."))
    except ValueError:
        return None
    unit = parts[1] if len(parts) > 1 else ""
    if unit.startswith("DIA"):
        return amount * 24
    if unit.startswith("HR") or unit.startswith("HORA"):
        return amount
    return None


def add_business_time(start_datetime: datetime, time_text: Any) -> tuple[str, str]:
    """Suma horas o días hábiles, sin contar sábados ni domingos."""

    result = add_business_time_dt(start_datetime, time_text)
    if result is None:
        return "", ""
    return result.strftime("%Y-%m-%d"), result.strftime("%H:%M:%S")


def add_business_time_dt(start_datetime: datetime, time_text: Any) -> datetime | None:
    """Igual que ``add_business_time`` pero devuelve el datetime (None sin plazo válido).

    Da el momento en que ``business_hours_elapsed`` completa el plazo: lo que
    empieza en fin de semana cuenta desde el siguiente día hábil a las 00:00.
    """

    hours = parse_time_limit_to_business_hours(time_text)
    if hours is None or not math.isfinite(hours):
        return None
    current, remaining = start_datetime, timedelta(hours=hours)
    while True:
        midnight = current.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        if is_business_day(current):
            if remaining <= midnight - current:
                return current + remaining
            remaining -= midnight - current
        current = midnight


def business_hours_elapsed(start_datetime: datetime, now: datetime) -> float:
    """Calcula horas transcurridas entre dos datetimes contando solo lunes-viernes."""

    if start_datetime.tzinfo is not None and start_datetime.utcoffset() is not None:
        start_datetime = start_datetime.astimezone(APP_TIMEZONE).replace(tzinfo=None)
    if now.tzinfo is not None and now.utcoffset() is not None:
        now = now.astimezone(APP_TIMEZONE).replace(tzinfo=None)

    if now <= start_datetime:
        return 0.0
    current = start_datetime
    elapsed = 0.0
    while current < now:
        next_midnight = datetime.combine(current.date() + timedelta(days=1), datetime.min.time())
        next_step = min(next_midnight, now)
        if is_business_day(current):
            elapsed += (next_step - current).total_seconds() / 3600
        current = next_step
    return elapsed


_STATUS_ALIAS_BY_KEY: dict[str, str] = {}
for _old, _new in STATUS_ALIASES.items():
    _STATUS_ALIAS_BY_KEY.setdefault(normalize_text(_old), _new)


def normalize_status_alias(status: Any) -> str:
    """Normaliza status antiguos de ESTATUS APARATOS al nombre programado vigente."""

    cleaned_status = clean_display_value(clean_cell(status).strip())
    status_norm = normalize_text(cleaned_status)
    return _STATUS_ALIAS_BY_KEY.get(status_norm, cleaned_status)


# PROCESOS POR APARATO son notas manuales, no etapas: si algún día se agregan
# ahí, deben ignorarse en vez de colarse como un status falso.
PROCESS_MATRIX_MARKER_KEYS = {normalize_text(value) for value in ("VERO", "JIME", "LESLY", "ADMIN")}


def parse_aparato_process_matrix(values: list[list[Any]]) -> dict[str, list[tuple[str, str | None]]]:
    """Convierte la matriz horizontal de PROCESOS POR APARATO en flujos por aparato.

    Misma forma que ``PROCESOS POR PRODUCTO`` en alineadores: una fila con el
    nombre del aparato (celda combinada), una fila "Fases"/"Tiempo" y filas de
    datos. Cada par de columnas (Fases, Tiempo) es un aparato distinto.
    """

    if len(values) < 3:
        return {}
    width = max((len(row) for row in values), default=0)
    flows: dict[str, list[tuple[str, str | None]]] = {}

    for column in range(0, width, 2):
        apparatus_name = clean_cell(values[0][column] if column < len(values[0]) else "").strip()
        if not apparatus_name:
            continue
        steps: list[tuple[str, str | None]] = []
        seen: set[str] = set()
        for row in values[2:]:
            raw_status = clean_cell(row[column] if column < len(row) else "").strip()
            if not raw_status or normalize_text(raw_status) in PROCESS_MATRIX_MARKER_KEYS:
                continue
            raw_limit = clean_cell(row[column + 1] if column + 1 < len(row) else "").strip()
            status = normalize_status_alias(raw_status)
            key = normalize_text(status)
            if key in seen:
                continue
            seen.add(key)
            steps.append((status, raw_limit or None))
        if steps:
            flows[apparatus_name] = steps
    return flows


def merge_dynamic_process_flows(
    dynamic_flows: dict[str, list[tuple[str, str | None]]],
) -> tuple[dict[str, list[tuple[str, str | None]]], list[str], bool]:
    """Combina lo leído de PROCESOS POR APARATO sobre el catálogo vigente.

    Lo programado a mano en PROCESS_CONFIG/APARATO_OPTIONS sigue funcionando
    si Sheets falla o todavía no tiene un aparato. Un aparato con columna en la
    hoja reemplaza su lista completa de etapas (nombres, orden y tiempos); los
    aparatos sin columna conservan el flujo programado. La
    comparación ignora mayúsculas/acentos (p. ej. "Hyrax" en Sheets contra
    "HYRAX" en el código) para no duplicar el mismo aparato con otra letra.
    """

    merged_config = dict(PROCESS_CONFIG)
    merged_options = list(APARATO_OPTIONS)
    canonical_by_key = {normalize_text(option): option for option in merged_options}
    for key in merged_config:
        canonical_by_key.setdefault(normalize_text(key), key)

    changed = False
    for name, flow in dynamic_flows.items():
        canonical_name = canonical_by_key.get(normalize_text(name))
        if canonical_name is None:
            canonical_name = name.upper()
            canonical_by_key[normalize_text(canonical_name)] = canonical_name
        if merged_config.get(canonical_name) != flow:
            merged_config[canonical_name] = flow
            changed = True
        if canonical_name not in merged_options:
            merged_options.append(canonical_name)
            changed = True
    return merged_config, merged_options, changed


def get_single_process_flow(apparatus: str) -> list[tuple[str, str | None]]:
    """Regresa el flujo individual configurado para un aparato.

    Si el aparato tiene su propia columna en PROCESOS POR APARATO (p. ej.
    Hyrax o Trampa Lingual) se usa esa; PROCESS_ALIASES sólo aplica cuando
    el aparato no tiene flujo propio.
    """

    configured_by_key = {
        normalize_text(configured_apparatus): flow
        for configured_apparatus, flow in PROCESS_CONFIG.items()
    }
    apparatus_key = normalize_text(apparatus)
    flow = configured_by_key.get(apparatus_key)
    if flow is None:
        flow = configured_by_key.get(PROCESS_ALIASES.get(apparatus_key, apparatus_key), [])
    return list(flow)


@lru_cache(maxsize=1)
def apparatus_flow_catalog() -> tuple[dict[str, str], tuple[tuple[str, str], ...]]:
    """Agrupa el catálogo por flujo real y genera sólo sus variantes distintas.

    MSE y REVERSE comparten flujo, igual que TIGER, LEONE y DISTALIZADOR.
    Por eso basta calcular siete variantes de flujo en lugar de las 127
    combinaciones nominales del catálogo. Sólo cuentan las etapas: los tiempos
    no cambian las opciones y cada flujo de más duplica el peso de la tabla.
    """

    identities: list[tuple[str, ...]] = []
    representatives: list[str] = []
    flow_keys: dict[str, str] = {}
    for option in APARATO_OPTIONS:
        identity = tuple(status for status, _ in get_single_process_flow(option))
        if identity not in identities:
            identities.append(identity)
            representatives.append(option)
        flow_keys[option] = f"flow_{identities.index(identity)}"

    variants: list[tuple[str, str]] = []
    for size in range(1, len(representatives) + 1):
        for selected in itertools.combinations(representatives, size):
            signature = "|".join(flow_keys[option] for option in selected)
            variants.append((signature, " + ".join(selected)))
    return flow_keys, tuple(variants)


def apparatus_flow_signature(
    apparatus: Any, flow_keys: dict[str, str] | None = None
) -> str:
    """Identificador compacto que el editor usa tras combinar aparatos."""

    mapping = flow_keys or apparatus_flow_catalog()[0]
    normalized_mapping = {
        normalize_text(option): flow_key for option, flow_key in mapping.items()
    }
    signature: list[str] = []
    for component in apparatus_components(apparatus):
        flow_key = normalized_mapping.get(normalize_text(component))
        if flow_key and flow_key not in signature:
            signature.append(flow_key)
    signature.sort()
    return "|".join(signature)


def merge_process_flows(
    flows: list[list[tuple[str, str | None]]],
) -> list[tuple[str, str | None]]:
    """Une etapas sin perder las exclusivas de ninguno de los aparatos.

    El flujo más completo funciona como columna vertebral y cada etapa exclusiva
    se inserta después de su último antecedente común. Para una etapa compartida
    se conserva el plazo mayor, de modo que el pedido combinado no se marque
    atrasado antes de completar el proceso de ambos aparatos.
    """

    usable_flows = [flow for flow in flows if flow]
    if not usable_flows:
        return []
    primary_index = max(
        range(len(usable_flows)), key=lambda index: len(usable_flows[index])
    )
    merged = list(usable_flows[primary_index])

    for flow in usable_flows:
        for flow_index, (status, time_limit) in enumerate(flow):
            status_key = normalize_text(status)
            if any(normalize_text(existing) == status_key for existing, _ in merged):
                continue
            previous_key = next(
                (
                    normalize_text(previous_status)
                    for previous_status, _ in reversed(flow[:flow_index])
                    if any(
                        normalize_text(existing) == normalize_text(previous_status)
                        for existing, _ in merged
                    )
                ),
                None,
            )
            next_key = next(
                (
                    normalize_text(next_status)
                    for next_status, _ in flow[flow_index + 1 :]
                    if any(
                        normalize_text(existing) == normalize_text(next_status)
                        for existing, _ in merged
                    )
                ),
                None,
            )
            if previous_key is not None:
                previous_index = next(
                    index
                    for index, (existing, _) in enumerate(merged)
                    if normalize_text(existing) == previous_key
                )
                insert_at = previous_index + 1
            elif next_key is not None:
                insert_at = next(
                    index
                    for index, (existing, _) in enumerate(merged)
                    if normalize_text(existing) == next_key
                )
            else:
                insert_at = len(merged)
            merged.insert(insert_at, (status, time_limit))

    limits_by_status: dict[str, list[str]] = {}
    for flow in usable_flows:
        for status, time_limit in flow:
            if time_limit:
                limits_by_status.setdefault(normalize_text(status), []).append(time_limit)

    combined: list[tuple[str, str | None]] = []
    for status, time_limit in merged:
        limits = limits_by_status.get(normalize_text(status), [])
        if limits:
            time_limit = max(
                limits,
                key=lambda limit: parse_time_limit_to_business_hours(limit) or 0,
            )
        combined.append((status, time_limit))
    return combined


@lru_cache(maxsize=512)
def _cached_process_flow(canonical_apparatus: str) -> tuple[tuple[str, str | None], ...]:
    return tuple(
        merge_process_flows(
            [
                get_single_process_flow(component)
                for component in apparatus_components(canonical_apparatus)
            ]
        )
    )


def get_process_flow(apparatus: str) -> list[tuple[str, str | None]]:
    """Regresa la unión ordenada de los flujos de todos los aparatos elegidos."""

    return list(_cached_process_flow(canonical_apparatus_value(apparatus)))


def get_time_limit(apparatus: str, status: str) -> str | None:
    """Regresa el tiempo configurado para el status de un aparato."""

    normalized_status = normalize_status_alias(status)
    status_norm = normalize_text(normalized_status)
    for configured_status, time_limit in get_process_flow(apparatus):
        if normalize_text(configured_status) == status_norm:
            return time_limit
    return None


def get_process_responsible(status: str) -> str:
    """Regresa el responsable explícito configurado para el proceso."""

    normalized_status = normalize_status_alias(status)
    status_norm = normalize_text(normalized_status)
    for configured_status, responsible in PROCESS_RESPONSIBLES.items():
        if normalize_text(configured_status) == status_norm:
            return responsible
    return ""


SPECIAL_TRANSITIONS = {
    "REVISIÓN DE ARCHIVOS": [
        "ESCANEO MAL (EN REPETICIÓN)",
        "REALIZAR SOLICITUD PAGO",
        "REALIZAR SOLICITUD PAGO PLANEACIÓN",
    ],
    "ESCANEO MAL (EN REPETICIÓN)": [
        "REVISIÓN DE ARCHIVOS",
        "REALIZAR SOLICITUD PAGO",
        "REALIZAR SOLICITUD PAGO PLANEACIÓN",
    ],
    "EN PLANEACIÓN": [
        "REVISIÓN DISEÑO DOCTOR",
        "SOLICITUD DE CAMBIOS",
        "LISTO P/SINTERIZADO",
        "VOBO/ACEPTACIÓN PLANEACIÓN",
    ],
    "REVISIÓN DISEÑO DOCTOR": ["SOLICITUD DE CAMBIOS", "VOBO/ACEPTACIÓN PLANEACIÓN"],
    "SOLICITUD DE CAMBIOS": ["EN PLANEACIÓN", "REVISIÓN DISEÑO DOCTOR", "VOBO/ACEPTACIÓN PLANEACIÓN"],
    "VOBO/ACEPTACIÓN PLANEACIÓN": ["PAGO CONFECCIÓN", "SOLICITUD GUÍA PSM + PSM"],
}


# Estas etapas son desvíos opcionales, no pasos obligatorios del avance normal.
OPTIONAL_PROCESS_STATUSES = {"ESCANEO MAL (EN REPETICIÓN)", "SOLICITUD DE CAMBIOS"}



def get_allowed_next_statuses(
    apparatus: str, current_status: str, current_user: str = ""
) -> list[str]:
    """Regresa status actual y transiciones permitidas según el flujo programado."""

    normalized_current_status = normalize_status_alias(current_status)
    flow = get_process_flow(apparatus)
    statuses = [status for status, _ in flow]
    if normalize_text(normalized_current_status) == normalize_text(PAUSED_STATUS):
        # Una pausa no forma parte del flujo: al reactivar el caso se puede
        # elegir la etapa real en la que debe continuar este aparato.
        return [PAUSED_STATUS, *statuses, "CANCELO"]
    if not statuses:
        return [normalized_current_status] if normalized_current_status else []

    current_norm = normalize_text(normalized_current_status)
    current_index = next((i for i, status in enumerate(statuses) if normalize_text(status) == current_norm), None)
    if current_index is None:
        return [normalized_current_status, statuses[0]] if normalized_current_status else [statuses[0]]

    allowed = [statuses[current_index]]
    optional = {normalize_text(status) for status in OPTIONAL_PROCESS_STATUSES}
    for next_status in statuses[current_index + 1:]:
        allowed.append(next_status)
        if normalize_text(next_status) not in optional:
            break

    special_targets = SPECIAL_TRANSITIONS.get(statuses[current_index], [])
    if (normalize_text(statuses[current_index]) == normalize_text("REVISIÓN DE ARCHIVOS")
            and current_user in ADMIN_ACCESS_USERS):
        # Permite iniciar la planeación de casos nuevos una vez revisados los archivos.
        special_targets = [*special_targets, "EN PLANEACIÓN"]
    valid_by_norm = {normalize_text(status): status for status in statuses}
    for target in special_targets:
        configured_target = valid_by_norm.get(normalize_text(target))
        if configured_target and configured_target not in allowed:
            allowed.append(configured_target)

    if normalize_text(statuses[current_index]) not in {
        normalize_text(status) for status in TERMINAL_STATUSES
    } and "CANCELO" not in allowed:
        allowed.append("CANCELO")
    if PAUSED_STATUS not in allowed:
        allowed.append(PAUSED_STATUS)
    return allowed




def get_manual_stage_statuses(apparatus: str, current_status: str, current_user: str) -> list[str]:
    """Etapas del aparato para una corrección explícita de un pedido activo."""
    current = normalize_status_alias(current_status)
    if current_user not in ADMIN_ACCESS_USERS or current in WORKBENCH_CLOSED_STATUSES:
        return [current]
    flow = [status for status, _ in get_process_flow(apparatus)]
    if not flow:
        return [current]
    return list(dict.fromkeys([current, *flow, "CANCELO", PAUSED_STATUS]))


# Agenda del pedido. Los nombres cubren los de PROCESOS POR APARATO y los del
# código; se comparan con normalize_text.
# Etapas en las que el trabajo está con Stefano (planeación/diseño externos).
PLANNER_STAGE_STATUSES = ("EN PLANEACIÓN", "SOLICITUD DE CAMBIOS", "EN DISEÑO")
# Esperas del doctor: el reloj de la etapa nunca las pone en amarillo/rojo,
# aunque la hoja les asigne un tiempo.
DOCTOR_WAIT_STATUSES = (
    "REVISIÓN PLAN DOCTOR", "REVISIÓN DISEÑO DOCTOR", "VOBO/ACEPTACIÓN PLANEACIÓN",
    "ESPERANDO STL PSM DOCTOR", "ESCANEO MAL (EN REPETICIÓN)",
)
DOCTOR_WAIT_STATE = "Esperando doctor"
# La app registra solas ambas columnas al cambiar de etapa: el envío al entrar a
# una etapa de Stefano y la entrega al salir de ella.
STEFANO_SENT_COLUMN = "FECHA/HORA ENVÍO STEFANO"
STEFANO_RETURNED_COLUMN = "FECHA/HORA ENTREGA STEFANO"
# Un envío anterior al cierre de la ronda previa de Stefano es de esa ronda. La
# tolerancia absorbe los minutos truncados del envío y los segundos entre la
# escritura en ESTATUS y el cierre del registro de tiempos.
STEFANO_ROUND_TOLERANCE = timedelta(minutes=5)
# La entrega estimada es el momento en que el pedido entra a esta etapa.
DELIVERY_TARGET_STATUS = "PRODUCTO ENVIADO"


STAGE_ROLE_BY_KEY = {
    normalize_text(status): role
    for role, statuses in (("payment", PAYMENT_STATUSES), ("doctor", DOCTOR_WAIT_STATUSES),
                           ("planner", PLANNER_STAGE_STATUSES))
    for status in statuses
}


def stage_role(status: Any) -> str:
    """Clasifica una etapa: "planner" (Stefano), "doctor", "payment" o "" (laboratorio)."""

    return STAGE_ROLE_BY_KEY.get(normalize_text(normalize_status_alias(status)), "")


def get_next_normal_status(apparatus: str, current_status: str) -> str:
    """Siguiente etapa obligatoria del flujo, sin desvíos opcionales; "" si no hay."""

    statuses = [status for status, _ in get_process_flow(apparatus)]
    keys = [normalize_text(status) for status in statuses]
    current = normalize_text(normalize_status_alias(current_status))
    if current not in keys or current in {normalize_text(status) for status in TERMINAL_STATUSES}:
        return ""
    optional = {normalize_text(status) for status in OPTIONAL_PROCESS_STATUSES}
    return next((status for status in statuses[keys.index(current) + 1:]
                 if normalize_text(status) not in optional), "")


def stage_time_limit(
    apparatus: str, status: str, log: dict[str, Any] | None = None
) -> tuple[str | None, float | None]:
    """Plazo de la etapa actual como (texto para sumar, horas hábiles).

    Con registro activo manda la copia guardada al entrar a la etapa
    (TIEMPO_CONFIGURADO / TIEMPO_MAXIMO_HORAS), la misma que mide el semáforo;
    sin registro se usa el tiempo vigente del flujo. Las esperas del doctor no
    tienen plazo.
    """

    if stage_role(status) == "doctor":
        return None, None
    if log:
        try:
            hours = float(clean_cell(log.get("TIEMPO_MAXIMO_HORAS", "")).strip().replace(",", "."))
        except ValueError:
            return None, None
        if not math.isfinite(hours) or hours <= 0:
            return None, None
        configured = clean_cell(log.get("TIEMPO_CONFIGURADO", "")).strip()
        if parse_time_limit_to_business_hours(configured) == hours:
            return configured, hours
        return f"{hours:g} hrs", hours
    configured = get_time_limit(apparatus, status)
    hours = parse_time_limit_to_business_hours(configured)
    if hours is None or not math.isfinite(hours) or hours <= 0:
        return None, None
    return configured, hours


def stefano_sent_problem(
    sent: datetime | None, *, now: datetime | None = None, last_stefano_end: datetime | None = None,
) -> str:
    """Por qué un envío a Stefano no cuenta para su regreso; "" si cuenta.

    No cuenta si no se entiende, si es posterior a ``now`` (p. ej. texto viejo
    sin año) o si es de una ronda pasada: anterior al cierre del último registro
    de Stefano del pedido (``last_stefano_end``) menos STEFANO_ROUND_TOLERANCE.
    La tabla y la confirmación del cambio de etapa usan esta misma regla.
    """

    if sent is None:
        return "no se entiende"
    if now is not None and sent > now:
        return "es una fecha futura"
    if last_stefano_end is not None and sent < last_stefano_end - STEFANO_ROUND_TOLERANCE:
        return "es de una ronda anterior"
    return ""


def latest_stefano_closes(logs: pd.DataFrame) -> dict[str, datetime]:
    """Cierre más reciente de una etapa de Stefano por pedido, en una sola pasada.

    ``logs`` son registros de TIEMPOS con encabezados canónicos y folios ya
    resueltos; un envío anterior a ese cierre es de una ronda pasada.
    """

    ends: dict[str, datetime] = {}
    if not {ID_COLUMN, "FECHA_FIN", STATUS_COLUMN}.issubset(logs.columns):
        return ends
    roles = {status: stage_role(status) for status in logs[STATUS_COLUMN].unique()}
    closed = logs[logs["FECHA_FIN"].str.strip().ne("") & logs[STATUS_COLUMN].map(roles).eq("planner")]
    for identifier, fecha, hora in zip(closed[ID_COLUMN], closed["FECHA_FIN"],
                                       closed.get("HORA_FIN", pd.Series("", index=closed.index))):
        end = parse_start_datetime(fecha, hora)
        if end and (identifier not in ends or end > ends[identifier]):
            ends[identifier] = end
    return ends


def current_stage_timing(
    apparatus: str, status: str, log: dict[str, Any] | None, stefano_sent: Any = "",
    *, use_stefano_sent: bool = True, now: datetime | None = None,
    last_stefano_end: datetime | None = None,
) -> dict[str, Any]:
    """Inicio efectivo, plazo y vencimiento de la etapa actual, sin leer Sheets.

    En las etapas de Stefano manda FECHA/HORA ENVÍO STEFANO, que la app registra
    sola al entrar a la etapa: se cuenta desde ese envío aunque sea anterior al
    inicio de la etapa (un envío capturado con otro día). Un envío sin hora (sólo
    el día) del mismo día en que empezó la etapa se cuenta desde ese inicio. Se
    ignora, y se cuenta desde el inicio del registro activo, cuando
    stefano_sent_problem lo descarta (no se entiende, es futuro o es de una ronda
    pasada según ``last_stefano_end``).
    """

    log = log or {}
    role = stage_role(status)
    log_start = parse_start_datetime(log.get("FECHA_INICIO", ""), log.get("HORA_INICIO", ""))
    start = log_start
    if role == "planner" and use_stefano_sent:
        sent = parse_spanish_datetime(stefano_sent)
        # Un envío sin hora (celda sólo con el día) del mismo día del inicio no dice
        # la hora: se cuenta desde ese inicio. Un día anterior sí es un envío previo.
        if (sent is not None and log_start is not None and sent.time() == datetime.min.time()
                and sent.date() == log_start.date()):
            sent = log_start
        if not stefano_sent_problem(sent, now=now, last_stefano_end=last_stefano_end):
            start = sent
    time_text, hours = stage_time_limit(apparatus, status, log)
    deadline = add_business_time_dt(start, time_text) if start and time_text else None
    return {"role": role, "log_start": log_start, "start": start,
            "time_text": time_text, "hours": hours, "deadline": deadline}


def stage_timing_state(timing: dict[str, Any], *, has_log: bool, now: datetime) -> str:
    """Estado del semáforo de la etapa, medido desde el mismo inicio que su vencimiento."""

    if timing["role"] == "doctor":
        return DOCTOR_WAIT_STATE
    start, hours = timing["start"], timing["hours"]
    if start is None and not has_log:
        return "Sin registro de inicio de esta etapa"
    if hours is None:
        return "Sin tiempo configurado"
    if start is None:
        return "Sin fecha de inicio"
    return calculate_alert_state(start.strftime("%Y-%m-%d"), start.strftime("%H:%M:%S"), hours, now=now)


def next_date_label(timing: dict[str, Any], now: datetime) -> str:
    """PRÓXIMA FECHA: cuándo regresa Stefano, vence la etapa o desde cuándo se espera."""

    role, start, deadline = timing["role"], timing["start"], timing["deadline"]
    if role == "doctor":
        if start is None:
            return DOCTOR_WAIT_STATE
        # Días hábiles transcurridos por calendario: de viernes a lunes es 1.
        days = sum(1 for offset in range(1, (now.date() - start.date()).days + 1)
                   if is_business_day(start.date() + timedelta(days=offset)))
        waited = "hoy" if days == 0 else f"{days} {'día hábil' if days == 1 else 'días hábiles'}"
        return f"{DOCTOR_WAIT_STATE} desde {format_short_day(start)} ({waited})"
    if role == "payment":
        return f"Esperando pago desde {format_short_day(start)}" if start else "Esperando pago"
    if deadline is None:
        return "—"
    # Con la hora también a medianoche: sólo con el día parecería que vence al final
    # de ese día, cuando el semáforo ya está en rojo.
    return f"{'Regresa Stefano' if role == 'planner' else 'Vence'}: {format_short_datetime(deadline)}"


def estimated_delivery_label(
    apparatus: str, status: str, timing: dict[str, Any], now: datetime, shipped: Any = ""
) -> str:
    """ENTREGA ESTIMADA: cuándo entra el pedido a PRODUCTO ENVIADO.

    Parte del vencimiento de la etapa actual (o de ahora, si ya pasó o la etapa
    no tiene tiempo) y suma en orden el tiempo de cada etapa obligatoria
    posterior. El pago no la detiene y las esperas del doctor suman cero: como
    se recalcula en cada lectura, la fecha se mueve sola mientras el doctor no
    responde, y se avisa con "(+ revisión doctor)".
    """

    current = normalize_text(normalize_status_alias(status))
    if current == normalize_text("CANCELO"):
        return "—"
    if current == normalize_text(PAUSED_STATUS):
        return "En pausa"
    flow = get_process_flow(apparatus)
    keys = [normalize_text(name) for name, _ in flow]
    target = normalize_text(DELIVERY_TARGET_STATUS)
    end = keys.index(target) if target in keys else len(flow)
    if (current in {normalize_text(name) for name in WORKBENCH_SENT_STATUSES}
            or (current in keys and keys.index(current) >= end)):
        shipped_day = parse_simple_date(shipped)
        return f"Enviado {format_short_day(shipped_day)}" if shipped_day else "Enviado"
    if current not in keys:
        return "—"
    cursor = now
    if timing["role"] != "doctor" and timing["time_text"]:
        # Sin inicio conocido, la etapa actual cuenta completa desde ahora.
        stage_end = timing["deadline"] or add_business_time_dt(now, timing["time_text"])
        cursor = max(stage_end, now) if stage_end else now
    doctor_pending = timing["role"] == "doctor"
    skipped = {normalize_text(name) for name in (*OPTIONAL_PROCESS_STATUSES, *TERMINAL_STATUSES)}
    for name, time_limit in flow[keys.index(current) + 1:end]:
        if normalize_text(name) in skipped:
            continue
        if stage_role(name) == "doctor":
            doctor_pending = True
            continue
        cursor = add_business_time_dt(cursor, time_limit) or cursor
    # Lo que termina el viernes a las 24:00 sale el siguiente día hábil.
    while cursor.time() == datetime.min.time() and not is_business_day(cursor):
        cursor += timedelta(days=1)
    return format_short_day(cursor) + (" (+ revisión doctor)" if doctor_pending else "")


def get_user_passwords(secret_source: Any | None = None) -> dict[str, str]:
    """Lee las credenciales exclusivamente desde Streamlit Secrets."""

    source = st.secrets if secret_source is None and hasattr(st, "secrets") else (secret_source or {})
    configured_passwords = {}
    auth_config = source.get("auth", {}) if hasattr(source, "get") else {}
    if hasattr(auth_config, "get"):
        passwords_config = auth_config.get("passwords", {})
        if hasattr(passwords_config, "items"):
            configured_passwords.update(
                {str(user): str(password) for user, password in passwords_config.items()}
            )

    root_passwords = source.get("user_passwords", {}) if hasattr(source, "get") else {}
    if hasattr(root_passwords, "items"):
        configured_passwords.update(
            {str(user): str(password) for user, password in root_passwords.items()}
        )

    return {user: configured_passwords[user] for user in APP_USERS
            if clean_cell(configured_passwords.get(user, "")).strip()}


def missing_user_passwords(passwords: dict[str, str] | None = None) -> list[str]:
    """Indica qué usuarios todavía no tienen credencial en Secrets."""

    configured = get_user_passwords() if passwords is None else passwords
    return [user for user in APP_USERS if not clean_cell(configured.get(user, "")).strip()]


def password_matches(password: str, stored_value: str) -> bool:
    """Acepta secretos configurados y verifica los defaults sin guardarlos en claro."""
    if stored_value.startswith("pbkdf2_sha256$"):
        try:
            _, rounds_text, salt, expected = stored_value.split("$", 3)
            candidate = hashlib.pbkdf2_hmac(
                "sha256", password.encode(), salt.encode(), int(rounds_text)
            ).hex()
        except (TypeError, ValueError):
            return False
        return hmac.compare_digest(candidate, expected)
    return hmac.compare_digest(password.encode("utf-8"), stored_value.encode("utf-8"))


def get_query_param_value(key: str) -> str:
    """Lee un parámetro del URL de Streamlit de forma compatible."""

    value = st.query_params.get(key, "")
    if isinstance(value, list):
        return clean_cell(value[0]).strip() if value else ""
    return clean_cell(value).strip()


def login_url_signature(
    username: str, passwords: dict[str, str] | None = None
) -> str:
    """Firma el usuario recordado para impedir elevar permisos editando el URL."""

    configured = get_user_passwords() if passwords is None else passwords
    signing_value = clean_cell(configured.get(username, "")).strip()
    if username not in APP_USERS or not signing_value:
        return ""
    return hmac.new(
        signing_value.encode(),
        f"control-laboratorio:{username}".encode(),
        hashlib.sha256,
    ).hexdigest()


def valid_url_login(
    username: str,
    signature: str,
    passwords: dict[str, str] | None = None,
) -> bool:
    expected = login_url_signature(username, passwords)
    return bool(expected and signature and hmac.compare_digest(signature, expected))


def persist_login_in_url(username: str) -> None:
    """Recuerda la sesión en el enlace mediante un usuario firmado."""

    signature = login_url_signature(username)
    if not signature:
        return
    st.query_params["usuario"] = username
    st.query_params["firma"] = signature


def clear_persisted_login_url() -> None:
    """Limpia la sesión recordada sin perder la vista de trabajo elegida."""

    for key in ("usuario", "firma"):
        if key in st.query_params:
            del st.query_params[key]


def restore_user_from_url() -> str:
    """Restaura únicamente una sesión cuya firma coincide con el usuario."""

    username = get_query_param_value("usuario")
    signature = get_query_param_value("firma")
    return username if valid_url_login(username, signature) else ""


def set_authenticated_user(username: str, *, remember_in_url: bool = True) -> None:
    """Centraliza el guardado del usuario autenticado."""

    st.session_state["authenticated_user"] = username
    st.session_state["current_user"] = username
    st.session_state.pop("login_error", None)
    if remember_in_url:
        forget_tables()
        persist_login_in_url(username)


def login_user(username: str, password: str) -> bool:
    """Valida credenciales y guarda el usuario autenticado en sesión."""

    expected_password = get_user_passwords().get(username, "")
    if not expected_password or not password_matches(password, expected_password):
        return False
    set_authenticated_user(username)
    return True


def logout_user() -> None:
    """Cierra sesión y limpia selección de usuario/pestaña."""

    # Quien entre después en esta computadora no hereda borradores ni pedidos marcados.
    for namespace in ("apparatus", "aligners", "polanco_aligners", "aeris_aligners"):
        order_detail.clear_drafts(namespace)
        order_detail.forget_selection(namespace)
        st.session_state.pop(f"{namespace}_selected_ids", None)
        st.session_state.pop(f"{namespace}_feedback", None)

    for key in [
        "authenticated_user",
        "current_user",
        "active_app_tab",
        "workbench_snapshot",
        "workbench_editor_key",
        "workbench_editor_baseline",
        "workbench_selected_ids",
        "general_selected",
        "aligners_snapshot",
        "aligners_editor_key",
        "aligners_editor_baseline",
        "workbench_feedback",
        "workbench_sent_feedback",
        "workbench_save_errors",
        "workbench_sent_save_errors",
        WORKBENCH_SIGNAL_FILTER_KEY,
        "aligners_signal_filter",
    ]:
        st.session_state.pop(key, None)
    clear_persisted_login_url()


def require_authenticated_user() -> str | None:
    """Pide contraseña al iniciar la app y devuelve el usuario autenticado."""

    authenticated_user = st.session_state.get("authenticated_user")
    if authenticated_user not in USER_VISIBLE_TABS:
        remembered_user = restore_user_from_url()
        if remembered_user:
            set_authenticated_user(remembered_user, remember_in_url=False)
            authenticated_user = remembered_user

    if authenticated_user in USER_VISIBLE_TABS:
        st.sidebar.success(f"Sesión activa: {authenticated_user}")
        st.sidebar.caption("Este usuario queda recordado en el link de la app.")
        if st.sidebar.button("🚪 Cerrar sesión"):
            if not workspace_has_pending_edits(shown_workspace_view()):
                logout_user()
                st.rerun()
            with st.sidebar.container(key="logout_pending"):
                st.warning("No se cerró la sesión porque había cambios sin guardar. Guárdalos y vuelve a "
                           "pulsar Cerrar sesión, o sal sin guardarlos.")
                st.button("Descartar cambios y cerrar sesión", key="logout_discarding", on_click=logout_user)
        return authenticated_user

    configured_passwords = get_user_passwords()
    missing_users = missing_user_passwords(configured_passwords)
    if missing_users:
        st.warning(
            "Falta configurar la contraseña de: " + ", ".join(missing_users) + "."
        )
        st.info(
            "Agrega sus hashes en Streamlit Cloud → Settings → Secrets, "
            "dentro de la sección [auth.passwords]."
        )
        if not configured_passwords:
            return None

    st.subheader("🔐 Acceso requerido")
    st.caption(
        "Selecciona tu usuario e ingresa tu contraseña. "
        "Después de entrar, el usuario queda guardado en el link para la próxima vez."
    )
    with st.form("login_form"):
        username = st.selectbox("Usuario", list(configured_passwords))
        password = st.text_input("Contraseña", type="password")
        submitted = st.form_submit_button("🔓 Entrar y guardar usuario en link")

    if submitted:
        if login_user(username, password):
            st.rerun()
        st.session_state["login_error"] = "Usuario o contraseña incorrectos."

    if st.session_state.get("login_error"):
        st.error(st.session_state["login_error"])
    return None

def get_current_user() -> str:
    """Devuelve el usuario seleccionado en sidebar."""

    return st.session_state.get("current_user", ACTIVE_USER_LABEL)


def user_can_edit_tab(current_user: str, tab_owner: str) -> bool:
    """Admin, Jime y Lesly pueden editar todo; el resto solo su pestaña."""

    return current_user not in VIEW_AND_CREATE_USERS and (
        current_user in ADMIN_ACCESS_USERS or current_user == tab_owner
    )


def get_user_operational_statuses(current_user: str) -> list[str]:
    """Devuelve los STATUS que pertenecen a las alertas/pestañas del usuario."""

    if current_user in ADMIN_ACCESS_USERS:
        return []
    return USER_TAB_STATUSES.get(current_user, [])


def filter_tiempos_for_user(tiempos_df: pd.DataFrame, current_user: str) -> pd.DataFrame:
    """Limita TIEMPOS_APARATOS a las fases visibles para el usuario autenticado."""

    statuses = get_user_operational_statuses(current_user)
    if not statuses or tiempos_df.empty or STATUS_COLUMN not in tiempos_df.columns:
        return tiempos_df
    status_norms = {normalize_text(status) for status in statuses}
    return tiempos_df[
        tiempos_df[STATUS_COLUMN].apply(
            lambda value: normalize_text(normalize_status_alias(value)) in status_norms
        )
    ].copy()


def get_status_tab_owner(status: str) -> str:
    """Identifica la pestaña operativa a la que pertenece un STATUS."""

    status_norm = normalize_text(normalize_status_alias(status))
    for owner, statuses in USER_TAB_STATUSES.items():
        if status_norm in {normalize_text(item) for item in statuses}:
            return owner
    return ""


def get_case_selector_key_for_user(tab_owner: str) -> str:
    """Devuelve el key del selector de casos para sincronizar desde alertas."""

    return {
        "Jime": "jime_case_selector",
        "Pagos": "pagos_case_selector",
        "Lesly": "lesly_alert_selected_case",
        "Vero": "vero_case_selector",
    }.get(tab_owner, "")


def is_transition_allowed_for_user(
    current_user: str,
    previous_status: str,
    new_status: str,
    apparatus: str,
) -> bool:
    """Valida si el usuario tiene permiso operativo para cambiar STATUS."""

    if current_user in VIEW_AND_CREATE_USERS:
        return False
    previous_status = normalize_status_alias(previous_status)
    new_status = normalize_status_alias(new_status)
    if (current_user in ADMIN_ACCESS_USERS or previous_status == new_status
            or (current_user in APP_USERS and (
                previous_status == PAUSED_STATUS or new_status == PAUSED_STATUS
            ))):
        return True

    user_rules = USER_ALLOWED_TRANSITIONS.get(current_user, {})
    allowed_targets = list(user_rules.get(previous_status, []))
    if current_user in {"Pagos", "Jime"} and previous_status == "PAGO CONFECCIÓN":
        allowed_targets = get_allowed_next_statuses(apparatus, previous_status)
    return new_status in allowed_targets


def get_payment_defaults(status: str) -> dict[str, str]:
    """Define los campos de pago que se guardan en TIEMPOS_APARATOS."""

    normalized_status = normalize_status_alias(status)
    if normalized_status == "PAGO PLANEACIÓN":
        return {
            "PAGO_REQUERIDO": "Sí",
            "TIPO_PAGO_REQUERIDO": "Planeación",
            "PAGO_ESTADO": "Pendiente",
            "PAGO_FECHA": "",
            "PAGO_COMPROBANTE": "",
            "PAGO_VALIDADO_POR": "",
            "PUEDE_AVANZAR": "No",
            "MOTIVO_BLOQUEO": "Pendiente pago de planeación",
            "ARCHIVOS_ESTEFANO_URL": "",
            "FECHA_IMPRESION": "",
            "HORA_IMPRESION": "",
            "USUARIO_IMPRESION": "",
        }
    if normalized_status == "PAGO CONFECCIÓN":
        return {
            "PAGO_REQUERIDO": "Sí",
            "TIPO_PAGO_REQUERIDO": "Confección",
            "PAGO_ESTADO": "Pendiente",
            "PAGO_FECHA": "",
            "PAGO_COMPROBANTE": "",
            "PAGO_VALIDADO_POR": "",
            "PUEDE_AVANZAR": "No",
            "MOTIVO_BLOQUEO": "Pendiente pago de confección",
            "ARCHIVOS_ESTEFANO_URL": "",
            "FECHA_IMPRESION": "",
            "HORA_IMPRESION": "",
            "USUARIO_IMPRESION": "",
        }
    return {
        "PAGO_REQUERIDO": "No",
        "TIPO_PAGO_REQUERIDO": "",
        "PAGO_ESTADO": "",
        "PAGO_FECHA": "",
        "PAGO_COMPROBANTE": "",
        "PAGO_VALIDADO_POR": "",
        "PUEDE_AVANZAR": "Sí",
        "MOTIVO_BLOQUEO": "",
        "ARCHIVOS_ESTEFANO_URL": "",
        "FECHA_IMPRESION": "",
        "HORA_IMPRESION": "",
        "USUARIO_IMPRESION": "",
    }


def registered_payment(rows: list[dict[str, Any]]) -> dict[str, str]:
    """Pago ya capturado en los registros abiertos de una etapa de pago; {} si no hay.

    Sólo se lee del registro abierto: el que lo reemplaza debe llevarlo. Si hay
    varios manda el primero ya capturado, que es donde se guarda el pago: otro
    más nuevo puede ser una copia de lo que después se retiró.
    """

    rows = sorted(({column: clean_cell(row.get(column, "")).strip() for column in PAYMENT_LOG_COLUMNS} for row in rows),
                  key=lambda row: row["PAGO_ESTADO"] in ("", "Pendiente"))
    receipt = next((row["PAGO_COMPROBANTE"] for row in rows if row["PAGO_COMPROBANTE"]), "")
    return {**(rows[0] if rows and rows[0]["PAGO_ESTADO"] else {}), **({"PAGO_COMPROBANTE": receipt} if receipt else {})}


def open_tiempo_rows(values: list[list[str]], identifier: str) -> list[tuple[int, dict[str, Any]]]:
    """Registros sin cerrar de un folio en TIEMPOS_APARATOS: (renglón, valores por columna)."""

    headers = canonical_tiempos_headers(values[0]) if values else []
    if ID_COLUMN not in headers or "FECHA_FIN" not in headers:
        return []
    id_position, end_position = headers.index(ID_COLUMN) + 1, headers.index("FECHA_FIN") + 1
    return [
        (row_number, {header: row[index] if index < len(row) else "" for index, header in enumerate(headers)})
        for row_number, row in enumerate(values[1:], start=2)
        if not row_cell(row, end_position)
        and matches_identifier(row_cell(row, id_position), clean_cell(identifier), apparatus_log_identifier_resolver)
    ]


def get_active_tiempo_row(identifier: str) -> tuple[int | None, dict[str, Any]]:
    """Busca el registro activo de TIEMPOS_APARATOS para Columna 1."""

    worksheet = get_worksheet(SHEET_TIEMPOS)
    rows = open_tiempo_rows(run_gsheets_request(lambda: worksheet.get_all_values()), identifier)
    return rows[0] if rows else (None, {})


def write_tiempo_row(values: list[list[str]], row_number: int, changes: dict[str, Any]) -> bool:
    """Escribe en un registro de TIEMPOS_APARATOS y comprueba que sea el de ese folio."""

    headers = canonical_tiempos_headers(values[0])
    columns = {headers.index(column) + 1: column for column in changes if column in headers}
    if not columns:
        return False
    current_row = values[row_number - 1]
    _, warning = write_row(
        get_worksheet(SHEET_TIEMPOS), row_number,
        {position: sheet_cell_value(column, changes[column]) for position, column in columns.items()},
        # Un folio tiene un renglón por etapa: ID_LOG distingue cuál es.
        key={headers.index(column) + 1: row_cell(current_row, headers.index(column) + 1)
             for column in (ID_COLUMN, "ID_LOG") if column in headers},
        values=values, first_row=2, retries=TIEMPOS_RETRIES,
        was_saved=lambda row: all(values_equivalent_for_column(column, changes[column], row_cell(row, position))
                                  # Sheets muestra 12.50 como 12.5; fecha y hora ya dicen si llegó.
                                  for position, column in columns.items() if column != "DURACION_HORAS"))
    if warning:
        add_status_change_note(warning)
    return True


def update_active_tiempo_row(
    identifier: str, changes: dict[str, Any], *, values: list[list[str]] | None = None
) -> bool:
    """Actualiza columnas del registro activo en TIEMPOS_APARATOS.

    ``values`` evita releer la hoja si el llamador la acaba de leer.
    """

    values = read_tiempos_values() if values is None else values
    rows = open_tiempo_rows(values, identifier)
    if not rows or not write_tiempo_row(values, rows[0][0], changes):
        return False
    clear_sheet_data_cache()
    return True


def sync_active_time_for_apparatus(
    identifier: str, apparatus: str, status: str, *, values: list[list[str]] | None = None
) -> bool:
    """Alinea el registro activo y su plazo al cambiar la combinación de aparatos."""

    values = read_tiempos_values() if values is None else values
    rows = open_tiempo_rows(values, identifier)
    if not rows:
        return False
    active_row = rows[0][1]
    canonical_apparatus = canonical_apparatus_value(apparatus)
    time_limit = get_time_limit(canonical_apparatus, status)
    maximum_hours = parse_time_limit_to_business_hours(time_limit)
    start = parse_start_datetime(
        active_row.get("FECHA_INICIO", ""), active_row.get("HORA_INICIO", "")
    )
    deadline_date, deadline_time = add_business_time(start or app_now(), time_limit)
    return update_active_tiempo_row(
        identifier,
        {
            APARATO_COLUMN: canonical_apparatus,
            "TIEMPO_CONFIGURADO": time_limit or "",
            "TIEMPO_MAXIMO_HORAS": ""
            if maximum_hours is None
            else f"{maximum_hours:g}",
            "FECHA_LIMITE": deadline_date,
            "HORA_LIMITE": deadline_time,
            "ESTADO_ALERTA": "Sin tiempo configurado"
            if maximum_hours is None
            else "En tiempo",
        },
        values=values,
    )


def is_case_marked_for_printing(row: pd.Series) -> bool:
    """Indica si el pedido ya tiene fecha de impresión en ESTATUS APARATOS."""

    return bool(clean_cell(get_row_value_by_column(row, ESTATUS_PRINT_DATE_COLUMN, "")).strip())


def transition_requires_print_mark(
    current_user: str,
    previous_status: str,
    new_status: str,
    row: pd.Series,
) -> bool:
    """Exige la marca sólo al iniciar impresión, no durante etapas posteriores."""

    return (
        current_user == "Lesly"
        and normalize_status_alias(previous_status) == "LISTO P/SINTERIZADO"
        and normalize_status_alias(new_status) == "ELABORACIÓN PLATINA"
        and not is_case_marked_for_printing(row)
    )


@uninterrupted
def mark_case_for_printing(identifier: str, row: pd.Series, current_user: str) -> dict[str, Any]:
    """Guarda trazabilidad de impresión en ESTATUS APARATOS y TIEMPOS_APARATOS."""

    if not can_edit_orders(current_user):
        return {"success": False, "message": "Tu usuario no tiene permiso para registrar impresiones."}
    now = app_now()
    printed_at = now.strftime("%Y-%m-%d %H:%M:%S")
    estatus_result = update_row_by_columna_1(
        identifier,
        {
            ESTATUS_PRINT_DATE_COLUMN: printed_at,
        },
        # Con una ficha vieja no se borra la impresión ni la etapa que puso otra persona.
        expected_values={column: get_row_value_by_column(row, column, "")
                         for column in (STATUS_COLUMN, ESTATUS_PRINT_DATE_COLUMN)},
    )
    if not estatus_result["success"]:
        return {
            "success": False,
            "message": estatus_result["error"]
            or f"No se pudo guardar {ESTATUS_PRINT_DATE_COLUMN} en ESTATUS APARATOS.",
            "service_error": estatus_result.get("service_error", False),
            "quota": estatus_result.get("quota", False),
        }

    message = f"{identifier} marcado como impresión el {printed_at}."
    notes = [estatus_result.get("warning", "")]
    try:
        _, active_row = get_active_tiempo_row(identifier)
        existing_comment = clean_cell(active_row.get("COMENTARIOS_CAMBIO", "")).strip() if active_row else ""
        print_comment = f"Mandar a imprimir marcado por {current_user}"
        combined_comment = f"{existing_comment}\n{print_comment}" if existing_comment else print_comment
        logged = update_active_tiempo_row(
            identifier,
            {
                "FECHA_IMPRESION": now.strftime("%Y-%m-%d"),
                "HORA_IMPRESION": now.strftime("%H:%M:%S"),
                "USUARIO_IMPRESION": current_user,
                "COMENTARIOS_CAMBIO": combined_comment,
            },
        )
        reason = "" if logged else "Este pedido no tiene un registro de tiempo abierto."
    except Exception as exc:
        reason = save_error_text(exc)
    if reason:
        notes.append(f"La impresión de {identifier} quedó en el pedido, pero no en su historial. {reason}")
    for note in filter(None, notes):
        add_status_change_note(note)
        message += f" {note}"
    return {"success": True, "message": message}


def get_case_commercial_payment_status(identifier: str) -> str:
    """Lee el estado comercial PAGO del pedido en ESTATUS APARATOS."""

    estatus_df = read_sheet_df(SHEET_ESTATUS)
    if (
        estatus_df.empty
        or ID_COLUMN not in estatus_df.columns
        or "PAGO" not in estatus_df.columns
    ):
        return ""
    matches = estatus_df[
        estatus_df[ID_COLUMN].apply(
            lambda value: clean_cell(value).strip() == clean_cell(identifier).strip()
        )
    ]
    if matches.empty:
        return ""
    return clean_display_value(clean_cell(matches.iloc[0].get("PAGO", "")).strip()).upper()


def can_advance_from_payment(
    identifier: str, current_status: str, current_user: str = ""
) -> tuple[bool, str]:
    """Bloquea avances desde pagos si el pago no habilita cambio de STATUS."""

    if (normalize_status_alias(current_status) not in PAYMENT_STATUSES
            or current_user in UNRESTRICTED_STAGE_USERS):
        return True, ""
    _, active_row = get_active_tiempo_row(identifier)
    if not active_row:
        return False, "No encontré el registro activo de pago en TIEMPOS_APARATOS."
    if clean_cell(active_row.get("PUEDE_AVANZAR", "")).strip() != "Sí":
        if get_case_commercial_payment_status(identifier) == "TOTAL":
            now = app_now().strftime("%Y-%m-%d %H:%M:%S")
            update_active_tiempo_row(
                identifier,
                {
                    "PAGO_ESTADO": "Aprobado",
                    "PAGO_FECHA": clean_cell(active_row.get("PAGO_FECHA", "")).strip() or now,
                    "PAGO_VALIDADO_POR": clean_cell(
                        active_row.get("PAGO_VALIDADO_POR", "")
                    ).strip()
                    or "Sistema",
                    "PUEDE_AVANZAR": "Sí",
                    "MOTIVO_BLOQUEO": "",
                },
            )
            return True, ""
        return False, "No puedes avanzar este caso porque el pago no autoriza cambio de STATUS."
    return True, ""


def validate_status_change(
    *,
    identifier: str,
    apparatus: str,
    previous_status: str,
    new_status: str,
    current_user: str,
    from_sent_archive: bool = False,
    manual_stage: bool = False,
) -> tuple[bool, str]:
    """Aplica flujo, permisos y bloqueo por pagos antes de guardar STATUS."""

    if current_user in VIEW_AND_CREATE_USERS:
        return False, "El usuario actual no tiene permiso para modificar pedidos."
    previous_status = normalize_status_alias(previous_status)
    new_status = normalize_status_alias(new_status)
    if manual_stage and from_sent_archive:
        return False, "Usa el histórico de Enviados para reactivar este pedido."
    if manual_stage and current_user not in ADMIN_ACCESS_USERS:
        return False, "El usuario actual no puede cambiar etapas manualmente."
    if new_status == previous_status:
        return True, ""
    if manual_stage:
        allowed_statuses = get_manual_stage_statuses(apparatus, previous_status, current_user)
    elif from_sent_archive:
        if current_user not in UNRESTRICTED_STAGE_USERS:
            return False, "El usuario actual no puede cambiar etapas desde Enviados."
        allowed_statuses = workbench_reactivation_statuses(apparatus, previous_status)
    else:
        allowed_statuses = get_allowed_next_statuses(apparatus, previous_status, current_user)
    if new_status not in allowed_statuses:
        return False, (
            f"STATUS no permitido para {apparatus}: {previous_status} → {new_status}. "
            f"Opciones permitidas: {', '.join(allowed_statuses)}."
        )
    if not is_transition_allowed_for_user(current_user, previous_status, new_status, apparatus):
        return False, "El usuario actual no tiene permiso para realizar este cambio de STATUS."
    if new_status == PAUSED_STATUS or previous_status == PAUSED_STATUS:
        return True, ""
    can_advance, reason = can_advance_from_payment(identifier, previous_status, current_user)
    if not can_advance:
        return False, reason
    return True, ""


def get_latest_estefano_files(identifier: str) -> str:
    """Devuelve el último link de archivos de Estefano guardado en TIEMPOS_APARATOS."""

    return latest_estefano_files_from_frame(identifier, read_sheet_df(SHEET_TIEMPOS))


def latest_estefano_files_from_frame(identifier: str, tiempos_df: pd.DataFrame) -> str:
    if tiempos_df.empty or ID_COLUMN not in tiempos_df.columns or "ARCHIVOS_ESTEFANO_URL" not in tiempos_df.columns:
        return ""
    matches = tiempos_df[
        (tiempos_df[ID_COLUMN].astype(str).str.strip() == clean_cell(identifier).strip())
        & (tiempos_df["ARCHIVOS_ESTEFANO_URL"].astype(str).str.strip() != "")
    ]
    if matches.empty:
        return ""
    return clean_cell(matches.iloc[-1].get("ARCHIVOS_ESTEFANO_URL", "")).strip()

def plausible_start(start: datetime) -> datetime | None:
    """Un año tecleado mal deja sin medición a ese pedido, no a toda la tabla; la hora queda como la local."""
    if start.tzinfo is not None:
        start = start.astimezone(APP_TIMEZONE).replace(tzinfo=None)
    return start if 2000 <= start.year < 2100 else None


def parse_start_datetime(fecha: Any, hora: Any) -> datetime | None:
    """Intenta construir un datetime desde fecha y hora de la hoja de tiempos."""

    fecha_text = clean_cell(fecha).strip()
    hora_text = clean_cell(hora).strip()
    if not fecha_text:
        return None

    combined = f"{fecha_text} {hora_text}".strip()
    parsed = parse_datetime_text(combined, dayfirst=True)
    if pd.isna(parsed):
        parsed = parse_datetime_text(fecha_text, dayfirst=True)
    if pd.isna(parsed):
        return None
    return plausible_start(parsed.to_pydatetime())


def calculate_duration_hours(start_dt: datetime | None, end_dt: datetime | None = None) -> str:
    """Calcula duración decimal en horas hábiles entre dos momentos."""

    if start_dt is None:
        return ""
    end_dt = end_dt or app_now()
    return f"{business_hours_elapsed(start_dt, end_dt):.2f}"



def get_status_flow_index(apparatus: str, status: str) -> int | None:
    """Devuelve la posición de un STATUS dentro del flujo configurado del aparato."""

    status_norm = normalize_text(normalize_status_alias(status))
    for index, (flow_status, _) in enumerate(get_process_flow(apparatus)):
        if normalize_text(flow_status) == status_norm:
            return index
    return None


def has_reached_status(apparatus: str, current_status: str, target_status: str) -> bool:
    """Indica si el pedido ya llegó al STATUS objetivo o a una fase posterior del flujo."""

    current_status = normalize_status_alias(current_status)
    target_status = normalize_status_alias(target_status)
    if current_status == target_status:
        return True
    current_index = get_status_flow_index(apparatus, current_status)
    target_index = get_status_flow_index(apparatus, target_status)
    if current_index is None or target_index is None:
        return False
    return current_index >= target_index


def get_special_payment_sla_alert_state(
    row: pd.Series, estatus_by_id: dict[str, dict[str, Any]]
) -> str:
    """Calcula alertas especiales de pagos para Distalizador, Tiger y Leone."""

    identifier = clean_cell(row.get(ID_COLUMN, "")).strip()
    estatus_row = estatus_by_id.get(identifier, {})
    apparatus = clean_display_value(
        clean_cell(row.get("APARATO", estatus_row.get(APARATO_COLUMN, "")))
    )
    special_apparatuses = {
        normalize_text(item) for item in SPECIAL_PAYMENT_SLA_APPARATUSES
    }
    if not any(
        normalize_text(component) in special_apparatuses
        for component in apparatus_components(apparatus)
    ):
        return ""

    current_status = normalize_status_alias(
        clean_cell(row.get(STATUS_COLUMN, estatus_row.get(STATUS_COLUMN, "")))
    )
    if current_status in TERMINAL_STATUSES:
        return ""

    checks = [
        (
            "FECHA PAGO PLANEACION",
            PLANNING_PAYMENT_SLA_TARGET_STATUS,
            "Pago planeación",
        ),
        (
            "FECHA PAGO CONFECCION",
            CONFECTION_PAYMENT_SLA_TARGET_STATUS,
            "Pago confección",
        ),
    ]
    for date_column, target_status, label in checks:
        payment_date = parse_simple_date(estatus_row.get(date_column, ""))
        if payment_date is None or has_reached_status(
            apparatus, current_status, target_status
        ):
            continue
        start_dt = datetime.combine(payment_date, datetime.min.time()).replace(
            tzinfo=APP_TIMEZONE
        )
        max_hours = SPECIAL_PAYMENT_SLA_BUSINESS_DAYS * 24
        elapsed_hours = business_hours_elapsed(start_dt, app_now())
        if elapsed_hours >= max_hours:
            return (
                f"Atrasado - {label} > {SPECIAL_PAYMENT_SLA_BUSINESS_DAYS} "
                f"días hábiles sin {target_status}"
            )
        if elapsed_hours >= max_hours * 0.8:
            return f"Próximo a vencer - {label} sin {target_status}"
    return ""

def calculate_alert_state(
    fecha_inicio: Any,
    hora_inicio: Any,
    tiempo_maximo_horas: Any,
    *,
    now: datetime | None = None,
) -> str:
    """Calcula el estado visual de alerta para un registro activo en tiempo hábil."""

    max_time_text = clean_cell(tiempo_maximo_horas).strip()
    if not max_time_text:
        return "Sin tiempo configurado"
    try:
        max_hours = float(max_time_text.replace(",", "."))
    except ValueError:
        return "Sin tiempo configurado"
    if not math.isfinite(max_hours) or max_hours <= 0:
        return "Sin tiempo configurado"

    start_dt = parse_start_datetime(fecha_inicio, hora_inicio)
    if start_dt is None:
        return "Sin fecha de inicio"

    elapsed_hours = business_hours_elapsed(start_dt, now or app_now())
    if elapsed_hours >= max_hours:
        return "Atrasado"
    if elapsed_hours >= max_hours * 0.8:
        return "Próximo a vencer"
    return "En tiempo"


# ==============================
# 🔐 CLIENTE GOOGLE SHEETS
# ==============================
@st.cache_resource(show_spinner=False)
def _get_gs_client(for_notices: bool = False):
    creds_str = st.secrets["gsheets"]["google_credentials"]
    creds_info = json.loads(creds_str)
    credentials = Credentials.from_service_account_info(creds_info, scopes=SCOPE)
    client = gspread.authorize(credentials)
    if for_notices:
        # La campana es un extra: espera poco y no reintenta.
        return limit_client(client, timeout=EXTRA_TIMEOUT, retry_reads=False)
    return limit_client(client)


def get_spreadsheet():
    return get_spreadsheet_by_id(st.secrets["gsheets"]["sheet_id"])


@st.cache_resource
def get_spreadsheet_by_id(sheet_id: str):
    """Abre cualquier Google Sheet compartido con el service account configurado."""

    client = _get_gs_client()
    return run_gsheets_request(lambda: open_workbook(client, sheet_id))


@st.cache_resource(show_spinner=False)
def get_notices_spreadsheet(sheet_id: str):
    """Lo mismo para la campana, con su propio límite de espera."""

    return extra_request(lambda: open_workbook(_get_gs_client(for_notices=True), sheet_id))


@st.cache_resource
def get_worksheet(sheet_name: str):
    """Abre una pestaña y no la crea si falta: otra vacía ocuparía su nombre y separaría los tiempos."""
    spreadsheet = get_spreadsheet()
    return run_gsheets_request(lambda: spreadsheet.worksheet(sheet_name))


def get_user_preferences_worksheet():
    """Obtiene la hoja pequeña donde se conserva el orden elegido por cada usuario."""
    try:
        worksheet = get_worksheet(SHEET_USER_PREFERENCES)
    except gspread.WorksheetNotFound:
        worksheet = run_gsheets_request(lambda: get_spreadsheet().add_worksheet(
            title=SHEET_USER_PREFERENCES, rows="30", cols=str(len(USER_PREFERENCE_HEADERS))
        ))
    headers = run_gsheets_request(lambda: worksheet.row_values(1))
    if headers != USER_PREFERENCE_HEADERS:
        if headers and any(clean_cell(value).strip() for value in headers):
            raise ValueError(f"{SHEET_USER_PREFERENCES} tiene encabezados incompatibles.")
        run_gsheets_request(lambda: worksheet.update("A1", [USER_PREFERENCE_HEADERS]))
    return worksheet


def normalize_column_order(order: Any, available_columns: Any) -> list[str]:
    """Elimina columnas fijas, desconocidas o repetidas de una preferencia.

    Las columnas de agenda que faltan en un orden guardado antes de que
    existieran se acomodan después de LÍMITE ETAPA, no al final de la tabla.
    """
    available = [clean_cell(column).strip() for column in available_columns
                 if clean_cell(column).strip() not in WORKBENCH_FIXED_COLUMNS]
    requested = order if isinstance(order, (list, tuple)) else []
    result = []
    for column in [*requested, *available]:
        cleaned = clean_cell(column).strip()
        if cleaned in available and cleaned not in result:
            result.append(cleaned)
    requested_keys = {clean_cell(column).strip() for column in requested}
    missing = [column for column in WORKBENCH_SCHEDULE_COLUMNS
               if column in result and column not in requested_keys]
    if requested_keys and missing and WORKBENCH_SCHEDULE_ANCHOR in result:
        result = [column for column in result if column not in missing]
        anchor = result.index(WORKBENCH_SCHEDULE_ANCHOR) + 1
        result[anchor:anchor] = missing
    return result


@st.cache_data(ttl=60, show_spinner=False)
def read_user_preferences_values() -> list[list[str]]:
    """Una lectura para todas las sesiones; cada persona o recarga gastaba tres."""
    try:
        worksheet = get_worksheet(SHEET_USER_PREFERENCES)
    except gspread.WorksheetNotFound:
        return []
    return run_gsheets_request(lambda: worksheet.get_all_values())


def read_user_column_order(current_user: str, available_columns: Any) -> list[str]:
    """Lee una preferencia persistente; si no existe, conserva el orden de la app."""
    try:
        values = read_user_preferences_values()
        if len(values) < 2:
            return []
        headers = values[0]
        user_pos = headers.index("USUARIO")
        order_pos = headers.index("ORDEN_COLUMNAS")
        for row in reversed(values[1:]):
            if len(row) > user_pos and clean_cell(row[user_pos]).strip() == current_user:
                raw = row[order_pos] if len(row) > order_pos else ""
                return normalize_column_order(json.loads(raw), available_columns)
    except Exception:
        # Las preferencias son opcionales: una falla aquí nunca bloquea Seguimiento.
        return []
    return []


def save_user_column_order(current_user: str, order: list[str], available_columns: Any) -> tuple[bool, str]:
    """Crea o actualiza una fila por usuario sin mezclar sus preferencias."""
    if not can_edit_orders(current_user):
        return False, "Tu usuario tiene acceso de sólo lectura."
    normalized = normalize_column_order(order, available_columns)
    try:
        worksheet = get_user_preferences_worksheet()
        values = run_gsheets_request(lambda: worksheet.get_all_values())
        headers = values[0] if values else USER_PREFERENCE_HEADERS
        user_pos, order_pos, updated_pos = (headers.index(name) for name in USER_PREFERENCE_HEADERS)
        # Si la persona tiene dos filas, al abrir se lee la última: se guarda en esa.
        row_number = max((index for index, row in enumerate(values[1:], start=2)
                          if row_cell(row, user_pos + 1) == current_user), default=None)
        payload = [current_user, json.dumps(normalized, ensure_ascii=False), format_sheet_datetime(app_now())]
        if row_number is None:
            run_gsheets_request(lambda: worksheet.append_row(payload, value_input_option="RAW"))
        else:
            write_row(worksheet, row_number, {order_pos + 1: payload[1], updated_pos + 1: payload[2]},
                      key={user_pos + 1: current_user}, values=values, first_row=2, option="RAW",
                      was_saved=lambda row: row_cell(row, order_pos + 1) == payload[1])
        read_user_preferences_values.clear()
    except Exception as exc:
        return False, f"No se pudo guardar el orden. {save_error_text(exc)}"
    return True, "Orden de columnas guardado para tu usuario."


@st.cache_resource
def get_forms_notices_worksheet():
    """Hoja pequeña con una fila por usuario: qué respuestas de Forms ya vio."""
    spreadsheet = get_notices_spreadsheet(st.secrets["gsheets"]["sheet_id"])
    try:
        worksheet = extra_request(lambda: spreadsheet.worksheet(SHEET_FORMS_NOTICES))
    except gspread.WorksheetNotFound:
        worksheet = extra_request(lambda: spreadsheet.add_worksheet(
            title=SHEET_FORMS_NOTICES, rows="30", cols=str(len(FORMS_NOTICE_HEADERS))
        ))
    headers = extra_request(lambda: worksheet.row_values(1))
    if headers != FORMS_NOTICE_HEADERS:
        if headers and any(clean_cell(value).strip() for value in headers):
            raise ValueError(f"{SHEET_FORMS_NOTICES} tiene encabezados incompatibles.")
        extra_request(lambda: worksheet.update("A1", [FORMS_NOTICE_HEADERS]))
    return worksheet


@st.cache_data(ttl=120, show_spinner=False)
def read_forms_notice_rows() -> list[list[str]]:
    """Una lectura compartida por todas las sesiones; la campana consulta cada minuto."""
    worksheet = get_forms_notices_worksheet()
    return extra_request(lambda: worksheet.get_all_values())


def forms_notice_row(values: list[list[str]], current_user: str) -> tuple[int | None, str]:
    """Fila y JSON del usuario; si quedó repetida gana la última, como en preferencias."""
    for row_number in range(len(values), 1, -1):
        row = values[row_number - 1]
        if row and clean_cell(row[0]).strip() == current_user:
            return row_number, row[1] if len(row) > 1 else ""
    return None, ""


@st.cache_resource(show_spinner=False)
def get_forms_notice_response_worksheet(sheet_id: str, worksheet_name: str):
    """Pestaña de respuestas que lee la campana; se busca una sola vez."""
    spreadsheet = get_notices_spreadsheet(sheet_id)
    for name in dict.fromkeys([worksheet_name, *FORMS_WORKSHEET_FALLBACKS]):
        try:
            return extra_request(lambda: spreadsheet.worksheet(name))
        except gspread.WorksheetNotFound:
            continue
    return extra_request(lambda: spreadsheet.worksheets())[0]


@st.cache_data(ttl=FORMS_NOTICE_READ_TTL_SECONDS, show_spinner=False)
def read_forms_notice_responses(sheet_id: str, worksheet_name: str) -> pd.DataFrame:
    """Respuestas de un Form para la campana, con caché propio.

    No usa read_forms_responses_df: su caché dura 30 s (la campana fallaría casi
    cada minuto) y clear_sheet_data_cache lo vacía tras cada guardado. Tampoco
    reintenta un límite de cuota: la campana conserva su última lectura y vuelve
    a probar en el siguiente ciclo.
    """
    worksheet = get_forms_notice_response_worksheet(sheet_id, worksheet_name)
    try:
        values = extra_request(lambda: worksheet.get_all_values())
    except gspread.exceptions.APIError:
        # Si la pestaña cambió o se borró, la próxima vez se vuelve a buscar.
        get_forms_notice_response_worksheet.clear(sheet_id, worksheet_name)
        raise
    if not values:
        return pd.DataFrame()
    headers = ensure_unique_column_names(values[0])
    width = len(headers)
    return pd.DataFrame(
        [row[:width] + [""] * max(width - len(row), 0) for row in values[1:]], columns=headers
    )


def load_forms_notice_states(current_user: str) -> dict[str, dict[str, Any]]:
    _, raw = forms_notice_row(read_forms_notice_rows(), current_user)
    return forms_notices.load_states(raw)


def save_forms_notice_states(current_user: str, states: dict[str, dict[str, Any]]) -> None:
    """Guarda uniendo con lo último del Sheet para no perder lo visto en otro dispositivo."""
    worksheet = get_forms_notices_worksheet()
    values = extra_request(lambda: worksheet.get_all_values())
    row_number, raw = forms_notice_row(values, current_user)
    merged = forms_notices.merge_states(forms_notices.load_states(raw), states)
    payload = [current_user, forms_notices.dump_states(merged), format_sheet_datetime(app_now())]
    if row_number is None:
        extra_request(lambda: worksheet.append_row(payload, value_input_option="RAW"))
    else:
        cells = {2: payload[1], 3: payload[2]}
        landed = extra_request(lambda: send_cells(worksheet, [
            Cell(row_number, 1, None), *(Cell(row_number, column, value) for column, value in cells.items())], "RAW"))
        if landed and (other := landed(row_number, 1)) != current_user:
            # Alguien movió renglones: se devuelve lo suyo a la otra persona; lo de esta
            # se vuelve a guardar en el siguiente ciclo de la campana, sin detenerla ahora.
            give_back(worksheet, row_number, cells, {1: other}, values, 2, current_user)
    read_forms_notice_rows.clear()


def canonical_tiempos_headers(headers: list[str]) -> list[str]:
    """Títulos de TIEMPOS_APARATOS con su nombre oficial aunque cambien espacios o mayúsculas."""

    names = list(headers)
    for column in TIEMPOS_HEADERS:
        if column not in headers and (position := get_header_position(headers, column)):
            names[position - 1] = column
    return names


@st.cache_data(ttl=3600)
def ensure_tiempos_headers() -> None:
    """Asegura encabezados de TIEMPOS_APARATOS sin borrar datos existentes.

    Una columna indispensable que falta habiendo registros es un título que
    alguien cambió: no se agrega otra vacía, porque todos los tiempos
    parecerían abiertos. ``read_tiempos_values`` lo avisa antes de guardar.
    """

    worksheet = get_worksheet(SHEET_TIEMPOS)
    headers = run_gsheets_request(lambda: worksheet.row_values(1))
    if not headers:
        run_gsheets_request(lambda: worksheet.update("A1", [TIEMPOS_HEADERS]))
        clear_sheet_data_cache()
        return

    known_headers = canonical_tiempos_headers(headers)
    missing_headers = [header for header in TIEMPOS_HEADERS if header not in known_headers]
    if any(header in TIEMPOS_REQUIRED_COLUMNS for header in missing_headers) and any(
            any(row) for row in run_gsheets_request(lambda: worksheet.get_all_values())[1:]):
        missing_headers = [header for header in missing_headers if header not in TIEMPOS_REQUIRED_COLUMNS]
    if missing_headers:
        run_gsheets_request(lambda: worksheet.update("A1", [headers + missing_headers]))
        clear_sheet_data_cache()


def read_tiempos_values(retries: int = TIEMPOS_RETRIES) -> list[list[str]]:
    """Lee TIEMPOS_APARATOS sin caché para escribir en ella; falla si no se puede seguir un tiempo."""

    ensure_tiempos_headers()
    worksheet = get_worksheet(SHEET_TIEMPOS)
    values = run_gsheets_request(lambda: worksheet.get_all_values(), retries=retries)
    headers = canonical_tiempos_headers(values[0]) if values else []
    missing = [column for column in TIEMPOS_REQUIRED_COLUMNS if column not in headers]
    if missing:
        raise ValueError(f"En la hoja {SHEET_TIEMPOS} no encontré el título {', '.join(missing)}. "
                         "Corrígelo en Google Sheets (fila 1) y vuelve a guardar.")
    if repeated := [column for column in TIEMPOS_REQUIRED_COLUMNS if headers.count(column) > 1]:
        # Con la copia vacía, todos los tiempos cerrados parecerían abiertos.
        raise ValueError(f"En la hoja {SHEET_TIEMPOS} está repetido el título {', '.join(repeated)}. "
                         "Deja sólo la columna original en Google Sheets (fila 1) y vuelve a guardar.")
    return values


@st.cache_data(ttl=30)
def read_sheet_df(sheet_name: str) -> pd.DataFrame:
    """Lee una hoja como DataFrame sin alterar sus encabezados existentes."""

    worksheet = get_worksheet(sheet_name)
    values = run_gsheets_request(lambda: worksheet.get_all_values())
    if not values:
        if sheet_name == SHEET_TIEMPOS:
            return pd.DataFrame(columns=TIEMPOS_HEADERS)
        return pd.DataFrame()

    header_row_index = 1 if sheet_name == SHEET_ESTATUS else 0
    data_start_index = header_row_index + 1
    if len(values) <= header_row_index:
        return pd.DataFrame(columns=TIEMPOS_HEADERS if sheet_name == SHEET_TIEMPOS else [])

    headers = values[header_row_index]
    if not headers:
        return pd.DataFrame(columns=TIEMPOS_HEADERS if sheet_name == SHEET_TIEMPOS else [])

    if sheet_name == SHEET_TIEMPOS:
        headers = canonical_tiempos_headers(headers)
    unique_headers = ensure_unique_column_names(headers)
    width = len(unique_headers)
    normalized_rows = [
        row[:width] + [""] * max(width - len(row), 0)
        for row in values[data_start_index:]
    ]
    df = pd.DataFrame(normalized_rows, columns=unique_headers)

    if sheet_name == SHEET_ESTATUS and not df.empty:
        non_empty_rows = df.apply(
            lambda row: any(clean_cell(value).strip() for value in row),
            axis=1,
        )
        df = df[non_empty_rows]
        if ID_COLUMN in df.columns:
            has_identifier = df[ID_COLUMN].apply(lambda value: bool(clean_cell(value).strip()))
            df = df[has_identifier]
        df = df.reset_index(drop=True)

    if sheet_name == SHEET_TIEMPOS and ID_COLUMN in df:
        df[ID_COLUMN] = df[ID_COLUMN].map(apparatus_log_identifier_resolver())
    return df


@st.cache_data(ttl=30)
def read_sheet_values(sheet_name: str) -> list[list[str]]:
    """Lee valores crudos para cálculos que dependen de estructura horizontal."""

    return run_gsheets_request(lambda: get_worksheet(sheet_name).get_all_values())


def apparatus_log_identifier_resolver():
    """Folio de la bitácora → folio de ESTATUS APARATOS, con la misma lectura que usa la tabla."""
    estatus = read_sheet_df(SHEET_ESTATUS)
    position = get_header_position(list(estatus.columns), ID_COLUMN)
    return identifier_resolver(estatus.iloc[:, position - 1] if position else ())


def get_forms_secret_value(key: str, default: Any = "") -> Any:
    """Lee configuración opcional del Google Form desde st.secrets.

    Soporta dos formas para evitar confusión con el sheet_id principal:
    - [google_forms].sheet_id / [google_forms].worksheet
    - [gsheets].forms_sheet_id / [gsheets].forms_worksheet
    """

    forms_config = st.secrets.get("google_forms", {}) if hasattr(st, "secrets") else {}
    if hasattr(forms_config, "get"):
        value = forms_config.get(key, "")
        if clean_cell(value).strip():
            return value

    gsheets_config = st.secrets.get("gsheets", {}) if hasattr(st, "secrets") else {}
    gsheets_key = f"forms_{key}"
    if hasattr(gsheets_config, "get"):
        value = gsheets_config.get(gsheets_key, "")
        if clean_cell(value).strip():
            return value

    root_key = f"google_forms_{key}"
    if hasattr(st, "secrets") and root_key in st.secrets:
        return st.secrets.get(root_key, default)

    return default


def get_forms_config() -> dict[str, str]:
    """Devuelve la configuración de la hoja de respuestas del Google Form."""

    sheet_id = clean_cell(get_forms_secret_value("sheet_id")).strip()
    worksheet_name = clean_cell(
        get_forms_secret_value("worksheet", DEFAULT_FORMS_WORKSHEET)
    ).strip() or DEFAULT_FORMS_WORKSHEET
    return {
        "sheet_id": sheet_id,
        "worksheet": worksheet_name,
    }


def find_column_by_hint(columns: list[str], *hints: str) -> str:
    """Encuentra una columna comparando texto normalizado por fragmentos."""

    normalized_columns = [(column, normalize_text(column)) for column in columns]
    for hint in hints:
        normalized_hint = normalize_text(hint)
        for column, normalized_column in normalized_columns:
            if normalized_hint and normalized_hint in normalized_column:
                return column
    return ""


def should_hide_forms_column(column: str) -> bool:
    """Oculta columnas legales/informativas que no aportan a la revisión técnica."""

    normalized_column = normalize_text(column)
    return any(
        normalize_text(hint) in normalized_column
        for hint in FORMS_EXCLUDED_COLUMN_HINTS
    )


def clear_sheet_data_cache() -> None:
    """Limpia los pedidos y tiempos leídos, que son lo que cambia al guardar.

    Los procesos y las respuestas de Forms no cambian con un guardado: releerlos
    cada vez gastaba la cuota de todos. Se sueltan con Actualizar datos.
    """

    read_sheet_df.clear()
    read_sheet_values.clear()


@st.cache_data(ttl=3600)
def read_process_matrix_values() -> list[list[str]]:
    """Lee PROCESOS POR APARATO.

    Cambia muy rara vez: no se recarga cada 30s como los pedidos, sólo cada
    hora o cuando alguien pulsa Actualizar datos.
    """

    return run_gsheets_request(lambda: get_worksheet(SHEET_PROCESOS).get_all_values())


def refresh_dynamic_process_catalog() -> None:
    """Mantiene PROCESS_CONFIG y APARATO_OPTIONS al día con PROCESOS POR APARATO.

    Si Sheets falla, la hoja está vacía o un aparato todavía no está ahí, se
    conserva lo programado a mano; nunca se rompe el flujo por esto.
    """

    try:
        dynamic_flows = parse_aparato_process_matrix(read_process_matrix_values())
    except Exception:
        return
    if not dynamic_flows:
        return

    merged_config, merged_options, changed = merge_dynamic_process_flows(dynamic_flows)
    if not changed:
        return

    PROCESS_CONFIG.clear()
    PROCESS_CONFIG.update(merged_config)
    APARATO_OPTIONS[:] = merged_options
    apparatus_palette = SHEET_STYLE_COLORS[APARATO_COLUMN]
    for name in merged_options:
        # No se agrega a APARATO_DISPLAY: un valor sin emoji ahí confunde a
        # clean_display_value, que asume "emoji + espacio + nombre" y recorta
        # la primera palabra de cualquier aparato de más de una palabra.
        # Sin entrada, display_selectbox_value ya cae de vuelta al nombre
        # limpio (sin emoji), que es exactamente lo que buscamos aquí.
        if name in apparatus_palette:
            continue
        # Cada aparato nuevo recibe un color distinto de la paleta (no todos
        # el mismo gris plano); len(apparatus_palette) avanza con cada uno
        # que se agrega, así que no se repite mientras haya colores libres.
        apparatus_palette[name] = FALLBACK_APARATO_COLOR_PALETTE[
            len(apparatus_palette) % len(FALLBACK_APARATO_COLOR_PALETTE)
        ]
    PROCESS_STATUS_VALUES[:] = [
        *dict.fromkeys(status for flow in PROCESS_CONFIG.values() for status, _ in flow),
        "CANCELO",
    ]
    _apparatus_components_from_text.cache_clear()
    _canonical_apparatus_from_text.cache_clear()
    _cached_process_flow.cache_clear()
    apparatus_flow_catalog.cache_clear()


def rerun_active_tab() -> None:
    """Recalcula la pestaña activa; fuera de un fragmento recarga la app completa."""
    try:
        st.rerun(scope="fragment")
    except StreamlitAPIException:
        st.rerun()


@st.cache_resource(ttl=3600, show_spinner=False)
def get_forms_worksheet(sheet_id: str, worksheet_name: str):
    """Pestaña de respuestas de un Form; buscarla costaba otra lectura en cada consulta."""

    spreadsheet = get_spreadsheet_by_id(sheet_id)
    candidate_names = [
        worksheet_name,
        *FORMS_WORKSHEET_FALLBACKS,
    ]
    worksheet = None
    tried_names = []
    for candidate_name in dict.fromkeys(
        name for name in candidate_names if clean_cell(name).strip()
    ):
        tried_names.append(candidate_name)
        try:
            worksheet = run_gsheets_request(
                lambda: spreadsheet.worksheet(candidate_name)
            )
            break
        except gspread.WorksheetNotFound:
            continue
    if worksheet is None:
        worksheets = run_gsheets_request(lambda: spreadsheet.worksheets())
        if not worksheets:
            return None
        worksheet = worksheets[0]
        st.info(
            "No encontré las pestañas de Forms esperadas "
            f"({', '.join(tried_names)}). Usaré la primera pestaña: {worksheet.title}."
        )
    return worksheet


@st.cache_data(ttl=30)
def read_forms_responses_df(sheet_id: str, worksheet_name: str) -> pd.DataFrame:
    """Lee la hoja de respuestas de Google Forms como DataFrame."""

    if not sheet_id:
        return pd.DataFrame()
    worksheet = get_forms_worksheet(sheet_id, worksheet_name)
    if worksheet is None:
        return pd.DataFrame()
    values = run_gsheets_request(lambda: worksheet.get_all_values())
    if not values:
        return pd.DataFrame()

    headers = ensure_unique_column_names(values[0])
    width = len(headers)
    rows = [row[:width] + [""] * max(width - len(row), 0) for row in values[1:]]
    df = pd.DataFrame(rows, columns=headers)
    if df.empty:
        return df

    non_empty_rows = df.apply(
        lambda row: any(clean_cell(value).strip() for value in row),
        axis=1,
    )
    return df[non_empty_rows].reset_index(drop=True)


def forget_worksheets() -> None:
    """Suelta las pestañas abiertas: alguien pudo reemplazarlas en Google Sheets."""
    get_worksheet.clear()
    get_forms_worksheet.clear()
    get_forms_notices_worksheet.clear()


forget_tabs["aparatos"] = forget_worksheets


def build_forms_review_df(forms_df: pd.DataFrame) -> pd.DataFrame:
    """Muestra todas las respuestas útiles de Forms, excluyendo solo textos legales."""

    if forms_df.empty:
        return forms_df

    visible_columns = [
        column for column in forms_df.columns if not should_hide_forms_column(column)
    ]
    review_df = forms_df[visible_columns].copy()
    review_df.insert(0, "Respuesta #", [index + 2 for index in range(len(review_df))])
    return review_df


def get_forms_file_column(review_df: pd.DataFrame) -> str:
    """Encuentra la columna con el link de Drive del ZIP STL/DICOM."""

    return find_column_by_hint(
        list(review_df.columns),
        FORMS_FILE_COLUMN_HINT,
        "adjuntar archivos STL",
        "DICOM",
    )


def get_forms_file_links(value: Any) -> list[str]:
    """Separa y valida los enlaces de archivos enviados por Google Forms."""

    raw_value = clean_cell(value).strip()
    if not raw_value:
        return []

    links = []
    for candidate in re.split(r"(?:\r?\n|\\n|[,;])\s*", raw_value):
        link = candidate.strip()
        if link.startswith(("https://", "http://")) and link not in links:
            links.append(link)
    return links


def estatus_formula_positions(headers: list[str]) -> set[int]:
    """Posiciones (1-based) de las columnas que calcula la hoja; nunca se escriben."""

    return {position for column in ESTATUS_FORMULA_COLUMNS
            if (position := get_header_position(headers, column)) is not None}


def save_error_text(exc: Exception) -> str:
    """Motivo de un guardado fallido en palabras sencillas; lo técnico va al registro."""

    logging.getLogger("laboratorio").error("Guardado fallido", exc_info=exc)
    if isinstance(exc, (RowChanged, UnconfirmedWrite)):
        return str(exc)
    return google_error_text(exc) or (
        str(exc) if isinstance(exc, ValueError) else
        f"Algo inesperado lo impidió ({type(exc).__name__}). Vuelve a intentar; "
        "si se repite, avisa a quien da soporte.")


@serialized_order_write
def update_row_by_columna_1(
    identifier: str, changes: dict[str, Any], *, expected_values: dict[str, Any] | None = None,
    styles: dict[str, Any] | None = None, fill_only: tuple[str, ...] = (), edited: bool = False,
) -> dict[str, Any]:
    """Actualiza solo las celdas modificadas de ESTATUS APARATOS por Columna 1.

    Las columnas de ESTATUS_FORMULA_COLUMNS se descartan siempre (quedan en
    ``protected_columns``): escribirlas rompería la fórmula de la hoja.

    ``error`` explica por qué no se guardó; ``service_error`` dice que el
    problema es de Google y no de este pedido (un lote debe detenerse);
    ``quota``, que Google sólo pidió esperar y no se escribió nada;
    ``rejected``, el motivo corto si alguien cambió el pedido y no se escribió
    nada, y ``warning`` avisa si hubo que corregir un renglón que alguien movió. Un lote
    pasa ``styles`` para juntar los colores y pintarlos con ``paint_order_batch``.
    ``fill_only`` son columnas que se dejan como están si ya tienen algo, y
    ``edited`` anota la última edición aunque lo que cambió esté en otra hoja.
    """

    result = {"success": False, "updated_columns": [], "skipped_columns": [],
              "protected_columns": [], "error": "", "service_error": False, "quota": False, "rejected": "",
              "warning": ""}
    if not changes:
        return result

    try:
        worksheet = get_worksheet(SHEET_ESTATUS)
        values = run_gsheets_request(lambda: worksheet.get_all_values())
    except Exception as exc:
        result["skipped_columns"] = list(changes)
        result.update(error=f"No se guardó nada. {save_error_text(exc)}", service_error=True,
                      quota=is_google_sheets_rate_limit_error(exc))
        return result
    if not values:
        result["skipped_columns"] = list(changes)
        result["error"] = "La hoja ESTATUS APARATOS está vacía."
        return result

    if len(values) < 2:
        result["skipped_columns"] = list(changes)
        result["error"] = "No encontré la fila de encabezados en ESTATUS APARATOS."
        return result

    headers = values[1]
    id_position = get_header_position(headers, ID_COLUMN)
    if id_position is None:
        result["skipped_columns"] = list(changes)
        result["error"] = f"No encontré la columna obligatoria {ID_COLUMN}."
        return result

    folio = clean_cell(identifier).strip()
    target_rows = [row_number for row_number, row in enumerate(values[2:], start=3)
                   if row_cell(row, id_position) == folio]
    if len(target_rows) != 1:
        result["skipped_columns"] = list(changes)
        result["error"] = (
            f"El folio {folio} está duplicado en ESTATUS APARATOS (renglones "
            f"{', '.join(map(str, target_rows))}). Corrígelo en Google Sheets antes de editar."
            if target_rows else f"No encontré el registro con {ID_COLUMN} {identifier}.")
        result["rejected"] = VANISHED_ORDER
        return result

    target_row_number = target_rows[0]
    current_row = values[target_row_number - 1]
    for column, expected in (expected_values or {}).items():
        actual = row_cell(current_row, get_header_position(headers, column))
        if not values_equivalent_for_column(column, expected, actual):
            result["error"] = (f"Otro usuario cambió {column}. Pulsa Actualizar datos, "
                               "revisa el pedido y vuelve a capturarlo.")
            result["rejected"] = f"otro usuario cambió {column}"
            return result

    cells: dict[int, str] = {}
    canonical_changes: dict[str, Any] = {}
    protected_positions = estatus_formula_positions(headers)
    for column, value in changes.items():
        if canonical_column_name(column) == LAST_EDIT_COLUMN:
            result["protected_columns"].append(column)
            continue
        column_position = get_header_position(headers, column)
        if column_position is None:
            result["skipped_columns"].append(column)
            continue
        if column_position in protected_positions:
            result["protected_columns"].append(column)
            continue
        if column in fill_only and row_cell(current_row, column_position):
            continue
        cells[column_position] = sheet_cell_value(column, value)
        result["updated_columns"].append(column)
        canonical_changes[canonical_column_name(column)] = value

    if not cells:
        result["error"] = (
            f"{', '.join(result['protected_columns'])}: la calcula la hoja y la app no la modifica."
            if result["protected_columns"]
            else "No encontré encabezados válidos para las columnas modificadas."
        )
        return result

    try:
        # Guardar una corrección real registra su fecha en el mismo write que
        # los datos; una lectura, un fallo o un guardado sin cambios no la mueve.
        stamp, stamp_position, header_cells = "", 0, []
        if edited or any(not values_equivalent_for_column(
                column, row_cell(current_row, get_header_position(headers, column)), value)
                for column, value in canonical_changes.items()):
            headers, stamp_position, header_cells = prepare_activity_column(worksheet, values)
            stamp = cells[stamp_position] = edit_timestamp(app_now())
        target_row_number, result["warning"] = write_row(
            worksheet, target_row_number, cells, key={id_position: folio}, values=values, first_row=3,
            header_cells=header_cells,
            # La fecha (con microsegundos) viaja con los datos: si está, esta escritura llegó.
            was_saved=lambda row: not stamp or row_cell(row, stamp_position) == stamp)
    except Exception as exc:
        result["skipped_columns"] = [*result["updated_columns"], *result["skipped_columns"]]
        result["updated_columns"] = []
        result.update(error=save_error_text(exc), service_error=not isinstance(exc, RowChanged),
                      quota=is_google_sheets_rate_limit_error(exc), rejected=(
                          "otro usuario lo cambió, lo movió o lo borró mientras se guardaba"
                          if isinstance(exc, ChangeRejected) else ""))
        return result

    if styles is None:
        apply_estatus_row_styles(worksheet, headers, target_row_number, canonical_changes)
    else:
        # Cada pedido relee la hoja: si alguien mueve renglones durante el lote,
        # los colores van a donde está cada folio en la última lectura.
        styles.setdefault("changes", {})[folio] = canonical_changes
        styles.update(headers=headers, rows={
            **{row_cell(row, id_position): number for number, row in enumerate(values[2:], start=3)},
            folio: target_row_number})
    result["success"] = True
    return result



NEW_ORDER_ESTATUS_FIELDS = [
    ID_COLUMN,
    "APARATO",
    STATUS_COLUMN,
    "NOMBRE DOCTOR",
    "NOMBRE PACIENTE",
    "DETALLE COMENTARIOS",
    "VENDEDOR",
    "SERVICIO",
    "ARCHIVOS RECIBIDOS",
    "FECHA DE RECEPCIÓN",
]
# Renglones que se agregan de una vez cuando ESTATUS APARATOS se llena.
NEW_ORDER_EXTRA_ROWS = 100


def find_first_available_estatus_row(values: list[list[str]], headers: list[str], held: set[int] = frozenset()) -> int:
    """Encuentra el primer renglón sin datos de un pedido.

    Uno sin folio pero con cualquier otro dato del alta se está capturando a
    mano: no está libre. Las columnas que el alta no llena (fechas, pagos,
    fórmulas) no cuentan. ``held`` son renglones apartados.
    """

    protected_positions = estatus_formula_positions(headers)
    positions = [position for column in NEW_ORDER_ESTATUS_FIELDS
                 if (position := get_header_position(headers, column)) and position not in protected_positions]
    for row_number, row in enumerate(values[2:], start=3):
        if row_number not in held and not any(row_cell(row, position) for position in positions):
            return row_number

    return next(number for number in itertools.count(len(values) + 1) if number not in held)


def generate_unique_columna_1_id(existing_ids: set[str]) -> str:
    """Genera un ID con formato DDMMAAAA-NNN para Columna 1 que no esté en ``existing_ids``."""

    date_prefix = app_today().strftime("%d%m%Y")
    sequence = 1
    while (candidate := f"{date_prefix}-{sequence:03d}") in existing_ids:
        sequence += 1
    return candidate


def give_back_covered_order(
    worksheet, values: list[list[str]], row_number: int, cells: dict[int, Any], *,
    folio: str, id_position: int, above: str, below: str,
) -> tuple[bool, str]:
    """Repara el pedido que un alta tapó porque alguien insertó renglones en ese instante.

    ``values`` es la hoja antes de escribir; ``above`` y ``below``, los folios que
    quedaron junto al alta. Devuelve (hay que escribir el alta en otro renglón, aviso).
    """

    moved = f"Alguien movió renglones en la hoja mientras se guardaba {folio}."
    before = [row_cell(row, id_position) for row in values[2:]]
    # El tapado iba justo después del que ahora quedó arriba del alta, o antes del que quedó abajo.
    beside = [*(before[before.index(above) + 1:][:1] if above and above in before else []),
              *(before[:before.index(below)][-1:] if below and below in before else [])]
    try:
        fresh = run_gsheets_request(worksheet.get_all_values)
        present = [row_cell(row, id_position) for row in fresh[2:]]
    except Exception:
        near = next(filter(None, beside), "")
        return False, f"{moved} Revisa en Google Sheets que no falte ningún pedido{near and f', sobre todo {near}'}."
    if folio in present:  # Pudieron mover renglones otra vez: se corrige donde está el alta ahora.
        row_number = present.index(folio) + 3
    missing = [one for one in before if one and one not in present]
    if not missing:
        # Un folio repetido o sin capturar no se nota por el folio: se cuenta con su paciente.
        patient = get_header_position(values[1], "NOMBRE PACIENTE") or 0
        gone = list((Counter((row_cell(row, id_position), row_cell(row, patient)) for row in values[2:])
                     - Counter((row_cell(row, id_position), row_cell(row, patient)) for row in fresh[2:])))
        names = ", ".join(" de ".join(filter(None, one)) for one in gone if any(one))
        # Vacío: sólo se ordenaron los renglones y el alta no tapó a nadie.
        return False, names and f"{moved} Ya no encuentro {names}; revísalo en Google Sheets."
    covered = next((one for one in beside if one in missing), "")
    if not covered:
        return False, f"{moved} Ya no encuentro {', '.join(missing)}; revísalo en Google Sheets."
    give_back(worksheet, row_number, cells, {id_position: covered}, values, 3, folio)
    return True, f"{moved} El alta cayó un momento en {covered} y se le devolvió lo que tenía antes; revisa los dos."


@serialized_order_write
def append_estatus_row(
    row_dict: dict[str, Any], *, reserved_ids: set[str] = frozenset(), pending: dict[str, Any] | None = None
) -> tuple[int, str, str]:
    """Crea un pedido en ESTATUS APARATOS y devuelve (renglón, folio, aviso).

    El folio y el renglón se eligen con la misma lectura y el candado tomado:
    dos altas a la vez no se enciman. ``reserved_ids`` son folios ya usados en
    la bitácora. ``pending`` conserva folio y marca de un alta cuyo resultado no
    se supo: si ya está en la hoja, no se crea otra.
    """

    worksheet = get_worksheet(SHEET_ESTATUS)
    values = run_gsheets_request(lambda: worksheet.get_all_values())
    if len(values) < 2:
        raise ValueError("No se encontraron encabezados en la fila 2 de ESTATUS APARATOS.")
    id_position = get_header_position(values[1], ID_COLUMN)
    if id_position is None:
        raise ValueError(f"No se encontró la columna {ID_COLUMN} en ESTATUS APARATOS.")
    headers, stamp_position, header_cells = prepare_activity_column(worksheet, values)
    pending = {} if pending is None else pending

    def saved_row(rows: list[list[str]]) -> int:
        return next((number for number, row in enumerate(rows[2:], start=3)
                     if pending.get("id") and row_cell(row, id_position) == pending["id"]
                     and row_cell(row, stamp_position) == pending["stamp"]), 0)

    def lost_folios(known: list[str], rows: list[list[str]]) -> str:
        now = {row_cell(row, id_position) for row in rows[2:]}
        return ", ".join(one for one in known if one and one not in now)

    if row_number := saved_row(values):
        gone = lost_folios(pending.get("folios", []), values)
        return row_number, pending["id"], gone and f"Ya no encuentro {gone}; revísalo en Google Sheets."

    # El renglón y el folio de un alta sin confirmar no se dan a otra: si Google la aplica tarde, la taparía.
    used_ids = {row_cell(row, id_position) for row in values[2:]} | set(reserved_ids)
    held = {row: one for row, (one, until) in unconfirmed_orders.items()
            if until > time.monotonic() and one not in {pending.get("id"), *used_ids}}
    used_ids.update(held.values())
    mine = next((row for row, (one, _) in unconfirmed_orders.items() if one == pending.get("id")), 0)
    folio = clean_cell(row_dict.get(ID_COLUMN, "")).strip()
    if not folio:
        folio = pending.get("id", "")
        folio = folio if folio and folio not in used_ids else generate_unique_columna_1_id(used_ids)
    pending.update(id=folio, stamp=edit_timestamp(app_now()))

    # Nunca se escribe una columna calculada por la hoja, ni siquiera vacía.
    protected_positions = estatus_formula_positions(headers)
    cells = {position: sheet_cell_value(column, row_dict[column]) for column in NEW_ORDER_ESTATUS_FIELDS
             if column in row_dict and (position := get_header_position(headers, column))
             and position not in protected_positions}
    cells.update({id_position: folio, stamp_position: pending["stamp"]})

    def folio_at(rows: list[list[str]], number: int) -> str:
        return row_cell(rows[number - 1], id_position) if number <= len(rows) else ""

    def send():
        nonlocal values, row_number, beside
        if row_number:  # Tras una espera, el renglón libre pudo ocuparse.
            values = worksheet.get_all_values()
            gone = lost_folios(pending["folios"], values)
            here = any(folio == row_cell(row, id_position) for row in values[2:])
            if warning and (gone or here):
                raise RowChanged(" ".join(filter(None, [
                    f"{folio} ya está en la hoja. Vuelve a pulsar Guardar nuevo pedido sin cambiar los datos para "
                    "terminar su registro: no se repite." if here else "No se guardó el pedido.",
                    warning, gone and f"Los renglones se siguen moviendo: revisa también {gone}."])))
        else:
            pending["folios"] = [row_cell(row, id_position) for row in values[2:]]
        row_number = find_first_available_estatus_row(values, headers, {*held, *range(mine)})
        # Los folios de arriba y de abajo viajan sin tocarse: si vuelve otro, alguien movió renglones.
        beside = {row: folio_at(values, row) for row in (row_number - 1, row_number + 1)
                  if row < row_number or row <= len(values)}
        return send_cells(worksheet, [*header_cells, *(Cell(row, id_position, None) for row in beside),
                                      *(Cell(row_number, position, value) for position, value in cells.items())])

    def send_with_room():
        try:
            return send()
        except gspread.exceptions.APIError as exc:
            if "exceeds grid limits" not in str(exc):
                raise
        # La hoja se quedó sin renglones y Google rechazó toda la escritura.
        worksheet.spreadsheet.batch_update({"requests": [{"appendDimension": {
            "sheetId": worksheet.id, "dimension": "ROWS", "length": NEW_ORDER_EXTRA_ROWS}}]})
        return send()

    def was_saved() -> bool:
        nonlocal row_number, seen
        seen = worksheet.get_all_values()
        found = saved_row(seen)
        row_number = found or row_number
        return bool(found)

    warning, beside, seen = "", {}, []
    for _ in range(3):
        seen = []
        try:
            landed = confirmed_request(send_with_room, was_saved)
        except UnconfirmedWrite:
            unconfirmed_orders[row_number] = (folio, time.monotonic() + UNCONFIRMED_ORDER_SECONDS)
            raise
        if landed is None and seen:  # Se perdió la respuesta: se mira en lo que se releyó.
            shift = row_number - 1 - min(beside)
            landed = lambda row, _: folio_at(seen, row + shift)
        if landed is None or all(landed(row, id_position) == text for row, text in beside.items()):
            break
        above, below = (landed(row, id_position) if row in beside else "" for row in (min(beside), min(beside) + 2))
        if above == beside[min(beside)]:
            below = ""  # Quizá sólo borraron el pedido de abajo: no se revive, se avisa.
        again, warning = give_back_covered_order(
            worksheet, values, row_number, cells, folio=folio, id_position=id_position, above=above, below=below)
        if not again:
            break
    else:
        raise RowChanged(f"Los renglones de la hoja se están moviendo y {folio} no se guardó. Vuelve a intentar.")

    if landed and not seen:
        row_number, moved = drop_apostrophes(
            worksheet, row_number, cells, {position: landed(row_number, position) for position in cells},
            key={id_position: folio}, values=values, first_row=3)
        warning = warning or moved
    apply_estatus_row_styles(worksheet, headers, row_number, row_dict)
    return row_number, folio, warning


@uninterrupted
def save_new_order(row_dict: dict[str, Any], form_version: int) -> str:
    """Crea el pedido con su primer tiempo y deja listo el aviso; devuelve el motivo si no se guardó.

    Si la página se vuelve a cargar a medio guardado (regresó la señal, cambió de
    vista), el mismo formulario ``form_version`` se puede enviar otra vez: espera
    al primero y no crea otro pedido.
    """

    with st.session_state.setdefault("nuevo_pedido_lock", threading.Lock()):
        saved_version, identifier, saved_order = st.session_state.get("nuevo_pedido_saved", (None, "", {}))
        if saved_version == form_version and all(
                saved_order[column] == row_dict[column]
                for column in (APARATO_COLUMN, "NOMBRE DOCTOR", "NOMBRE PACIENTE")):
            if saved_order != row_dict:
                st.session_state["nuevo_pedido_success_message"] = (
                    f"{st.session_state.get('nuevo_pedido_success_message', '')} Quedó con lo que capturaste "
                    f"primero: abre {identifier} y revisa los demás datos.")
            return ""
        return _save_new_order(row_dict, form_version)


def _save_new_order(row_dict: dict[str, Any], form_version: int) -> str:
    # Un alta sin confirmar conserva su folio: al pulsar otra vez con los mismos
    # datos primero se busca en la hoja, en vez de crear un pedido repetido.
    pending = st.session_state.get("nuevo_pedido_pending") or {}
    received = "FECHA DE RECEPCIÓN"
    if pending and pending["order"] == {**row_dict, received: pending["order"][received]}:
        row_dict = pending["order"]  # La recepción es automática y cambia si ya pasó la medianoche.
    else:
        pending = {"order": dict(row_dict)}
    st.session_state["nuevo_pedido_pending"] = pending
    try:
        tiempos_values = read_tiempos_values()
        id_position = canonical_tiempos_headers(tiempos_values[0]).index(ID_COLUMN) + 1
        target_row, identifier, warning = append_estatus_row(
            row_dict, reserved_ids={row_cell(row, id_position) for row in tiempos_values[1:]}, pending=pending)
    except UnconfirmedWrite as exc:
        save_error_text(exc)
        return ("Google no contestó y no se pudo confirmar si el pedido quedó guardado. Vuelve a pulsar "
                "Guardar nuevo pedido sin cambiar los datos: si ya está en la hoja, no se repite.")
    except RowChanged as exc:  # Su texto ya dice si el pedido quedó en la hoja.
        return save_error_text(exc)
    except Exception as exc:
        return f"No se guardó el pedido. {save_error_text(exc)}"
    st.session_state.pop("nuevo_pedido_pending", None)

    log_text = "y también se registró el log inicial en TIEMPOS_APARATOS."
    try:
        if not open_tiempo_rows(tiempos_values, identifier):
            register_status_change(
                identifier=identifier,
                apparatus=row_dict[APARATO_COLUMN],
                previous_status="",
                new_status=row_dict[STATUS_COLUMN],
                change_comment="Registro inicial desde app",
                values=tiempos_values,
            )
    except Exception as exc:
        log_text = ("pero quedó pendiente el log inicial en TIEMPOS_APARATOS. "
                    f"{save_error_text(exc)} No captures otra vez el pedido: su tiempo empezará en la siguiente etapa.")
    clear_sheet_data_cache()
    st.session_state["nuevo_pedido_success_message"] = " ".join(filter(None, (
        f"Pedido {identifier} guardado en ESTATUS APARATOS en la fila {target_row}; {log_text}", warning)))
    st.session_state["nuevo_pedido_saved"] = (form_version, identifier, dict(row_dict))
    st.session_state["nuevo_pedido_form_version"] = st.session_state.get("nuevo_pedido_form_version", 0) + 1
    st.session_state["nuevo_pedido_show_celebration"] = True
    reset_workbench()
    return ""


def columna_1_exists(identifier: str) -> bool:
    """Revisa si ya existe un identificador en Columna 1 de ESTATUS APARATOS."""

    cleaned_identifier = clean_cell(identifier).strip()
    if not cleaned_identifier:
        return False

    values = run_gsheets_request(lambda: get_worksheet(SHEET_ESTATUS).get_all_values())
    if len(values) < 2:
        return False

    id_position = get_header_position(values[1], ID_COLUMN)
    if id_position is None:
        return False

    id_index = id_position - 1
    for row in values[2:]:
        existing_identifier = row[id_index] if id_index < len(row) else ""
        if clean_cell(existing_identifier).strip() == cleaned_identifier:
            return True
    return False


def get_next_log_id(log_ids: list[str]) -> int:
    """Devuelve el siguiente ID_LOG consecutivo."""

    numeric_ids = pd.to_numeric(pd.Series(log_ids, dtype=object), errors="coerce").dropna()
    return reserve_log_id(SHEET_TIEMPOS, 0 if numeric_ids.empty else int(numeric_ids.max()))


def find_tiempo_maximo_horas(apparatus: str, status: str) -> str:
    """Compatibilidad: devuelve horas hábiles desde PROCESS_CONFIG, no desde Excel."""

    return_value = parse_time_limit_to_business_hours(get_time_limit(apparatus, status))
    return "" if return_value is None else f"{return_value:g}"

def close_previous_active_time(
    identifier: str, values: list[list[str]], *, next_status: str = "", comment: str = "", files_url: str = ""
) -> bool:
    """Cierra todos los registros abiertos de un folio en TIEMPOS_APARATOS.

    Con ``next_status`` y ``comment`` el cierre también deja escrito el paso a
    una etapa que no abre otro tiempo; ``files_url``, los archivos de planeación.
    El primero, donde se guarda el pago, se cierra al final: si Google falla a la
    mitad, una copia vieja no queda en su lugar.
    """

    end_dt = app_now()
    rows = open_tiempo_rows(values, identifier)
    for row_number, row in reversed(rows):
        start_dt = parse_start_datetime(row.get("FECHA_INICIO", ""), row.get("HORA_INICIO", ""))
        changes = {
            "FECHA_FIN": end_dt.strftime("%Y-%m-%d"),
            "HORA_FIN": end_dt.strftime("%H:%M:%S"),
            "DURACION_HORAS": calculate_duration_hours(start_dt, end_dt),
        }
        if next_status:
            changes["STATUS_SIGUIENTE"] = next_status
            changes["COMENTARIOS_CAMBIO"] = "\n".join(
                filter(None, (clean_cell(row.get("COMENTARIOS_CAMBIO", "")).strip(), comment)))
        if files_url:
            changes["ARCHIVOS_ESTEFANO_URL"] = files_url
        write_tiempo_row(values, row_number, changes)
    return bool(rows)


def register_status_change(
    *,
    identifier: str,
    apparatus: str,
    previous_status: str,
    new_status: str,
    previous_identifier: str | None = None,
    change_comment: str = "",
    values: list[list[str]] | None = None,
    files_url: str = "",
    payment: dict[str, str] | None = None,
) -> None:
    """Registra el cambio de STATUS y abre un nuevo tiempo activo.

    ``values`` es TIEMPOS_APARATOS recién leída con ``read_tiempos_values``;
    leerla antes de escribir STATUS evita dejar la etapa sin su tiempo.
    ``payment`` es el pago ya capturado en esta misma etapa (ver registered_payment):
    se abre el registro que lo lleva antes de cerrar los que ya lo tenían, para que
    una falla de Google a la mitad no lo deje sólo en uno cerrado.
    """

    new_status = normalize_status_alias(new_status)
    previous_status = normalize_status_alias(previous_status)
    values = read_tiempos_values() if values is None else values
    now = app_now()
    current_user = get_current_user()
    default_comment = (
        f"Cambio de status desde app: {previous_status or 'Sin status'} → {new_status}"
    )
    extra_comment = change_comment.strip()
    combined_comment = (
        f"{default_comment}\nComentario extra: {extra_comment}"
        if extra_comment
        else default_comment
    )
    try:
        is_terminal = normalize_text(new_status) in {normalize_text(status) for status in TERMINAL_STATUSES}
        # La encuesta y CANCELO no abren tiempo, pero sí queda registrado quién y cuándo.
        close = lambda: close_previous_active_time(
            previous_identifier or identifier, values,
            next_status=new_status if is_terminal else "",
            comment=f"{combined_comment}\nRegistró {current_user}, {now:%Y-%m-%d %H:%M:%S}",
            files_url=files_url)
        closed = payment is None and close()
        if is_terminal and closed:
            return

        tiempo_configurado = get_time_limit(apparatus, new_status)
        tiempo_maximo = parse_time_limit_to_business_hours(tiempo_configurado)
        fecha_limite, hora_limite = add_business_time(now, tiempo_configurado)
        # Las hojas existentes pueden tener los mismos encabezados en otro orden.
        headers = canonical_tiempos_headers(values[0])
        id_position = headers.index(ID_COLUMN) + 1
        log_position = headers.index("ID_LOG") + 1 if "ID_LOG" in headers else None
        log_id = get_next_log_id([row_cell(row, log_position) for row in values[1:]])
        row = {
            "ID_LOG": log_id,
            ID_COLUMN: identifier,
            "APARATO": apparatus,
            "FASE_ORDEN": "",
            "STATUS": new_status,
            "STATUS_SIGUIENTE": "",
            "RESPONSABLE": get_process_responsible(new_status),
            "USUARIO": current_user,
            "FECHA_INICIO": now.strftime("%Y-%m-%d"),
            "HORA_INICIO": now.strftime("%H:%M:%S"),
            "FECHA_LIMITE": fecha_limite,
            "HORA_LIMITE": hora_limite,
            "FECHA_FIN": now.strftime("%Y-%m-%d") if is_terminal else "",
            "HORA_FIN": now.strftime("%H:%M:%S") if is_terminal else "",
            "DURACION_HORAS": calculate_duration_hours(now, now) if is_terminal else "",
            "TIEMPO_CONFIGURADO": tiempo_configurado or "",
            "TIEMPO_MAXIMO_HORAS": "" if tiempo_maximo is None else f"{tiempo_maximo:g}",
            "ESTADO_ALERTA": "Sin tiempo configurado" if tiempo_maximo is None else "En tiempo",
            "COMENTARIOS_CAMBIO": combined_comment
            + (f"\nRegistró {current_user}, {now:%Y-%m-%d %H:%M:%S}" if is_terminal else ""),
            "FECHA_REGISTRO_LOG": now.strftime("%Y-%m-%d %H:%M:%S"),
            **get_payment_defaults(new_status),
            **(payment or {}),
            "ARCHIVOS_ESTEFANO_URL": files_url,
        }
        worksheet = get_worksheet(SHEET_TIEMPOS)

        def was_logged() -> bool:
            return any(row_cell(logged, id_position) == clean_cell(identifier).strip()
                       and row_cell(logged, log_position) == str(log_id)
                       for logged in worksheet.get_all_values()[1:])

        # Preserve numeric-looking folios and avoid duplicate timers on a timeout.
        confirmed_request(
            lambda: worksheet.append_row(
                [prepare_sheet_value(row.get(column, "")) for column in headers],
                value_input_option="RAW", insert_data_option="INSERT_ROWS",
            ),
            was_logged, retries=TIEMPOS_RETRIES)
        if payment is not None:
            close()
    finally:
        clear_sheet_data_cache()


def build_tiempos_runtime_df() -> pd.DataFrame:
    """Lee TIEMPOS_APARATOS y agrega columnas visuales calculadas para la app."""

    tiempos_df = read_sheet_df(SHEET_TIEMPOS)
    if tiempos_df.empty:
        return tiempos_df

    for column in TIEMPOS_HEADERS:
        if column not in tiempos_df.columns:
            tiempos_df[column] = ""

    active_mask = tiempos_df["FECHA_FIN"].astype(str).str.strip() == ""
    tiempos_df["REGISTRO_ACTIVO"] = active_mask.map({True: "Sí", False: "No"})

    estatus_df = read_sheet_df(SHEET_ESTATUS)
    estatus_by_id: dict[str, dict[str, Any]] = {}
    if not estatus_df.empty and ID_COLUMN in estatus_df.columns:
        estatus_by_id = {
            clean_cell(row.get(ID_COLUMN, "")).strip(): row.to_dict()
            for _, row in estatus_df.iterrows()
            if clean_cell(row.get(ID_COLUMN, "")).strip()
        }

    def build_alert_state(row: pd.Series) -> str:
        if clean_cell(row.get("FECHA_FIN", "")).strip():
            return "Cerrado"
        special_state = get_special_payment_sla_alert_state(row, estatus_by_id)
        if special_state:
            return special_state
        return calculate_alert_state(
            row.get("FECHA_INICIO", ""),
            row.get("HORA_INICIO", ""),
            row.get("TIEMPO_MAXIMO_HORAS", ""),
        )

    tiempos_df["ESTADO_ALERTA_VISUAL"] = tiempos_df.apply(build_alert_state, axis=1)
    tiempos_df["HORAS_TRANSCURRIDAS"] = tiempos_df.apply(
        lambda row: calculate_duration_hours(
            parse_start_datetime(row.get("FECHA_INICIO", ""), row.get("HORA_INICIO", ""))
        )
        if clean_cell(row.get("FECHA_FIN", "")).strip() == ""
        else clean_cell(row.get("DURACION_HORAS", "")),
        axis=1,
    )
    return tiempos_df


def add_estatus_details(tiempos_df: pd.DataFrame) -> pd.DataFrame:
    """Agrega doctor, paciente, vendedor y servicio desde ESTATUS APARATOS."""

    if tiempos_df.empty or ID_COLUMN not in tiempos_df.columns:
        return tiempos_df

    estatus_df = read_sheet_df(SHEET_ESTATUS)
    detail_columns = [
        ID_COLUMN,
        "NOMBRE DOCTOR",
        "NOMBRE PACIENTE",
        "VENDEDOR",
        "SERVICIO",
        "DETALLE COMENTARIOS",
    ]
    available_columns = [column for column in detail_columns if column in estatus_df.columns]
    if estatus_df.empty or ID_COLUMN not in available_columns:
        return tiempos_df

    details_df = estatus_df[available_columns].copy()
    details_df[ID_COLUMN] = details_df[ID_COLUMN].astype(str).str.strip()
    details_df = details_df.drop_duplicates(subset=[ID_COLUMN], keep="first")

    merged_df = tiempos_df.copy()
    merged_df[ID_COLUMN] = merged_df[ID_COLUMN].astype(str).str.strip()
    return merged_df.merge(details_df, on=ID_COLUMN, how="left")


# ==============================
# 🖥️ COMPONENTES STREAMLIT
# ==============================
def apply_custom_css() -> None:
    """Aplica mejoras visuales globales para la app Streamlit."""

    st.markdown(
        """
        <style>
            .stApp {
                background: linear-gradient(180deg, #f8fbff 0%, #eef5ff 45%, #ffffff 100%);
            }

            h1, h2, h3 {
                color: #123a63;
                font-weight: 800 !important;
                letter-spacing: -0.02em;
            }

            h1 {
                padding-bottom: 0.35rem;
                border-bottom: 3px solid #8ec5ff;
            }

            h2, h3 {
                margin-top: 0.75rem;
            }

            div[data-testid="stCaptionContainer"],
            .stMarkdown p {
                color: #4f6478;
                font-weight: 500;
            }

            label, div[data-testid="stWidgetLabel"] p {
                color: #54708c !important;
                font-weight: 700 !important;
            }

            div[data-testid="stForm"] {
                background: rgba(255, 255, 255, 0.92);
                border: 1px solid #d8e7f7;
                border-radius: 22px;
                box-shadow: 0 16px 40px rgba(18, 58, 99, 0.10);
                padding: 1.35rem 1.5rem 1.55rem;
            }

            div[data-baseweb="select"] > div,
            div[data-baseweb="input"] > div,
            textarea,
            div[data-testid="stDateInput"] input,
            div[data-testid="stNumberInput"] input {
                border-radius: 14px !important;
                border-color: #b7cce1 !important;
                background-color: #ffffff !important;
            }

            div[data-baseweb="select"] > div:hover,
            div[data-baseweb="input"] > div:hover,
            textarea:hover {
                border-color: #4d9de0 !important;
                box-shadow: 0 0 0 2px rgba(77, 157, 224, 0.12);
            }

            div[data-testid="stFormSubmitButton"] button {
                background: linear-gradient(135deg, #0f7cdb 0%, #35c2ff 50%, #4fd1a5 100%);
                border: 0;
                border-radius: 999px;
                color: #ffffff;
                font-weight: 800;
                padding: 0.65rem 1.25rem;
                box-shadow: 0 10px 22px rgba(15, 124, 219, 0.28);
                transition: transform 120ms ease, box-shadow 120ms ease;
            }

            div[data-testid="stFormSubmitButton"] button:hover {
                transform: translateY(-1px);
                box-shadow: 0 14px 28px rgba(15, 124, 219, 0.34);
            }

            div[data-testid="stTabs"] button p {
                color: #123a63;
                font-weight: 700;
            }
        </style>
        """,
        unsafe_allow_html=True,
    )


def apply_estatus_filters(df: pd.DataFrame) -> pd.DataFrame:
    """Renderiza filtros y devuelve la tabla filtrada."""

    filtered_df = df.copy()
    col_aparato, col_status, col_vendedor, col_pago, col_search = st.columns(
        [1, 1, 1, 1, 1.4]
    )

    def options_for(column: str) -> list[str]:
        if column not in df.columns:
            return ["Todos"]
        values = sorted(
            {
                clean_display_value(clean_cell(value).strip())
                for value in df[column]
                if clean_cell(value).strip()
            }
        )
        return ["Todos", *[display_selectbox_value(column, value) for value in values]]

    with col_aparato:
        aparato_filter = clean_display_value(
            st.selectbox(display_field_label("APARATO"), options_for("APARATO"))
        )
    with col_status:
        status_filter = clean_display_value(
            st.selectbox(display_field_label(STATUS_COLUMN), options_for(STATUS_COLUMN))
        )
    with col_vendedor:
        vendedor_filter = clean_display_value(
            st.selectbox(display_field_label("VENDEDOR"), options_for("VENDEDOR"))
        )
    with col_pago:
        pago_filter = clean_display_value(
            st.selectbox(display_field_label("PAGO"), options_for("PAGO"))
        )
    with col_search:
        search_text = st.text_input("🔎 Buscar", placeholder="Columna 1, doctor o paciente")

    for column, selected in {
        "APARATO": aparato_filter,
        STATUS_COLUMN: status_filter,
        "VENDEDOR": vendedor_filter,
        "PAGO": pago_filter,
    }.items():
        if selected != "Todos" and column in filtered_df.columns:
            filtered_df = filtered_df[
                filtered_df[column].apply(
                    lambda value: clean_display_value(clean_cell(value).strip())
                )
                == selected
            ]

    if search_text:
        search_norm = normalize_text(search_text)
        search_columns = [
            column
            for column in [ID_COLUMN, "NOMBRE DOCTOR", "NOMBRE PACIENTE"]
            if column in filtered_df.columns
        ]
        if search_columns:
            mask = filtered_df[search_columns].apply(
                lambda row: search_norm in normalize_text(" ".join(row.astype(str))), axis=1
            )
            filtered_df = filtered_df[mask]

    return filtered_df


def render_edit_field(
    column: str,
    value: Any,
    key: str,
    *,
    apparatus: str = "",
    current_status: str = "",
) -> Any:
    """Renderiza un input seguro según la columna real de ESTATUS APARATOS."""

    text_value = clean_cell(value)
    canonical_column = canonical_column_name(column)
    if canonical_column == STATUS_COLUMN:
        text_value = normalize_status_alias(text_value)

    if canonical_column == ID_COLUMN:
        st.text_input(
            display_field_label(column), value=text_value, key=key, disabled=True
        )
        return text_value

    if canonical_column in ESTATUS_FORMULA_COLUMNS:
        st.text_input(
            display_field_label(column), value=text_value, key=key, disabled=True,
            help=FORMULA_DELIVERY_HELP,
        )
        return text_value

    if canonical_column in SELECTBOX_OPTIONS_BY_COLUMN:
        fixed_options = SELECTBOX_OPTIONS_BY_COLUMN[canonical_column]
        if canonical_column == APARATO_COLUMN:
            options = build_display_selectbox_options(
                canonical_column, fixed_options, text_value
            )
            current_display_value = display_selectbox_value(canonical_column, text_value)
            index = options.index(current_display_value) if current_display_value in options else 0
            st.selectbox(
                display_field_label(column), options, index=index, key=key, disabled=True
            )
            return text_value
        if canonical_column == STATUS_COLUMN:
            fixed_options = get_allowed_next_statuses(
                apparatus, normalize_status_alias(current_status or text_value)
            )
        options = build_display_selectbox_options(
            canonical_column, fixed_options, text_value
        )
        current_display_value = display_selectbox_value(canonical_column, text_value)
        index = options.index(current_display_value) if current_display_value in options else 0
        selected_value = st.selectbox(
            display_field_label(column), options, index=index, key=key
        )
        selected_clean_value = clean_display_value(selected_value)
        return normalize_status_alias(selected_clean_value) if canonical_column == STATUS_COLUMN else selected_clean_value

    if canonical_column in DATE_COLUMNS:
        parsed_date = parse_simple_date(text_value)
        if parsed_date is None and not text_value.strip():
            selected_date = st.date_input(
                display_field_label(column), value=None, key=key
            )
            return format_sheet_date(selected_date) if selected_date else ""

        initial_date = parsed_date or app_today()
        selected_date = st.date_input(
            display_field_label(column), value=initial_date, key=key
        )
        if parsed_date is None and text_value.strip():
            st.caption(
                "Valor anterior no reconocido; se conserva si no eliges otra fecha: "
                f"{text_value}"
            )
            return (
                format_sheet_date(selected_date)
                if selected_date != initial_date
                else text_value
            )
        return format_sheet_date(selected_date)

    if canonical_column in DATETIME_TEXT_COLUMNS:
        parsed_datetime = parse_spanish_datetime(text_value)
        initial_datetime = parsed_datetime or datetime.combine(
            app_today(), app_now().time()
        ).replace(second=0, microsecond=0)
        date_col, time_col = st.columns([1, 1])
        with date_col:
            selected_date = st.date_input(
                display_field_label(column),
                value=(
                    initial_datetime.date()
                    if parsed_datetime or text_value.strip()
                    else None
                ),
                key=f"{key}_date",
            )
        with time_col:
            selected_time = st.time_input(
                "🕒 Hora", value=initial_datetime.time(), key=f"{key}_time"
            )
        if selected_date is None and not text_value.strip():
            return ""

        selected_datetime = datetime.combine(selected_date, selected_time).replace(
            second=0, microsecond=0
        )
        if parsed_datetime is None and text_value.strip():
            st.caption(
                "Valor anterior no reconocido; se conserva si no eliges otra fecha/hora: "
                f"{text_value}"
            )
            return (
                format_sheet_datetime(selected_datetime)
                if selected_datetime != initial_datetime
                else text_value
            )
        return format_sheet_datetime(selected_datetime)

    if canonical_column in TEXT_AREA_COLUMNS:
        return st.text_area(
            display_field_label(column), value=text_value, key=key, height=100
        )

    if canonical_column == "DÍAS DE ENTREGA" and is_numeric_value(text_value):
        numeric_value = float(text_value.replace(",", "."))
        if numeric_value.is_integer():
            return st.number_input(
                display_field_label(column), value=int(numeric_value), step=1, key=key
            )
        return st.number_input(
            display_field_label(column), value=numeric_value, step=0.5, key=key
        )

    return st.text_input(display_field_label(column), value=text_value, key=key)


def render_optional_date_input(label: str, key: str) -> str:
    """Permite guardar una fecha opcional sin establecer defaults no deseados."""

    enabled = st.checkbox(f"Agregar {display_field_label(label)}", key=f"{key}_enabled")
    if not enabled:
        return ""
    return st.date_input(
        display_field_label(label), value=app_today(), key=key
    ).isoformat()


def scroll_to_feedback_anchor(scroll_key: str, anchor_id: str) -> None:
    """Mueve la vista al bloque de mensajes persistentes después de guardar."""

    st.markdown(f'<div id="{anchor_id}"></div>', unsafe_allow_html=True)
    if not st.session_state.pop(scroll_key, False):
        return

    components.html(
        f"""
        <script>
        setTimeout(() => {{
            const anchor = window.parent.document.getElementById({anchor_id!r});
            if (anchor) {{
                anchor.scrollIntoView({{ behavior: 'smooth', block: 'start' }});
            }}
        }}, 250);
        </script>
        """,
        height=0,
    )


def render_success_feedback(
    message_key: str, celebrate_key: str, clear_button_key: str
) -> None:
    """Muestra éxito persistente con toast, globos y botón para limpiar."""

    message = st.session_state.get(message_key)
    if not message:
        return

    if st.session_state.pop(celebrate_key, False):
        st.toast(message, icon="✅")
        st.balloons()

    st.success(message)
    if st.button("✅ Aceptar y limpiar mensaje", key=clear_button_key):
        st.session_state.pop(message_key, None)
        rerun_active_tab()


def render_warning_feedback(message_key: str, clear_button_key: str) -> None:
    """Muestra una advertencia persistente hasta que el usuario la limpie."""

    message = st.session_state.get(message_key)
    if not message:
        return

    st.warning(message)
    if st.button("⚠️ Aceptar y limpiar advertencia", key=clear_button_key):
        st.session_state.pop(message_key, None)
        rerun_active_tab()


def render_nuevo_pedido_tab(*, blocked: bool = False) -> None:
    """Alta de un pedido. ``blocked`` apaga Guardar sin quitar el formulario ni lo ya escrito en él."""
    if "nuevo" not in USER_VISIBLE_TABS.get(get_current_user(), []):
        st.error("Tu usuario no tiene permiso para agregar pedidos.")
        return
    st.subheader("Datos del pedido")
    render_success_feedback(
        "nuevo_pedido_success_message",
        "nuevo_pedido_show_celebration",
        "clear_nuevo_pedido_success",
    )

    form_version = st.session_state.get("nuevo_pedido_form_version", 0)
    form_key = f"form_nuevo_pedido_{form_version}"

    with st.form(form_key):
        fecha_recepcion = app_today()
        st.caption(
            f"Recepción automática: {fecha_recepcion:%d/%m/%Y} · "
            "Consulta la entrega estimada en Seguimiento."
        )

        first_row_cols = st.columns(3)
        second_row_cols = st.columns(3)

        with first_row_cols[0]:
            aparato = st.selectbox(
                display_field_label("APARATO", required=True),
                build_display_selectbox_options("APARATO", APARATO_OPTIONS, ""),
                key=f"nuevo_pedido_aparato_{form_version}",
            )
        with first_row_cols[1]:
            nombre_doctor = st.text_input(
                display_field_label("NOMBRE DOCTOR"),
                key=f"nuevo_pedido_doctor_{form_version}",
            )
        with first_row_cols[2]:
            nombre_paciente = st.text_input(
                display_field_label("NOMBRE PACIENTE"),
                key=f"nuevo_pedido_paciente_{form_version}",
            )

        with second_row_cols[0]:
            vendedor = st.selectbox(
                display_field_label("VENDEDOR"),
                build_display_selectbox_options("VENDEDOR", VENDEDOR_OPTIONS, ""),
                key=f"nuevo_pedido_vendedor_{form_version}",
            )
        with second_row_cols[1]:
            servicio = st.selectbox(
                display_field_label("SERVICIO"),
                build_display_selectbox_options("SERVICIO", SERVICIO_OPTIONS, ""),
                key=f"nuevo_pedido_servicio_{form_version}",
            )
        with second_row_cols[2]:
            archivos_recibidos = st.selectbox(
                display_field_label("ARCHIVOS RECIBIDOS"),
                build_display_selectbox_options(
                    "ARCHIVOS RECIBIDOS", ARCHIVOS_RECIBIDOS_OPTIONS, ""
                ),
                key=f"nuevo_pedido_archivos_{form_version}",
            )

        detalle_comentarios = st.text_area(
            display_field_label("DETALLE COMENTARIOS"),
            height=100,
            key=f"nuevo_pedido_comentarios_{form_version}",
        )

        submitted = st.form_submit_button("💾 Guardar nuevo pedido", disabled=blocked)
        if blocked:
            st.info("Guarda o descarta los cambios de las tablas antes de crear el pedido; "
                    "lo que ya escribiste aquí se conserva.")

    if not submitted:
        return
    # Sin aparato no hay flujo: el pedido quedaría sin etapa ni registro de tiempos.
    if not clean_display_value(aparato):
        st.error("Elige el APARATO: con él se asigna la etapa inicial y empieza a contar su tiempo.")
        return

    clean_aparato = clean_display_value(aparato)
    clean_vendedor = dropdown_fields.canonical_vendor(vendedor)
    clean_servicio = clean_display_value(servicio)
    clean_archivos_recibidos = clean_display_value(archivos_recibidos)

    default_flow = get_process_flow(clean_aparato)
    default_status = default_flow[0][0] if default_flow else ""

    row_dict = {
        "APARATO": clean_aparato,
        STATUS_COLUMN: default_status,
        "NOMBRE DOCTOR": nombre_doctor,
        "NOMBRE PACIENTE": nombre_paciente,
        "DETALLE COMENTARIOS": detalle_comentarios,
        "VENDEDOR": clean_vendedor,
        "SERVICIO": clean_servicio,
        "ARCHIVOS RECIBIDOS": clean_archivos_recibidos,
        "FECHA DE RECEPCIÓN": format_sheet_date(fecha_recepcion),
    }

    if error := save_new_order(row_dict, form_version):
        st.error(error)
        return
    rerun_active_tab()


def render_estatus_tab(current_user: str = "Admin") -> None:
    st.subheader("📋 Seguimiento de pedidos")
    scroll_to_feedback_anchor("estatus_scroll_to_feedback", "estatus-feedback-anchor")
    render_success_feedback(
        "estatus_success_message",
        "estatus_show_success_toast",
        "clear_estatus_success_message",
    )
    render_warning_feedback(
        "estatus_warning_message", "clear_estatus_warning_message"
    )
    estatus_df = read_sheet_df(SHEET_ESTATUS)

    if estatus_df.empty:
        st.info("La hoja ESTATUS APARATOS no tiene registros para mostrar.")
        return
    if ID_COLUMN not in estatus_df.columns:
        st.error(f"No se encontró la columna obligatoria '{ID_COLUMN}' en ESTATUS APARATOS.")
        return

    filtered_df = apply_estatus_filters(estatus_df)
    st.caption(f"Registros encontrados: {len(filtered_df)}")
    st.dataframe(
        filtered_df,
        use_container_width=True,
        hide_index=True,
        column_config=build_dataframe_column_config(filtered_df),
    )

    selectable_ids = [
        clean_cell(value).strip()
        for value in filtered_df[ID_COLUMN].tolist()
        if clean_cell(value).strip()
    ]
    if not selectable_ids:
        st.warning("No hay registros con Columna 1 para seleccionar en el resultado filtrado.")
        return

    selection_labels = {}
    for _, option_row in filtered_df.iterrows():
        option_id = clean_cell(option_row.get(ID_COLUMN, "")).strip()
        if not option_id or option_id in selection_labels:
            continue
        label_parts = [build_order_type_label(option_row)]
        status = display_selectbox_value(
            STATUS_COLUMN, clean_cell(option_row.get(STATUS_COLUMN, "")).strip()
        )
        doctor = clean_cell(option_row.get("NOMBRE DOCTOR", "")).strip()
        vendedor = display_selectbox_value(
            "VENDEDOR", clean_cell(option_row.get("VENDEDOR", "")).strip()
        )
        if status:
            label_parts.append(f"🚦 {status}")
        if doctor:
            label_parts.append(f"👩‍⚕️ {doctor}")
        if vendedor:
            label_parts.append(f"🤝 {vendedor}")
        selection_labels[option_id] = " | ".join(label_parts)

    selected_id = st.selectbox(
        "🦷 Selecciona un registro por APARATO, SERVICIO, STATUS, doctor o vendedor",
        selectable_ids,
        format_func=lambda option: selection_labels.get(option, option),
    )
    selected_rows = estatus_df[estatus_df[ID_COLUMN].astype(str).str.strip() == selected_id]
    if selected_rows.empty:
        st.warning("No se pudo encontrar el registro seleccionado.")
        return

    row = selected_rows.iloc[0]
    st.markdown("### 📝 Editar registro seleccionado")
    st.caption("Se actualizarán únicamente las columnas modificadas.")

    with st.form(f"edit_estatus_{selected_id}"):
        edited_values: dict[str, str] = {}
        columns = list(estatus_df.columns)
        for start in range(0, len(columns), 2):
            left, right = st.columns(2)
            for container, column in zip((left, right), columns[start : start + 2]):
                with container:
                    edited_values[column] = render_edit_field(
                        column,
                        row.get(column, ""),
                        key=f"field_{selected_id}_{column}",
                        apparatus=clean_display_value(
                            clean_cell(get_row_value_by_column(row, "APARATO", ""))
                        ),
                        current_status=clean_display_value(
                            clean_cell(get_row_value_by_column(row, STATUS_COLUMN, ""))
                        ),
                    )

        submitted = st.form_submit_button("💾 Guardar cambios")

    if submitted:
        changes = {
            column: clean_display_value(clean_cell(value))
            for column, value in edited_values.items()
            if canonical_column_name(column) != ID_COLUMN
            and not values_equivalent_for_column(column, row.get(column, ""), value)
        }
        if not changes:
            st.info("No se detectaron cambios para guardar.")
            return

        canonical_changes = build_canonical_changes(changes)
        previous_status = normalize_status_alias(
            clean_cell(get_row_value_by_column(row, STATUS_COLUMN, ""))
        )
        new_status = normalize_status_alias(
            clean_cell(canonical_changes.get(STATUS_COLUMN, previous_status))
        )
        apparatus = clean_display_value(
            clean_cell(
                canonical_changes.get(
                    "APARATO", get_row_value_by_column(row, "APARATO", "")
                )
            )
        )

        if STATUS_COLUMN in canonical_changes and previous_status != new_status:
            is_valid, validation_message = validate_status_change(
                identifier=selected_id,
                apparatus=apparatus,
                previous_status=previous_status,
                new_status=new_status,
                current_user=current_user,
            )
            if not is_valid:
                st.error(validation_message)
                return
            if current_user == "Lesly" and not is_case_marked_for_printing(row):
                st.error(
                    f"Primero debes marcar el pedido como impresión llenando "
                    f"{display_field_label(ESTATUS_PRINT_DATE_COLUMN)}."
                )
                return

        update_result = update_row_by_columna_1(selected_id, changes)
        if update_result["success"]:
            if STATUS_COLUMN in canonical_changes and previous_status != new_status:
                register_status_change(
                    identifier=clean_cell(changes.get(ID_COLUMN, selected_id)).strip(),
                    apparatus=apparatus,
                    previous_status=previous_status,
                    new_status=new_status,
                    previous_identifier=selected_id,
                )
            clear_sheet_data_cache()
            saved_columns = ", ".join(
                display_field_label(column) for column in update_result["updated_columns"]
            )
            st.session_state["estatus_success_message"] = (
                f"Registro actualizado correctamente. Columnas guardadas: {saved_columns}."
            )
            st.session_state["estatus_show_success_toast"] = True
            st.session_state["estatus_scroll_to_feedback"] = True
            if update_result["skipped_columns"]:
                skipped_columns = ", ".join(
                    display_field_label(column) for column in update_result["skipped_columns"]
                )
                st.session_state["estatus_warning_message"] = (
                    "No se guardaron estas columnas porque no encontré su encabezado "
                    f"en Google Sheets: {skipped_columns}."
                )
            else:
                st.session_state.pop("estatus_warning_message", None)
            rerun_active_tab()
        else:
            skipped_columns = ", ".join(
                display_field_label(column) for column in update_result["skipped_columns"]
            )
            detail = f" Columnas sin guardar: {skipped_columns}." if skipped_columns else ""
            reason = f" Motivo: {update_result['error']}" if update_result["error"] else ""
            st.error(
                "No se pudo actualizar el registro. Revisa que Columna 1 sea única "
                f"y exista en la hoja.{detail}{reason}"
            )


def render_tiempos_tab(current_user: str = "Admin") -> None:
    st.subheader("⏱️ Tiempos y Alertas")
    tiempos_df = filter_tiempos_for_user(build_tiempos_runtime_df(), current_user)

    if tiempos_df.empty:
        st.info("TIEMPOS_APARATOS aún no tiene registros de cambios de status.")
        return

    active_mask = tiempos_df["FECHA_FIN"].astype(str).str.strip() == ""
    ordered_df = pd.concat([tiempos_df[active_mask], tiempos_df[~active_mask]], ignore_index=True)
    hidden_columns = ["FASE_ORDEN", "STATUS_SIGUIENTE", "RESPONSABLE", "ESTADO_ALERTA"]
    display_df = ordered_df.drop(columns=[column for column in hidden_columns if column in ordered_df.columns])
    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True,
        column_config={
            **build_dataframe_column_config(display_df),
            "ESTADO_ALERTA_VISUAL": st.column_config.Column(
                display_field_label("ESTADO_ALERTA_VISUAL")
            ),
            "HORAS_TRANSCURRIDAS": st.column_config.Column(
                display_field_label("HORAS_TRANSCURRIDAS")
            ),
        },
    )

    render_alert_order_updater(tiempos_df, current_user)


def get_alert_context_fields(
    estatus_row: pd.Series, apparatus: str, current_status: str, new_status: str
) -> list[str]:
    """Sugiere campos extra para atender una alerta según aparato/status.

    Los campos se guardan en ESTATUS APARATOS solo si la columna existe en la hoja;
    el comentario operativo del cambio se guarda en TIEMPOS_APARATOS.COMENTARIOS_CAMBIO.
    """

    available_by_canonical = {
        canonical_column_name(column): column for column in estatus_row.index
    }
    status_norm = normalize_text(new_status or current_status)
    # FECHA PARA ENTREGA no se sugiere: la calcula la hoja (ESTATUS_FORMULA_COLUMNS).
    suggestions = [
        "DETALLE COMENTARIOS",
        "VENDEDOR",
        "SERVICIO",
        "PAGO",
    ]

    if "PAGO" in status_norm:
        suggestions.extend(["FECHA PAGO PLANEACION", "FECHA PAGO CONFECCION"])
    if any(keyword in status_norm for keyword in ["STL", "ARCHIVO", "ESCANEO"]):
        suggestions.append("ARCHIVOS RECIBIDOS")
    if any(
        keyword in status_norm
        for keyword in ["GUIA", "ENVIO", "ENVIADO", "EMPAQUETADO"]
    ):
        suggestions.extend(["FECHA ENVÍO", "FECHA/HORA ENVÍO STEFANO"])
    if any(keyword in status_norm for keyword in ["SINTERIZADO", "PLATINA"]):
        suggestions.append("FECHA IMPRESIÓN")
    if any(
        normalize_text(component) in {"DISTALIZADOR", "TIGER", "LEONE"}
        for component in apparatus_components(apparatus)
    ):
        suggestions.append("DETALLES & COMENTARIOS FINALES")

    fields: list[str] = []
    for canonical_column in suggestions:
        sheet_column = available_by_canonical.get(canonical_column)
        if sheet_column and sheet_column not in fields:
            fields.append(sheet_column)
    return fields

def render_alert_order_updater(tiempos_df: pd.DataFrame, current_user: str = "Admin") -> None:
    """Permite abrir un pedido en alerta y avanzar su siguiente status."""

    alert_states = {"Próximo a vencer", "Atrasado"}
    alert_df = tiempos_df[
        (tiempos_df["REGISTRO_ACTIVO"] == "Sí")
        & (
            tiempos_df["ESTADO_ALERTA_VISUAL"]
            .astype(str)
            .str.startswith(tuple(alert_states))
        )
    ].copy()
    if alert_df.empty:
        st.success("No hay pedidos activos próximos a vencer o atrasados.")
        return

    alert_df = add_estatus_details(alert_df)
    st.markdown("#### 🚨 Atender pedidos en alerta")
    st.caption("Solo se muestran registros activos con alerta para cambiar su STATUS desde aquí.")

    option_ids = [clean_cell(value).strip() for value in alert_df[ID_COLUMN].tolist() if clean_cell(value).strip()]
    option_ids = list(dict.fromkeys(option_ids))
    labels = {}
    for _, row in alert_df.iterrows():
        identifier = clean_cell(row.get(ID_COLUMN, "")).strip()
        if not identifier or identifier in labels:
            continue
        labels[identifier] = (
            f"{build_order_type_label(row)} | "
            f"🚦 {clean_cell(row.get('STATUS', ''))} | 🚨 {clean_cell(row.get('ESTADO_ALERTA_VISUAL', ''))} | "
            f"⌛ {clean_cell(row.get('HORAS_TRANSCURRIDAS', ''))} h | "
            f"👩‍⚕️ {clean_cell(row.get('NOMBRE DOCTOR', ''))}"
        )

    selected_id = st.selectbox(
        "Selecciona un pedido en alerta",
        option_ids,
        format_func=lambda option: labels.get(option, option),
        key="alert_order_selector",
    )
    selected_row = alert_df[alert_df[ID_COLUMN].astype(str).str.strip() == selected_id].iloc[0]
    apparatus = clean_cell(selected_row.get("APARATO", "")).strip()
    current_status = normalize_status_alias(clean_cell(selected_row.get("STATUS", "")).strip())
    allowed_statuses = get_allowed_next_statuses(apparatus, current_status, current_user)

    info_cols = st.columns(4)
    info_cols[0].metric("Pedido", selected_id)
    info_cols[1].metric("Aparato", apparatus or "-")
    info_cols[2].metric("Estado alerta", clean_cell(selected_row.get("ESTADO_ALERTA_VISUAL", "")) or "-")
    info_cols[3].metric("Horas", clean_cell(selected_row.get("HORAS_TRANSCURRIDAS", "")) or "-")
    st.caption(
        " | ".join(
            part for part in [
                f"Doctor: {clean_cell(selected_row.get('NOMBRE DOCTOR', ''))}",
                f"Paciente: {clean_cell(selected_row.get('NOMBRE PACIENTE', ''))}",
                f"Servicio: {clean_cell(selected_row.get('SERVICIO', ''))}",
            ] if part.split(': ', 1)[1]
        )
    )

    estatus_df = read_sheet_df(SHEET_ESTATUS)
    estatus_matches = (
        estatus_df[estatus_df[ID_COLUMN].astype(str).str.strip() == selected_id]
        if not estatus_df.empty and ID_COLUMN in estatus_df.columns
        else pd.DataFrame()
    )
    estatus_row = (
        estatus_matches.iloc[0]
        if not estatus_matches.empty
        else pd.Series(dtype=object)
    )

    with st.form(f"alert_update_{selected_id}"):
        new_status = st.selectbox(
            "Siguiente estado / actualización",
            allowed_statuses,
            format_func=lambda option: display_selectbox_value(STATUS_COLUMN, option),
            key=f"alert_status_{selected_id}",
        )
        st.caption(
            "Campos sugeridos para completar la atención de la alerta. "
            "Solo se guardan si existe esa columna en ESTATUS APARATOS."
        )
        extra_values: dict[str, Any] = {}
        context_fields = get_alert_context_fields(
            estatus_row, apparatus, current_status, new_status
        )
        if context_fields:
            for start in range(0, len(context_fields), 2):
                left, right = st.columns(2)
                for container, column in zip(
                    (left, right), context_fields[start : start + 2]
                ):
                    with container:
                        extra_values[column] = render_edit_field(
                            column,
                            estatus_row.get(column, "") if not estatus_row.empty else "",
                            key=f"alert_extra_{selected_id}_{column}",
                            apparatus=apparatus,
                            current_status=current_status,
                        )
        else:
            st.info(
                "No encontré columnas extra disponibles en ESTATUS APARATOS "
                "para este pedido."
            )

        comment = st.text_area(
            "Comentario adicional del cambio",
            key=f"alert_comment_{selected_id}",
            help=(
                "Se suma en TIEMPOS_APARATOS, columna COMENTARIOS_CAMBIO, "
                "después del texto automático del cambio de STATUS. También se muestra "
                "en la tabla de esta pestaña para auditoría."
            ),
        )

        submitted = st.form_submit_button("💾 Actualizar pedido en alerta")

    if submitted:
        if new_status == current_status:
            st.info("Selecciona un status diferente para actualizar el pedido.")
            return
        changes: dict[str, Any] = {STATUS_COLUMN: new_status}
        for column, value in extra_values.items():
            previous_value = estatus_row.get(column, "") if not estatus_row.empty else ""
            if not values_equivalent_for_column(column, previous_value, value):
                changes[column] = clean_display_value(clean_cell(value))
        is_valid, validation_message = validate_status_change(
            identifier=selected_id,
            apparatus=apparatus,
            previous_status=current_status,
            new_status=new_status,
            current_user=current_user,
        )
        if not is_valid:
            st.error(validation_message)
            return
        result = update_row_by_columna_1(selected_id, changes)
        if not result["success"]:
            st.error(result["error"] or "No se pudo actualizar el pedido.")
            return
        register_status_change(
            identifier=selected_id,
            apparatus=apparatus,
            previous_status=current_status,
            new_status=new_status,
            change_comment=comment,
        )
        clear_sheet_data_cache()
        st.success(f"Pedido {selected_id} actualizado a {new_status}.")
        rerun_active_tab()


def render_global_alert_dashboard(current_user: str) -> None:
    """Muestra métricas y avisos de tiempos permitidos para el usuario."""

    tiempos_df = filter_tiempos_for_user(build_tiempos_runtime_df(), current_user)
    if tiempos_df.empty:
        st.info("⏱️ Aún no hay registros de tiempos para resumir.")
        return

    active_df = tiempos_df[tiempos_df["REGISTRO_ACTIVO"] == "Sí"].copy()
    alert_pick_df = active_df[
        active_df["ESTADO_ALERTA_VISUAL"]
        .astype(str)
        .str.startswith(("Próximo a vencer", "Atrasado"))
    ].copy()
    if not alert_pick_df.empty:
        alert_pick_df = add_estatus_details(alert_pick_df)
        alert_ids = list(
            dict.fromkeys(
                clean_cell(value).strip()
                for value in alert_pick_df[ID_COLUMN].tolist()
                if clean_cell(value).strip()
            )
        )
        alert_labels = {}
        owner_by_id = {}
        for _, alert_row in alert_pick_df.iterrows():
            identifier = clean_cell(alert_row.get(ID_COLUMN, "")).strip()
            if not identifier or identifier in alert_labels:
                continue
            owner = get_status_tab_owner(clean_cell(alert_row.get(STATUS_COLUMN, "")))
            owner_by_id[identifier] = owner
            alert_labels[identifier] = (
                f"{build_order_type_label(alert_row)} | 👤 {owner or 'General'} | "
                f"🚦 {clean_cell(alert_row.get(STATUS_COLUMN, ''))} | "
                f"🚨 {clean_cell(alert_row.get('ESTADO_ALERTA_VISUAL', ''))} | "
                f"👩‍⚕️ {clean_cell(alert_row.get('NOMBRE DOCTOR', ''))}"
            )
        selected_alert_id = st.selectbox(
            "🚨 Abrir alerta en su pestaña",
            alert_ids,
            format_func=lambda option: alert_labels.get(option, option),
            key="global_alert_selector",
        )
        if st.button("📌 Ir al pedido seleccionado", key="go_to_selected_alert"):
            owner = owner_by_id.get(selected_alert_id, "")
            tab_key = normalize_text(owner).lower()
            if tab_key and tab_key in USER_VISIBLE_TABS.get(current_user, []):
                st.session_state["active_app_tab"] = tab_key
                selector_key = get_case_selector_key_for_user(owner)
                if selector_key:
                    st.session_state[selector_key] = selected_alert_id
                rerun_active_tab()
            else:
                st.warning("Esta alerta no pertenece a una pestaña visible para tu usuario.")

    alert_state_series = (
        active_df["ESTADO_ALERTA_VISUAL"].astype(str)
        if not active_df.empty
        else pd.Series(dtype=str)
    )
    st.markdown("### 📊 Resumen general de tiempos")
    summary_cols = st.columns(4)
    for container, label in zip(
        summary_cols,
        ["En tiempo", "Próximo a vencer", "Atrasado", "Sin tiempo configurado"],
    ):
        container.metric(label, int(alert_state_series.str.startswith(label).sum()))

    delayed_df = active_df[
        active_df["ESTADO_ALERTA_VISUAL"].astype(str).str.startswith("Atrasado")
    ].copy()
    if delayed_df.empty:
        st.success("✅ No hay pedidos atrasados activos en este momento.")
        return

    delayed_df = add_estatus_details(delayed_df)
    delayed_df["HORAS_NUM"] = pd.to_numeric(delayed_df["HORAS_TRANSCURRIDAS"], errors="coerce")
    delayed_df = delayed_df.sort_values("HORAS_NUM", ascending=False).head(5)
    st.warning(f"🚨 Hay {len(delayed_df)} pedido(s) atrasado(s) activos.")
    notice_rows = []
    for _, row in delayed_df.iterrows():
        notice_rows.append(
            {
                "PEDIDO": clean_cell(row.get(ID_COLUMN, "")),
                "APARATO": clean_cell(row.get("APARATO", "")),
                "PROCESO": clean_cell(row.get("STATUS", "")),
                "DOCTOR": clean_cell(row.get("NOMBRE DOCTOR", "")),
                "HORAS_TRANSCURRIDAS": clean_cell(row.get("HORAS_TRANSCURRIDAS", "")),
                "LÍMITE": clean_cell(row.get("TIEMPO_CONFIGURADO", "")),
            }
        )
    st.dataframe(
        pd.DataFrame(notice_rows),
        use_container_width=True,
        hide_index=True,
        column_config=build_dataframe_column_config(pd.DataFrame(notice_rows)),
    )


def render_procesos_tab() -> None:
    st.subheader("⚙️ Procesos por Aparato")
    rows = []
    for apparatus in APARATO_OPTIONS:
        for order, (status, time_limit) in enumerate(get_process_flow(apparatus), start=1):
            rows.append(
                {
                    "APARATO": apparatus,
                    "FASE_ORDEN": order,
                    "STATUS": status,
                    "TIEMPO_CONFIGURADO": time_limit or "",
                    "RESPONSABLE": get_process_responsible(status),
                    "TIEMPO_MAXIMO_HORAS": ""
                    if parse_time_limit_to_business_hours(time_limit) is None
                    else f"{parse_time_limit_to_business_hours(time_limit):g}",
                }
            )
    procesos_df = pd.DataFrame(rows)
    st.caption(
        "Se toman de PROCESOS POR APARATO cuando el aparato está ahí (se relee "
        "cada hora o al Actualizar datos); si no, se usa lo programado en el código."
    )
    st.dataframe(
        procesos_df,
        use_container_width=True,
        hide_index=True,
        column_config=build_dataframe_column_config(procesos_df),
    )




def filter_estatus_by_status(statuses: list[str]) -> pd.DataFrame:
    """Filtra ESTATUS APARATOS por una lista canónica de STATUS."""

    estatus_df = read_sheet_df(SHEET_ESTATUS)
    if estatus_df.empty or STATUS_COLUMN not in estatus_df.columns:
        return pd.DataFrame()
    status_norms = {normalize_text(status) for status in statuses}
    return estatus_df[
        estatus_df[STATUS_COLUMN].apply(lambda value: normalize_text(normalize_status_alias(value)) in status_norms)
    ].copy()



def filter_payment_control_cases(estatus_df: pd.DataFrame) -> pd.DataFrame:
    """Lista solo pagos activos creados por el flujo nuevo de la app.

    No usa la columna comercial PAGO como criterio para evitar mezclar
    registros históricos pagados/sin comprobante con pagos nuevos que sí
    requieren validación desde TIEMPOS_APARATOS.
    """

    if estatus_df.empty or ID_COLUMN not in estatus_df.columns:
        return pd.DataFrame()

    tiempos_df = read_sheet_df(SHEET_TIEMPOS)
    required_columns = {ID_COLUMN, "FECHA_FIN", "PAGO_REQUERIDO", "PUEDE_AVANZAR"}
    if tiempos_df.empty or not required_columns.issubset(tiempos_df.columns):
        return pd.DataFrame()

    active_payment_rows = tiempos_df[
        (tiempos_df[ID_COLUMN].apply(lambda value: bool(clean_cell(value).strip())))
        & (tiempos_df["FECHA_FIN"].apply(lambda value: not clean_cell(value).strip()))
        & (tiempos_df["PAGO_REQUERIDO"].apply(lambda value: clean_cell(value).strip() == "Sí"))
        & (tiempos_df["PUEDE_AVANZAR"].apply(lambda value: clean_cell(value).strip() != "Sí"))
    ].copy()
    if active_payment_rows.empty:
        return pd.DataFrame()

    payment_lookup = {
        clean_cell(row.get(ID_COLUMN, "")).strip(): row
        for _, row in active_payment_rows.iterrows()
        if clean_cell(row.get(ID_COLUMN, "")).strip()
    }
    active_payment_ids = set(payment_lookup)
    cases_df = estatus_df[
        estatus_df[ID_COLUMN].apply(lambda value: clean_cell(value).strip() in active_payment_ids)
    ].copy()
    if cases_df.empty:
        return cases_df

    cases_df.insert(
        min(len(cases_df.columns), 2),
        "PAGO A VALIDAR",
        cases_df.apply(
            lambda row: clean_cell(
                payment_lookup.get(
                    clean_cell(row.get(ID_COLUMN, "")).strip(), {}
                ).get("TIPO_PAGO_REQUERIDO", "")
            ).strip()
            or describe_payment_to_validate(row),
            axis=1,
        ),
    )
    return cases_df


def describe_payment_to_validate(row: pd.Series) -> str:
    """Indica si el pago pendiente corresponde a planeación o confección."""

    status = normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, ""))
    if status == "PAGO PLANEACIÓN":
        return "Planeación"
    if status == "PAGO CONFECCIÓN":
        return "Confección"
    apparatus = clean_cell(get_row_value_by_column(row, APARATO_COLUMN, "")).strip()
    service = clean_cell(get_row_value_by_column(row, "SERVICIO", "")).strip()
    context = f"{apparatus} / {service}".strip(" /")
    return f"Por definir según aparato{f' ({context})' if context else ''}"

def apply_single_row_selection_to_selectbox(
    event: Any, df: pd.DataFrame, id_column: str, selectbox_key: str
) -> None:
    """Lleva a su selectbox la fila que se acaba de marcar en una tabla.

    La marca es un número de renglón que el navegador reenvía en cada corrida:
    sólo cuenta cuando cambia, para no deshacer lo elegido en el selectbox.
    """

    selected_rows = getattr(getattr(event, "selection", None), "rows", [])
    selected_position = selected_rows[0] if selected_rows else None
    marked_key = f"{selectbox_key}_marked_row"
    if selected_position == st.session_state.get(marked_key):
        return
    st.session_state[marked_key] = selected_position
    if selected_position is None or selected_position >= len(df.index):
        return
    raw_selected_id = df.iloc[selected_position].get(id_column, "")
    selected_id = clean_cell(raw_selected_id).strip()
    if selected_id:
        st.session_state[selectbox_key] = raw_selected_id


def get_estatus_row_by_identifier(identifier: str) -> pd.Series | None:
    """Busca un pedido por Columna 1 en ESTATUS APARATOS."""

    identifier = clean_cell(identifier).strip()
    if not identifier:
        return None
    estatus_df = read_sheet_df(SHEET_ESTATUS)
    if estatus_df.empty or ID_COLUMN not in estatus_df.columns:
        return None
    matches = estatus_df[estatus_df[ID_COLUMN].astype(str).str.strip() == identifier]
    if matches.empty:
        return None
    return matches.iloc[0]


def append_recent_selected_case(cases_df: pd.DataFrame, key: str) -> tuple[pd.DataFrame, bool]:
    """Conserva visible el último pedido seleccionado si sigue en un STATUS operativo."""

    selected_id = clean_cell(st.session_state.get(key, "")).strip()
    if not selected_id or ID_COLUMN not in cases_df.columns:
        return cases_df, False
    current_ids = {clean_cell(value).strip() for value in cases_df[ID_COLUMN].tolist()}
    if selected_id in current_ids:
        return cases_df, False
    selected_row = get_estatus_row_by_identifier(selected_id)
    if selected_row is None:
        return cases_df, False
    selected_status = normalize_status_alias(get_row_value_by_column(selected_row, STATUS_COLUMN, ""))
    if selected_status in TERMINAL_STATUSES:
        st.session_state.pop(key, None)
        return cases_df, False
    return pd.concat([pd.DataFrame([selected_row]), cases_df], ignore_index=True), True


def add_status_change_note(note: str) -> None:
    """Aviso flotante que Seguimiento muestra al volver a dibujarse después de guardar."""

    st.session_state["status_change_notes"] = [*st.session_state.get("status_change_notes", []), note]


def set_status_change_feedback(
    identifier: str, previous_status: str, new_status: str, note: str = ""
) -> None:
    """Guarda confirmación persistente para que sobreviva al rerun de Streamlit.

    ``note`` confirma lo que la app registró sola (envío/entrega de Stefano);
    Seguimiento también la muestra en un aviso flotante (status_change_notes).
    """

    st.session_state["status_change_success_message"] = (
        f"✅ Pedido {identifier} actualizado: {previous_status or 'Sin STATUS'} → {new_status}."
        + (f" {note}." if note else "")
    )
    if note:
        add_status_change_note(f"{identifier}: {note}")


def stefano_stage_change_note(
    apparatus: str, new_status: str, recorded: dict[str, Any], *, sent_problem: str = "",
) -> str:
    """Confirma el envío/entrega de Stefano registrados al cambiar de etapa.

    ``recorded`` son las columnas de Stefano escritas en ese cambio. El regreso
    se calcula con el tiempo de la nueva etapa; sin tiempo se omite. Con
    ``sent_problem`` (ver stefano_sent_problem) la tabla no contará desde ese
    envío sino desde el cambio de etapa (ahora), y la nota lo dice.
    """

    parts = []
    returned = parse_spanish_datetime(recorded.get(STEFANO_RETURNED_COLUMN, ""))
    if returned:
        parts.append(f"Entrega de Stefano registrada: {format_short_datetime(returned)}")
    sent = parse_spanish_datetime(recorded.get(STEFANO_SENT_COLUMN, ""))
    if sent:
        back = add_business_time_dt(app_now() if sent_problem else sent,
                                    get_time_limit(apparatus, new_status))
        parts.append(f"Envío a Stefano registrado: {format_short_datetime(sent)}"
                     + (f", pero {sent_problem}: el regreso se cuenta desde el cambio de etapa"
                        if sent_problem else "")
                     + (f" · regresa {format_short_datetime(back)}" if back else ""))
    return ". ".join(parts)


def render_status_change_feedback() -> None:
    """Muestra el último cambio de STATUS confirmado hasta que el usuario lo cierre."""

    # El mensaje ya incluye lo registrado para Stefano; no se repite en Seguimiento.
    st.session_state.pop("status_change_notes", None)
    message = st.session_state.get("status_change_success_message")
    if not message:
        return
    st.success(message)
    # Con on_click no se corta la corrida antes del selector: el pedido elegido se conserva.
    st.button("Entendido, ocultar confirmación", key="clear_status_change_success_message",
              on_click=lambda: st.session_state.pop("status_change_success_message", None))


def render_case_selector(cases_df: pd.DataFrame, key: str) -> tuple[str, pd.Series | None]:
    """Muestra tabla seleccionable y selector común para pestañas por usuario."""

    pending_selection = clean_cell(st.session_state.pop(f"{key}_pending_selection", "")).strip()
    if pending_selection:
        st.session_state[key] = pending_selection

    previous_id = clean_cell(st.session_state.get(key, "")).strip()
    cases_df, kept_recent_case = append_recent_selected_case(cases_df, key)
    if cases_df.empty:
        st.info("No hay casos para esta pestaña.")
        return "", None
    st.caption(f"Registros encontrados: {len(cases_df)}")
    if kept_recent_case:
        st.info(
            "Mantengo seleccionado el último pedido actualizado aunque ya haya cambiado de STATUS "
            "y no pertenezca al filtro principal de esta pestaña."
        )
    table_event = st.dataframe(
        cases_df,
        use_container_width=True,
        hide_index=True,
        column_config=build_dataframe_column_config(cases_df),
        on_select="rerun",
        selection_mode="single-row",
        key=forms_notices.table_widget_key(f"{key}_table", cases_df[ID_COLUMN]),
    )
    apply_single_row_selection_to_selectbox(table_event, cases_df, ID_COLUMN, key)
    ids = [clean_cell(value).strip() for value in cases_df[ID_COLUMN].tolist() if clean_cell(value).strip()]
    ids = list(dict.fromkeys(ids))
    if not ids:
        st.warning("No hay registros con Columna 1 para seleccionar.")
        return "", None
    if st.session_state.get(key) not in ids:
        st.session_state[key] = ids[0]
        if previous_id:
            st.warning(f"El pedido {previous_id} ya no está en esta lista: alguien lo movió. "
                       "Ahora está seleccionado otro; revisa cuál es antes de cambiarlo.")
    labels = {}
    for _, row in cases_df.iterrows():
        identifier = clean_cell(row.get(ID_COLUMN, "")).strip()
        if identifier and identifier not in labels:
            labels[identifier] = (
                f"{build_order_type_label(row)} | "
                f"🚦 {display_selectbox_value(STATUS_COLUMN, clean_cell(row.get(STATUS_COLUMN, '')).strip())} | "
                f"👩‍⚕️ {clean_cell(row.get('NOMBRE DOCTOR', '')).strip()} | "
                f"🙂 {clean_cell(row.get('NOMBRE PACIENTE', '')).strip()}"
            )
    selected_id = st.selectbox(
        "Selecciona por APARATO y SERVICIO",
        ids,
        format_func=lambda option: labels.get(option, option),
        key=key,
    )
    selected_row = cases_df[cases_df[ID_COLUMN].astype(str).str.strip() == selected_id].iloc[0]
    return selected_id, selected_row




def get_status_datetime_autofill_changes(
    row: pd.Series,
    previous_status: str,
    new_status: str,
    current_user: str,
) -> dict[str, str]:
    """Autollena fechas clave al cambiar STATUS según las reglas de cada columna.

    Para cualquier usuario: entrar a una etapa de Stefano (EN PLANEACIÓN,
    SOLICITUD DE CAMBIOS o EN DISEÑO) desde otra etapa registra el envío a
    Stefano, y salir de ella registra su entrega. Entre dos etapas de Stefano se
    registran ambas (regresó y se volvió a enviar). Pausar o cancelar no es una
    entrega de Stefano. Lo que el usuario captura en el mismo guardado prevalece
    (ver advance_case_status).
    """

    now_value = format_sheet_datetime(app_now())
    changes: dict[str, str] = {}

    # Estas fechas deben reflejar el último evento real del flujo (cada ronda),
    # por eso se actualizan aunque ya tuvieran un valor previo.
    if normalize_text(normalize_status_alias(previous_status)) != normalize_text(
            normalize_status_alias(new_status)):
        not_returned = {normalize_text(PAUSED_STATUS), normalize_text("CANCELO")}
        if (stage_role(previous_status) == "planner"
                and normalize_text(normalize_status_alias(new_status)) not in not_returned):
            changes[STEFANO_RETURNED_COLUMN] = now_value
        if stage_role(new_status) == "planner":
            changes[STEFANO_SENT_COLUMN] = now_value

    if new_status == "PRODUCTO ENVIADO":
        changes["FECHA ENVÍO"] = format_sheet_date(app_today())

    return changes


def chosen_stefano_sent_problem(identifier: str, previous_status: str, sent_value: Any) -> str:
    """stefano_sent_problem para el envío elegido en el mismo cambio de etapa.

    Al salir de otra etapa de Stefano su ronda cierra con este mismo cambio. Si
    no, se lee TIEMPOS después de register_status_change (queda en caché para la
    tabla que se vuelve a dibujar); si falla, se confirma lo escrito.
    """

    now = app_now()
    if stage_role(previous_status) == "planner":
        last_end = now
    else:
        try:
            logs = canonical_workbench_df(read_sheet_df(SHEET_TIEMPOS))
            if ID_COLUMN in logs:
                # Folios viejos están en TIEMPOS sin el cero inicial ("12791").
                logs[ID_COLUMN] = logs[ID_COLUMN].map(apparatus_log_identifier_resolver())
            last_end = latest_stefano_closes(logs).get(identifier)
        except Exception:
            last_end = None
    return stefano_sent_problem(parse_spanish_datetime(sent_value), now=now, last_stefano_end=last_end)


@uninterrupted
@one_stage_at_a_time
def advance_case_status(
    *,
    identifier: str,
    row: pd.Series,
    new_status: str,
    current_user: str,
    comment: str = "",
    extra_changes: dict[str, Any] | None = None,
    expected_values: dict[str, Any] | None = None,
    from_sent_archive: bool = False,
    manual_stage: bool = False,
    outcome: dict[str, Any] | None = None,
    styles: dict[str, Any] | None = None,
    files_url: str = "",
) -> bool:
    """Actualiza STATUS en ESTATUS y registra cierre/apertura en TIEMPOS.

    Si no se guarda muestra el motivo en pantalla; quien guarda varios pedidos
    pasa ``outcome`` y lo recibe ahí (``error``, ``service_error`` si es una
    falla de Google, ``quota`` si además no se escribió nada y basta esperar,
    ``rejected`` y ``warning``) para decirlo junto con los demás. ``styles`` junta los colores
    de un lote (ver update_row_by_columna_1).
    """

    def not_saved(message: str, *, service_error: bool = False, quota: bool = False, rejected: str = "") -> bool:
        if outcome is None:
            st.error(message)
        else:
            outcome.update(error=message, service_error=service_error, quota=quota, rejected=rejected)
        return False

    extra_changes = dict(extra_changes or {})
    current_apparatus = canonical_apparatus_value(
        get_row_value_by_column(row, APARATO_COLUMN, "")
    )
    apparatus = canonical_apparatus_value(
        extra_changes.get(APARATO_COLUMN, current_apparatus)
    )
    if APARATO_COLUMN in extra_changes:
        extra_changes[APARATO_COLUMN] = apparatus
    previous_status = normalize_status_alias(clean_cell(get_row_value_by_column(row, STATUS_COLUMN, "")))
    new_status = normalize_status_alias(new_status)
    is_valid, validation_message = validate_status_change(
        identifier=identifier,
        apparatus=apparatus,
        previous_status=previous_status,
        new_status=new_status,
        current_user=current_user,
        from_sent_archive=from_sent_archive,
        manual_stage=manual_stage,
    )
    if not is_valid:
        return not_saved(validation_message)
    if transition_requires_print_mark(
        current_user, previous_status, new_status, row
    ):
        return not_saved(
            f"Primero debes marcar el pedido como impresión llenando "
            f"{display_field_label(ESTATUS_PRINT_DATE_COLUMN)}."
        )
    autofill = get_status_datetime_autofill_changes(
        row=row,
        previous_status=previous_status,
        new_status=new_status,
        current_user=current_user,
    )
    # Lo que el usuario captura en el mismo guardado prevalece sobre el
    # autollenado de la etapa.
    estatus_changes = {**autofill, **extra_changes, STATUS_COLUMN: new_status}
    # Del envío a Stefano elegido se toma el día y la hora del guardado.
    if STEFANO_SENT_COLUMN in extra_changes:
        selected = parse_spanish_datetime(extra_changes[STEFANO_SENT_COLUMN])
        estatus_changes[STEFANO_SENT_COLUMN] = (
            format_sheet_datetime(datetime.combine(selected.date(), app_now().time()))
            if selected else extra_changes[STEFANO_SENT_COLUMN]
        )
    if expected_values is None:
        # La pantalla puede tener horas abierta: sólo avanza desde la etapa que se ve.
        expected_values = {STATUS_COLUMN: get_row_value_by_column(row, STATUS_COLUMN, "")}
    try:
        # Antes de tocar STATUS: si TIEMPOS_APARATOS no se puede leer, no queda nada a medias.
        tiempos_values = read_tiempos_values()
    except Exception as exc:
        return not_saved(f"No se guardó nada. {save_error_text(exc)}", service_error=True,
                         quota=is_google_sheets_rate_limit_error(exc))
    result = update_row_by_columna_1(identifier, estatus_changes, expected_values=expected_values, styles=styles)
    if not result["success"]:
        return not_saved(result["error"] or "No se pudo actualizar STATUS.",
                         service_error=result.get("service_error", False), quota=result.get("quota", False),
                         rejected=result.get("rejected", ""))
    not_found = [column for column in result.get("skipped_columns", []) if column in extra_changes]
    warning = " ".join(filter(None, (result.get("warning"), not_found and (
        f"No se guardó {', '.join(not_found)}: no encontré esa columna en la hoja; lo demás sí quedó."))))
    if warning:
        if outcome is None:
            add_status_change_note(warning)
        else:
            outcome["warning"] = warning
    skipped_datetime_columns = [
        column
        for column in [
            "FECHA/HORA ENVÍO STEFANO",
            "FECHA/HORA ENTREGA STEFANO",
            "FECHA ENVÍO",
        ]
        if column in result.get("skipped_columns", [])
    ]
    if skipped_datetime_columns:
        st.warning(
            "El STATUS se actualizó, pero no encontré estas columnas de fecha para autollenar: "
            + ", ".join(skipped_datetime_columns)
        )
    try:
        register_status_change(
            identifier=identifier,
            apparatus=apparatus,
            previous_status=previous_status,
            new_status=new_status,
            change_comment=comment,
            values=tiempos_values,
            files_url=files_url,
        )
    except Exception as exc:
        reset_workbench()
        return not_saved(
            f"El pedido {identifier} sí quedó en {new_status}, pero faltó su registro de tiempo. "
            f"{save_error_text(exc)} No captures otra vez la etapa: el tiempo vuelve a contarse en la siguiente.",
            service_error=not isinstance(exc, RowChanged))
    # Un envío elegido en el mismo guardado se confirma con la regla de la tabla.
    sent_problem = ""
    if STEFANO_SENT_COLUMN in extra_changes and STEFANO_SENT_COLUMN in autofill:
        sent_problem = chosen_stefano_sent_problem(
            identifier, previous_status, estatus_changes[STEFANO_SENT_COLUMN])
    reset_workbench()
    # Se confirma lo que quedó escrito para Stefano (autollenado o capturado).
    skipped = set(result.get("skipped_columns", []))
    note = stefano_stage_change_note(apparatus, new_status, {
        column: estatus_changes[column] for column in (STEFANO_RETURNED_COLUMN, STEFANO_SENT_COLUMN)
        if column in autofill and column not in skipped}, sent_problem=sent_problem)
    set_status_change_feedback(identifier, previous_status, new_status, note)
    st.success(st.session_state["status_change_success_message"])
    return True


@uninterrupted
@one_stage_at_a_time
def initialize_stage_timer(*, identifier: str, row: pd.Series, current_user: str) -> str:
    """Abre el tiempo de la etapa actual sin cambiar STATUS; devuelve por qué no se pudo, o "".

    Cierra lo que haya abierto. La ficha pudo quedarse abierta: se releen el
    pedido y sus tiempos, y si otra persona (u otro clic) ya lo inició no se
    abre otro.
    """

    if not can_edit_orders(current_user):
        return "Tu usuario no tiene permiso para iniciar el conteo de un pedido."
    status = row[STATUS_COLUMN]
    read_sheet_df.clear(SHEET_ESTATUS)
    try:
        orders = canonical_workbench_df(read_sheet_df(SHEET_ESTATUS))
        values = read_tiempos_values()
    except Exception as exc:
        return f"No se inició el conteo. {save_error_text(exc)}"
    current = orders[orders[ID_COLUMN] == identifier] if ID_COLUMN in orders else orders.iloc[0:0]
    if len(current) != 1:
        return (f"{identifier} ya no aparece una sola vez en {SHEET_ESTATUS}. "
                "Pulsa Actualizar datos y revisa el pedido.")
    current = current.iloc[0]
    if normalize_text(current.get(STATUS_COLUMN, "")) != normalize_text(status):
        return (f"{identifier} ya no está en {status}: ahora está en {current.get(STATUS_COLUMN, '') or 'blanco'}. "
                "Pulsa Actualizar datos y revisa el pedido antes de iniciar el conteo.")
    opened = [log for _, log in open_tiempo_rows(values, identifier)]
    this_stage = [log for log in opened
                  if normalize_text(normalize_status_alias(log.get(STATUS_COLUMN, ""))) == normalize_text(status)]
    start = parse_start_datetime(opened[0].get("FECHA_INICIO", ""), opened[0].get("HORA_INICIO", "")) if opened else None
    if len(opened) == len(this_stage) == 1 and start:
        # Un segundo clic que esperó al primero repite su aviso.
        noted, note = st.session_state.get("stage_timer_note", ("", ""))
        if noted != identifier:
            note = f"El conteo de esta etapa ya estaba en marcha desde {format_short_datetime(start)}; no se abrió otro."
            add_status_change_note(f"{identifier}: {note}")  # Sin «Guardado»: no se escribió nada.
    else:
        note = "Medición iniciada en la etapa actual."
        try:
            register_status_change(
                identifier=identifier, apparatus=current.get(APARATO_COLUMN, ""), previous_status=status,
                new_status=status, values=values,
                change_comment="Medición iniciada o reparada manualmente sin cambiar el STATUS.",
                payment=registered_payment(this_stage) if status in PAYMENT_STATUSES else None)
        except Exception as exc:
            reset_workbench()
            return f"No se terminó de iniciar el conteo de {identifier}. {save_error_text(exc)}"
        st.session_state["workbench_feedback"] = ([f"{identifier}: {note}"], [])
    reset_workbench()
    st.session_state["stage_timer_note"] = (identifier, note)
    return ""


def get_aws_secret_value(key: str, default: Any = "") -> Any:
    """Lee credenciales AWS desde st.secrets, soportando claves raíz o sección [aws]."""

    if key in st.secrets:
        return st.secrets.get(key, default)
    aws_config = st.secrets.get("aws", {}) if hasattr(st, "secrets") else {}
    if hasattr(aws_config, "get"):
        return aws_config.get(key, default)
    return default


def upload_was_lost(key: str, uploaded: Any) -> bool:
    """Avisa y devuelve True si en pantalla sigue un archivo que el servidor ya no tiene.

    Pasa al reconectarse después de un reinicio: el nombre se ve, pero el
    selector devuelve menos archivos de los elegidos.
    """

    held = st.session_state.get(key)
    lost = len(held) > len(uploaded or []) if isinstance(held, list) else bool(held) and uploaded is None
    if lost:
        st.error("No se guardó nada. El archivo se perdió al reconectarse la página; "
                 "quítalo y vuelve a elegirlo.")
    return lost


def upload_order_files(folder: str, identifier: str, uploaded_files: list[Any]) -> list[str]:
    """Sube archivos del pedido a S3 y devuelve URLs públicas configuradas o S3 keys."""

    store = case_invoices.get_store()
    safe_identifier = clean_cell(identifier).strip().replace("/", "_") or "sin_identificador"
    timestamp = app_now().strftime("%Y%m%d_%H%M%S")
    public_urls_setting = get_aws_secret_value("s3_public_urls", False)
    use_public_urls = str(public_urls_setting).strip().lower() in {"1", "true", "yes", "sí", "si"}
    base_url = (f"https://{store.bucket}.s3.{get_aws_secret_value('aws_region')}.amazonaws.com/"
                if use_public_urls else "")
    uploaded_locations: list[str] = []
    for number, uploaded_file in enumerate(uploaded_files, start=1):
        original_name = PurePosixPath(uploaded_file.name).name
        # El número separa dos archivos con el mismo nombre elegidos a la vez.
        key = f"{folder}/{safe_identifier}/{timestamp}_{number}_{original_name}"
        store.client.put_object(
            Bucket=store.bucket,
            Key=key,
            Body=uploaded_file.getvalue(),
            ContentType=getattr(uploaded_file, "type", None) or "application/octet-stream",
        )
        uploaded_locations.append(f"{base_url}{quote(key)}" if base_url else key)
    return uploaded_locations


def order_file_url(location: str) -> str:
    """Enlace para abrir un archivo guardado por la app, o "" si no lo es.

    Con el bucket privado se guarda la clave de S3: el enlace se firma al
    mostrarse y dura 30 minutos, como el de las facturas.
    """

    location = clean_cell(location).strip()
    if location.startswith(("https://", "http://")):
        return location
    if not location.startswith(("estefano/", "pagos/")):
        return ""
    try:
        store = case_invoices.get_store()
        return store.client.generate_presigned_url("get_object", Params={
            "Bucket": store.bucket, "Key": location,
            "ResponseContentDisposition": f"inline; filename*=UTF-8''{quote(PurePosixPath(location).name)}",
        }, ExpiresIn=1800)
    except Exception as exc:
        logging.getLogger("laboratorio").warning("Sin enlace para un archivo (%s)", type(exc).__name__)
        return ""


def upload_error_text(exc: Exception) -> str:
    """Por qué no se subió un archivo; ni la pantalla ni el registro llevan la respuesta de AWS."""

    logging.getLogger("laboratorio").warning("Subida de archivo fallida (%s)", type(exc).__name__)
    if isinstance(exc, case_invoices.StorageConfigurationError):
        return "Falta configurar el almacenamiento de archivos; avisa a quien da soporte."
    return (f"El almacenamiento de archivos no aceptó la subida ({type(exc).__name__}). Vuelve a intentar "
            "en un momento; si se repite, avisa a quien da soporte.")


def upload_if_unchanged(
    folder: str, identifier: str, files: list[Any], expected_values: dict[str, Any]
) -> tuple[str, str]:
    """Sube archivos si el pedido sigue como se ve en pantalla: (dónde quedaron, por qué no se subieron).

    Se relee antes de subir: un guardado rechazado dejaría archivos sueltos. Al
    escribir se comprueba otra vez, porque la subida puede tardar.
    """

    read_sheet_df.clear(SHEET_ESTATUS)
    try:
        current = get_estatus_row_by_identifier(identifier)
    except Exception as exc:
        return "", f"No se guardó nada. {save_error_text(exc)}"
    if current is None:
        return "", f"No encontré el registro con {ID_COLUMN} {identifier}."
    for column, expected in expected_values.items():
        if not values_equivalent_for_column(column, expected, get_row_value_by_column(current, column, "")):
            return "", (f"Otro usuario cambió {column}. Pulsa Actualizar datos, revisa el pedido "
                        "y vuelve a capturarlo.")
    try:
        return "\n".join(upload_order_files(folder, identifier, files)), ""
    except Exception as exc:
        return "", f"No se guardó nada. {upload_error_text(exc)}"


@uninterrupted
def advance_from_panel(identifier: str, **change: Any) -> str:
    """Cambia la etapa y deja el aviso para Seguimiento; devuelve por qué no se guardó, o ""."""

    outcome: dict[str, Any] = {}
    if not advance_case_status(identifier=identifier, outcome=outcome, **change):
        return outcome.get("error") or "No se pudo cambiar la etapa."
    warning = outcome.get("warning")
    st.session_state["workbench_feedback"] = ([identifier], [f"{identifier}: {warning}"] if warning else [])
    return ""


@uninterrupted
def save_planning_change(
    identifier: str, row: pd.Series, *, new_status: str, comment: str, uploaded_files: list[Any],
    file_url: str, current_user: str,
) -> str:
    """Sube los archivos de planeación y avanza el pedido; devuelve por qué no se guardó, o ""."""

    files_value = file_url.strip()
    if uploaded_files:
        files_value, problem = upload_if_unchanged(
            "estefano", identifier, uploaded_files,
            {STATUS_COLUMN: get_row_value_by_column(row, STATUS_COLUMN, "")})
        if problem:
            return problem
    if files_value:
        comment = f"{comment}\nArchivos de planeación: {files_value}".strip()
    problem = advance_from_panel(identifier, row=row, new_status=new_status, current_user=current_user,
                                 comment=comment, files_url=files_value)
    if problem and uploaded_files:
        problem += " Si la ficha no muestra «Abrir archivo del pedido» con estos archivos, vuelve a subirlos."
    return problem


def saved_payment_choices(row: pd.Series, active_payment: dict[str, Any]) -> tuple[str, bool]:
    """Comprobante y autorización del anticipo ya guardados, que son los que el panel enseña puestos.

    Lo autorizado en un registro de otra etapa no autoriza el pago de ésta.
    """

    paid = clean_display_value(clean_cell(get_row_value_by_column(row, "PAGO", "")).strip()).upper()
    same_stage = (normalize_status_alias(active_payment.get(STATUS_COLUMN, ""))
                  == normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, "")))
    return (clean_cell(active_payment.get("PAGO_COMPROBANTE", "")).strip(),
            paid == "ANTICIPO" and same_stage and clean_cell(active_payment.get("PUEDE_AVANZAR", "")).strip() == "Sí")


@uninterrupted
@one_stage_at_a_time
def save_payment(
    *, identifier: str, row: pd.Series, payment_status: str, authorized_advance: bool, receipt_value: str,
    receipt_file: Any, tiempos_values: list[list[str]], read_at: int, current_user: str,
) -> str:
    """Guarda el pago en el pedido y después en su registro de tiempo.

    Devuelve por qué no se guardó, o "" si ya quedó en el pedido. En ese orden
    un pago que alguien cambió se rechaza antes de autorizar el avance. Si es el
    pago ya registrado (sólo se agregó el comprobante) conserva la fecha y quién
    lo validó. ``read_at`` es ``stage_saves`` al leer ``tiempos_values``: sólo se
    relee si otro guardado de este pedido (un pago, «Iniciar conteo») terminó después.
    """

    registered = next((log for _, log in open_tiempo_rows(tiempos_values, identifier)), {})
    if stage_saves(identifier) != read_at:
        shown = saved_payment_choices(row, registered)
        try:
            tiempos_values = read_tiempos_values()
        except Exception as exc:
            return f"No se guardó nada. {save_error_text(exc)}"
        registered = next((log for _, log in open_tiempo_rows(tiempos_values, identifier)), {})
        same_stage = (normalize_status_alias(registered.get(STATUS_COLUMN, ""))
                      == normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, "")))
        # Si ya cambió de etapa, el guardado del pedido lo rechaza y lo dice.
        if same_stage and saved_payment_choices(row, registered) != shown:
            return PAYMENT_CHANGED
    expected = {column: get_row_value_by_column(row, column, "") for column in (STATUS_COLUMN, "PAGO")}
    current_status = normalize_status_alias(expected[STATUS_COLUMN])
    tiempo_changes = build_payment_authorization_changes(
        payment_status=payment_status, receipt_value=receipt_value, current_user=current_user,
        authorized_advance=authorized_advance)
    estatus_changes = build_payment_estatus_changes(
        current_status=current_status, payment_status=payment_status,
        can_advance=tiempo_changes["PUEDE_AVANZAR"] == "Sí", today=app_today())
    fill_only: tuple[str, ...] = ()
    if (clean_display_value(clean_cell(expected["PAGO"]).strip()).upper() == payment_status
            and normalize_status_alias(registered.get(STATUS_COLUMN, "")) == current_status
            and all(clean_cell(registered.get(column, "")).strip() == tiempo_changes[column]
                    for column in ("PAGO_ESTADO", "PUEDE_AVANZAR"))):
        tiempo_changes = {column: value for column, value in tiempo_changes.items()
                          if column not in ("PAGO_FECHA", "PAGO_VALIDADO_POR")
                          or not clean_cell(registered.get(column, "")).strip()}
        # Su fecha sólo se llena si en la hoja sigue vacía; en esta pantalla puede faltar la que puso otra persona.
        fill_only = tuple(column for column in estatus_changes if column != "PAGO")
    if receipt_file is not None:
        receipt_value, problem = upload_if_unchanged("pagos", identifier, [receipt_file], expected)
        if problem:
            return problem
        tiempo_changes["PAGO_COMPROBANTE"] = receipt_value
    result = update_row_by_columna_1(
        identifier, estatus_changes, expected_values=expected, fill_only=fill_only,
        # El comprobante va en su registro de tiempo, pero también es una edición del pedido.
        edited=tiempo_changes["PAGO_COMPROBANTE"] != clean_cell(registered.get("PAGO_COMPROBANTE", "")).strip())
    if not result["success"]:
        return result["error"] or "No se pudo guardar el pago."
    problems = [f"{identifier}: {result['warning']}"] if result.get("warning") else []
    try:
        reason = ("" if update_active_tiempo_row(identifier, tiempo_changes, values=tiempos_values)
                  else "No encontré su registro activo.")
    except Exception as exc:
        reason = save_error_text(exc)
    if reason:
        problems.append(f"{identifier}: el pago ya quedó en el pedido, pero falta en su registro de tiempo. "
                        f"{reason} Vuelve a pulsar Guardar estado del pago.")
    clear_sheet_data_cache()
    reset_workbench()
    st.session_state.pop(f"pago_en_pantalla_{identifier}", None)  # El panel empieza de nuevo con lo guardado.
    st.session_state["workbench_feedback"] = ([] if reason else [identifier], problems)
    return ""


def get_forms_field_icon(column: str) -> str:
    """Devuelve un icono específico para que la ficha de Forms no se vea repetitiva."""

    normalized = normalize_text(column)
    icon_rules = [
        (("MARCA", "FECHA", "HORA", "TEMPORAL"), "🕒"),
        (("DOCTOR", "TRATANTE", "MEDICO"), "🩺"),
        (("WHATSAPP", "TELEFONO", "CONTACTO"), "💬"),
        (("PACIENTE",), "🙂"),
        (("APARATO", "SOLICITAR", "OPCIONES"), "🦷"),
        (("ARCHIVO", "STL", "DICOM", "DRIVE", "ADJUNTAR"), "📎"),
        (("OBSERV", "COMENT", "DETALLE", "INDICACION"), "📝"),
        (("DIRECCION", "ENVIO", "DOMICILIO"), "📍"),
        (("CORREO", "EMAIL", "MAIL"), "✉️"),
    ]
    for keywords, icon in icon_rules:
        if any(keyword in normalized for keyword in keywords):
            return icon
    return "🔹"

def render_estefano_forms_review(can_edit: bool) -> None:
    """Muestra respuestas del Google Form para tomar links de Drive en revisión."""

    st.caption(
        "Primero elige la respuesta; abajo verás una ficha tipo resumen con iconos "
        "distintos por dato, sin líneas azules largas ni texto amontonado."
    )

    forms_config = get_forms_config()
    if not forms_config["sheet_id"]:
        st.info(
            "Configura `[google_forms].sheet_id` en secrets para leer el Excel de respuestas."
        )
        return

    try:
        forms_df = read_forms_responses_df(
            forms_config["sheet_id"],
            forms_config["worksheet"],
        )
    except Exception as exc:
        show_load_error(exc, "las respuestas de Google Forms", source="la hoja de respuestas del formulario")
        return

    review_df = build_forms_review_df(forms_df)
    if review_df.empty:
        st.info("No hay respuestas de Google Forms para mostrar.")
        return
    file_column = get_forms_file_column(review_df)
    display_df = review_df.sort_values("Respuesta #", ascending=False).head(25).reset_index(drop=True)
    display_df = forms_notices.focus_response(
        review_df,
        display_df,
        FORMS_NOTICE_APPARATUS_KEY,
        "forms_response_table_estefano",
        "forms_response_selector_estefano",
    )

    table_event = st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True,
        column_config=(
            {file_column: st.column_config.LinkColumn(file_column)}
            if file_column
            else None
        ),
        on_select="rerun",
        selection_mode="single-row",
        key=forms_notices.table_widget_key("forms_response_table_estefano", display_df["Respuesta #"]),
    )
    apply_single_row_selection_to_selectbox(
        table_event, display_df, "Respuesta #", "forms_response_selector_estefano"
    )

    response_options = display_df["Respuesta #"].tolist()
    if st.session_state.get("forms_response_selector_estefano") not in response_options:
        st.session_state["forms_response_selector_estefano"] = response_options[0]
    new_numbers = forms_notices.new_response_numbers(display_df, FORMS_NOTICE_APPARATUS_KEY)
    if new_numbers:
        # Fuera del selector: si su texto cambia entre reruns, Streamlit pierde la opción elegida.
        st.caption("🆕 Respuestas nuevas que todavía no abres: " + ", ".join(
            f"#{number}" for number in sorted(new_numbers, reverse=True)
        ))
    selected_response = st.selectbox(
        "📌 Selecciona una respuesta para usar su link de Drive" if can_edit else
        "📌 Selecciona una respuesta para consultar",
        options=response_options,
        key="forms_response_selector_estefano",
    )
    forms_notices.remember_selection("forms_response_selector_estefano", selected_response)
    selected_rows = display_df[display_df["Respuesta #"] == selected_response]
    if selected_rows.empty:
        return

    selected_row = selected_rows.iloc[0]
    forms_notices.record_viewed(
        FORMS_NOTICE_APPARATUS_KEY,
        selected_row.get(forms_notices.timestamp_column(display_df.columns), ""),
    )
    selected_link = clean_cell(selected_row.get(file_column, "")).strip() if file_column else ""
    selected_links = get_forms_file_links(selected_link)
    visible_details = []
    for column in display_df.columns:
        if column in {"Respuesta #", file_column}:
            continue
        value = clean_cell(selected_row.get(column, "")).strip()
        if value:
            visible_details.append((column, value))

    st.markdown(
        """
        <style>
        .forms-hero {background:linear-gradient(135deg,#fff7ed 0%,#eff6ff 55%,#f5f3ff 100%);border:1px solid #dbeafe;border-radius:20px;padding:18px 20px;margin:12px 0 18px;box-shadow:0 12px 30px rgba(15,23,42,.07);}
        .forms-hero-title {font-size:1.05rem;font-weight:800;color:#17324d;margin-bottom:4px;}
        .forms-hero-subtitle {color:#60758a;font-size:.92rem;}
        .forms-pill {display:inline-block;border-radius:999px;padding:7px 12px;margin:4px 7px 8px 0;font-weight:800;}
        .forms-pill-id {background:#e0f2fe;color:#075985;}
        .forms-pill-link {background:#dcfce7;color:#166534;}
        .forms-pill-missing {background:#fee2e2;color:#991b1b;}
        .forms-detail {background:linear-gradient(180deg,#ffffff 0%,#fbfdff 100%);border:1px solid #e6edf5;border-left:5px solid #38bdf8;border-radius:14px;padding:12px 14px;margin:7px 0;box-shadow:0 4px 12px rgba(15,23,42,.045);}
        .forms-label {color:#475569;font-size:0.78rem;font-weight:850;text-transform:uppercase;letter-spacing:.03em;}
        .forms-value {color:#0f172a;font-size:1rem;margin-top:5px;word-break:break-word;line-height:1.35;}
        </style>
        """,
        unsafe_allow_html=True,
    )
    link_pill_class = "forms-pill-link" if selected_links else "forms-pill-missing"
    link_pill_text = (
        f"✅ {len(selected_links)} archivo{'s' if len(selected_links) != 1 else ''} listo"
        f"{'s' if len(selected_links) != 1 else ''}"
        if selected_links
        else "⚠️ Sin link detectado"
    )
    st.markdown(
        f"<div class='forms-hero'>"
        f"<div class='forms-hero-title'>📌 Resumen rápido de la respuesta seleccionada</div>"
        f"<div style='margin-top:10px;'>"
        f"<span class='forms-pill forms-pill-id'>🧾 Respuesta #{html.escape(str(selected_response))}</span>"
        f"<span class='forms-pill {link_pill_class}'>{link_pill_text}</span>"
        f"</div></div>",
        unsafe_allow_html=True,
    )
    if visible_details:
        cols = st.columns(2)
        for idx, (column, value) in enumerate(visible_details):
            icon = get_forms_field_icon(column)
            safe_column = html.escape(str(column))
            safe_value = html.escape(str(value))
            with cols[idx % 2]:
                st.markdown(
                    f"<div class='forms-detail'><div class='forms-label'>{icon} {safe_column}</div>"
                    f"<div class='forms-value'>{safe_value}</div></div>",
                    unsafe_allow_html=True,
                )
    else:
        st.info("La respuesta seleccionada no tiene detalles adicionales visibles.")

    if selected_links:
        st.markdown("**🔗 Archivos de Drive detectados en Forms:**")
        links_html = "".join(
            f"<li><a href='{html.escape(link, quote=True)}' target='_blank' "
            f"rel='noopener noreferrer'>Archivo {index}</a>"
            f"<div class='forms-link-url'>{html.escape(link)}</div></li>"
            for index, link in enumerate(selected_links, start=1)
        )
        st.markdown(
            "<ol class='forms-links-list'>" + links_html + "</ol>"
            "<style>"
            ".forms-links-list{margin-top:.45rem;padding-left:1.75rem;}"
            ".forms-links-list li{padding:.45rem .2rem;border-bottom:1px solid #e6edf5;}"
            ".forms-links-list a{font-weight:750;}"
            ".forms-link-url{margin-top:.15rem;color:#64748b;font-size:.84rem;"
            "overflow-wrap:anywhere;}"
            "</style>",
            unsafe_allow_html=True,
        )
    else:
        st.warning(
            "Esta respuesta no trae link en la columna configurada de archivos STL/DICOM."
        )


def render_estefano_shipping_tab(
    current_user: str, can_edit: bool, selected_row: pd.Series | None = None
) -> None:
    """Subtab operativo de Jime para enviar documentos de planeación y diseño."""

    if selected_row is None:  # En la ficha, el desplegable ya nombra la sección.
        st.markdown("### 📤 Envío de documentos")
        render_status_change_feedback()
        cases_df = filter_estatus_by_status(PLANNING_STATUSES)
        selected_id, row = render_case_selector(cases_df, "estefano_case_selector")
    else:
        row = selected_row
        selected_id = clean_cell(row[ID_COLUMN]).strip()
    if row is None:
        return
    current_status = normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, ""))
    apparatus = clean_cell(get_row_value_by_column(row, APARATO_COLUMN, ""))
    allowed_targets = [
        status
        for status in get_allowed_next_statuses(apparatus, current_status)
        if status != current_status and is_transition_allowed_for_user(current_user, current_status, status, apparatus)
    ]
    # Con la etapa en la clave, un segundo clic apunta a un formulario que ya no existe.
    form_id = f"{selected_id}_{current_status}"
    with st.form(f"estefano_form_{form_id}"):
        uploaded_files = st.file_uploader(
            "Subir archivos de planeación/STL", accept_multiple_files=True, disabled=not can_edit,
            key=f"estefano_archivos_{form_id}")
        file_url = st.text_input(
            "O pegar link de archivos",
            value=st.session_state.pop("estefano_forms_selected_url", ""),
            key=f"estefano_url_{form_id}",
            disabled=not can_edit,
        )
        new_status = st.selectbox(
            "Siguiente STATUS",
            allowed_targets or [current_status],
            format_func=lambda option: display_selectbox_value(STATUS_COLUMN, option),
            disabled=not can_edit,
        )
        comment = st.text_area("Comentario técnico", disabled=not can_edit)
        submitted = st.form_submit_button("💾 Guardar cambio de planeación", disabled=not can_edit)
    if submitted and not upload_was_lost(f"estefano_archivos_{form_id}", uploaded_files):
        problem = save_planning_change(
            selected_id, row, new_status=new_status, comment=comment, uploaded_files=uploaded_files,
            file_url=file_url, current_user=current_user)
        if problem:
            st.error(problem)
        else:
            rerun_active_tab()


def render_estefano_tab(current_user: str) -> None:
    """Pestaña Recibidos de Forms.

    El envío de documentos de planeación y diseño se hace desde Seguimiento,
    en "Archivos de planeación y diseño" del pedido abierto.
    """
    st.subheader("📥 Recibidos de Forms")
    can_edit = user_can_edit_tab(current_user, "Jime")
    if not can_edit and current_user not in VIEW_AND_CREATE_USERS:
        st.warning("Solo el usuario asignado puede modificar esta pestaña.")
    render_estefano_forms_review(can_edit)

def render_jime_tab(current_user: str) -> None:
    st.subheader("📋 Recepción y Seguimiento")
    render_status_change_feedback()
    can_edit = user_can_edit_tab(current_user, "Jime")
    if not can_edit:
        st.warning("Solo el usuario asignado puede modificar esta pestaña.")
    cases_df = filter_estatus_by_status(USER_TAB_STATUSES["Jime"])
    selected_id, row = render_case_selector(cases_df, "jime_case_selector")
    if row is None:
        return
    files_url = get_latest_estefano_files(selected_id)
    if files_url:
        st.markdown(f"**Archivos de planeación:** {files_url}")
    else:
        st.info("No hay link de archivos de planeación en TIEMPOS_APARATOS.")
    current_status = normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, ""))
    allowed_targets = [status for status in get_allowed_next_statuses(clean_cell(get_row_value_by_column(row, APARATO_COLUMN, "")), current_status) if status != current_status]
    jime_targets = [status for status in allowed_targets if is_transition_allowed_for_user("Jime", current_status, status, clean_cell(get_row_value_by_column(row, APARATO_COLUMN, "")))]
    new_status = st.selectbox("Siguiente STATUS", jime_targets or allowed_targets or [current_status], format_func=lambda option: display_selectbox_value(STATUS_COLUMN, option), disabled=not can_edit)
    comment = st.text_area("Comentario de revisión", disabled=not can_edit)
    if st.button("💾 Guardar cambio Jime", disabled=not can_edit):
        if advance_case_status(identifier=selected_id, row=row, new_status=new_status, current_user=current_user, comment=comment):
            rerun_active_tab()


def render_payment_status_metrics(estatus_df: pd.DataFrame) -> None:
    """Muestra métricas rápidas del estado comercial de pago en ESTATUS APARATOS."""

    st.markdown("### 📊 Resumen de pagos")
    if estatus_df.empty or "PAGO" not in estatus_df.columns:
        st.info("No hay datos de pago para calcular métricas.")
        return

    normalized_payment_values = estatus_df["PAGO"].apply(
        lambda value: clean_display_value(clean_cell(value).strip()).upper()
    )
    payment_counts = normalized_payment_values.value_counts().to_dict()
    metric_columns = st.columns(4)
    metric_definitions = [
        ("🟢 Pagados total", "TOTAL"),
        ("🔴 Con anticipo", "ANTICIPO"),
        ("⚪ Sin pago", "SIN PAGO"),
        ("🔵 Cancelados", "CANCELO"),
    ]
    for column, (label, value) in zip(metric_columns, metric_definitions):
        with column:
            st.metric(label, int(payment_counts.get(value, 0)))


def render_payment_summary_card(active_payment: dict[str, Any]) -> None:
    """Muestra el pago activo en formato visual sin exponer el dict técnico."""

    if not active_payment:
        return

    field_definitions = [
        ("TIPO_PAGO_REQUERIDO", "🏷️ Pago solicitado"),
        ("PAGO_ESTADO", "✅ Estado"),
        ("PAGO_FECHA", "📅 Fecha"),
        ("PAGO_COMPROBANTE", "🔗 Comprobante"),
        ("PAGO_VALIDADO_POR", "👤 Registró"),
        ("MOTIVO_BLOQUEO", "🚧 Nota"),
    ]
    visible_fields = [
        (label, clean_cell(active_payment.get(key, "")).strip())
        for key, label in field_definitions
        if clean_cell(active_payment.get(key, "")).strip()
    ]
    can_advance = clean_cell(active_payment.get("PUEDE_AVANZAR", "")).strip() == "Sí"
    status_badge = "🟢 Autoriza avanzar" if can_advance else "🟡 Pendiente / no autoriza avanzar"

    st.markdown("#### Resumen del pago activo")
    st.caption(status_badge)
    if not visible_fields:
        st.info("Aún no hay datos capturados para este pago.")
        return

    columns = st.columns(2)
    for index, (label, value) in enumerate(visible_fields):
        with columns[index % 2]:
            url = order_file_url(value)
            if url:
                st.markdown(f"**{label}:** [Abrir comprobante]({url})")
            else:
                st.markdown(f"**{label}:** {value}")


def build_payment_authorization_changes(
    *,
    payment_status: str,
    receipt_value: str,
    current_user: str,
    authorized_advance: bool = False,
) -> dict[str, str]:
    """Traduce la columna PAGO del pedido a autorización del flujo de pagos."""

    now = app_now().strftime("%Y-%m-%d %H:%M:%S")
    normalized_payment_status = clean_display_value(payment_status).upper()
    if normalized_payment_status == "TOTAL":
        return {
            "PAGO_ESTADO": "Aprobado",
            "PAGO_FECHA": now,
            "PAGO_COMPROBANTE": receipt_value,
            "PAGO_VALIDADO_POR": current_user,
            "PUEDE_AVANZAR": "Sí",
            "MOTIVO_BLOQUEO": "",
        }
    if normalized_payment_status == "ANTICIPO" and authorized_advance:
        return {
            "PAGO_ESTADO": "Anticipo autorizado",
            "PAGO_FECHA": now,
            "PAGO_COMPROBANTE": receipt_value,
            "PAGO_VALIDADO_POR": current_user,
            "PUEDE_AVANZAR": "Sí",
            "MOTIVO_BLOQUEO": "",
        }
    if normalized_payment_status == "ANTICIPO":
        return {
            "PAGO_ESTADO": "Anticipo registrado",
            "PAGO_FECHA": now,
            "PAGO_COMPROBANTE": receipt_value,
            "PAGO_VALIDADO_POR": current_user,
            "PUEDE_AVANZAR": "No",
            "MOTIVO_BLOQUEO": "Anticipo registrado; falta autorización para avanzar.",
        }
    return {
        "PAGO_ESTADO": "No autorizado",
        "PAGO_FECHA": now,
        "PAGO_COMPROBANTE": receipt_value,
        "PAGO_VALIDADO_POR": current_user,
        "PUEDE_AVANZAR": "No",
        "MOTIVO_BLOQUEO": f"{normalized_payment_status or 'SIN PAGO'} no autoriza cambio de STATUS.",
    }


def build_payment_estatus_changes(
    *, current_status: str, payment_status: str, can_advance: bool, today: date
) -> dict[str, str]:
    """Columnas de ESTATUS APARATOS al guardar un pago.

    Sólo se registra la fecha del pago autorizado: FECHA PARA ENTREGA la
    calcula la hoja y la entrega proyectada se ve en ENTREGA ESTIMADA.
    """

    changes = {"PAGO": payment_status}
    if can_advance and current_status == "PAGO PLANEACIÓN":
        changes["FECHA PAGO PLANEACION"] = format_sheet_date(today)
    if can_advance and current_status == "PAGO CONFECCIÓN":
        changes["FECHA PAGO CONFECCION"] = format_sheet_date(today)
    return changes


def render_pagos_tab(current_user: str, selected_row: pd.Series | None = None) -> None:
    if selected_row is None:  # En la ficha, el desplegable ya nombra la sección.
        st.subheader("💳 Control de Pagos")
    can_edit = user_can_edit_tab(current_user, "Pagos")
    if not can_edit:
        st.warning("Solo el usuario asignado puede modificar esta pestaña.")
    if selected_row is None:
        estatus_df = read_sheet_df(SHEET_ESTATUS)
        render_payment_status_metrics(estatus_df)
        cases_df = filter_payment_control_cases(estatus_df)
        selected_id, row = render_case_selector(cases_df, "pagos_case_selector")
    else:
        row = selected_row
        selected_id = clean_cell(row[ID_COLUMN]).strip()
    if row is None:
        return
    read_at = stage_saves(selected_id)
    try:
        tiempos_values = read_tiempos_values(retries=3)
    except Exception as exc:
        show_load_error(exc, "el pago de este pedido")
        return
    active_payment = next((values for _, values in open_tiempo_rows(tiempos_values, selected_id)), {})
    current_status = normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, ""))
    timed_status = normalize_status_alias(active_payment.get("STATUS", ""))
    can_start_timer = timed_status != current_status and can_initialize_stage_timer(row, current_user)
    if can_start_timer:
        st.warning("Este pedido no tiene en marcha el tiempo de esta etapa y sin él no se puede guardar el pago. "
                   "Abajo, en «Historial y opciones avanzadas», pulsa «Iniciar conteo de esta etapa desde ahora».")
    elif timed_status and timed_status != current_status:
        st.warning(f"El registro de tiempo de este pedido ya está en {timed_status}, no en {current_status}. "
                   "Pulsa Actualizar datos para ver su etapa actual.")
    active_payment_required = clean_cell(active_payment.get("PAGO_REQUERIDO", "")).strip() == "Sí"
    if active_payment:
        render_payment_summary_card(active_payment)
    elif not can_start_timer:
        st.warning(
            "Este pedido no tiene un pago activo del flujo nuevo en TIEMPOS_APARATOS. "
            "No se debe buscar comprobante histórico; primero debe generarse una "
            "solicitud de pago nueva desde el flujo de la app."
        )
    current_payment_status = clean_display_value(
        clean_cell(get_row_value_by_column(row, "PAGO", "")).strip()
    ).upper()
    current_payment_index = (
        PAGO_OPTIONS.index(current_payment_status)
        if current_payment_status in PAGO_OPTIONS
        else 0
    )
    selected_payment_status = st.selectbox(
        "Estado del pago en pedido",
        PAGO_OPTIONS,
        index=current_payment_index,
        format_func=lambda option: display_selectbox_value("PAGO", option),
        disabled=not can_edit,
        key=f"pedido_pago_status_{selected_id}",
    )
    payment_kind = clean_cell(active_payment.get("TIPO_PAGO_REQUERIDO", "")).strip() or describe_payment_to_validate(row)
    st.info(f"Pago a validar: {payment_kind}.")
    saved = saved_receipt, authorized = saved_payment_choices(row, active_payment)
    # Con el folio y la etapa, lo capturado no pasa a otro pago; con lo guardado se ve el comprobante recién
    # subido. Duran mientras el panel siga abierto: si otra persona guarda, lo capturado aquí no se pierde.
    screen_key, stage_part = f"pago_en_pantalla_{selected_id}", f"{selected_id}_{current_status}_"
    part, on_screen = st.session_state.get(screen_key, ("", saved))
    if not part.startswith(stage_part) or f"pago_link_{part}" not in st.session_state:
        part, on_screen = f"{stage_part}{saved_receipt}", saved
    link_key, receipt_key, box_key = f"pago_link_{part}", f"pago_comprobante_{part}", f"autoriza_anticipo_{part}"
    for key, before, now in zip((link_key, box_key), on_screen, saved):
        if before != now and st.session_state.get(key) == before:
            st.session_state[key] = now  # No lo había cambiado: se ve lo recién guardado.
    st.session_state[screen_key] = (part, saved)
    comprobante_url = st.text_input(
        "Link del comprobante (opcional)",
        value=saved_receipt,
        disabled=not can_edit or not active_payment_required,
        key=link_key,
    )
    comprobante_file = st.file_uploader(
        "Subir comprobante (opcional)",
        disabled=not can_edit or not active_payment_required,
        # Al guardar cambia lo guardado y la caja queda vacía: otro clic no sube otra copia.
        key=receipt_key,
    )
    authorize_advance = False
    if selected_payment_status == "TOTAL":
        st.success("Con TOTAL el pago queda aprobado automáticamente y se autoriza avanzar de STATUS.")
        authorize_advance = True
    elif selected_payment_status == "ANTICIPO":
        authorize_advance = st.checkbox(
            "Autorizar cambios de STATUS con anticipo",
            # Un anticipo ya autorizado sigue autorizado aunque sólo se agregue el comprobante.
            value=authorized,
            disabled=not can_edit or not active_payment_required,
            key=box_key,
        )
        if authorize_advance:
            st.warning("El anticipo quedará autorizado para avanzar de STATUS.")
        else:
            st.info("El anticipo se registra, pero no autoriza avanzar de STATUS.")
    else:
        st.warning(f"{selected_payment_status} no autoriza el pago ni el avance de STATUS.")

    pressed = st.button("💾 Guardar estado del pago", disabled=not can_edit or not active_payment_required,
                        key=f"pago_guardar_{selected_id}")
    # Si ya no está en esta etapa de pago, arriba se dice y no hay qué pulsar.
    if on_screen != saved and active_payment_required and timed_status == current_status:
        st.warning(PAYMENT_CHANGED)
    elif pressed and not upload_was_lost(receipt_key, comprobante_file):
        problem = save_payment(
            identifier=selected_id, row=row, payment_status=selected_payment_status,
            authorized_advance=authorize_advance, receipt_value=comprobante_url.strip(),
            receipt_file=comprobante_file, tiempos_values=tiempos_values, read_at=read_at, current_user=current_user)
        if problem and problem != PAYMENT_CHANGED:
            st.error(problem)
        else:  # Si el pago cambió, el panel se dibuja otra vez con lo que quedó y lo dice.
            rerun_active_tab()
    if current_status in PAYMENT_STATUSES:
        can_advance, _ = can_advance_from_payment(selected_id, current_status, current_user)
        if can_advance:
            apparatus = clean_cell(get_row_value_by_column(row, APARATO_COLUMN, ""))
            if current_status == "PAGO PLANEACIÓN":
                next_status = "EN PLANEACIÓN"
            else:
                options = [status for status in get_allowed_next_statuses(apparatus, current_status) if status != current_status and status != "CANCELO"]
                next_status = options[0] if options else current_status
            if st.button(f"➡️ Avanzar al siguiente proceso: {next_status}", disabled=not can_edit,
                         key=f"pago_avanzar_{selected_id}_{current_status}"):
                problem = advance_from_panel(
                    selected_id, row=row, new_status=next_status, current_user=current_user,
                    comment="Avance posterior a aprobación de pago")
                if problem:
                    st.error(problem)
                else:
                    rerun_active_tab()


@uninterrupted
def save_printing_batch(identifiers: list[str], rows: dict[str, pd.Series], current_user: str) -> None:
    """Marca varios pedidos como impresión con las reglas de cualquier lote de la tabla."""

    def print_one(identifier: str) -> dict[str, Any]:
        result = mark_case_for_printing(identifier, rows[identifier], current_user)
        return {"error": "" if result["success"] else result["message"],
                "service_error": result.get("service_error", False), "quota": result.get("quota", False)}

    st.session_state["workbench_feedback"] = save_order_batch(identifiers, print_one)


@uninterrupted
def save_printed_stage_batch(
    identifiers: list[str], rows: dict[str, pd.Series], next_statuses: dict[str, str], current_user: str
) -> None:
    """Pasa varios pedidos a su siguiente etapa con las reglas de cualquier lote de la tabla."""

    styles: dict[str, Any] = {}

    def advance_one(identifier: str) -> dict[str, Any]:
        outcome: dict[str, Any] = {}
        advance_case_status(identifier=identifier, row=rows[identifier], new_status=next_statuses[identifier],
                            current_user=current_user, outcome=outcome, styles=styles)
        return outcome

    saved, errors = save_order_batch(identifiers, advance_one, styles=styles)
    st.session_state["workbench_feedback"] = (
        [f"{identifier} → {next_statuses[identifier]}" for identifier in saved], errors)


def render_lesly_tab(current_user: str, selected_cases: pd.DataFrame | None = None) -> None:
    if selected_cases is None:  # En la ficha, el desplegable ya nombra la sección.
        st.subheader("🖨️ Impresión y Sinterizado")
    can_edit = user_can_edit_tab(current_user, "Lesly")
    if not can_edit:
        st.warning("Solo el usuario asignado puede modificar esta pestaña.")
    cases_df = (filter_estatus_by_status(USER_TAB_STATUSES["Lesly"])
                if selected_cases is None else selected_cases)
    if cases_df.empty:
        st.info("No hay casos para esta pestaña.")
        return

    display_df = cases_df.copy()
    display_df["IMPRESIÓN"] = display_df.apply(
        lambda item: "✅ Marcado" if is_case_marked_for_printing(item) else "⏳ Pendiente",
        axis=1,
    )
    st.caption(f"Registros encontrados: {len(display_df)}")
    if selected_cases is None:
        st.dataframe(display_df, use_container_width=True, hide_index=True,
                     column_config=build_dataframe_column_config(display_df))
    st.info(
        "La marca de impresión se exige únicamente para pasar de "
        "LISTO P/SINTERIZADO a ELABORACIÓN PLATINA. Las etapas posteriores "
        "pueden avanzar aunque un registro histórico no tenga esa fecha."
    )

    row_by_id: dict[str, pd.Series] = {}
    labels: dict[str, str] = {}
    print_ready_ids: list[str] = []
    pending_print_ids: list[str] = []
    advanceable_ids: list[str] = []
    next_status_by_id: dict[str, str] = {}

    for _, case_row in cases_df.iterrows():
        identifier = clean_cell(case_row.get(ID_COLUMN, "")).strip()
        if not identifier or identifier in row_by_id:
            continue
        row_by_id[identifier] = case_row
        current_status = normalize_status_alias(get_row_value_by_column(case_row, STATUS_COLUMN, ""))
        apparatus = clean_cell(get_row_value_by_column(case_row, APARATO_COLUMN, ""))
        print_date = clean_cell(get_row_value_by_column(case_row, ESTATUS_PRINT_DATE_COLUMN, "")).strip()
        print_badge = (
            f"✅ Impreso: {print_date}"
            if print_date
            else (
                "⏳ Falta impresión"
                if current_status == "LISTO P/SINTERIZADO"
                else "➡️ Etapa posterior"
            )
        )
        labels[identifier] = (
            f"{build_order_type_label(case_row)} | 🚦 {display_selectbox_value(STATUS_COLUMN, current_status)} | "
            f"{print_badge} | 👩‍⚕️ {clean_cell(case_row.get('NOMBRE DOCTOR', '')).strip()} | "
            f"🙂 {clean_cell(case_row.get('NOMBRE PACIENTE', '')).strip()}"
        )
        if print_date or current_status != "LISTO P/SINTERIZADO":
            print_ready_ids.append(identifier)
        else:
            pending_print_ids.append(identifier)

        allowed_targets = [
            status
            for status in get_allowed_next_statuses(apparatus, current_status)
            if status != current_status and is_transition_allowed_for_user("Lesly", current_status, status, apparatus)
            and not transition_requires_print_mark(
                "Lesly", current_status, status, case_row
            )
        ]
        if allowed_targets:
            advanceable_ids.append(identifier)
            next_status_by_id[identifier] = allowed_targets[0]

    with st.form("lesly_mark_printing_form"):
        st.markdown("### 🖨️ Marcar pedidos como impresión")
        default_print_selection = [
            st.session_state.get("lesly_alert_selected_case")
        ] if st.session_state.get("lesly_alert_selected_case") in pending_print_ids else []
        selected_to_print = st.multiselect(
            "Selecciona uno o varios pedidos pendientes de impresión",
            pending_print_ids,
            default=default_print_selection,
            format_func=lambda option: labels.get(option, option),
            disabled=not can_edit or not pending_print_ids,
        )
        mark_submitted = st.form_submit_button(
            "🖨️ Marcar seleccionados como impresión",
            disabled=not can_edit or not pending_print_ids,
        )

    if mark_submitted:
        if not selected_to_print:
            st.warning("Selecciona al menos un pedido para marcar como impresión.")
        else:
            save_printing_batch(selected_to_print, row_by_id, current_user)
            rerun_active_tab()

    with st.form("lesly_advance_printed_form"):
        st.markdown("### ➡️ Cambiar STATUS de pedidos habilitados")
        if print_ready_ids and not advanceable_ids:
            st.info("Hay pedidos habilitados, pero ninguno tiene un siguiente STATUS permitido para Lesly.")
        default_advance_selection = [
            st.session_state.get("lesly_alert_selected_case")
        ] if st.session_state.get("lesly_alert_selected_case") in advanceable_ids else []
        selected_to_advance = st.multiselect(
            "Selecciona uno o varios pedidos habilitados",
            advanceable_ids,
            default=default_advance_selection,
            format_func=lambda option: f"{labels.get(option, option)} | ➡️ {next_status_by_id.get(option, '')}",
            disabled=not can_edit or not advanceable_ids,
        )
        advance_submitted = st.form_submit_button(
            "➡️ Cambiar STATUS de seleccionados",
            disabled=not can_edit or not advanceable_ids,
        )

    if advance_submitted:
        if not selected_to_advance:
            st.warning("Selecciona al menos un pedido habilitado para cambiar STATUS.")
        else:
            save_printed_stage_batch(selected_to_advance, row_by_id, next_status_by_id, current_user)
            rerun_active_tab()


def render_vero_tab(current_user: str) -> None:
    st.subheader("🛠️ Confección y Calidad")
    render_status_change_feedback()
    can_edit = user_can_edit_tab(current_user, "Vero")
    if not can_edit:
        st.warning("Solo el usuario asignado puede modificar esta pestaña.")
    cases_df = filter_estatus_by_status(USER_TAB_STATUSES["Vero"])
    selected_id, row = render_case_selector(cases_df, "vero_case_selector")
    if row is None:
        return
    current_status = normalize_status_alias(get_row_value_by_column(row, STATUS_COLUMN, ""))
    st.info(f"STATUS actual del pedido seleccionado: {display_selectbox_value(STATUS_COLUMN, current_status)}")
    apparatus = clean_cell(get_row_value_by_column(row, APARATO_COLUMN, ""))
    allowed_targets = [
        status
        for status in get_allowed_next_statuses(apparatus, current_status)
        # El botón sólo avanza: pausar o cancelar se elige en la tabla o en la ficha.
        if status not in (current_status, PAUSED_STATUS, "CANCELO")
        and is_transition_allowed_for_user("Vero", current_status, status, apparatus)
    ]
    next_status = allowed_targets[0] if allowed_targets else ""
    # Con pedido y etapa en las claves, ni el comentario ni un clic que llega
    # tarde pasan al pedido que quedó en pantalla.
    widget_id = f"{selected_id}_{current_status}"
    if st.session_state.get("vero_just_advanced") != selected_id:
        st.session_state.pop("vero_just_advanced", None)
    just_advanced = ("vero_just_advanced" in st.session_state
                     and bool(st.session_state.get("status_change_success_message")))
    comment = st.text_area("Comentario de confección / calidad", disabled=not can_edit,
                           key=f"vero_comment_{widget_id}")
    if next_status and just_advanced:
        st.caption("Este pedido acaba de cambiar de etapa. Para cambiarlo otra vez, pulsa primero "
                   "«Entendido, ocultar confirmación».")
    if next_status and st.button(f"➡️ Cambiar a {next_status}", disabled=not can_edit or just_advanced,
                                 key=f"vero_advance_{widget_id}"):
        if advance_case_status(
            identifier=selected_id,
            row=row,
            new_status=next_status,
            current_user=current_user,
            comment=comment,
        ):
            st.session_state["vero_case_selector_pending_selection"] = selected_id
            st.session_state["vero_just_advanced"] = selected_id
            rerun_active_tab()
    elif not next_status:
        st.info("No hay un siguiente STATUS permitido para Vero en este caso.")


def render_alertas_tab(current_user: str = "Admin") -> None:
    render_tiempos_tab(current_user)


def render_todos_tab(current_user: str) -> None:
    render_estatus_tab(current_user)


def render_active_app_tab(current_user: str) -> None:
    """Renderiza una sola pestaña y conserva la selección durante los reruns."""

    visible_tabs = USER_VISIBLE_TABS.get(current_user, ["nuevo"])
    current_selected_tab = st.session_state.get("active_app_tab")
    if current_selected_tab not in visible_tabs:
        st.session_state["active_app_tab"] = visible_tabs[0]

    selected_tab = st.segmented_control(
        "Pestaña activa",
        options=visible_tabs,
        default=st.session_state.get("active_app_tab", visible_tabs[0]),
        format_func=lambda option: APP_TAB_OPTIONS[option],
        key="active_app_tab",
        label_visibility="collapsed",
    )
    selected_tab = selected_tab or visible_tabs[0]

    if selected_tab == "estefano":
        render_estefano_tab(current_user)
    elif selected_tab == "jime":
        render_jime_tab(current_user)
    elif selected_tab == "vero":
        render_vero_tab(current_user)
    elif selected_tab == "pagos":
        render_pagos_tab(current_user)
    elif selected_tab == "lesly":
        render_lesly_tab(current_user)
    elif selected_tab == "alertas":
        render_alertas_tab(current_user)
    elif selected_tab == "todos":
        render_todos_tab(current_user)
    elif selected_tab == "nuevo":
        render_nuevo_pedido_tab()
    elif selected_tab == "procesos":
        render_procesos_tab()


# ==============================
# 📋 MESA ÚNICA DE TRABAJO
# ==============================
# Los pedidos salen de la mesa al enviar el producto; la encuesta se gestiona aquí.
WORKBENCH_SENT_STATUSES = ("ENVIADO", "PRODUCTO ENVIADO", "ENVÍO DE ENCUESTA")
WORKBENCH_CLOSED_STATUSES = {*TERMINAL_STATUSES, *WORKBENCH_SENT_STATUSES}
# Agenda del pedido: van justo después de LÍMITE ETAPA, también para quien ya
# guardó un orden de columnas antes de que existieran.
WORKBENCH_SCHEDULE_COLUMNS = ["SIGUIENTE ETAPA", "PRÓXIMA FECHA", "ENTREGA ESTIMADA"]
WORKBENCH_SCHEDULE_ANCHOR = "LÍMITE ETAPA"
WORKBENCH_COMPUTED_COLUMNS = [
    "SEMÁFORO", "RESPONSABLE", "HORAS EN ETAPA", "PLAZO HORAS", WORKBENCH_SCHEDULE_ANCHOR,
    *WORKBENCH_SCHEDULE_COLUMNS, "DETALLE SEMÁFORO",
]
WORKBENCH_AUTOMATIC_COLUMNS = {
    *WORKBENCH_COMPUTED_COLUMNS,
    "FECHA/HORA ENVÍO STEFANO", "FECHA/HORA ENTREGA STEFANO", "FECHA ENVÍO",
    "FECHA PAGO PLANEACION", "FECHA PAGO CONFECCION", "FECHA IMPRESIÓN",
    "DÍAS DE ENTREGA", "FECHA PARA ENTREGA",
}
WORKBENCH_SIGNAL_COLORS = {
    "🔴 Atrasado": ("#FEE2E2", "#991B1B"),
    "🟡 Por vencer": ("#FEF3C7", "#92400E"),
    "🟢 En tiempo": ("#DCFCE7", "#166534"),
    "⚪ Sin medición": ("#F1F5F9", "#475569"),
    "🚫 Confección en pausa": ("#FEE2E2", "#991B1B"),
}
# Motivos del semáforo que se corrigen con «Iniciar conteo» (ver build_workbench_table).
REPAIRABLE_TIMING_STATES = ("Sin registro de inicio", "Sin fecha de inicio", "Varios registros activos",
                            "El registro de tiempo no corresponde")
WORKBENCH_FIXED_COLUMNS = {"SELECCIONAR", ID_COLUMN, "SEMÁFORO"}
WORKBENCH_SIGNAL_FILTER_KEY = "workbench_signal_filter"
USER_PREFERENCE_HEADERS = ["USUARIO", "ORDEN_COLUMNAS", "ACTUALIZADO"]


def canonical_workbench_df(df: pd.DataFrame) -> pd.DataFrame:
    """Normaliza encabezados para la vista; conserva folios y valores de origen."""
    result = df.copy()
    result.columns = [canonical_column_name(column) for column in result.columns]
    result = result.loc[:, ~result.columns.duplicated()].copy()
    for column in result.columns:
        result[column] = clean_column(result[column], clean_cell)
    if ID_COLUMN in result:
        result[ID_COLUMN] = result[ID_COLUMN].str.strip()
    if APARATO_COLUMN in result:
        result[APARATO_COLUMN] = result[APARATO_COLUMN].map(
            canonical_apparatus_value
        )
    if STATUS_COLUMN in result:
        result[STATUS_COLUMN] = result[STATUS_COLUMN].map(normalize_status_alias)
    return result


def active_workbench_cases(df: pd.DataFrame) -> pd.DataFrame:
    """Oculta los pedidos enviados, cancelados y pausados de la mesa activa."""
    result = canonical_workbench_df(df)
    if not {ID_COLUMN, STATUS_COLUMN}.issubset(result.columns):
        return result.iloc[0:0]
    closed = {normalize_text(status) for status in WORKBENCH_CLOSED_STATUSES}
    meaningful = [column for column in [APARATO_COLUMN, STATUS_COLUMN, "NOMBRE DOCTOR", "NOMBRE PACIENTE"]
                  if column in result]
    paused = normalize_text(PAUSED_STATUS)
    mask = (result[ID_COLUMN].ne("") & ~result[STATUS_COLUMN].map(normalize_text).isin({*closed, paused})
            & result[meaningful].apply(lambda row: any(value.strip() for value in row), axis=1))
    return result[mask].reset_index(drop=True)


def paused_workbench_cases(df: pd.DataFrame) -> pd.DataFrame:
    """Devuelve sólo los pedidos archivados temporalmente por confección."""
    result = canonical_workbench_df(df)
    if not {ID_COLUMN, STATUS_COLUMN}.issubset(result.columns):
        return result.iloc[0:0]
    return result[
        result[ID_COLUMN].ne("")
        & result[STATUS_COLUMN].map(normalize_text).eq(normalize_text(PAUSED_STATUS))
    ].reset_index(drop=True)


def sent_workbench_cases(df: pd.DataFrame) -> pd.DataFrame:
    """Histórico de enviados; se consulta aparte de la mesa activa."""
    result = canonical_workbench_df(df)
    if not {ID_COLUMN, STATUS_COLUMN}.issubset(result.columns):
        return result.iloc[0:0]
    sent = {normalize_text(status) for status in WORKBENCH_SENT_STATUSES}
    return result[
        result[ID_COLUMN].ne("") & result[STATUS_COLUMN].map(normalize_text).isin(sent)
    ].reset_index(drop=True)


def workbench_reactivation_statuses(apparatus: Any, current_status: Any) -> list[str]:
    """Etapas disponibles desde Enviados, incluida la encuesta sin reactivar.

    Se ofrece cualquier etapa del flujo salvo Cancelo y Confección en pausa.
    Un pedido que no está enviado sólo conserva su etapa.
    """
    current = normalize_status_alias(current_status)
    flow = [status for status, _ in get_process_flow(apparatus)]
    sent = {normalize_text(status) for status in WORKBENCH_SENT_STATUSES}
    if normalize_text(current) not in sent or not flow:
        return [current]
    closed = {normalize_text(status) for status in ("CANCELO", PAUSED_STATUS)}
    return list(dict.fromkeys([current, *(status for status in flow if normalize_text(status) not in closed)]))


def workbench_signal(state: str) -> str:
    if state.startswith("Atrasado"):
        return "🔴 Atrasado"
    if state.startswith("Próximo a vencer"):
        return "🟡 Por vencer"
    if state == "En tiempo":
        return "🟢 En tiempo"
    return "⚪ Sin medición"


def workbench_signal_detail(signal: str, detail: Any) -> str:
    """Motivo del semáforo sin la parte que sólo repite el estado ("🟢 En tiempo — En tiempo")."""
    return " · ".join(part for part in str(detail or "").split(" · ") if part.strip() and not (
        part in {"En tiempo", "Atrasado", "Próximo a vencer"} and workbench_signal(part) == signal))


def workbench_signal_rank(signal: str) -> int:
    return {"🔴 Atrasado": 0, "🟡 Por vencer": 1, "⚪ Sin medición": 2, "🟢 En tiempo": 3}.get(signal, 2)


def can_initialize_stage_timer(row: pd.Series, current_user: str) -> bool:
    """El semáforo dice que falta el inicio o que los registros se contradicen, y la etapa sí se mide.

    Un pago puede no tener plazo, pero sin registro abierto no se puede capturar.
    """
    status = row[STATUS_COLUMN]
    return (can_edit_orders(current_user)
            and str(row.get("DETALLE SEMÁFORO", "")).startswith(REPAIRABLE_TIMING_STATES)
            and (stage_role(status) == "payment"
                 or stage_time_limit(row.get(APARATO_COLUMN, ""), status)[1] is not None)
            and not repeated_folios(pd.DataFrame([row])))


def workbench_default_owner(current_user: str, owners: Any) -> str:
    """Los perfiles globales ven todos los responsables desde el primer render."""
    if current_user in ADMIN_ACCESS_USERS or current_user in VIEW_AND_CREATE_USERS:
        return "Todos"
    current_key = normalize_text(current_user)
    return next(
        (owner for owner in owners if normalize_text(owner) == current_key),
        "Todos",
    )


def build_workbench_table(
    estatus_df: pd.DataFrame,
    tiempos_df: pd.DataFrame,
    latest: dict[str, pd.Timestamp] | None = None,
    *,
    paused_only: bool = False,
) -> pd.DataFrame:
    """Une cada pedido con su etapa activa, sin inventar inicios ni multiplicar filas.

    Semáforo, horas, plazo, límite y agenda (siguiente etapa, próxima fecha y
    entrega estimada) salen del mismo inicio efectivo y de un solo "ahora".
    ``latest``: última actividad por folio, si ya se calculó.
    """
    cases = paused_workbench_cases(estatus_df) if paused_only else active_workbench_cases(estatus_df)
    logs = canonical_workbench_df(tiempos_df)
    if ID_COLUMN in logs:
        logs[ID_COLUMN] = logs[ID_COLUMN].map(identifier_resolver(estatus_df.get(ID_COLUMN, [])))
    cases = with_history_activity(cases, logs, ID_COLUMN, order_ids=estatus_df.get(ID_COLUMN, []), latest=latest)
    active_logs: dict[str, pd.DataFrame] = {}
    if {ID_COLUMN, "FECHA_FIN", STATUS_COLUMN}.issubset(logs.columns):
        active_logs = dict(tuple(logs[logs["FECHA_FIN"].str.strip().eq("")].groupby(ID_COLUMN)))
    # Un envío anterior al último cierre de Stefano es de una ronda pasada.
    last_stefano_end = latest_stefano_closes(logs)
    lookup = {row[ID_COLUMN]: row.to_dict() for _, row in cases.iterrows()}
    computed = []
    now = app_now()
    for _, case in cases.iterrows():
        identifier = case[ID_COLUMN]
        matches = active_logs.get(identifier, pd.DataFrame())
        log: dict[str, Any] = {}
        timing_issue = ""
        if len(matches) == 1 and normalize_text(matches.iloc[0][STATUS_COLUMN]) == normalize_text(case[STATUS_COLUMN]):
            log = matches.iloc[0].to_dict()
        elif len(matches) > 1:
            timing_issue = "Varios registros activos; revisar tiempos"
        elif len(matches) == 1:
            timing_issue = "El registro de tiempo no corresponde a la etapa actual"
        if (cases[ID_COLUMN] == identifier).sum() > 1:
            log = {}
            timing_issue = "Folio duplicado; corregir antes de editar"
        apparatus, status = case.get(APARATO_COLUMN, ""), case[STATUS_COLUMN]
        # Con registros contradictorios no se mide desde el envío a Stefano:
        # el aviso gris debe seguir visible hasta corregirlos.
        timing = current_stage_timing(apparatus, status, log, case.get(STEFANO_SENT_COLUMN, ""),
                                      use_stefano_sent=not timing_issue, now=now,
                                      last_stefano_end=last_stefano_end.get(identifier))
        stage_state = timing_issue or stage_timing_state(timing, has_log=bool(log), now=now)
        start = timing["start"]
        special_state = get_special_payment_sla_alert_state(case, lookup)
        states = [stage_state, *([special_state] if special_state else [])]
        # Mientras se espera al doctor el pedido nunca se pinta atrasado; la
        # alerta especial de pago sigue a la vista en el motivo del semáforo.
        signal_states = [stage_state] if timing["role"] == "doctor" else states
        signal = min((workbench_signal(state) for state in signal_states), key=workbench_signal_rank)
        stored_limit = " ".join(filter(None, [log.get("FECHA_LIMITE", ""), log.get("HORA_LIMITE", "")]))
        deadline = timing["deadline"]
        if timing["role"] == "doctor":
            stage_limit = "—"
        elif deadline and (not stored_limit or start != timing["log_start"] or not is_business_day(start)):
            # Los límites guardados de lo que empezó en fin de semana traían otra hora.
            stage_limit = deadline.strftime("%Y-%m-%d %H:%M:%S")
        else:
            stage_limit = stored_limit or "—"
        computed.append({
            "SEMÁFORO": signal,
            "RESPONSABLE": get_process_responsible(status) or "Por asignar",
            "HORAS EN ETAPA": round(business_hours_elapsed(start, now), 2) if start else None,
            "PLAZO HORAS": timing["hours"] if log or start else None,
            "LÍMITE ETAPA": stage_limit,
            "SIGUIENTE ETAPA": get_next_normal_status(apparatus, status) or "—",
            "PRÓXIMA FECHA": next_date_label(timing, now),
            "ENTREGA ESTIMADA": estimated_delivery_label(apparatus, status, timing, now,
                                                         case.get("FECHA ENVÍO", "")),
            "DETALLE SEMÁFORO": " · ".join(states),
        })
    for column in WORKBENCH_COMPUTED_COLUMNS:
        cases[column] = [item[column] for item in computed]
    return cases


def workbench_editable_columns(current_user: str, available_columns: Any = ()) -> set[str]:
    """Permite corregir toda columna respaldada por Sheets salvo las columnas fijas.

    Las columnas que calcula una fórmula de la hoja (FECHA PARA ENTREGA) se
    protegen igual que los cálculos de la vista: nadie las edita.
    """
    if not can_edit_orders(current_user):
        return set()
    protected = {"SELECCIONAR", ID_COLUMN, LAST_EDIT_COLUMN, *WORKBENCH_COMPUTED_COLUMNS, *ESTATUS_FORMULA_COLUMNS}
    return {column for column in available_columns if not column.startswith("_")} - protected


def workbench_stage_options(row: pd.Series, current_user: str) -> list[str]:
    """Opciones de una sola fila, desde su etapa guardada y con permisos del usuario."""
    current = normalize_status_alias(row.get(STATUS_COLUMN, ""))
    apparatus = row.get(APARATO_COLUMN, "")
    options = [current]
    if can_edit_orders(current_user):
        options.extend(
            target
            for target in get_allowed_next_statuses(apparatus, current, current_user)
            if is_transition_allowed_for_user(
                current_user, current, target, apparatus
            )
            and not transition_requires_print_mark(
                current_user, current, target, row
            )
        )
    return list(dict.fromkeys(display_selectbox_value(STATUS_COLUMN, value) for value in options))


def workbench_manual_stage_options(row: pd.Series, current_user: str) -> list[str]:
    """Lista completa para el segundo nivel de STATUS, con las reglas de impresión."""
    if not can_edit_orders(current_user):
        return []
    return [display_selectbox_value(STATUS_COLUMN, value)
            for value in get_manual_stage_statuses(row.get(APARATO_COLUMN, ""), row[STATUS_COLUMN], current_user)
            if not transition_requires_print_mark(current_user, row[STATUS_COLUMN], value, row)]


def workbench_grid_options(grid: pd.DataFrame, source: pd.DataFrame, current_user: str,
                           *, preferred_order: list[str] | None = None,
                           hidden_columns: set[str] | None = None,
                           select_catalog: dict | None = None) -> dict:
    editable = workbench_editable_columns(current_user, grid.columns)
    duplicates = set(source.loc[source[ID_COLUMN].duplicated(keep=False), ID_COLUMN])
    stages = {row[ID_COLUMN]: workbench_stage_options(row, current_user)
              if row[ID_COLUMN] not in duplicates else [display_selectbox_value(STATUS_COLUMN, row[STATUS_COLUMN])]
              for _, row in source.iterrows()}
    apparatus_stage_options: dict[str, dict[str, list[str]]] = {}
    manual_stages = {row[ID_COLUMN]: workbench_manual_stage_options(row, current_user)
                     for _, row in source.iterrows() if row[ID_COLUMN] not in duplicates}
    apparatus_manual_stage_options: dict[str, dict[str, list[str]]] = {}
    apparatus_flow_keys, flow_variants = apparatus_flow_catalog()
    stage_cache: dict[tuple[str, str, str, bool], list[str]] = {}
    manual_cache: dict[tuple[str, str, str, bool], list[str]] = {}
    for _, row in source.iterrows():
        identifier = row[ID_COLUMN]
        if identifier in duplicates:
            continue
        apparatus_stage_options[identifier] = {}
        apparatus_manual_stage_options[identifier] = {}
        current_status = normalize_status_alias(row.get(STATUS_COLUMN, ""))
        has_print_mark = is_case_marked_for_printing(row)
        for signature, representative_combination in flow_variants:
            cache_key = (
                current_user,
                current_status,
                signature,
                has_print_mark,
            )
            if cache_key not in stage_cache:
                candidate = row.copy()
                candidate[APARATO_COLUMN] = representative_combination
                stage_cache[cache_key] = workbench_stage_options(
                    candidate, current_user
                )
                manual_cache[cache_key] = workbench_manual_stage_options(candidate, current_user)
            apparatus_stage_options[identifier][signature] = stage_cache[cache_key]
            apparatus_manual_stage_options[identifier][signature] = manual_cache[cache_key]
    catalog = {**SELECTBOX_OPTIONS_BY_COLUMN, **(select_catalog or {})}
    selections = {column: list(dict.fromkeys(
        display_selectbox_value(column, value) for value in catalog[column]
    )) for column in editable & set(catalog) - {STATUS_COLUMN} if column in grid}
    multiple = dropdown_fields.multiple_columns(catalog, source)
    dates = {}
    for column in editable & (DATE_COLUMNS | DATETIME_TEXT_COLUMNS) & set(grid):
        parser = parse_simple_date if column in DATE_COLUMNS else parse_spanish_datetime
        dates[column] = {value: parsed.isoformat() for value in set(grid[column]) if (parsed := parser(value))}
    palettes = workbench_grid_palettes()
    options = build_grid_options(grid, editable=editable, automatic=WORKBENCH_AUTOMATIC_COLUMNS,
                              stage_options=stages, select_options=selections,
                              date_values=dates, datetime_columns=DATETIME_TEXT_COLUMNS,
                              palettes=palettes, time_zone=APP_TIMEZONE_NAME,
                              preferred_order=preferred_order, hidden_columns=hidden_columns,
                              apparatus_options=APARATO_OPTIONS,
                              apparatus_stage_options=apparatus_stage_options,
                              apparatus_flow_keys=apparatus_flow_keys,
                              manual_stage_options=manual_stages,
                              apparatus_manual_stage_options=apparatus_manual_stage_options)
    return dropdown_fields.decorate_grid(options, selections, grid, multiple=multiple,
        palettes=palettes, labeler=lambda column, value: display_selectbox_value(column, clean_display_value(value)))


def workbench_grid_palettes() -> dict[str, dict[str, tuple[str, str]]]:
    palettes = {
        column: {
            (value if column == APARATO_COLUMN else display_selectbox_value(column, value)): colors
            for value, colors in palette.items()
        }
        for column, palette in SHEET_STYLE_COLORS.items()
    }
    palettes["SEMÁFORO"] = WORKBENCH_SIGNAL_COLORS
    return palettes


def workbench_sent_grid_options(grid: pd.DataFrame, source: pd.DataFrame, current_user: str) -> dict:
    """En Enviados sólo se edita la etapa; los folios repetidos no se reactivan."""
    can_reactivate = current_user in UNRESTRICTED_STAGE_USERS
    duplicates = set(source.loc[source[ID_COLUMN].duplicated(keep=False), ID_COLUMN])
    # El histórico crece sin límite; aparato y etapa se repiten mucho entre filas.
    cache: dict[tuple[str, str, bool], list[str]] = {}
    stages = {}
    for _, row in source.iterrows():
        identifier = row[ID_COLUMN]
        signature = (row.get(APARATO_COLUMN, ""), row.get(STATUS_COLUMN, ""),
                     can_reactivate and identifier not in duplicates)
        if signature not in cache:
            apparatus, status, reactivable = signature
            cache[signature] = [
                display_selectbox_value(STATUS_COLUMN, option)
                for option in (workbench_reactivation_statuses(apparatus, status) if reactivable
                               else [normalize_status_alias(status)])
            ]
        stages[identifier] = cache[signature]
    return build_grid_options(
        grid, editable={STATUS_COLUMN} & set(grid.columns) if can_reactivate else set(),
        automatic=WORKBENCH_AUTOMATIC_COLUMNS, stage_options=stages, select_options={},
        date_values={}, datetime_columns=DATETIME_TEXT_COLUMNS,
        palettes=workbench_grid_palettes(), time_zone=APP_TIMEZONE_NAME,
    )


def workbench_saved_column_order(current_user: str, available_columns: Any) -> list[str]:
    key = f"workbench_saved_column_order_{current_user}"
    if key not in st.session_state:
        st.session_state[key] = read_user_column_order(current_user, available_columns)
    saved = st.session_state[key]
    return normalize_column_order(saved, available_columns) if saved else []


def workbench_display_df(df: pd.DataFrame) -> pd.DataFrame:
    """Añade las etiquetas visuales existentes sólo a la copia del editor."""
    hidden = [column for column in df if str(column).startswith(("_", "Columna_"))]
    displayed = df.drop(columns=hidden).copy()
    for column in DISPLAY_OPTIONS_BY_COLUMN:
        if column in displayed:
            if column == APARATO_COLUMN:
                displayed[column] = displayed[column].map(canonical_apparatus_value)
            else:
                displayed[column] = displayed[column].map(
                    lambda value, name=column: display_selectbox_value(name, value)
                )
    return displayed


def workbench_cell_value(column: str, value: Any) -> str:
    """Convierte las etiquetas del editor a los valores reales del flujo."""
    text = clean_cell(value).strip()
    if column == STATUS_COLUMN:
        return normalize_status_alias(text)
    if column == APARATO_COLUMN:
        return canonical_apparatus_value(text)
    if column == "VENDEDOR":
        return dropdown_fields.canonical_vendor(text)
    return clean_display_value(text) if column in DISPLAY_OPTIONS_BY_COLUMN else text


def workbench_changes(original: pd.DataFrame, edited: pd.DataFrame) -> list[tuple[str, dict[str, Any]]]:
    """Compara celdas por folio, nunca por el orden visual después de ordenar."""
    changes = []
    if ID_COLUMN not in edited or original[ID_COLUMN].duplicated().any() or edited[ID_COLUMN].duplicated().any():
        raise ValueError("Hay folios duplicados. Corrige los identificadores antes de guardar.")
    if set(original[ID_COLUMN]) != set(edited[ID_COLUMN]) or len(original) != len(edited):
        raise ValueError("No se pueden agregar, borrar ni cambiar folios desde la tabla.")
    lookup = original.set_index(ID_COLUMN, drop=False)
    source_columns = [column for column in original if column not in WORKBENCH_COMPUTED_COLUMNS
                      and column not in {ID_COLUMN, "SELECCIONAR"} and not column.startswith("_")]
    for _, row in edited.iterrows():
        identifier = row[ID_COLUMN]
        previous = lookup.loc[identifier]
        delta = {column: workbench_cell_value(column, row[column]) for column in source_columns
                 if column in edited and not values_equivalent_for_column(column, previous[column], row[column])}
        if delta:
            changes.append((identifier, delta))
    return changes


# «Actualizar datos» está apagado mientras hay cambios sin guardar.
RECAPTURE_HINT = "Pulsa Descartar cambios, revisa el pedido y vuelve a capturarlo."
VANISHED_ORDER = "el folio desapareció o está duplicado en la hoja"


def validate_workbench_changes(
    original: pd.DataFrame, fresh: pd.DataFrame, changes: list[tuple[str, dict[str, Any]]], current_user: str,
    *, select_catalog: dict | None = None, reactivate: bool = False, manual_stage: bool = False,
    manual_stage_ids: set[str] | None = None,
) -> list[str]:
    """Prevalida el lote sin escribir: rol, flujo, datos recientes, pago e impresión.

    En modo ``reactivate`` (histórico de Enviados) sólo se cambia la etapa.
    ``manual_stage_ids`` identifica las filas elegidas desde la lista completa;
    sus otros campos siguen las mismas validaciones que una edición normal.
    """
    if changes and not can_edit_orders(current_user):
        return ["Tu usuario no tiene permiso para editar pedidos."]
    errors = []
    manual_stage_ids = set(manual_stage_ids or ())
    if (manual_stage or manual_stage_ids) and reactivate:
        return ["Usa el histórico de Enviados para reactivar este pedido."]
    allowed_columns = workbench_editable_columns(current_user, original.columns)
    if ID_COLUMN not in fresh:
        return [f"No encontré la columna {ID_COLUMN} en ESTATUS APARATOS. Revisa su título en Google Sheets."]
    for identifier, delta in changes:
        before = original[original[ID_COLUMN] == identifier]
        current = fresh[fresh[ID_COLUMN] == identifier]
        if len(before) != 1 or len(current) != 1:
            errors.append(f"{identifier}: {VANISHED_ORDER}. {RECAPTURE_HINT}")
            continue
        row, old = current.iloc[0], before.iloc[0]
        if set(delta) - allowed_columns:
            errors.append(f"{identifier}: tu usuario no puede editar {', '.join(sorted(set(delta) - allowed_columns))}.")
            continue
        checked = {STATUS_COLUMN, APARATO_COLUMN, *delta}
        conflicts = [column for column in checked
                     if not values_equivalent_for_column(column, old.get(column, ""), row.get(column, ""))]
        if conflicts:
            errors.append(f"{identifier}: otro usuario cambió {', '.join(sorted(conflicts))}. {RECAPTURE_HINT}")
            continue
        row_manual = manual_stage or str(identifier) in manual_stage_ids
        if row_manual:
            if current_user not in ADMIN_ACCESS_USERS:
                errors.append(f"{identifier}: tu usuario no puede cambiar etapas manualmente.")
                continue
            if manual_stage and set(delta) != {STATUS_COLUMN}:
                errors.append(f"{identifier}: en el cambio manual sólo se puede cambiar la etapa.")
                continue
        if reactivate:
            if set(delta) != {STATUS_COLUMN}:
                errors.append(f"{identifier}: en Enviados sólo se puede cambiar la etapa.")
                continue
            if current_user not in UNRESTRICTED_STAGE_USERS:
                errors.append(f"{identifier}: tu usuario no puede reactivar pedidos enviados.")
                continue
            previous_status = normalize_status_alias(row.get(STATUS_COLUMN, ""))
            new_status = normalize_status_alias(delta[STATUS_COLUMN])
            targets = workbench_reactivation_statuses(row.get(APARATO_COLUMN, ""), previous_status)[1:]
            if new_status not in targets:
                errors.append(f"{identifier}: {previous_status} → {new_status} no reactiva el pedido.")
                continue
        multiple = dropdown_fields.multiple_columns(select_catalog or {}, original)
        for column, value in delta.items():
            if column == APARATO_COLUMN:
                if not is_valid_apparatus_combination(value, old.get(APARATO_COLUMN, "")):
                    errors.append(
                        f"{identifier}: selecciona al menos un aparato válido del catálogo."
                    )
            elif column in {**SELECTBOX_OPTIONS_BY_COLUMN, **(select_catalog or {})} and column != STATUS_COLUMN:
                options = (select_catalog or {}).get(column, SELECTBOX_OPTIONS_BY_COLUMN.get(column, []))
                if not dropdown_fields.valid_value(value, options, multiple=column in multiple, previous=old.get(column, "")):
                    errors.append(f"{identifier}: valor no permitido para {column}.")
            if column in DATE_COLUMNS and value and parse_simple_date(value) is None:
                errors.append(f"{identifier}: fecha no reconocida en {column}.")
            if column in DATETIME_TEXT_COLUMNS and value and parse_spanish_datetime(value) is None:
                errors.append(f"{identifier}: fecha/hora no reconocida en {column}.")
            # Un envío futuro no contaría para el regreso de Stefano.
            if (column == STEFANO_SENT_COLUMN and value
                    and (parsed := parse_spanish_datetime(value)) and parsed.date() > app_today()):
                errors.append(f"{identifier}: {STEFANO_SENT_COLUMN} no puede ser futura.")
        apparatus = canonical_apparatus_value(
            delta.get(APARATO_COLUMN, row.get(APARATO_COLUMN, ""))
        )
        previous_status = normalize_status_alias(row.get(STATUS_COLUMN, ""))
        flow = [flow_status for flow_status, _ in get_process_flow(apparatus)]
        # Un pedido creado sin aparato no tiene etapa: no hay nada que conservar,
        # pero debe iniciar su flujo en el mismo guardado para abrir su tiempo.
        if APARATO_COLUMN in delta and not previous_status:
            if STATUS_COLUMN not in delta and flow:
                errors.append(
                    f"{identifier}: el pedido no tiene etapa; elige también su etapa inicial ({flow[0]})."
                )
        elif APARATO_COLUMN in delta and normalize_text(previous_status) not in {
                normalize_text(flow_status) for flow_status in flow}:
            errors.append(
                f"{identifier}: la etapa actual {previous_status} no existe en la combinación {apparatus}."
            )
        if STATUS_COLUMN not in delta:
            continue
        new_status = normalize_status_alias(delta[STATUS_COLUMN])
        allowed = (get_manual_stage_statuses(apparatus, previous_status, current_user) if row_manual
                   else get_allowed_next_statuses(apparatus, previous_status, current_user))
        if not reactivate and new_status not in allowed:
            errors.append(f"{identifier}: {previous_status or 'Sin etapa'} → {new_status} "
                          "no pertenece a su siguiente etapa permitida.")
        elif not is_transition_allowed_for_user(current_user, previous_status, new_status, apparatus):
            errors.append(f"{identifier}: tu usuario no puede realizar este cambio de etapa.")
        elif transition_requires_print_mark(
            current_user, previous_status, new_status, row
        ):
            errors.append(f"{identifier}: primero marca el pedido como impresión.")
        elif previous_status in PAYMENT_STATUSES and current_user not in UNRESTRICTED_STAGE_USERS:
            _, payment = get_active_tiempo_row(identifier)
            if not payment or (clean_cell(payment.get("PUEDE_AVANZAR", "")) != "Sí"
                               and clean_cell(row.get("PAGO", "")).strip().upper() != "TOTAL"):
                errors.append(f"{identifier}: el pago todavía no autoriza avanzar.")
    return errors


def rejected_order_text(identifier: str, reasons: list[str], delta: dict[str, Any]) -> str:
    """Aviso de un pedido rechazado, antes de empezar o a medio lote, cuando los demás sí se guardaron.

    La tabla se vuelve a leer y lo que se escribió en él ya no está en pantalla: se dice qué era.
    """
    why = "; ".join(reason.removeprefix(f"{identifier}: ").removesuffix(f" {RECAPTURE_HINT}").rstrip(".")
                    for reason in reasons)
    typed = captured({column: value or "vacío" for column, value in delta.items()}, delta)
    return f"{identifier} no se guardó: {why}. {typed}. Revisa el pedido y, si hace falta, vuelve a capturarlo."


def save_order_batch(
    identifiers: list[str], save_one, *, styles: dict[str, Any] | None = None,
    deltas: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[str], list[str]]:
    """Guarda pedido por pedido y devuelve (folios guardados, avisos).

    ``save_one(folio)`` devuelve un resultado con ``error``, ``service_error`` y
    ``warning``. El rechazo de un pedido no detiene a los demás; una falla de
    Google sí, salvo la cuota por minuto: se espera y se sigue con el mismo
    pedido (ver wait_out_quota). Los avisos nombran lo que falló y lo que no se
    intentó, porque la tabla se vuelve a leer y esos cambios ya no están en
    pantalla; con ``deltas`` ({folio: lo capturado}), el del pedido que alguien
    cambió también dice qué era. Lo que ``save_one`` deje en ``styles`` se pinta al final.
    """

    saved, errors = [], []
    try:
        for position, identifier in enumerate(identifiers, start=1):
            try:
                outcome = wait_out_quota(lambda: save_one(identifier))
            except Exception as exc:
                outcome = {"error": save_error_text(exc), "service_error": True}
            if outcome.get("warning"):
                errors.append(f"{identifier}: {outcome['warning']}")
            if not outcome.get("error"):
                saved.append(identifier)
                continue
            errors.append(rejected_order_text(identifier, [outcome["rejected"]], deltas[identifier])
                          if deltas and outcome.get("rejected") else f"{identifier}: {outcome['error']}")
            if outcome.get("service_error"):
                if pending := identifiers[position:]:
                    errors.append(f"No se intentó guardar: {', '.join(pending)}. Repite el cambio en esos pedidos.")
                break
    finally:
        paint_order_batch(styles or {})
        clear_sheet_data_cache()
        reset_workbench()
    return saved, errors


@uninterrupted
def save_workbench_changes(original: pd.DataFrame, edited: pd.DataFrame, current_user: str,
                           *, select_catalog: dict | None = None,
                           reactivate: bool = False, manual_stage: bool = False) -> tuple[list[str], list[str]]:
    """Guarda por folio; ``reactivate`` permite editar etapas desde Enviados.

    El resultado queda también como aviso pendiente: si la persona cambió de
    vista a medio guardado, lo ve al volver a la tabla.
    """
    try:
        changes = workbench_changes(original, edited)
        result = one_press("workbench", changes, lambda: _save_workbench_changes(
            original, edited, changes, current_user, select_catalog, reactivate, manual_stage)) if changes else ([], [])
    except ValueError as exc:
        result = [], [str(exc)]
    st.session_state["workbench_sent_feedback" if reactivate else "workbench_feedback"] = result
    return result


def _save_workbench_changes(original: pd.DataFrame, edited: pd.DataFrame, changes: list[tuple[str, dict[str, Any]]],
                            current_user: str, select_catalog: dict | None, reactivate: bool,
                            manual_stage: bool) -> tuple[list[str], list[str]]:
    """El problema de un pedido no detiene a los demás; si ninguno pasa, la tabla se queda como está."""
    if not can_edit_orders(current_user):
        return [], ["Tu usuario no tiene permiso para editar pedidos."]
    manual_targets = edited.attrs.get("manualStageTargets", {})
    manual_ids = {str(identifier) for identifier, delta in changes
                  if STATUS_COLUMN in delta and str(identifier) in manual_targets
                  and normalize_status_alias(manual_targets[str(identifier)]) == normalize_status_alias(delta[STATUS_COLUMN])}
    order_detail.restore_catalog_values(changes, select_catalog,
        dropdown_fields.multiple_columns(select_catalog or {}, original))
    clear_sheet_data_cache()
    try:
        fresh = canonical_workbench_df(wait_out_quota(lambda: read_sheet_df(SHEET_ESTATUS)))
    except Exception as exc:
        return [], [f"No se guardó nada; tus cambios siguen en la tabla. {save_error_text(exc)}"]

    def problems(orders: list[tuple[str, dict[str, Any]]]) -> list[str]:
        return validate_workbench_changes(
            original, fresh, orders, current_user, select_catalog=select_catalog,
            reactivate=reactivate, manual_stage=manual_stage, manual_stage_ids=manual_ids)

    try:
        # Sin pedidos sólo revisa lo que vale para todo el lote.
        general, rejected = wait_out_quota(lambda: (problems([]), {
            identifier: reasons for identifier, delta in changes if (reasons := problems([(identifier, delta)]))}))
    except Exception as exc:  # El pago se revisa en TIEMPOS_APARATOS.
        return [], [f"No se guardó nada; tus cambios siguen en la tabla. {save_error_text(exc)}"]
    if general or len(rejected) == len(changes):
        return [], general or [reason for reasons in rejected.values() for reason in reasons]
    deltas = dict(changes)
    styles: dict[str, Any] = {}

    def save_one(identifier: str) -> dict[str, Any]:
        delta = deltas[identifier]
        row_manual = manual_stage or str(identifier) in manual_ids
        comment = "Actualización desde la tabla de trabajo"
        if manual_stage:
            comment = "Cambio manual de etapa desde la ficha del pedido."
        elif row_manual:
            comment = "Cambio manual de etapa desde STATUS (todas las etapas)."
        if reactivate:
            comment = ("Etapa actualizada desde el histórico de Enviados."
                       if normalize_status_alias(delta[STATUS_COLUMN]) in WORKBENCH_SENT_STATUSES
                       else "Reactivado desde el histórico de Enviados.")
        row = fresh[fresh[ID_COLUMN] == identifier].iloc[0]
        expected = {column: row.get(column, "") for column in {STATUS_COLUMN, APARATO_COLUMN, *delta}}
        if STATUS_COLUMN in delta:
            outcome: dict[str, Any] = {}
            if not advance_case_status(identifier=identifier, row=row, new_status=delta[STATUS_COLUMN],
                                       current_user=current_user, comment=comment,
                                       from_sent_archive=reactivate,
                                       manual_stage=row_manual,
                                       extra_changes={key: value for key, value in delta.items() if key != STATUS_COLUMN},
                                       expected_values=expected, outcome=outcome, styles=styles):
                outcome.setdefault("error", "no se pudo guardar el cambio de etapa.")
            return outcome
        # Sólo el aparato toca el tiempo de la etapa: lo demás no espera a quien la esté cambiando.
        save = one_stage_at_a_time(save_fields) if APARATO_COLUMN in delta else save_fields
        return save(identifier=identifier, delta=delta, row=row, expected=expected)

    def save_fields(*, identifier: str, delta: dict[str, Any], row: pd.Series, expected: dict[str, Any]) -> dict[str, Any]:
        # Se lee antes de escribir el aparato para no dejar su plazo a medias.
        tiempos_values = read_tiempos_values() if APARATO_COLUMN in delta else None
        result = update_row_by_columna_1(identifier, delta, expected_values=expected, styles=styles)
        if not result["success"]:
            return result
        if result["skipped_columns"]:
            return {**result, "error": f"no encontré en la hoja {', '.join(result['skipped_columns'])}; "
                                       "lo demás sí quedó guardado."}
        if APARATO_COLUMN in delta:
            try:
                sync_active_time_for_apparatus(identifier, delta[APARATO_COLUMN], row.get(STATUS_COLUMN, ""),
                                               values=tiempos_values)
            except Exception as exc:
                return {**result, "service_error": True, "error":
                        f"el aparato sí quedó guardado, pero faltó ajustar su plazo. {save_error_text(exc)}"}
        return result

    saved, errors = save_order_batch([identifier for identifier, _ in changes if identifier not in rejected],
                                     save_one, styles=styles, deltas=deltas)
    return saved, [*(rejected_order_text(identifier, reasons, deltas[identifier])
                     for identifier, reasons in rejected.items()), *errors]


@uninterrupted
def pause_workbench_cases(
    selected_ids: Any, original: pd.DataFrame, current_user: str
) -> tuple[list[str], list[str]]:
    """Archiva en pausa una selección, comprobando antes la versión de la hoja."""
    identifiers = list(dict.fromkeys(clean_cell(value).strip() for value in selected_ids if clean_cell(value).strip()))
    result = one_press("workbench", (PAUSED_STATUS, identifiers),
                       lambda: _pause_workbench_cases(identifiers, original, current_user))
    st.session_state["workbench_feedback"] = result
    return result


def _pause_workbench_cases(
    identifiers: list[str], original: pd.DataFrame, current_user: str
) -> tuple[list[str], list[str]]:
    if not can_edit_orders(current_user):
        return [], ["Tu usuario no tiene permiso para pausar pedidos."]
    if not identifiers:
        return [], []
    clear_sheet_data_cache()
    try:
        fresh = canonical_workbench_df(wait_out_quota(lambda: read_sheet_df(SHEET_ESTATUS)))
    except Exception as exc:
        return [], [f"No se pausó ningún pedido. {save_error_text(exc)}"]
    styles: dict[str, Any] = {}

    def pause_one(identifier: str) -> dict[str, Any]:
        before = original[original[ID_COLUMN] == identifier]
        current = fresh[fresh[ID_COLUMN] == identifier] if ID_COLUMN in fresh else pd.DataFrame()
        if len(before) != 1 or len(current) != 1:
            return {"error": "el folio desapareció o está duplicado en la hoja."}
        old, row = before.iloc[0], current.iloc[0]
        if not values_equivalent_for_column(STATUS_COLUMN, old.get(STATUS_COLUMN, ""), row.get(STATUS_COLUMN, "")):
            return {"error": "otro usuario cambió la etapa. Revisa el pedido antes de pausarlo."}
        outcome: dict[str, Any] = {}
        if not advance_case_status(
            identifier=identifier,
            row=row,
            new_status=PAUSED_STATUS,
            current_user=current_user,
            comment="Confección en pausa desde la tabla de trabajo",
            expected_values={STATUS_COLUMN: row.get(STATUS_COLUMN, "")},
            outcome=outcome,
            styles=styles,
        ):
            outcome.setdefault("error", "no se pudo poner en confección en pausa.")
        return outcome

    return save_order_batch(identifiers, pause_one, styles=styles)


def reset_workbench() -> None:
    """Invalida la fotografía y la clave de las tres tablas después de una operación explícita."""
    st.session_state.pop("workbench_snapshot", None)
    st.session_state.pop("workbench_save_errors", None)
    st.session_state.pop("workbench_sent_save_errors", None)
    for prefix in ("workbench", "workbench_sent", "workbench_paused"):
        forget_workbench_edits(prefix)


def forget_workbench_edits(prefix: str) -> None:
    """Descarta sólo una tabla: con otra clave, el navegador la vuelve a crear limpia."""
    st.session_state.pop(f"{prefix}_editor_key", None)
    st.session_state.pop(f"{prefix}_editor_baseline", None)
    st.session_state[f"{prefix}_revision"] = st.session_state.get(f"{prefix}_revision", 0) + 1


def discard_workbench_table(prefix: str) -> None:
    """Descarta una sola tabla (la activa, con sus fichas); lo pendiente en las otras se conserva.

    Va en on_click: un st.rerun() a media página borra el estado de las tablas de abajo.
    """
    if prefix == "workbench":
        order_detail.clear_drafts("apparatus")
        st.session_state.pop("workbench_save_errors", None)
    elif prefix == "workbench_sent":
        st.session_state.pop("workbench_sent_save_errors", None)
    forget_workbench_edits(prefix)
    if not workbench_pending_count():
        # Nada más depende de esta fotografía: se muestra lo último de la hoja.
        reset_workbench()


def repeated_folios(table: pd.DataFrame) -> set[str]:
    """Folios de ``table`` que están más de una vez en la hoja, aunque el otro renglón no se vea aquí."""
    if ID_COLUMN not in table:
        return set()
    in_sheet = (st.session_state.get("workbench_snapshot") or {}).get("repeated_folios", ())
    folios = table[ID_COLUMN]
    return set(folios[folios.duplicated(keep=False) | folios.isin(in_sheet)])


def warn_repeated_folios(table: pd.DataFrame) -> None:
    """Un folio repetido no detiene a los demás, pero lo que se escriba en él no se guarda: hay que decirlo."""
    if folios := sorted(repeated_folios(table)):
        named = ", ".join(folios[:10]) + (f" y {len(folios) - 10} más" if len(folios) > 10 else "")
        st.warning(f"Folio repetido en {SHEET_ESTATUS}: {named}. Lo que cambies en esos renglones "
                   "no se guarda; corrige el folio en Google Sheets y pulsa Actualizar datos. "
                   "Los demás pedidos sí se guardan.")


def without_repeated_folios(
    baseline: pd.DataFrame, edited: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Los folios repetidos se muestran, pero no se guardan: no se sabe cuál renglón cambiar."""
    if ID_COLUMN not in baseline or ID_COLUMN not in edited:
        return baseline, edited
    repeated = repeated_folios(baseline)
    return (
        baseline[~baseline[ID_COLUMN].isin(repeated)],
        edited[~edited[ID_COLUMN].isin(repeated)],
    )


def workbench_pending_count() -> int:
    """Suma las tres tablas y las fichas: refrescar o cambiar de vista perdería todo."""
    return workbench_active_pending_count() + workbench_sent_pending_count() + workbench_paused_pending_count()


def workbench_active_pending_count() -> int:
    """La mesa activa y sus fichas, que se guardan y se descartan juntas."""
    return workbench_grid_pending_count() + order_detail.pending_count("apparatus")


def workbench_grid_pending_count(prefix: str = "workbench") -> int:
    key = st.session_state.get(f"{prefix}_editor_key", "")
    if not key:
        return 0
    state = st.session_state.get(key) or {}
    baseline = st.session_state.get(f"{prefix}_editor_baseline")
    if baseline is None or not state:
        return 0
    try:
        edited = response_frame(baseline, state, ID_COLUMN)
        return len(workbench_changes(*without_repeated_folios(baseline, edited)))
    except ValueError:
        # Un resultado incompleto tampoco debe permitir refrescar y perder ediciones.
        return 1


def workbench_sent_pending_count() -> int:
    return workbench_grid_pending_count("workbench_sent")


def workbench_paused_pending_count() -> int:
    return workbench_grid_pending_count("workbench_paused")


def workbench_archive_pending() -> bool:
    """Hay etapas elegidas sin guardar en Enviados o Pausados; cualquier otro guardado las borraría."""
    return workbench_sent_pending_count() + workbench_paused_pending_count() > 0


def workbench_has_pending_edits() -> bool:
    return workbench_pending_count() > 0


def style_workbench_cell(value: Any, column: str) -> str:
    palette = WORKBENCH_SIGNAL_COLORS if column == "SEMÁFORO" else SHEET_STYLE_COLORS.get(column, {})
    colors = palette.get(workbench_cell_value(column, value))
    return f"background-color: {colors[0]}; color: {colors[1]}; font-weight: 600" if colors else ""


@st.cache_data(ttl=3600)
def read_workbench_form_catalog(spreadsheet_id: str) -> dict:
    spreadsheet = get_spreadsheet_by_id(spreadsheet_id)
    metadata = run_gsheets_request(lambda: spreadsheet.fetch_sheet_metadata(params={
        "includeGridData": "true", "ranges": "'ESTATUS APARATOS'!A2:AI12",
        "fields": "sheets(properties(title),tables(range,columnProperties(columnName,dataValidationRule)),data(startRow,rowData(values(formattedValue,dataValidation))))",
    }))
    return order_detail.parse_sheet_catalogs(metadata, canonical_column_name).get(SHEET_ESTATUS, {})


def get_workbench_form_catalog() -> dict:
    if "apparatus_form_catalog" not in st.session_state:
        try:
            catalog = read_workbench_form_catalog(st.secrets["gsheets"]["sheet_id"])
        except Exception:
            catalog = {}
            st.warning("No se pudieron consultar las listas de Sheets. Se usarán las opciones disponibles en la app.")
        st.session_state["apparatus_form_catalog"] = {**SELECTBOX_OPTIONS_BY_COLUMN, **catalog}
    # Aparatos mantiene su lista original. Tampoco reutilizar opciones añadidas
    # por la versión anterior que puedan seguir guardadas en esta sesión.
    return {**st.session_state["apparatus_form_catalog"], "VENDEDOR": list(VENDEDOR_OPTIONS)}


def workbench_batch_stages(selected: pd.DataFrame, current_user: str) -> list[str]:
    return order_detail.common_stages(selected,
        lambda row: [normalize_status_alias(value) for value in workbench_stage_options(row, current_user)],
        STATUS_COLUMN, normalize_status_alias)


def workbench_form_option_label(column: str, value: str) -> str:
    label = display_selectbox_value(column, value)
    if label == value:
        icon = FIELD_LABEL_DISPLAY.get(column, "🔹").split()[0]
        return f"{icon} {value}"
    return label


def workbench_stage_hint(row: pd.Series, current_user: str) -> str:
    """Ayuda del campo STATUS: hasta dónde puede mover el usuario la etapa guardada."""
    apparatus, status = row.get(APARATO_COLUMN, ""), row[STATUS_COLUMN]
    targets = [target for target in get_allowed_next_statuses(apparatus, status, current_user)
               if target != status and is_transition_allowed_for_user(current_user, status, target, apparatus)]
    if targets:
        return "Siguiente etapa y alternativas permitidas desde la etapa guardada: " + " · ".join(display_selectbox_value(STATUS_COLUMN, value) for value in targets)
    return "Tu usuario no puede mover este pedido desde su etapa actual."


def verify_invoice_case(identifier: str) -> None:
    read_sheet_df.clear(SHEET_ESTATUS)
    case_invoices.require_unique_case(canonical_workbench_df(read_sheet_df(SHEET_ESTATUS)), identifier, ID_COLUMN)


def render_case_search(current_user: str) -> None:
    case_search.render(current_user, namespace="aparatos",
        load_cases=lambda: case_search.source_cases(canonical_workbench_df(read_sheet_df(SHEET_ESTATUS)), "aparatos", ID_COLUMN),
        verify_case=lambda _, identifier: verify_invoice_case(identifier), rerun=rerun_active_tab)


WORKBENCH_SCHEDULE_CHIPS = (
    ("PRÓXIMA FECHA", "📅 Próxima fecha", ("#E0F2FE", "#075985")),
    ("ENTREGA ESTIMADA", "🚚 Entrega estimada", ("#CCFBF1", "#115E59")),
)


def workbench_schedule_chips(row: pd.Series) -> list[tuple[str, tuple[str, str]]]:
    """Chips de la ficha con la próxima fecha y la entrega estimada del pedido."""
    return [(f"{label}: {clean_cell(row.get(column, '')).strip() or '—'}", colors)
            for column, label, colors in WORKBENCH_SCHEDULE_CHIPS if column in row.index]


def render_workbench_order_editor(row: pd.Series, current_user: str) -> None:
    view_only = not can_edit_orders(current_user)
    archive_pending = workbench_archive_pending()
    if archive_pending:
        st.caption("Guarda o descarta primero los cambios pendientes en Enviados o Pausados.")
    catalog = dict(get_workbench_form_catalog())
    candidate = order_detail.stage_source(row, "apparatus", ID_COLUMN, STATUS_COLUMN)
    catalog[APARATO_COLUMN] = list(APARATO_OPTIONS)
    catalog[STATUS_COLUMN] = list(dict.fromkeys([candidate.get(STATUS_COLUMN, ""),
        *[normalize_status_alias(value) for value in workbench_stage_options(candidate, current_user)]]))
    manual_options = [normalize_status_alias(value) for value in workbench_manual_stage_options(candidate, current_user)]
    # FECHA PARA ENTREGA se muestra en la ficha sólo como texto: la calcula la hoja.
    readonly = [column for column in ESTATUS_FORMULA_COLUMNS if column in row.index]
    fields = order_detail.detail_columns(row.index,
        workbench_editable_columns("Admin" if view_only else current_user, row.index) | set(readonly), BUSINESS_ORDER)
    result = order_detail.render_editor(row, namespace="apparatus", id_column=ID_COLUMN,
        columns=fields, readonly=readonly, catalog=catalog, labels=FIELD_LABEL_DISPLAY,
        option_label=workbench_form_option_label, palettes=SHEET_STYLE_COLORS,
        primary=BUSINESS_ORDER, required=(STATUS_COLUMN,), constrained=(STATUS_COLUMN,),
        expanded_catalog={STATUS_COLUMN: manual_options},
        blocked=archive_pending, view_only=view_only,
        # También suelta la fotografía: tras un choque se muestra el dato de la otra persona.
        on_discard=lambda: discard_workbench_table("workbench"),
        multiple={APARATO_COLUMN, *dropdown_fields.multiple_columns(catalog, pd.DataFrame([row]))},
        multi_codecs={APARATO_COLUMN: (lambda value, _: apparatus_components(value),
                                      lambda values: canonical_apparatus_value(" + ".join(values)))},
        equivalent=values_equivalent_for_column, parse_date=parse_simple_date, format_date=format_sheet_date,
        datetime_columns=DATETIME_TEXT_COLUMNS, parse_datetime=parse_spanish_datetime,
        automatic_time_columns={STEFANO_SENT_COLUMN},
        format_datetime=format_sheet_datetime, now=app_now,
        section_extras={case_invoices.SERVICE_SECTION: lambda: case_invoices.render_section(
            "aparatos", str(row[ID_COLUMN]), current_user,
            verify_case=lambda: verify_invoice_case(str(row[ID_COLUMN])), rerun=rerun_active_tab)},
        hints={STATUS_COLUMN: workbench_stage_hint(row, current_user),
               **STEFANO_COLUMN_HELP, **{column: FORMULA_DELIVERY_HELP for column in readonly}})
    if result:
        baseline, delta = result
        original = pd.DataFrame([baseline])
        edited = pd.DataFrame([{**baseline, **delta}])
        target = st.session_state.get(order_detail.draft_key("apparatus"), {}).get(str(row[ID_COLUMN]), {}).get("manual_targets", {}).get(STATUS_COLUMN)
        if target and delta.get(STATUS_COLUMN) == target:
            edited.attrs["manualStageTargets"] = {str(row[ID_COLUMN]): target}
        saved, errors = order_detail.save_card("apparatus", str(row[ID_COLUMN]), delta, lambda: save_workbench_changes(
            original, edited, current_user, select_catalog=catalog))
        if saved:
            st.session_state["workbench_selected_ids"] = list(dict.fromkeys(
                [*st.session_state.get("workbench_selected_ids", []), *saved]))
            st.session_state["workbench_scroll_to_id"] = saved[0]
            rerun_active_tab()
        st.session_state.pop("workbench_feedback", None)  # Se dice aquí, junto a lo capturado.
        for error in errors:
            st.error(error)


def render_workbench_case_actions(selected: pd.DataFrame, current_user: str, pending: bool) -> None:
    detail_rows = order_detail.rows_with_drafts(selected, "apparatus", ID_COLUMN)
    if detail_rows.empty:
        st.caption("☑️ Marca un pedido para editar su ficha; marca varios para aplicar acciones en lote.")
        return
    if pending:
        st.info("Guarda o descarta los cambios de la tabla antes de usar las acciones del pedido.")
        return
    batch = st.container()  # Siempre está: si aparece o se quita lo del lote, la ficha no se vuelve a montar.
    if len(selected) > 1:
        batch.markdown(f"### Pedidos seleccionados · {len(selected)}")
    # Cualquier acción de aquí reconstruye las tablas y borraría lo elegido en Enviados o Pausados.
    form_pending = bool(order_detail.pending_count("apparatus")) or workbench_archive_pending()
    if len(selected) > 1 and not form_pending and can_edit_orders(current_user):
        with batch.expander("⚡ Cambiar etapa de los seleccionados", expanded=True):
            options = workbench_batch_stages(selected, current_user)
            target = st.selectbox("Etapa para todos", options, index=None,
                placeholder="Selecciona una etapa común", format_func=lambda value: display_selectbox_value(STATUS_COLUMN, value),
                key="apparatus_bulk_stage")
            st.caption("Sólo aparecen etapas permitidas para todos los pedidos marcados.")
            if st.button(f"Aplicar a {len(selected)} pedidos", disabled=not target, key="apparatus_bulk_apply"):
                edited = selected.copy()
                edited[STATUS_COLUMN] = target
                save_workbench_changes(selected, edited, current_user)
                rerun_active_tab()
    print_cases = selected[selected[STATUS_COLUMN].isin(USER_TAB_STATUSES["Lesly"])]
    if len(selected) > 1 and not form_pending and not print_cases.empty and user_can_edit_tab(current_user, "Lesly"):
        with batch.expander("Impresión y avance por lote", expanded=False):
            render_lesly_tab(current_user, selected_cases=print_cases)
    with batch:
        row = order_detail.choose_order(detail_rows, "apparatus", ID_COLUMN)
    if row is None:
        return
    identifier = row[ID_COLUMN]
    with st.container(border=True):
        signal = row.get("SEMÁFORO", "")
        order_detail.render_header("apparatus", order_detail.order_title(row), [
            (display_selectbox_value(STATUS_COLUMN, row[STATUS_COLUMN]),
             SHEET_STYLE_COLORS[STATUS_COLUMN].get(row[STATUS_COLUMN], ("#EDE9FE", "#4C1D95"))),
            (signal, WORKBENCH_SIGNAL_COLORS.get(signal, WORKBENCH_SIGNAL_COLORS["⚪ Sin medición"])),
            *workbench_schedule_chips(row),
        ], workbench_signal_detail(signal, row.get("DETALLE SEMÁFORO", "")))
        timed_id, timer_note = st.session_state.pop("stage_timer_note", ("", ""))
        if timed_id == identifier:
            st.success(timer_note)
        render_workbench_order_editor(row, current_user)
        if (len(selected) <= 1 and row[STATUS_COLUMN] == "LISTO P/SINTERIZADO"
                and not is_case_marked_for_printing(row)
                and user_can_edit_tab(current_user, "Lesly")):
            if st.button("🖨️ Registrar impresión", key=f"detail_print_{identifier}", disabled=form_pending,
                         help="Registra la fecha y hora de impresión. Después cambia STATUS en esta ficha y guarda el pedido."):
                result = mark_case_for_printing(identifier, row, current_user)
                if result["success"]:
                    clear_sheet_data_cache()
                    reset_workbench()
                    st.session_state["workbench_feedback"] = ([identifier], [])
                    rerun_active_tab()
                else:
                    st.error(result["message"])
        times = st.session_state.get("workbench_snapshot", {}).get("times", pd.DataFrame())
        file_urls = list(filter(None, map(
            order_file_url, latest_estefano_files_from_frame(identifier, times).splitlines())))
        for number, url in enumerate(file_urls, start=1):
            st.link_button("Abrir archivo del pedido" + (f" {number}" if len(file_urls) > 1 else ""), url)
        if not form_pending and row[STATUS_COLUMN] in PLANNING_STATUSES and user_can_edit_tab(current_user, "Jime"):
            with st.expander("Archivos de planeación y diseño", key=f"detail_files_{identifier}", on_change="rerun") as files:
                if files.open:
                    render_estefano_shipping_tab(current_user, True, selected_row=row)
        if not form_pending and row[STATUS_COLUMN] in PAYMENT_STATUSES and user_can_edit_tab(current_user, "Pagos"):
            with st.expander("Registrar y autorizar pago", key=f"detail_payment_{identifier}", on_change="rerun") as payment:
                if payment.open:
                    render_pagos_tab(current_user, selected_row=row)
        with st.expander("🛠️ Historial y opciones avanzadas", expanded=False):
            if not form_pending and can_initialize_stage_timer(row, current_user):
                st.caption("Úsalo si falta el inicio o hay registros inconsistentes. Mantiene la etapa actual, "
                           "cierra las mediciones abiertas e inicia una nueva desde ahora. "
                           "No recupera el tiempo transcurrido anteriormente; la acción queda en el historial."
                           + (f" En las etapas de Stefano puede contar desde {STEFANO_SENT_COLUMN}."
                              if stage_role(row[STATUS_COLUMN]) == "planner" else ""))
                if st.button("⏱️ Iniciar conteo de esta etapa desde ahora", key=f"repair_apparatus_{identifier}",
                             help="No cambia el STATUS; cierra mediciones incoherentes y comienza a contar desde ahora."):
                    problem = initialize_stage_timer(identifier=identifier, row=row, current_user=current_user)
                    if problem:
                        st.error(problem)
                    else:
                        rerun_active_tab()
            st.markdown("#### 🕘 Historial del pedido")
            history = canonical_workbench_df(times)
            if ID_COLUMN in history:
                history = history[history[ID_COLUMN] == identifier]
            fields = [column for column in [STATUS_COLUMN, "USUARIO", "FECHA_INICIO", "HORA_INICIO",
                      "FECHA_FIN", "HORA_FIN", "COMENTARIOS_CAMBIO"] if column in history]
            if history.empty:
                st.info("Este pedido aún no tiene historial de tiempos registrado.")
            else:
                st.dataframe(history[fields], hide_index=True, use_container_width=True)


def workbench_apparatus_options(table: pd.DataFrame) -> list[str]:
    """Componentes de aparato presentes, en el orden del catálogo."""
    if APARATO_COLUMN not in table:
        return []
    return sorted(
        {component for value in table[APARATO_COLUMN] for component in apparatus_components(value)},
        key=lambda option: APARATO_OPTIONS.index(option) if option in APARATO_OPTIONS else len(APARATO_OPTIONS),
    )


def filter_workbench_cases(table: pd.DataFrame, *, search: str = "", apparatuses: Any = ()) -> pd.DataFrame:
    """Buscador y filtro por aparato compartidos por la mesa activa y Enviados."""
    filtered = table.copy()
    if search and not filtered.empty:
        search_columns = [column for column in [ID_COLUMN, APARATO_COLUMN, "NOMBRE DOCTOR", "NOMBRE PACIENTE"] if column in table]
        filtered = filtered[filtered[search_columns].apply(lambda row: normalize_text(search) in normalize_text(" ".join(row)), axis=1)]
    if apparatuses and APARATO_COLUMN in filtered and not filtered.empty:
        selected = {normalize_text(value) for value in apparatuses}
        filtered = filtered[filtered[APARATO_COLUMN].map(
            lambda value: bool(selected & {normalize_text(component) for component in apparatus_components(value)})
        )]
    return filtered


def set_workbench_signal_filter(signal: str) -> None:
    """Actualiza el semáforo desde las tarjetas superiores."""

    st.session_state[WORKBENCH_SIGNAL_FILTER_KEY] = (
        signal if signal in {"Todos", *WORKBENCH_SIGNAL_COLORS} else "Todos"
    )


def current_workbench_signal_filter() -> str:
    signal = st.session_state.get(WORKBENCH_SIGNAL_FILTER_KEY, "Todos")
    if signal not in {"Todos", *WORKBENCH_SIGNAL_COLORS}:
        signal = "Todos"
        st.session_state[WORKBENCH_SIGNAL_FILTER_KEY] = signal
    return signal


def render_workbench_signal_cards(table: pd.DataFrame, paused_count: int, pending: bool) -> str:
    """Convierte los contadores en filtros de semáforo de un solo clic."""

    selected = current_workbench_signal_filter()
    cards = [
        ("total", "🦷 Pedidos activos", "Todos", len(table)),
        ("red", "🔴 Atrasado", "🔴 Atrasado", int(table["SEMÁFORO"].eq("🔴 Atrasado").sum())),
        ("amber", "🟡 Por vencer", "🟡 Por vencer", int(table["SEMÁFORO"].eq("🟡 Por vencer").sum())),
        ("green", "🟢 En tiempo", "🟢 En tiempo", int(table["SEMÁFORO"].eq("🟢 En tiempo").sum())),
        ("gray", "⚪ Sin medición", "⚪ Sin medición", int(table["SEMÁFORO"].eq("⚪ Sin medición").sum())),
        ("paused", "🚫 Confección en pausa", "🚫 Confección en pausa", paused_count),
    ]
    for column, (tone, label, signal, value) in zip(st.columns(len(cards)), cards):
        with column.container(key=f"lab_signal_{tone}"):
            st.button(
                f"{label}\n\n**{value}**",
                key=f"workbench_signal_card_{tone}",
                type="primary" if selected == signal else "secondary",
                disabled=pending,
                use_container_width=True,
                on_click=set_workbench_signal_filter,
                args=(signal,),
                help="Mostrar todos los pedidos" if signal == "Todos" else f"Filtrar por {label}",
            )
    return selected


def render_paused_workbench(
    table: pd.DataFrame, current_user: str, *, scroll_into_view: bool = False
) -> None:
    """Muestra el archivo temporal y permite devolver cada caso a su flujo."""
    table = recent_first(table)
    paused_pending = workbench_paused_pending_count() > 0
    if paused_pending and not st.session_state.get("workbench_paused_expanded"):
        # Cerrar el expander desmonta la grilla; si hay cambios de etapa sin
        # guardar se perderían en silencio. Se mantiene abierto hasta que el
        # usuario guarde o descarte.
        st.session_state["workbench_paused_expanded"] = True
        st.toast("Tienes cambios sin guardar en Confección en pausa: vuelve a abrirla para guardarlos o descartarlos.", icon="⚠️")
    if "workbench_paused_expanded" in st.session_state:
        # Se vuelve a escribir para que siga abierta cuando al reactivar cambia la cantidad de su título.
        st.session_state["workbench_paused_expanded"] = st.session_state["workbench_paused_expanded"]
    st.markdown('<div id="confeccion-en-pausa"></div>', unsafe_allow_html=True)
    # on_change="rerun" hace que abrir/cerrar dispare una corrida real de
    # Python en vez de un simple toggle de CSS en el navegador. Sin esto, la
    # grilla se monta con el expander todavía colapsado (ancho cero) y sólo
    # queda visible una línea vertical vacía al abrirlo manualmente.
    expander = st.expander(
        f"🚫 Confección en pausa · {len(table)} pedido(s)",
        expanded=False,  # Fijo: si cambiara, tras un reinicio la sección volvería cerrada.
        key="workbench_paused_expanded",
        on_change="rerun",
    )
    with expander:
        if not expander.open:
            return
        if scroll_into_view:
            components.html(
                """<script>
                setTimeout(() => {
                  const summaries = [...window.parent.document.querySelectorAll('details summary')];
                  const target = summaries.find(node => node.textContent.includes('Confección en pausa'));
                  if (target) target.scrollIntoView({behavior: 'smooth', block: 'start'});
                }, 150);
                </script>""",
                height=0,
            )
        st.caption(
            "Estos pedidos están archivados hasta nuevo aviso. Cambia la etapa para "
            "reactivarlos y devolverlos automáticamente a la lista principal."
        )
        if table.empty:
            st.info("No hay pedidos en confección en pausa.")
            return
        grid = workbench_display_df(table)
        grid.insert(0, "SELECCIONAR", False)
        options = workbench_grid_options(grid, table, current_user)
        for column in options["columnDefs"]:
            if column["field"] not in {"SELECCIONAR", STATUS_COLUMN}:
                column["editable"] = False
        order_detail.lock_grid(options, bool(order_detail.pending_count("apparatus")))
        key = f"workbench_paused_grid_{current_user}_{st.session_state.get('workbench_paused_revision', 0)}"
        st.session_state["workbench_paused_editor_key"] = key
        st.session_state["workbench_paused_editor_baseline"] = grid.copy()
        edited, _ = render_grid(grid, options, key)
        if can_edit_orders(current_user):
            warn_repeated_folios(grid)
        baseline, reactivated = without_repeated_folios(grid, edited)
        try:
            changes = workbench_changes(baseline, reactivated)
        except ValueError as exc:
            st.error(str(exc))
            changes = []
        invalid = [identifier for identifier, delta in changes if set(delta) != {STATUS_COLUMN}]
        if invalid:
            st.error("En el archivo de pausados sólo se puede cambiar la etapa.")
        status_changes = [
            (identifier, delta) for identifier, delta in changes
            if set(delta) == {STATUS_COLUMN}
        ]
        # Guardar reconstruye todas las tablas; no debe borrar ediciones de las otras.
        other_pending = workbench_active_pending_count() + workbench_sent_pending_count() > 0
        save_column, discard_column, count_column = st.columns([1.5, 1.3, 3.2])
        if save_column.button(
            "Guardar y reactivar",
            key="save_paused_workbench",
            type="primary",
            disabled=not can_edit_orders(current_user) or not status_changes or bool(invalid) or other_pending,
            use_container_width=True,
        ):
            save_workbench_changes(baseline, reactivated, current_user)
            rerun_active_tab()
        discard_column.button(
            "Descartar cambios", key="discard_paused_workbench", disabled=not paused_pending,
            use_container_width=True, on_click=discard_workbench_table, args=("workbench_paused",),
        )
        if other_pending:
            count_column.caption("Se guarda una tabla a la vez: descarta aquí o en la tabla principal, su ficha o Enviados.")
        else:
            count_column.caption(f"{len(changes)} pedidos con cambios de etapa")


def render_sent_workbench(table: pd.DataFrame, current_user: str) -> None:
    """Permite registrar la encuesta o reactivar un pedido desde Enviados."""
    can_reactivate = current_user in UNRESTRICTED_STAGE_USERS
    form_pending = order_detail.pending_count("apparatus") > 0
    # Guardar reconstruye todas las tablas; no debe borrar ediciones de arriba.
    other_pending = workbench_active_pending_count() + workbench_paused_pending_count() > 0
    sent_pending = workbench_sent_pending_count() > 0
    if "workbench_sent_feedback" in st.session_state:
        saved, errors = st.session_state.pop("workbench_sent_feedback")
        if saved:
            st.toast(f"Etapa guardada: {', '.join(saved)}.", icon="✅")
        st.session_state["workbench_sent_save_errors"] = errors
    for error in st.session_state.get("workbench_sent_save_errors", []):
        st.error(error)
    expander_key = "workbench_sent_expanded"
    if sent_pending and not st.session_state.get(expander_key):
        # Cerrar el expander desmontaría la grilla y las etapas elegidas se
        # perderían en silencio; se mantiene abierto hasta guardar o descartar.
        st.session_state[expander_key] = True
        st.toast("Tienes cambios sin guardar en Enviados: vuelve a abrirlo para guardarlos o descartarlos.", icon="⚠️")
    # on_change="rerun": la grilla se monta con el expander ya abierto, no con ancho cero.
    with st.expander(
        f"🚚 Enviados · {len(table)} pedido(s)",
        expanded=False,
        key=expander_key,
        on_change="rerun",
    ) as archive:
        if not archive.open:
            return
        st.caption(
            "Los pedidos se archivan desde Producto enviado. Cambia la etapa a Envío de encuesta "
            "y pulsa Guardar etapas: permanecerán aquí. Si eliges una etapa de trabajo, "
            "el pedido volverá a la tabla principal."
            if can_reactivate
            else "Histórico de pedidos enviados (Enviado, Producto enviado y Envío de encuesta). "
                 "Sólo Admin, Jime y Lesly pueden cambiar sus etapas."
        )
        if table.empty:
            st.info("Todavía no hay pedidos enviados.")
            return
        filters = st.columns([2.2, 1.5])
        search = filters[0].text_input(
            "Buscar pedido", placeholder="Folio, doctor, paciente o aparato",
            disabled=sent_pending, key=held("workbench_sent_search", sent_pending),
        )
        apparatuses = filters[1].multiselect(
            "Aparato", workbench_apparatus_options(table),
            disabled=sent_pending, key=held("workbench_sent_apparatus", sent_pending),
        )
        filtered = recent_first(filter_workbench_cases(table, search=search, apparatuses=apparatuses))
        st.caption(
            f"{len(filtered)} de {len(table)} pedidos enviados · Sólo se edita la etapa; se ofrece "
            "Envío de encuesta o una etapa de trabajo del flujo del aparato."
        )
        if filtered.empty:
            st.info("No hay pedidos enviados que coincidan con la búsqueda.")
            return
        grid = workbench_display_df(filtered)
        signature = hashlib.sha256(json.dumps([
            current_user, st.session_state.get("workbench_sent_revision", 0), search, apparatuses,
        ], sort_keys=True).encode()).hexdigest()[:16]
        key = f"workbench_sent_grid_{signature}"
        st.session_state["workbench_sent_editor_key"] = key
        st.session_state["workbench_sent_editor_baseline"] = grid.copy()
        options = workbench_sent_grid_options(grid, filtered, current_user)
        order_detail.lock_grid(options, form_pending)
        edited, _ = render_grid(grid, options, key)
        if can_reactivate:
            warn_repeated_folios(grid)
        baseline, reactivated = without_repeated_folios(grid, edited)
        try:
            changes = workbench_changes(baseline, reactivated)
        except ValueError as exc:
            st.error(str(exc))
            changes = []
        save_column, discard_column, count_column = st.columns([1.5, 1.3, 3.2])
        if save_column.button(
            "Guardar etapas", type="primary",
            disabled=not changes or other_pending or not can_reactivate,
            use_container_width=True, key="workbench_sent_save",
        ):
            save_workbench_changes(baseline, reactivated, current_user, reactivate=True)
            rerun_active_tab()
        discard_column.button(
            "Descartar cambios", disabled=not changes and not sent_pending,
            use_container_width=True, key="workbench_sent_discard",
            on_click=discard_workbench_table, args=("workbench_sent",),
        )
        if other_pending:
            count_column.caption("Se guarda una tabla a la vez: descarta aquí o en la tabla principal, su ficha o Pausados.")
        else:
            count_column.caption(f"{len(changes)} pedidos con cambios de etapa")


def render_workbench(current_user: str) -> None:
    """Renderiza Seguimiento dentro del fragmento de la pestaña activa."""
    snapshot = st.session_state.get("workbench_snapshot")
    if snapshot is not None and snapshot.get("user") != current_user:
        order_detail.clear_drafts("apparatus")
    # Las sesiones que ya estaban abiertas antes de incorporar el archivo de
    # pausados (o el histórico de Enviados) conservan una fotografía con el
    # formato anterior. Obliga a reconstruirla para que esos casos no sigan
    # apareciendo en la principal mientras el contador muestra cero.
    if (
        snapshot is None
        or snapshot.get("user") != current_user
        or "paused_table" not in snapshot
        or "sent_table" not in snapshot
        or "times" not in snapshot
        or snapshot.get("sent_statuses") != WORKBENCH_SENT_STATUSES
    ):
        estatus = read_sheet_df(SHEET_ESTATUS)
        tiempos = read_sheet_df(SHEET_TIEMPOS)
        order_ids = estatus.get(ID_COLUMN, pd.Series(dtype=str)).tolist()
        # Estos logs ya se resolvieron contra la hoja completa al leerla;
        # volver a resolver sólo contra activos podría unir folios ambiguos.
        latest = latest_history_activity(tiempos, ID_COLUMN, order_ids, resolve_legacy=False)
        table = build_workbench_table(estatus, tiempos, latest)
        paused_table = build_workbench_table(estatus, tiempos, latest, paused_only=True)
        snapshot = {"user": current_user, "table": table, "paused_table": paused_table,
                    "sent_table": with_history_activity(sent_workbench_cases(estatus), tiempos, ID_COLUMN,
                                                        latest=latest),
                    "times": tiempos, "at": app_now(), "activity_order_ids": order_ids,
                    "activity_order_version": ACTIVITY_ORDER_VERSION,
                    "repeated_folios": {folio for folio, times in Counter(
                        clean_cell(value).strip() for value in order_ids).items() if folio and times > 1},
                    # ensure_unique_column_names numera los repetidos: «STATUS_2».
                    "repeated_titles": [column for column in (ID_COLUMN, STATUS_COLUMN) if f"{column}_2" in estatus],
                    "sent_statuses": WORKBENCH_SENT_STATUSES}
        st.session_state["workbench_snapshot"] = snapshot
    if snapshot.get("activity_order_version") != ACTIVITY_ORDER_VERSION:
        all_ids = snapshot.get("activity_order_ids", [value for key in ("table", "paused_table", "sent_table")
                                                    for value in snapshot[key].get(ID_COLUMN, [])])
        latest = latest_history_activity(snapshot["times"], ID_COLUMN, all_ids, resolve_legacy=False)
        for key in ("table", "paused_table", "sent_table"):
            snapshot[key] = with_history_activity(snapshot[key], snapshot["times"], ID_COLUMN, latest=latest)
        snapshot["activity_order_version"] = ACTIVITY_ORDER_VERSION
    table = snapshot["table"]
    paused_table = snapshot.get("paused_table", table.iloc[0:0])
    pending_count = workbench_pending_count()
    pending = pending_count > 0
    if initialize_recent_order(st.session_state, "workbench_order", pending=pending):
        st.session_state["workbench_revision"] = st.session_state.get("workbench_revision", 0) + 1
    heading, refresh = st.columns([5, 1])
    with heading:
        st.caption(f"{current_user} · Datos consultados {snapshot['at']:%d/%m/%Y %H:%M} · Hora de Ciudad de México")
    with refresh:
        if st.button("Actualizar datos", disabled=pending, use_container_width=True):
            st.session_state.pop("apparatus_form_catalog", None)
            read_workbench_form_catalog.clear()
            read_forms_responses_df.clear()
            read_process_matrix_values.clear()
            forget_worksheets()
            clear_sheet_data_cache()
            reset_workbench()
            rerun_active_tab()
    if "workbench_feedback" in st.session_state:
        saved, errors = st.session_state.pop("workbench_feedback")
        if saved:
            st.toast("Guardado: " + ", ".join(saved), icon="✅")
        if errors:
            st.session_state["workbench_save_errors"] = errors
    # Envío/entrega de Stefano que la app registró sola al cambiar de etapa: un
    # solo aviso aunque se hayan cambiado varios pedidos a la vez.
    notes = st.session_state.pop("status_change_notes", [])
    if notes:
        shown = notes[:5] + ([f"… y {len(notes) - 5} más"] if len(notes) > 5 else [])
        st.toast("  \n".join(shown), icon="🚚", duration="long")
    if "nuevo" in USER_VISIBLE_TABS.get(current_user, []):
        with st.expander("➕ Nuevo pedido", expanded=False,
                         key="apparatus_new_order_expander", on_change="rerun") as new_order:
            if new_order.open:
                render_nuevo_pedido_tab(blocked=pending)
    signal = render_workbench_signal_cards(table, len(paused_table), pending)
    previous_signal = st.session_state.get("workbench_signal_filter_previous")
    if signal == "🚫 Confección en pausa" and previous_signal != "🚫 Confección en pausa":
        # Sólo se fuerza a abrir al seleccionar la tarjeta (transición), no en
        # cada rerun; si no, el usuario nunca podría cerrar el expander
        # manualmente mientras ese filtro siga activo.
        st.session_state["workbench_paused_expanded"] = True
    st.session_state["workbench_signal_filter_previous"] = signal
    st.caption("Selecciona una tarjeta para filtrar · Verde: menos del 80% del plazo · Amarillo: 80–99% · Rojo: plazo agotado · Gris: sin datos suficientes · Pausa: archivo temporal. "
               "Se conservan los plazos hábiles de lunes a viernes y las alertas especiales de pagos.")
    if repeated := snapshot.get("repeated_titles"):
        st.error(f"Está repetido el título {' y '.join(repeated)} en la fila 2 de {SHEET_ESTATUS}, por eso los pedidos "
                 "no aparecen bien. Corrígelo en Google Sheets y pulsa Actualizar datos.")
    elif table.empty:
        columns = list(read_sheet_df(SHEET_ESTATUS).columns)
        missing = [column for column in (ID_COLUMN, STATUS_COLUMN) if not get_header_position(columns, column)]
        if missing and columns:
            st.error(f"No encontré el título {' ni '.join(missing)} en la fila 2 de {SHEET_ESTATUS}, por eso no "
                     "aparecen los pedidos. Corrígelo en Google Sheets y pulsa Actualizar datos.")
        else:
            st.info("No hay pedidos activos para mostrar.")
    # Siempre ocupa el mismo espacio: editar una celda no empuja la tabla.
    bar_text = ("👁️ Puedes consultar los pedidos y agregar nuevos; los pedidos existentes son de sólo lectura."
                if not can_edit_orders(current_user) else
                f"✏️ {pending_count} pedidos con cambios · Guarda o descarta para habilitar los filtros."
                if pending else "✨ Marca un pedido en Abrir para editarlo en una ficha amplia debajo de la tabla.")
    bar_class = "is-pending" if pending else "is-ready"
    st.markdown(f'<div class="lab-edit-bar {bar_class}" role="status">{bar_text}</div>', unsafe_allow_html=True)
    filters = st.columns([2.2, 1.6, 1.2, 1.2])
    search = filters[0].text_input("Buscar pedido", placeholder="Folio, doctor, paciente o aparato", disabled=pending, key=held("workbench_search", pending))
    apparatuses = filters[1].multiselect(
        "Aparato",
        workbench_apparatus_options(table),
        disabled=pending,
        key=held(f"workbench_filter_{APARATO_COLUMN}", pending),
        help="Puedes elegir uno o varios, por ejemplo TIGER + DISTALIZADOR.",
    )
    owner_values = sorted({clean_cell(value).strip() for value in table["RESPONSABLE"] if clean_cell(value).strip()})
    owner_options = ["Todos", *owner_values]
    owner_default = workbench_default_owner(current_user, owner_values)
    # En una sesión nueva el navegador trae lo que se había elegido: ahí sólo se propone el de siempre.
    new_session = "workbench_owner_active_user" not in st.session_state
    if not new_session and (st.session_state["workbench_owner_active_user"] != current_user
                            or st.session_state.get("workbench_owner") not in owner_options):
        st.session_state["workbench_owner"] = owner_default
    st.session_state["workbench_owner_active_user"] = current_user
    owner = filters[2].selectbox("Responsable", owner_options, disabled=pending, key=held("workbench_owner", pending),
                                 index=owner_options.index(owner_default) if new_session else 0)
    priority = filters[3].selectbox("Orden", ORDER_MODES, disabled=pending, key=held("workbench_order", pending))
    more_filters = st.columns(3)
    chosen = {APARATO_COLUMN: apparatuses}
    for container, column in zip(more_filters, [STATUS_COLUMN, "VENDEDOR", "PAGO"]):
        options = sorted(set(table[column].str.strip()) - {""}) if column in table else []
        chosen[column] = container.multiselect(column.title(), options, disabled=pending,
                                              format_func=lambda value, name=column: display_selectbox_value(name, value),
                                              key=held(f"workbench_filter_{column}", pending))
    filtered = filter_workbench_cases(table, search=search)
    if signal not in {"Todos", "🚫 Confección en pausa"}:
        filtered = filtered[filtered["SEMÁFORO"] == signal]
    elif signal == "🚫 Confección en pausa":
        filtered = filtered.iloc[0:0]
    if owner != "Todos":
        filtered = filtered[filtered["RESPONSABLE"] == owner]
    for column, values in chosen.items():
        if values:
            if column == APARATO_COLUMN:
                filtered = filter_workbench_cases(filtered, apparatuses=values)
            else:
                filtered = filtered[filtered[column].str.strip().isin(values)]
    if priority == RECENT_FIRST:
        filtered = recent_first(filtered)
    elif priority == URGENT_FIRST:
        filtered = filtered.sort_values("SEMÁFORO", key=lambda col: col.map(workbench_signal_rank), kind="stable")
    filtered = filtered.reset_index(drop=True)
    visibility = st.columns([2, 7])
    hide_automatic = visibility[0].checkbox(
        "Ocultar automáticas", disabled=pending, key=held("workbench_hide_automatic", pending),
        help="Oculta las columnas que la app llena o calcula; Folio permanece visible.",
    )
    legend = (
        '<div class="lab-column-legend"><span class="readonly">🔒 Fijas: Folio, Semáforo y columnas principales</span>'
        '<span class="editable">✎ Editable manual</span>'
        '<span class="auto-editable">✎⚙ Editable automática</span>'
        '<span class="automatic">⚙ Cálculo automático</span></div>'
    )
    visibility[1].markdown(legend if can_edit_orders(current_user) else
        '<div class="lab-column-legend"><span class="readonly">🔒 Pedidos de sólo lectura</span></div>', unsafe_allow_html=True)
    st.caption(f"{len(filtered)} de {len(table)} pedidos · "
               + ("Lo último guardado aparece arriba. " if priority == RECENT_FIRST else "") + (
               "Marca un pedido en Abrir para consultar su ficha, archivos e historial."
               if not can_edit_orders(current_user) else
               "Pulsa una celda para editar. Cada pedido muestra sus siguientes etapas permitidas. "
               "En las fechas, elige calendario o Ahora; después pulsa Guardar cambios. "
               "Para personalizar la tabla, arrastra un encabezado y pulsa Guardar orden cuando se active."))
    if not filtered.empty:
        grid = workbench_display_df(filtered)
        grid.insert(0, "SELECCIONAR", grid[ID_COLUMN].isin(st.session_state.get("workbench_selected_ids", [])))
        signature = hashlib.sha256(json.dumps([current_user, st.session_state.get("workbench_revision", 0),
                                              search, signal, owner, priority, chosen,
                                              hide_automatic], sort_keys=True).encode()).hexdigest()[:16]
        key = f"workbench_grid_{signature}"
        st.session_state["workbench_editor_key"] = key
        st.session_state["workbench_editor_baseline"] = grid.copy()
        editable = workbench_editable_columns(current_user, grid.columns)
        hidden = set(WORKBENCH_AUTOMATIC_COLUMNS) if hide_automatic else set()
        saved_order = workbench_saved_column_order(current_user, grid.columns)
        catalog = get_workbench_form_catalog()
        config_signature = (key, tuple(saved_order))
        cached = st.session_state.get("workbench_grid_configuration")
        if not cached or cached[0] != config_signature:
            cached = (config_signature, workbench_grid_options(
                grid, filtered, current_user, preferred_order=saved_order,
                hidden_columns=hidden, select_catalog=catalog))
            # Van con la tabla nueva: quitarlos después vuelve a acomodar las columnas y cierra la celda abierta.
            cached[1]["context"].update(scrollToId=st.session_state.pop("workbench_scroll_to_id", None),
                                        scrollToColumn=st.session_state.pop("workbench_scroll_to_column", None))
            st.session_state["workbench_grid_configuration"] = cached
        grid_options = deepcopy(cached[1])
        form_pending = bool(order_detail.pending_count("apparatus"))
        order_detail.lock_grid(grid_options, form_pending)
        initial_order = normalize_column_order(
            [column["field"] for column in grid_options["columnDefs"]], grid.columns
        )
        edited, current_order = render_grid(grid, grid_options, key)
        selected_ids = edited.loc[edited["SELECCIONAR"].eq(True), ID_COLUMN]
        st.session_state["workbench_selected_ids"] = selected_ids.tolist()
        order_detail.note_selection(selected_ids.tolist(), "apparatus", edited.attrs.get("activeId"))
        selected = filtered[filtered[ID_COLUMN].isin(selected_ids) & ~filtered[ID_COLUMN].duplicated(keep=False)]
        if can_edit_orders(current_user):
            warn_repeated_folios(grid)
        baseline, corrected = without_repeated_folios(grid, edited)
        try:
            changes = workbench_changes(baseline, corrected)
        except ValueError as exc:
            st.error(str(exc))
            changes = []
        # Guardar reconstruye todas las tablas; no debe borrar lo elegido en Enviados o Pausados.
        sent_pending = workbench_sent_pending_count() > 0
        paused_pending = workbench_paused_pending_count() > 0
        save_col, discard_col, count_col, pause_col, order_col = st.columns([1.2, 1.2, 1.5, 1.7, 1.2])
        can_save = can_edit_orders(current_user) and changes and not (form_pending or sent_pending or paused_pending)
        if pressed_with_last_cell(save_col.button(
                "Guardar cambios", type="primary", disabled=not can_save, use_container_width=True,
                help="Se guarda una tabla a la vez: descarta los cambios de ésta o los de Enviados o Pausados."
                     if sent_pending or paused_pending else None),
                "workbench_save_pressed", rerun_active_tab) and can_save:
            st.session_state.pop("workbench_save_errors", None)
            changed_ids = [identifier for identifier, _ in changes]
            saved, errors = save_workbench_changes(baseline, corrected, current_user, select_catalog=catalog)
            if errors and not saved and "workbench_snapshot" in st.session_state:
                st.session_state.pop("workbench_feedback", None)  # Se dice aquí, junto a la tabla.
                for error in errors:
                    st.error(error)
            else:
                # La tabla se reconstruye por completo al guardar (nueva clave
                # de grilla); sin esto el scroll siempre vuelve al principio.
                if changed_ids:
                    st.session_state["workbench_scroll_to_id"] = (saved or changed_ids)[0]
                    st.session_state["workbench_scroll_to_column"] = edited.attrs.get("lastColumn")
                rerun_active_tab()
        discard_col.button("Descartar cambios", disabled=not workbench_active_pending_count(),
                           use_container_width=True, on_click=discard_workbench_table, args=("workbench",))
        normalized_current_order = normalize_column_order(current_order, grid.columns)
        effective_saved_order = saved_order or initial_order
        if order_col.button("Guardar orden", disabled=not can_edit_orders(current_user) or pending or normalized_current_order == effective_saved_order,
                            use_container_width=True,
                            help="Se activa después de mover una columna y guarda el acomodo en PREFERENCIAS APP sólo para tu usuario."):
            ok, message = save_user_column_order(current_user, normalized_current_order, grid.columns)
            if ok:
                st.session_state[f"workbench_saved_column_order_{current_user}"] = normalized_current_order
                st.toast(message, icon="✅")
            else:
                st.error(message)
        if pause_col.button(
            "Confección en pausa",
            disabled=(not can_edit_orders(current_user) or bool(changes) or form_pending or sent_pending
                      or paused_pending or selected.empty),
            use_container_width=True,
            help="Archiva temporalmente todos los pedidos marcados en la columna Abrir.",
        ):
            pause_workbench_cases(selected_ids, filtered, current_user)
            rerun_active_tab()
        count_col.caption(f"{len(changes) + order_detail.pending_count('apparatus')} pedidos con cambios pendientes"
                          + nothing_left(key, edited, changes), unsafe_allow_html=True)
        for error in st.session_state.get("workbench_save_errors", []):
            st.error(error)
        render_workbench_case_actions(selected, current_user, bool(changes))
    else:
        st.info("No hay pedidos que coincidan con los filtros.")
        for error in st.session_state.get("workbench_save_errors", []):
            st.error(error)
    # Si el pedido salió del filtro no hubo ficha donde decirlo: más tarde, en otra etapa, ya no sería cierto.
    st.session_state.pop("stage_timer_note", None)

    render_paused_workbench(
        paused_table,
        current_user,
        scroll_into_view=signal == "🚫 Confección en pausa",
    )
    render_sent_workbench(snapshot["sent_table"], current_user)


def workbench_tab_options(current_user: str) -> list[str]:
    """Devuelve únicamente las pestañas de Aparatos habilitadas para el usuario."""

    legacy_tabs = USER_VISIBLE_TABS.get(current_user, [])
    labels = [APP_TAB_OPTIONS[key] for key in legacy_tabs if key != "nuevo"]
    return ["📋 Seguimiento", case_search.TAB_LABEL, *labels]


def render_workbench_auxiliary(label: str, current_user: str) -> None:
    if label == case_search.TAB_LABEL:
        render_case_search(current_user)
    elif label == APP_TAB_OPTIONS["nuevo"]:
        if workbench_has_pending_edits():
            st.info("Guarda o descarta los cambios de Seguimiento antes de crear un pedido.")
            return
        render_nuevo_pedido_tab()
    elif label == APP_TAB_OPTIONS["estefano"]:
        render_estefano_tab(current_user)
    elif label == APP_TAB_OPTIONS["jime"]:
        render_jime_tab(current_user)
    elif label == APP_TAB_OPTIONS["pagos"]:
        render_pagos_tab(current_user)
    elif label == APP_TAB_OPTIONS["lesly"]:
        render_lesly_tab(current_user)
    elif label == APP_TAB_OPTIONS["vero"]:
        render_vero_tab(current_user)
    elif label == APP_TAB_OPTIONS["alertas"]:
        render_alertas_tab(current_user)
    elif label == APP_TAB_OPTIONS["todos"]:
        render_todos_tab(current_user)
    elif label == APP_TAB_OPTIONS["procesos"]:
        render_procesos_tab()


def show_unseen_save_results() -> None:
    """Si falla la lectura que sigue a un guardado, dice qué sí quedó para que nadie lo repita.

    No los consume: el aviso normal sale con la tabla cuando se puede volver a leer.
    """
    if message := st.session_state.get("nuevo_pedido_success_message"):
        st.success(message)
    for key in ("workbench_feedback", "workbench_sent_feedback"):
        saved, errors = st.session_state.get(key, ([], []))
        if saved:
            st.success("Sí se guardó: " + ", ".join(saved))
        for error in errors:
            st.error(error)


def guard_workbench_tab_change(current_user: str) -> None:
    previous = st.session_state.get("workbench_active_tab", "📋 Seguimiento")
    key = f"lab_primary_tabs_{current_user}"
    if st.session_state.get(key) != previous and workbench_has_pending_edits():
        st.session_state[key] = previous
        st.session_state["workbench_tab_warning"] = previous


@st.fragment(key="lab_active_tab_content")
def render_workbench_tabs(current_user: str) -> None:
    """Ejecuta únicamente el contenido de la pestaña visible."""
    labels = workbench_tab_options(current_user)
    pending = workbench_has_pending_edits()
    # Arriba y fuera de las pestañas: el navegador se queda en la que se pulsó, y un
    # aviso que empuja la tabla la vuelve a montar y le hace olvidar lo editado.
    with st.container():
        if warned := st.session_state.pop("workbench_tab_warning", ""):
            st.warning(f"Tienes cambios sin guardar. Regresa a {warned} y guárdalos o descártalos "
                       "antes de cambiar de pestaña.")
    tabs = st.tabs(
        labels,
        key=f"lab_primary_tabs_{current_user}",
        on_change=guard_workbench_tab_change, args=(current_user,),
    )
    for label, tab in zip(labels, tabs):
        if not tab.open:
            continue
        with tab:
            st.session_state["workbench_active_tab"] = label
            # Aquí y no sólo en main(): los clics de una pestaña no pasan por ahí.
            try:
                # Con la tabla abierta un error la cerraría; el buscador y los Forms no usan los tiempos.
                if "workbench_snapshot" not in st.session_state and label not in (
                        case_search.TAB_LABEL, APP_TAB_OPTIONS["estefano"]):
                    ensure_tiempos_headers()
                if label == "📋 Seguimiento":
                    render_workbench(current_user)
                else:
                    render_workbench_auxiliary(label, current_user)
            except Exception as exc:
                show_unseen_save_results()
                show_load_error(exc, f"la pestaña {label}", source="CONTROL APARATOS")
        break
    forget_saved_tables()
    if not pending and workbench_has_pending_edits():
        # Al reconectarse, el navegador devuelve la tabla ya editada; Actualizar datos
        # y los filtros se dibujaron antes de saberlo y borrarían esos cambios.
        rerun_active_tab()


def normalize_workspace_view(value: Any) -> str:
    """Normaliza etiquetas y parámetros del URL a una de las tres áreas."""

    normalized = normalize_text(value)
    if "ALINEADOR" in normalized:
        return LAB_VIEW_ALIGNERS
    if "GUIA" in normalized:
        return LAB_VIEW_GUIDES
    return LAB_VIEW_APPARATUS


def current_workspace_view() -> str:
    """Inicializa la vista desde el URL y luego la conserva en la sesión."""

    if LAB_WORKSPACE_STATE_KEY not in st.session_state:
        st.session_state[LAB_WORKSPACE_STATE_KEY] = normalize_workspace_view(
            get_query_param_value("vista")
        )
    else:
        st.session_state[LAB_WORKSPACE_STATE_KEY] = normalize_workspace_view(
            st.session_state[LAB_WORKSPACE_STATE_KEY]
        )
    return st.session_state[LAB_WORKSPACE_STATE_KEY]


LAB_WORKSPACE_URL_VALUES = {
    LAB_VIEW_APPARATUS: "aparatos",
    LAB_VIEW_ALIGNERS: "alineadores",
    LAB_VIEW_GUIDES: "guias",
}


def persist_workspace_view() -> None:
    """Conserva la sección elegida en el enlace, o regresa a la anterior si tiene cambios sin guardar.

    Se revisa al elegir: editar una celda sólo vuelve a dibujar la pestaña, así
    que el selector no se entera de lo pendiente ni de que ya se guardó.
    """

    selected_view = normalize_workspace_view(
        st.session_state.get(LAB_WORKSPACE_STATE_KEY, LAB_VIEW_APPARATUS)
    )
    previous_view = normalize_workspace_view(get_query_param_value("vista"))
    if selected_view != previous_view and workspace_has_pending_edits(previous_view):
        st.session_state[LAB_WORKSPACE_STATE_KEY] = selected_view = previous_view
        st.session_state["lab_workspace_pending_notice"] = True
    st.query_params["vista"] = LAB_WORKSPACE_URL_VALUES[selected_view]


def shown_workspace_view() -> str:
    """Sólo lee la vista: current_workspace_view() la reescribe y su selector ya puede existir."""

    return normalize_workspace_view(st.session_state.get(LAB_WORKSPACE_STATE_KEY, LAB_VIEW_APPARATUS))


def workspace_has_pending_edits(selected_view: str) -> bool:
    """¿Se perdería algo sin guardar al salir de esta área?"""

    if selected_view == LAB_VIEW_APPARATUS:
        return workbench_has_pending_edits()
    if selected_view == LAB_VIEW_ALIGNERS:
        return alineadores_pg.workspace_pending_edits() > 0
    return False


def render_workspace_header() -> str:
    """Muestra identidad y selector de área dentro del recuadro principal."""

    selected_view = current_workspace_view()
    details = LAB_WORKSPACE_DETAILS[selected_view]
    with st.container(key="lab_workspace_header"):
        copy_column, switch_column = st.columns(
            [1.4, 1.15], gap="large", vertical_alignment="center"
        )
        with copy_column:
            st.markdown(
                f"""<div class="lab-workspace-brand">ARTTDLAB / LABORATORIO</div>
                <h1 class="lab-workspace-title">{details['title']}</h1>
                <p class="lab-workspace-subtitle">{details['subtitle']}</p>""",
                unsafe_allow_html=True,
            )
        with switch_column:
            st.markdown(
                '<div class="lab-workspace-switch-label">CAMBIAR VISTA</div>',
                unsafe_allow_html=True,
            )
            selected_view = st.segmented_control(
                "Vista de trabajo",
                LAB_WORKSPACE_VIEWS,
                key=LAB_WORKSPACE_STATE_KEY,
                selection_mode="single",
                required=True,
                on_change=persist_workspace_view,
                label_visibility="collapsed",
                width="stretch",
            ) or LAB_VIEW_APPARATUS
            selected_view = normalize_workspace_view(selected_view)
            st.markdown(
                f'<div class="lab-workspace-current">Vista actual: '
                f'<strong>{details["badge"]}</strong></div>',
                unsafe_allow_html=True,
            )
            if st.session_state.pop("lab_workspace_pending_notice", False):
                st.markdown(
                    '<div class="lab-workspace-pending" role="status">No se cambió de vista porque había cambios '
                    'sin guardar. Guárdalos o descártalos; si ya pulsaste Guardar, espera unos segundos.</div>',
                    unsafe_allow_html=True,
                )
    return selected_view


LAB_SHELL_PALETTES = {
    LAB_VIEW_APPARATUS: {
        "WASH1": "#DED1FF", "WASH2": "#CDEDEA", "BASE_BG": "#F1EEFA",
        "SIDEBAR_BG": "#EBE4FA", "SIDEBAR_BORDER": "#CEC0E8",
        "HEADING_COLOR": "#392365",
        "TABLIST_BG": "#E2D8F3", "TABLIST_BORDER": "#CBBDE3",
        "TAB_BG": "#F6F2FF", "TAB_BORDER": "#D5C7EC", "TAB_COLOR": "#493168",
        "TAB_HOVER_BG": "#DAD0F7", "TAB_HOVER_SHADOW": "#603BA91C",
        "TAB_ACTIVE_GRAD": "linear-gradient(110deg, #7040BD, #4E3992)",
        "TAB_ACTIVE_BORDER": "#6337A6", "TAB_ACTIVE_SHADOW": "#6943A833",
        "METRIC_BORDER": "#CDC1E6",
        "TOTAL_GRAD": "linear-gradient(120deg,#E4D6FF,#EEE7FF)",
        "TOTAL_BORDER": "#8C62D2", "TOTAL_COLOR": "#4C2883",
        "GLOW_SHADOW1": "#5C38A633", "GLOW_SHADOW2": "#3923652B",
        "CHECK_BADGE_BG": "#4F317D",
        "EDITBAR_READY_BG": "#E7DFF7", "EDITBAR_READY_COLOR": "#53357F",
        "LEGEND_EDITABLE": "#7443AA",
        "WIDGET_LABEL_COLOR": "#493064",
        "INPUT_BORDER": "#CCBDE3", "INPUT_FOCUS_RING": "#9B72D529",
        "DATAFRAME_BORDER": "#B199D4", "DATAFRAME_SHADOW": "#46307814",
        "FORM_BG": "#FAF7FF", "FORM_BORDER": "#CDBCE5",
        "EXPANDER_BG": "#F7F1FE",
        "BTN_GRAD": "linear-gradient(110deg,#7A40BE,#5942A1)", "BTN_BORDER": "#68419D",
        "BTN_SHADOW1": "#6637A82B", "BTN_SHADOW2": "#6637A84D",
        "BTN_DISABLED_BG": "#DDD2EC", "BTN_DISABLED_BORDER": "#B6A1CF", "BTN_DISABLED_COLOR": "#58436F",
        "HEADER_GRAD": "linear-gradient(115deg, #342059 0%, #633CB0 54%, #137C87 100%)",
        "HEADER_BORDER": "#9A80CD", "HEADER_SHADOW": "#39236522",
        "BRAND_TEXT": "#D5C5FA", "SUBTITLE_TEXT": "#E9E1FF",
        "SWITCH_LABEL": "#E5DAFF", "CURRENT_TEXT": "#F2ECFF",
        "TOGGLE_BTN_BG": "#302354CC", "TOGGLE_BTN_BORDER": "#CFC1ED99", "TOGGLE_HOVER_BG": "#4A3678",
        "TOGGLE_ACTIVE_BG": "#20183FCC", "TOGGLE_ACTIVE_BORDER": "#5EE3AF",
        "TOGGLE_ACTIVE_SHADOW1": "#120C2B88", "TOGGLE_ACTIVE_SHADOW2": "#5EE3AF33",
        "TOGGLE_CHECK_BG": "#37B889",
    },
    LAB_VIEW_ALIGNERS: {
        "WASH1": "#C9F3DA", "WASH2": "#CDEDEA", "BASE_BG": "#EFFBF3",
        "SIDEBAR_BG": "#E4F5EA", "SIDEBAR_BORDER": "#BFE3CC",
        "HEADING_COLOR": "#1B4B36",
        "TABLIST_BG": "#DCF2E4", "TABLIST_BORDER": "#B7DFC4",
        "TAB_BG": "#F1FCF5", "TAB_BORDER": "#C7E8D2", "TAB_COLOR": "#265C42",
        "TAB_HOVER_BG": "#CDEDD9", "TAB_HOVER_SHADOW": "#1F7A501C",
        "TAB_ACTIVE_GRAD": "linear-gradient(110deg, #159A66, #0C6E4A)",
        "TAB_ACTIVE_BORDER": "#0E8358", "TAB_ACTIVE_SHADOW": "#12965F33",
        "METRIC_BORDER": "#B9E4CB",
        "TOTAL_GRAD": "linear-gradient(120deg,#CFF3DE,#E7FBF0)",
        "TOTAL_BORDER": "#3FAE7B", "TOTAL_COLOR": "#0F6B44",
        "GLOW_SHADOW1": "#1F8F5C33", "GLOW_SHADOW2": "#0E402B2B",
        "CHECK_BADGE_BG": "#0E6B47",
        "EDITBAR_READY_BG": "#DFF5E7", "EDITBAR_READY_COLOR": "#1D6B47",
        "LEGEND_EDITABLE": "#12875E",
        "WIDGET_LABEL_COLOR": "#265C42",
        "INPUT_BORDER": "#BEE3CB", "INPUT_FOCUS_RING": "#2FA36A29",
        "DATAFRAME_BORDER": "#4FB483", "DATAFRAME_SHADOW": "#1D5C3B14",
        "FORM_BG": "#F5FCF8", "FORM_BORDER": "#BEE3CC",
        "EXPANDER_BG": "#F0FBF4",
        "BTN_GRAD": "linear-gradient(110deg,#17A06B,#0C6E4A)", "BTN_BORDER": "#0E8358",
        "BTN_SHADOW1": "#17A06B2B", "BTN_SHADOW2": "#17A06B4D",
        "BTN_DISABLED_BG": "#D6F0DF", "BTN_DISABLED_BORDER": "#9DCBAE", "BTN_DISABLED_COLOR": "#2C5B41",
        "HEADER_GRAD": "linear-gradient(115deg, #123B2C 0%, #12915F 54%, #7ACB5D 100%)",
        "HEADER_BORDER": "#7BCDA6", "HEADER_SHADOW": "#0F3F2A22",
        "BRAND_TEXT": "#C7F0D6", "SUBTITLE_TEXT": "#E3FBEA",
        "SWITCH_LABEL": "#DFFBE7", "CURRENT_TEXT": "#EEFDF3",
        "TOGGLE_BTN_BG": "#123B2CCC", "TOGGLE_BTN_BORDER": "#BFEAD199", "TOGGLE_HOVER_BG": "#1C5A3F",
        "TOGGLE_ACTIVE_BG": "#0D2B1FCC", "TOGGLE_ACTIVE_BORDER": "#FFD65A",
        "TOGGLE_ACTIVE_SHADOW1": "#0A1F1588", "TOGGLE_ACTIVE_SHADOW2": "#FFD65A33",
        "TOGGLE_CHECK_BG": "#D9A62B",
    },
    LAB_VIEW_GUIDES: {
        "WASH1": "#CFE3FF", "WASH2": "#D3EEF7", "BASE_BG": "#EEF4FD",
        "SIDEBAR_BG": "#E3EDFB", "SIDEBAR_BORDER": "#BCD1F0",
        "HEADING_COLOR": "#17325C",
        "TABLIST_BG": "#DCE8F9", "TABLIST_BORDER": "#B8CDEE",
        "TAB_BG": "#F2F7FE", "TAB_BORDER": "#C6D8F2", "TAB_COLOR": "#24477A",
        "TAB_HOVER_BG": "#CFE0F7", "TAB_HOVER_SHADOW": "#1F5FB01C",
        "TAB_ACTIVE_GRAD": "linear-gradient(110deg, #2D6FD2, #1B4F9C)",
        "TAB_ACTIVE_BORDER": "#1F5DB8", "TAB_ACTIVE_SHADOW": "#2466C433",
        "METRIC_BORDER": "#BCD2F1",
        "TOTAL_GRAD": "linear-gradient(120deg,#D3E4FF,#E8F1FF)",
        "TOTAL_BORDER": "#4A83D8", "TOTAL_COLOR": "#1A4786",
        "GLOW_SHADOW1": "#2A68C433", "GLOW_SHADOW2": "#14305C2B",
        "CHECK_BADGE_BG": "#1B4F9C",
        "EDITBAR_READY_BG": "#DFEAFB", "EDITBAR_READY_COLOR": "#1E4C8A",
        "LEGEND_EDITABLE": "#2A67C0",
        "WIDGET_LABEL_COLOR": "#24477A",
        "INPUT_BORDER": "#BFD3F0", "INPUT_FOCUS_RING": "#2F74D629",
        "DATAFRAME_BORDER": "#6E9BDD", "DATAFRAME_SHADOW": "#1B3E7414",
        "FORM_BG": "#F6F9FF", "FORM_BORDER": "#C3D6F1",
        "EXPANDER_BG": "#F0F5FD",
        "BTN_GRAD": "linear-gradient(110deg,#2F76DA,#1B4F9C)", "BTN_BORDER": "#1F5DB8",
        "BTN_SHADOW1": "#2F76DA2B", "BTN_SHADOW2": "#2F76DA4D",
        "BTN_DISABLED_BG": "#D7E4F7", "BTN_DISABLED_BORDER": "#A3BCE2", "BTN_DISABLED_COLOR": "#2D4A73",
        "HEADER_GRAD": "linear-gradient(115deg, #12294F 0%, #1F5DB8 54%, #3FA7E0 100%)",
        "HEADER_BORDER": "#86AEE6", "HEADER_SHADOW": "#12294F22",
        "BRAND_TEXT": "#C9DCFA", "SUBTITLE_TEXT": "#E3EEFF",
        "SWITCH_LABEL": "#DDE9FF", "CURRENT_TEXT": "#EEF4FF",
        "TOGGLE_BTN_BG": "#15305ACC", "TOGGLE_BTN_BORDER": "#C2D6F499", "TOGGLE_HOVER_BG": "#23457C",
        "TOGGLE_ACTIVE_BG": "#0E2244CC", "TOGGLE_ACTIVE_BORDER": "#7FE0FF",
        "TOGGLE_ACTIVE_SHADOW1": "#08162E88", "TOGGLE_ACTIVE_SHADOW2": "#7FE0FF33",
        "TOGGLE_CHECK_BG": "#2BA4D9",
    },
}


def apply_app_shell_css(selected_view: str = LAB_VIEW_APPARATUS) -> None:
    """Pinta el chrome compartido: morado (aparatos), verde (alineadores) o azul (guías)."""

    palette = LAB_SHELL_PALETTES.get(selected_view, LAB_SHELL_PALETTES[LAB_VIEW_APPARATUS])
    css = """<style>
        .stApp {
            background: radial-gradient(ellipse at 0 0, @@WASH1@@ 0, transparent 48%),
                        radial-gradient(ellipse at 100% 30%, @@WASH2@@ 0, transparent 45%), @@BASE_BG@@;
        }
        .block-container {padding-top: 3rem; padding-bottom: 2rem; max-width: 100%;}
        [data-testid="stHeader"] {background: transparent;}
        [data-testid="stSidebar"] {background: @@SIDEBAR_BG@@; border-right: 1px solid @@SIDEBAR_BORDER@@;}
        h1, h2, h3 {letter-spacing: -.025em; color: @@HEADING_COLOR@@;}
        [data-baseweb="tab-list"] {
            gap: 8px; padding: 7px; border-radius: 15px; background: @@TABLIST_BG@@;
            border: 1px solid @@TABLIST_BORDER@@; margin-bottom: 12px;
        }
        [data-baseweb="tab"] {
            height: 45px; padding: 0 20px; border-radius: 10px; background: @@TAB_BG@@;
            border: 1px solid @@TAB_BORDER@@; color: @@TAB_COLOR@@; font-weight: 700;
            transition: background-color 150ms ease, box-shadow 150ms ease;
        }
        [data-baseweb="tab"]:hover {background: @@TAB_HOVER_BG@@; box-shadow: 0 3px 10px @@TAB_HOVER_SHADOW@@;}
        [data-baseweb="tab"][aria-selected="true"] {
            background: @@TAB_ACTIVE_GRAD@@; color: #FFF;
            border-color: @@TAB_ACTIVE_BORDER@@; box-shadow: 0 4px 12px @@TAB_ACTIVE_SHADOW@@;
        }
        [data-baseweb="tab"][aria-selected="true"] p {color: #FFF;}
        [data-baseweb="tab-highlight"], [data-baseweb="tab-border"] {display: none;}
        [data-testid="stTab"][aria-selected="true"],
        [data-testid="stTab"][aria-selected="true"] p {color: @@TAB_ACTIVE_BORDER@@ !important; font-weight: 800;}
        .react-aria-SelectionIndicator {background: @@TAB_ACTIVE_BORDER@@ !important;}
        [data-testid="stMetric"] {
            border: 1px solid @@METRIC_BORDER@@; border-top-width: 4px; border-radius: 14px;
            padding: 13px 16px; box-shadow: 0 5px 16px #42266C0D;
            transition: box-shadow 160ms ease;
        }
        [data-testid="stMetric"]:hover {box-shadow: 0 8px 20px #42266C22;}
        [data-testid="stMetricValue"] {font-size: 1.85rem; font-weight: 800;}
        .st-key-lab_total [data-testid="stMetric"] {background: @@TOTAL_GRAD@@; border-color: @@TOTAL_BORDER@@; color: @@TOTAL_COLOR@@;}
        .st-key-lab_red [data-testid="stMetric"] {background: linear-gradient(120deg,#FFD8DF,#FFECEF); border-color: #DF5875; color: #A72B48;}
        .st-key-lab_amber [data-testid="stMetric"] {background: linear-gradient(120deg,#FFE7AB,#FFF3D7); border-color: #DBA131; color: #885A08;}
        .st-key-lab_green [data-testid="stMetric"] {background: linear-gradient(120deg,#BFEBDC,#E0F7EE); border-color: #37A989; color: #13654E;}
        .st-key-lab_gray [data-testid="stMetric"] {background: linear-gradient(120deg,#DCE3F2,#EBEFF8); border-color: #8193B4; color: #4C5E7D;}
        .st-key-lab_signal_total button,
        .st-key-lab_signal_red button,
        .st-key-lab_signal_amber button,
        .st-key-lab_signal_green button,
        .st-key-lab_signal_gray button {
            position: relative; min-height: 96px; justify-content: flex-start;
            padding: 14px 16px; border-width: 2px; border-radius: 14px;
            text-align: left; transition: transform 150ms ease, box-shadow 150ms ease;
        }
        .st-key-lab_signal_total button {background:@@TOTAL_GRAD@@ !important;border-color:@@TOTAL_BORDER@@ !important;color:@@TOTAL_COLOR@@ !important;}
        .st-key-lab_signal_red button {background:linear-gradient(120deg,#FFD8DF,#FFECEF) !important;border-color:#DF5875 !important;color:#A72B48 !important;}
        .st-key-lab_signal_amber button {background:linear-gradient(120deg,#FFE7AB,#FFF3D7) !important;border-color:#DBA131 !important;color:#885A08 !important;}
        .st-key-lab_signal_green button {background:linear-gradient(120deg,#BFEBDC,#E0F7EE) !important;border-color:#37A989 !important;color:#13654E !important;}
        .st-key-lab_signal_gray button {background:linear-gradient(120deg,#DCE3F2,#EBEFF8) !important;border-color:#8193B4 !important;color:#4C5E7D !important;}
        .st-key-lab_signal_total button p,
        .st-key-lab_signal_red button p,
        .st-key-lab_signal_amber button p,
        .st-key-lab_signal_green button p,
        .st-key-lab_signal_gray button p {
            color: inherit !important; white-space: pre-line; line-height: 1.15; text-align: left;
        }
        .st-key-lab_signal_total button strong,
        .st-key-lab_signal_red button strong,
        .st-key-lab_signal_amber button strong,
        .st-key-lab_signal_green button strong,
        .st-key-lab_signal_gray button strong {display:block;margin-top:7px;font-size:1.75rem;line-height:1;font-weight:850;}
        .st-key-lab_signal_total button[kind="primary"],
        .st-key-lab_signal_red button[kind="primary"],
        .st-key-lab_signal_amber button[kind="primary"],
        .st-key-lab_signal_green button[kind="primary"],
        .st-key-lab_signal_gray button[kind="primary"] {
            transform: translateY(-2px); border-width: 3px !important;
            box-shadow: 0 0 0 3px @@GLOW_SHADOW1@@, 0 10px 22px @@GLOW_SHADOW2@@ !important;
        }
        .st-key-lab_signal_total button[kind="primary"]::after,
        .st-key-lab_signal_red button[kind="primary"]::after,
        .st-key-lab_signal_amber button[kind="primary"]::after,
        .st-key-lab_signal_green button[kind="primary"]::after,
        .st-key-lab_signal_gray button[kind="primary"]::after {
            content: "✓"; position:absolute; right:12px; top:10px; width:23px; height:23px;
            display:grid; place-items:center; border-radius:50%; background:@@CHECK_BADGE_BG@@; color:#FFF;
            font-size:.78rem; font-weight:900;
        }
        .lab-edit-bar {
            height: 40px; min-height: 40px; box-sizing: border-box; display: flex; align-items: center;
            padding: 0 14px; border-radius: 10px; border: 1px solid #CDBCEB;
            font-size: .85rem; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
        }
        .lab-edit-bar.is-ready {background: @@EDITBAR_READY_BG@@; color: @@EDITBAR_READY_COLOR@@;}
        .lab-edit-bar.is-pending {background: #FCE9BA; border-color: #DCA544; color: #805410;}
        .lab-column-legend {
            min-height: 38px; display: flex; align-items: end; justify-content: flex-end;
            gap: 8px; padding-bottom: 2px; flex-wrap: wrap;
        }
        .lab-column-legend span {
            border-radius: 999px; padding: 5px 10px; color: #FFF; font-size: .76rem; font-weight: 700;
        }
        .lab-column-legend .editable {background: @@LEGEND_EDITABLE@@;}
        .lab-column-legend .readonly {background: #52667D;}
        .lab-column-legend .automatic {background: #147C84;}
        .lab-column-legend .auto-editable {background: linear-gradient(100deg,#147C84 0 48%,@@LEGEND_EDITABLE@@ 52% 100%);}
        [data-testid="stWidgetLabel"] p {color: @@WIDGET_LABEL_COLOR@@; font-weight: 650;}
        [data-baseweb="input"], [data-baseweb="select"] > div {border-color: @@INPUT_BORDER@@; border-radius: 9px;}
        [data-baseweb="input"]:focus-within, [data-baseweb="select"]:focus-within {box-shadow: 0 0 0 2px @@INPUT_FOCUS_RING@@;}
        [data-testid="stDataFrame"] {
            border: 2px solid @@DATAFRAME_BORDER@@; border-radius: 12px; overflow: hidden;
            box-shadow: 0 7px 24px @@DATAFRAME_SHADOW@@;
        }
        [data-testid="stForm"] {background: @@FORM_BG@@; border: 1px solid @@FORM_BORDER@@; padding: 20px; border-radius: 14px;}
        [data-testid="stExpander"] {background: @@EXPANDER_BG@@; border-radius: 12px;}
        button[kind="primary"], [data-testid="stBaseButton-primary"] {
            background: @@BTN_GRAD@@; border-color: @@BTN_BORDER@@;
            color: #FFF; box-shadow: 0 4px 12px @@BTN_SHADOW1@@;
        }
        button[kind="primary"]:not(:disabled):hover, [data-testid="stBaseButton-primary"]:not(:disabled):hover {box-shadow: 0 5px 16px @@BTN_SHADOW2@@;}
        button[kind="primary"]:disabled, [data-testid="stBaseButton-primary"]:disabled {
            background: @@BTN_DISABLED_BG@@; border-color: @@BTN_DISABLED_BORDER@@; color: @@BTN_DISABLED_COLOR@@; opacity: 1;
            box-shadow: none; cursor: not-allowed;
        }
        button[kind="primary"]:disabled *, [data-testid="stBaseButton-primary"]:disabled * {
            color: @@BTN_DISABLED_COLOR@@ !important; -webkit-text-fill-color: @@BTN_DISABLED_COLOR@@; opacity: 1;
        }
        .st-key-lab_workspace_header {
            position: relative; overflow: hidden; padding: 22px 28px; margin: 0 0 20px;
            color: #FFF; background: @@HEADER_GRAD@@;
            border: 1px solid @@HEADER_BORDER@@; border-radius: 20px;
            box-shadow: 0 12px 30px @@HEADER_SHADOW@@;
        }
        .st-key-lab_workspace_header::after {
            content: ''; width: 250px; height: 250px; border: 38px solid #FFFFFF0D;
            border-radius: 50%; position: absolute; right: 90px; top: -145px; pointer-events: none;
        }
        .st-key-lab_workspace_header [data-testid="stHorizontalBlock"] {
            position: relative; z-index: 1;
        }
        .lab-workspace-brand {
            font-size: .72rem; font-weight: 800; letter-spacing: .17em; color: @@BRAND_TEXT@@;
        }
        .lab-workspace-title {
            color: #FFF; font-size: 2rem; line-height: 1.12; margin: 6px 0; padding: 0;
        }
        .lab-workspace-subtitle {color: @@SUBTITLE_TEXT@@; margin: 0; font-size: .93rem;}
        .lab-workspace-switch-label {
            color: @@SWITCH_LABEL@@; font-size: .69rem; font-weight: 850; letter-spacing: .13em;
            margin: 0 0 7px;
        }
        .lab-workspace-current {
            margin-top: 8px; color: @@CURRENT_TEXT@@; font-size: .78rem; text-align: center;
        }
        /* El guardado sólo redibuja la pestaña: el aviso se quita cuando su barra ya no marca pendientes. */
        [data-testid="stApp"]:not(:has(.is-pending)) .lab-workspace-pending,
        [data-testid="stApp"]:not(:has(.is-pending)) .st-key-logout_pending {display: none;}
        .lab-workspace-pending {
            margin-top: 6px; padding: 6px 9px; border-radius: 8px; text-align: center;
            background: #FFF0C8; color: #6E4800; font-size: .72rem; font-weight: 700;
        }
        .st-key-lab_workspace_header [data-testid="stSegmentedControl"],
        .st-key-lab_workspace_header .st-key-lab_workspace_view {width: 100%;}
        .st-key-lab_workspace_header .st-key-lab_workspace_view > div {
            width: 100%; padding: 5px; gap: 5px; border-radius: 13px;
            background: #FFFFFF16; border: 1px solid #FFFFFF38;
        }
        .st-key-lab_workspace_header .st-key-lab_workspace_view button {
            flex: 1; min-height: 42px; border-radius: 9px; font-weight: 780;
            background: @@TOGGLE_BTN_BG@@ !important; border: 1px solid @@TOGGLE_BTN_BORDER@@ !important;
            color: #FFFFFF !important; opacity: 1 !important;
            transition: transform 150ms ease, box-shadow 150ms ease, background-color 150ms ease;
        }
        .st-key-lab_workspace_header .st-key-lab_workspace_view button:not(:disabled):hover {
            background: @@TOGGLE_HOVER_BG@@ !important; border-color: #FFFFFFCC !important;
        }
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[kind="segmented_controlActive"],
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[data-variant="segmented_control"][data-selected],
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[aria-pressed="true"],
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[aria-selected="true"] {
            position: relative; transform: translateY(1px);
            background: @@TOGGLE_ACTIVE_BG@@ !important;
            border: 2px solid @@TOGGLE_ACTIVE_BORDER@@ !important; color: #FFFFFF !important;
            box-shadow: inset 0 3px 8px @@TOGGLE_ACTIVE_SHADOW1@@, 0 0 0 3px @@TOGGLE_ACTIVE_SHADOW2@@ !important;
        }
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[kind="segmented_controlActive"]::before,
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[data-variant="segmented_control"][data-selected]::before,
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[aria-pressed="true"]::before,
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[aria-selected="true"]::before {
            content: "✓"; margin-right: 7px; width: 18px; height: 18px; display: grid;
            place-items: center; border-radius: 50%; background: @@TOGGLE_CHECK_BG@@; color: #FFF;
            font-size: .68rem; font-weight: 900;
        }
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[kind="segmented_control"] p,
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[kind="segmented_controlActive"] p,
        .st-key-lab_workspace_header .st-key-lab_workspace_view button[data-variant="segmented_control"] p {
            color: #FFFFFF !important; -webkit-text-fill-color: #FFFFFF !important; opacity: 1 !important;
        }
        @media (max-width: 700px) {
            .st-key-lab_workspace_header {padding: 20px;}
            .lab-workspace-title {font-size: 1.55rem;}
            [data-baseweb="tab"] {padding: 0 12px;}
        }
        @media (prefers-reduced-motion: reduce) {
            [data-baseweb="tab"], [data-testid="stMetric"] {transition: none;}
        }
        </style>"""
    for token, value in palette.items():
        css = css.replace(f"@@{token}@@", value)
    st.markdown(css, unsafe_allow_html=True)


def forms_notice_sources(current_user: str) -> list[dict[str, Any]]:
    """Formularios cuyas respuestas puede abrir el usuario; sólo de esos recibe avisos."""

    sources = []
    if "estefano" in USER_VISIBLE_TABS.get(current_user, []):
        config = get_forms_config()
        if config["sheet_id"]:
            sources.append({
                "key": FORMS_NOTICE_APPARATUS_KEY,
                "label": "⚙️ Aparatos sinterizados",
                "read": lambda: read_forms_notice_responses(config["sheet_id"], config["worksheet"]),
            })
    for form in alineadores_pg.ALIGNERS_FORMS:
        config = alineadores_pg.get_aligners_form_config(form)
        if config["sheet_id"]:
            sources.append({
                "key": config["key"],
                "label": config["label"],
                "read": lambda config=config: read_forms_notice_responses(
                    config["sheet_id"], config["worksheet"]
                ),
            })
    return sources


def forms_notice_blocker() -> str:
    """Abrir una respuesta cambia de vista: igual que el selector, no con cambios sin guardar."""

    if workspace_has_pending_edits(shown_workspace_view()):
        return "Guarda o descarta los cambios pendientes antes de abrir la respuesta."
    return ""


def apply_forms_notice_navigation() -> None:
    """Abre la vista y la pestaña de Forms que pidió un aviso.

    Corre al inicio de main(), antes de crear esos widgets: Streamlit no deja
    cambiar su valor una vez dibujados en el mismo run.
    """

    goto = forms_notices.take_navigation()
    current_user = st.session_state.get("authenticated_user")
    if not goto or current_user not in USER_VISIBLE_TABS:
        return
    if goto["form"] == FORMS_NOTICE_APPARATUS_KEY:
        view = LAB_VIEW_APPARATUS
        st.session_state[f"lab_primary_tabs_{current_user}"] = APP_TAB_OPTIONS["estefano"]
    else:
        view = LAB_VIEW_ALIGNERS
        # Todas las respuestas están en una sola tabla: el enfoque la deja seleccionada.
        st.session_state[f"aligners_primary_tabs_{current_user}"] = alineadores_pg.FORMS_TAB_LABEL
    st.session_state[LAB_WORKSPACE_STATE_KEY] = view
    st.query_params["vista"] = LAB_WORKSPACE_URL_VALUES[view]


def forms_notice_hidden() -> bool:
    """Modo pantalla del Tablero: es una TV, nadie toca los avisos ni hace falta leer Forms."""

    return shown_workspace_view() == LAB_VIEW_ALIGNERS and bool(st.session_state.get(alineadores_pg.BOARD_SCREEN_KEY))


def render_forms_notices(slot: Any, current_user: str) -> None:
    """Campana de respuestas nuevas, arriba de la vista; se calcula al final del run.

    Se registra aunque esté en modo pantalla: el interruptor del Tablero no hace
    un rerun completo, así que la campana revisa forms_notice_hidden en cada ciclo.
    """

    try:
        sources = forms_notice_sources(current_user)
    except Exception:
        # Los avisos son un extra: una configuración incompleta nunca tapa la vista.
        return
    if not sources:
        return
    with slot:
        forms_notices.render_bell(
            current_user,
            sources,
            load_forms_notice_states,
            save_forms_notice_states,
            forms_notice_blocker,
            forms_notice_hidden,
        )


def render_new_session_notice() -> None:
    """Avisa en la página abierta que lo que no se había guardado pudo perderse.

    Si el servidor se reinicia, o tras más de dos minutos sin conexión, la página
    vuelve sola pero con una sesión nueva, y Streamlit no lo dice. El navegador
    recuerda la clave de su sesión y nota el cambio. En la TV no hay quien lo lea.
    De paso instala, una vez por página, la pregunta del navegador antes de recargar o cerrar.
    """
    session = st.session_state.setdefault("lab_page_session", uuid4().hex)
    show = "false" if forms_notice_hidden() else "true"
    components.html(
        """<script>
        (function () {
          var page = window.parent, doc = page.document, session = "@@SESSION@@", before = page.__labSession;
          var login = "@@LOGIN@@", tables = page.labTables || {};
          try {
            var ask = doc.createElement("script");
            ask.textContent = @@ASK@@;
            doc.head.appendChild(ask).remove();
          } catch (e) {}  // Es un extra: el aviso de abajo sale de todos modos.
          if (login) Object.keys(tables).forEach(function (kind) {
            if (tables[kind].session !== login) delete tables[kind];
          });
          page.__labSession = session;
          if (!before || before === session || !@@SHOW@@) return;
          var old = doc.getElementById("lab-new-session");
          if (old) old.remove();
          var box = doc.createElement("div"), text = doc.createElement("div"), close = doc.createElement("button");
          box.id = "lab-new-session";
          box.setAttribute("role", "alert");
          box.style.cssText = "position:fixed;bottom:16px;left:50%;transform:translateX(-50%);z-index:999991;" +
            "width:min(560px,calc(100vw - 24px));box-sizing:border-box;display:flex;gap:12px;align-items:center;" +
            "padding:12px 14px;border-radius:12px;background:#FFF0C8;color:#6E4800;border:1px solid #DCA544;" +
            "font:14px/1.4 sans-serif;box-shadow:0 10px 30px rgba(0,0,0,.25)";
          text.textContent = "La app se reinició o estuvo varios minutos sin conexión. Lo que no habías guardado " +
            "pudo borrarse: revísalo y vuelve a escribir lo que falte.";
          close.type = "button";
          close.textContent = "Entendido";
          close.style.cssText = "flex:none;border:0;border-radius:8px;padding:10px 14px;font:inherit;" +
            "font-weight:700;cursor:pointer;background:#6E4800;color:#FFF";
          // Como atributo corre en la página, aunque este iframe ya no exista.
          close.setAttribute("onclick", "this.parentNode.remove()");
          box.append(text, close);
          doc.body.appendChild(box);
        })();
        </script>""".replace("@@SESSION@@", session).replace("@@SHOW@@", show).replace("@@LOGIN@@", password_session())
        .replace("@@ASK@@", json.dumps(ASK_BEFORE_LEAVING)),
        height=0,
    )


def render_selected_workspace(selected_view: str, current_user: str) -> None:
    """Carga solamente los datos y componentes del área visible."""

    if selected_view == LAB_VIEW_ALIGNERS:
        alineadores_pg.apply_custom_css()
        alineadores_pg.render_embedded_workspace(current_user)
        return
    if selected_view == LAB_VIEW_GUIDES:
        guias_pg.apply_custom_css()
        guias_pg.render_embedded_workspace(current_user)
        return

    refresh_dynamic_process_catalog()
    render_workbench_tabs(current_user)


def main() -> None:
    st.set_page_config(page_title="Control de Laboratorio – ARTTDLAB", layout="wide")
    install_connection_watchdog()
    apply_forms_notice_navigation()
    apply_app_shell_css(current_workspace_view())
    selected_view = render_workspace_header()
    try:
        current_user = require_authenticated_user()
        if current_user is None:
            return
        wait_previous_save(current_user)
        # El lugar queda arriba, pero la campana se llena después de la vista
        # para que leer los Sheets de Forms no retrase la carga de la pantalla.
        notices_slot = st.container()
        render_selected_workspace(selected_view, current_user)
        render_forms_notices(notices_slot, current_user)
        render_new_session_notice()
    except Exception as exc:
        view, source = {
            LAB_VIEW_ALIGNERS: ("la vista de alineadores", "Control ALINEADORES"),
            LAB_VIEW_GUIDES: ("la vista de solicitudes de guía", "el Excel de ventas (data_pedidos)"),
        }.get(selected_view, ("la vista de aparatos", "CONTROL APARATOS"))
        show_load_error(exc, view, source=source)


if __name__ == "__main__":
    main()
