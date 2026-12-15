# coding: utf-8
import os, re, sys, time, threading, simplejson
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager, nullcontext
from urllib.parse import urlparse
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from linkaform_api import settings
from account_settings import *

from accesos_utils import Accesos


class _TurnosCPU:
    """
    Semáforo de turnos de CPU con prioridad: un turno libre se le da primero a
    quien lo pide como prioritario (trabajo antes de llamar al modelo, sin el
    cual la foto no se procesa); los no prioritarios (lectura extra de barras de
    una foto que ya leyó el modelo) solo lo toman cuando nadie prioritario espera,
    y entre ellos en orden de llegada (sin esto una foto esperó 88 s y nunca le
    tocó, mientras a otra que llegó después le tocó en 2 s).
    """

    def __init__(self, turnos: int):
        self._cond = threading.Condition()
        self._libres = turnos
        self._esperan_prioritarios = 0
        self._cola_opcionales = []

    def opcionales_en_espera(self) -> int:
        with self._cond:
            return len(self._cola_opcionales)

    def tomar(self, timeout: float = None, prioritario: bool = True) -> bool:
        fin = None if timeout is None else time.monotonic() + timeout
        ficha = object()
        with self._cond:
            if prioritario:
                self._esperan_prioritarios += 1
            else:
                self._cola_opcionales.append(ficha)

            def puede():
                if self._libres <= 0:
                    return False
                if prioritario:
                    return True
                return not self._esperan_prioritarios and self._cola_opcionales[0] is ficha

            try:
                while not puede():
                    resta = None if fin is None else fin - time.monotonic()
                    if resta is not None and resta <= 0:
                        return False
                    self._cond.wait(resta)
                self._libres -= 1
                return True
            finally:
                if prioritario:
                    self._esperan_prioritarios -= 1
                else:
                    self._cola_opcionales.remove(ficha)
                # Cambió quién va primero: que los demás lo vuelvan a revisar.
                self._cond.notify_all()

    def soltar(self):
        with self._cond:
            self._libres += 1
            self._cond.notify_all()


class Accesos(Accesos):
    pass

    def ocr_equipo(self, image_source,
                   extra_instructions: str = None,
                   model: str = 'google/gemini-3.5-flash') -> dict:
        """
        Extrae los datos de una foto de un equipo/herramienta:
        tipo, marca, modelo, número de serie y color.

        Args:
            image_source: URL remota, ruta local, o lista de imágenes.
            model:        Modelo OpenRouter a usar.

        Returns:
            dict con:
                - status_code : 200 OK / 206 advertencias / 400 config / 500 error
                - data        : campos extraídos
                - msg         : mensaje de resultado
        """
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        system = (
            "You are an asset identification specialist trained to analyze images "
            "of equipment, tools, computers, tablets, and electronic devices. "
            "You extract identifying information such as brand, model, serial number, "
            "and color from photographs. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )

        prompt = (
            "Analyze the provided image and extract all visible identifying information "
            "about the equipment or device shown. "
            "If a field cannot be determined from the image, use null. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"
            '  "tipo": "string — MUST be exactly one of: herramienta, computadora, equipo de limpieza, escalera, impresora, monitor, tablet, otro. No other values allowed.",\n'
            '  "marca": "string — brand name visible on the device (Apple, Dell, HP, Lenovo, Samsung, Makita, Dewalt, etc.), or null",\n'
            '  "modelo": "string — model name or number if visible (e.g. MacBook Pro, ThinkPad X1, iPad Pro, etc.), or null",\n'
            '  "num_serie": "string — serial number exactly as visible on label or sticker, or null",\n'
            '  "color": "string — MUST be exactly one of: Amarillo, Azul, Beige, Blanco, Cafe, Crema, Dorado, Gris, Morado, Naranja, Negro, Plateado, Rojo, Rosa, Verde, Violeta, Otro. Pick the closest match.",\n'
            '  "observaciones": "string — any notable features, damage, stickers, or distinguishing marks, or null",\n'
            '  "confianza": "string — alto / medio / bajo — overall confidence based on image clarity"\n'
            "}"
        )

        if extra_instructions:
            prompt += f"\n\nAdditional instructions: {extra_instructions}"

        # Sanitizar image_source
        if isinstance(image_source, str):
            image_source = [image_source]
        elif isinstance(image_source, list):
            image_source = [
                img['file_url'] if isinstance(img, dict) else img
                for img in image_source
            ]

        print('>>> ocr_equipo image_source=', image_source)

        raw_text = self.ai.ocr_general(image_source, system, prompt, model=model, max_tokens=1000)

        datos = {}
        if raw_text.get('choices'):
            choices = raw_text['choices']
            if isinstance(choices, list) and len(choices) > 0:
                content = choices[0].get('message', {}).get('content')
                if content:
                    datos = content

        print('ocr_equipo datos=', datos)

        datos = self._ocr_normalizar(datos)

        errores = self._ocr_validar_id(datos)
        if errores:
            return {
                'status_code': 206,
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }

        return {'status_code': datos.get('status_code', 200), 'msg': 'OK', 'data': datos}

    def ocr_vehiculo(self, image_source, fields: dict = {},
                     extra_instructions: str = None,
                     model: str = 'google/gemini-3.5-flash') -> dict:
        """
        Extrae los datos de una foto de un vehículo:
        tipo, marca, modelo, año estimado, color, placas,
        número económico, condición y observaciones.

        Args:
            image_source:        URL remota, ruta local, o lista de imágenes del vehículo.
            fields:              Campos adicionales a extraer (opcional).
            extra_instructions:  Instrucciones extra al modelo (opcional).
            model:               Modelo OpenRouter a usar.
                                 Opciones recomendadas:
                                   'google/gemini-3.5-flash'   ← default, rápido y barato
                                   'google/gemini-3.5-flash'        ← mejor OCR, más caro
                                   'anthropic/claude-haiku-4-5'     ← excelente para placas

        Returns:
            dict con:
                - status_code : 200 OK / 206 advertencias / 400 config / 500 error
                - data        : campos extraídos
                - msg         : mensaje de resultado

        Ejemplo de uso:
            response = acceso_obj.ocr_vehiculo(
                image_source="https://s3.../auto.jpg",
            )
            # o varias fotos del mismo vehículo:
            response = acceso_obj.ocr_vehiculo(
                image_source=[
                    "https://s3.../frente.jpg",
                    "https://s3.../lateral.jpg",
                    "https://s3.../placa.jpg",
                ],
            )
        """
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        system = (
            "You are a vehicle identification specialist with expertise in "
            "reading license plates, identifying car makes and models, and "
            "assessing vehicle condition from photographs. "
            "You analyze images of cars, trucks, motorcycles, and commercial vehicles. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )

        prompt = (
            "Analyze all provided vehicle images as a single combined inspection. "
            "Images may show: front, sides, rear, license plate close-ups, or interior. "
            "All inputs refer to ONE vehicle. Extract every available field. "
            "If a field cannot be determined from the provided material, use null. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"
            '  "tipo_vehiculo": "string — MUST be exactly one of: pick up, camión, bicicleta, remolque, moto, van, autobús, trailer, automóvil. No other values allowed.",\n'
            '  "marca": "string — vehicle brand (Toyota, Ford, Nissan, Chevrolet, Honda, Kia, etc.)",\n'
            '  "modelo": "string — vehicle model name (Corolla, F-150, Sentra, Aveo, etc.)",\n'
            '  "color_principal": "string — MUST be exactly one of: Amarillo, Azul, Beige, Blanco, Cafe, Crema, Dorado, Gris, Morado, Naranja, Negro, Plateado, Rojo, Rosa, Verde, Violeta, Otro. No other values allowed. Pick the closest match.",\n'
            '  "placa": "string — license plate number exactly as visible, preserving spacing/hyphens",\n'
            '  "estado_placa": "string — Mexican state or country of the plate if identifiable",\n'
            '  "num_serie_vin": "string — VIN or chassis number if visible (e.g. on windshield sticker), else null",\n'
            '  "condicion": "string — bueno / regular / malo — overall visible condition of the vehicle",\n'
            '  "danios_visibles": "string — describe any dents, scratches, broken parts, or damage, else null",\n'
            '  "observaciones": "string — small description, any notable features, modifications, stickers, cargo, or distinguishing marks",\n'
            '  "confianza": "string — alto / medio / bajo — overall confidence based on image clarity and angle"\n'
            "}"
        )

        if extra_instructions:
            prompt += f"\n\nAdditional instructions: {extra_instructions}"
        # 1. Sanitizar image_source — asegurar que sea lista de strings
        if isinstance(image_source, str):
            image_source = [image_source]
        elif isinstance(image_source, list):
            image_source = [
                img['file_url'] if isinstance(img, dict) else img
                for img in image_source
            ]
        print('>>> image_source sanitizado=', image_source)
        # 1. Llamar al LLM
        raw_text = self.ai.ocr_general(image_source, system, prompt, model=model, max_tokens=1000)

        # 2. Extraer el contenido de texto
        datos = {}
        if raw_text.get('choices'):
            choices = raw_text['choices']
            if isinstance(choices, list) and len(choices) > 0:
                content = choices[0].get('message', {}).get('content')
                if content:
                    datos = content

        print('ocr_vehiculo datos=', datos)

        # 3. Normalizar (limpia markdown fences, parsea JSON, etc.)
        datos = self._ocr_normalizar(datos)

        # 4. Validar campos básicos
        errores = self._ocr_validar_id(datos)
        if errores:
            return {
                'status_code': 206,
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }

        return {'status_code': datos.get('status_code', 200), 'msg': 'OK', 'data': datos}

    def ocr_articulo_concesionado(self, image_source,
                                   extra_instructions: str = None,
                                   model: str = 'google/gemini-3.5-flash') -> dict:
        """
        Identifica un artículo concesionado a partir de su foto. Puede tratarse de:
          - Un artículo genérico identificable a simple vista (guantes, casco, chaleco,
            lentes de seguridad, herramienta, etc.), donde lo importante es reconocer
            QUÉ artículo es.
          - Un artículo con un llavero/etiqueta con un número o ID impreso (ej. "ID-360"
            o "360"), usado sobre todo en camiones/vehículos (ej. "ID-360 SPRINTER
            CORTA"). En ese caso el número tiene prioridad para la búsqueda.

        Con lo detectado busca el activo correspondiente en self.ACTIVOS_FIJOS
        (formulario "activos_fijos") y regresa su categoría, nombre de equipo y demás
        datos del registro encontrado.

        Args:
            image_source: URL remota, ruta local, o lista de imágenes del artículo.
            model:        Modelo OpenRouter a usar.

        Returns:
            dict con:
                - status_code : 200 OK / 206 advertencias (no se encontró match) / 400 config
                - data        : campos leídos de la foto + 'activo_fijo' con el registro
                                encontrado en activos fijos (o None si no hubo match)
                - msg         : mensaje de resultado
        """
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        system = (
            "You are an asset identification specialist at an industrial plant, trained "
            "to recognize conceded/loaned articles (articulos concesionados). "
            "These can be generic items identifiable on sight — safety gloves, helmets, "
            "vests, goggles, harnesses, tools, etc. — or vehicles/equipment identified by "
            "a physical key tag or label with a printed number/ID (e.g. '360' or "
            "'ID-360 SPRINTER CORTA'). "
            "Your priority is to determine WHICH article this is: if a number or ID tag "
            "is visible, read it as accurately as possible; otherwise identify the article "
            "by what it visually is. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )

        prompt = (
            "Analyze the provided image and identify the conceded article shown. "
            "First check if there is a key tag or label with a printed number/ID visible "
            "(e.g. '360', 'ID-360', 'ID-360 SPRINTER CORTA') — if so, that identifier takes "
            "priority. If there is no number/ID visible, identify the article itself from "
            "what is visually shown (e.g. guantes, casco, chaleco de seguridad, lentes de "
            "seguridad, arnés, herramienta, camión, van, etc.). "
            "If a field cannot be determined from the image, use null. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"
            '  "numero_identificador": "string — number/ID read from a key tag or label, e.g. 360 or ID-360, or null",\n'
            '  "nombre_articulo": "string — full text read from the tag/label if any, e.g. ID-360 SPRINTER CORTA, or null",\n'
            '  "tipo_articulo": "string — what the article physically is, in Spanish (e.g. guantes, casco, chaleco de seguridad, lentes de seguridad, arnés, herramienta, camión, van, etc.). This should always be filled based on what is visible.",\n'
            '  "marca": "string — visible brand of the article/vehicle/equipment, or null",\n'
            '  "modelo": "string — visible model, or null",\n'
            '  "color": "string — main visible color, or null",\n'
            '  "observaciones": "string — any relevant detail, damage, or distinguishing marks, or null",\n'
            '  "confianza": "string — alto / medio / bajo — overall confidence based on image clarity"\n'
            "}"
        )

        if extra_instructions:
            prompt += f"\n\nAdditional instructions: {extra_instructions}"

        # Sanitizar image_source
        if isinstance(image_source, str):
            image_source = [image_source]
        elif isinstance(image_source, list):
            image_source = [
                img['file_url'] if isinstance(img, dict) else img
                for img in image_source
            ]

        print('>>> ocr_articulo_concesionado image_source=', image_source)

        raw_text = self.ai.ocr_general(image_source, system, prompt, model=model, max_tokens=1000)

        datos = {}
        if raw_text.get('choices'):
            choices = raw_text['choices']
            if isinstance(choices, list) and len(choices) > 0:
                content = choices[0].get('message', {}).get('content')
                if content:
                    datos = content

        print('ocr_articulo_concesionado datos=', datos)
        datos = self._ocr_normalizar(datos)

        activo = self._buscar_activo_fijo(
            numero=datos.get('numero_identificador'),
            nombre=datos.get('nombre_articulo'),
            tipo=datos.get('tipo_articulo'),
        )
        datos['activo_fijo'] = activo or None

        errores = self._ocr_validar_id(datos)
        if not activo:
            errores.append('No se encontró el artículo en activos fijos')

        if errores:
            return {
                'status_code': 206,
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }

        return {'status_code': 200, 'msg': 'OK', 'data': datos}

    def _buscar_activo_fijo(self, numero: str = None, nombre: str = None, tipo: str = None) -> dict:
        """
        Busca en self.ACTIVOS_FIJOS el activo que corresponde a lo detectado en la foto
        del artículo concesionado. Prioriza el match por número/ID (ej. "360" contra
        nombre_equipo "ID-360 SPRINTER CORTA"), y si no hay número usa el nombre leído en
        la etiqueta o, en su defecto, el tipo de artículo identificado visualmente
        (ej. "guantes", "casco") contra nombre_equipo, categoria y tipo_equipo.
        Regresa el registro con categoria, nombre_equipo, marca, modelo, tipo de
        equipo/vehiculo, numero de serie, placas y estatus.
        """
        import re

        query = [
            {"$match": {
                "deleted_at": {"$exists": False},
                "form_id": self.ACTIVOS_FIJOS,
            }},
            {"$project": {
                "_id": 0,
                "folio": {"$ifNull": ["$folio", None]},
                "categoria": {"$ifNull": [f"$answers.{self.cons_f['categoria_equipo_concesion']}", None]},
                "nombre_equipo": {"$ifNull": [f"$answers.{self.f['nombre_equipo']}", None]},
                "marca": {"$ifNull": [f"$answers.{self.TIPO_DE_VEHICULO_OBJ_ID}.{self.mf['marca_vehiculo']}", None]},
                "modelo": {"$ifNull": [f"$answers.{self.TIPO_DE_VEHICULO_OBJ_ID}.{self.mf['modelo_vehiculo']}", None]},
                "tipo_vehiculo": {"$ifNull": [f"$answers.{self.TIPO_DE_VEHICULO_OBJ_ID}.{self.mf['tipo_vehiculo']}", None]},
                "tipo_equipo": {"$ifNull": [f"$answers.{self.f['tipo_equipo']}", None]},
                "numero_de_serie_chasis": {"$ifNull": [f"$answers.{self.f['numero_de_serie_chasis']}", None]},
                "placas": {"$ifNull": [f"$answers.{self.f['placas']}", None]},
                "estado": {"$ifNull": [f"$answers.{self.f['estado']}", None]},
                "estatus": {"$ifNull": [
                    f"$answers.{self.f['estatus_vehiculo']}",
                    f"$answers.{self.f['estatus']}",
                    None]},
            }},
        ]
        activos = self.format_cr(self.cr.aggregate(query))

        # 1. Match por número/ID — se le da prioridad (ej. llaveros de camiones/vehículos)
        digitos = re.sub(r'\D', '', numero) if numero else ''
        if digitos:
            for activo in activos:
                digitos_nombre = re.sub(r'\D', '', activo.get('nombre_equipo') or '')
                if digitos_nombre and digitos_nombre == digitos:
                    return activo

        # 2. Match por nombre/tipo de artículo leído o identificado visualmente
        nombres = [a['nombre_equipo'] for a in activos if a.get('nombre_equipo')]
        for texto in (nombre, tipo):
            if not texto:
                continue
            match = next((a for a in activos if a.get('nombre_equipo') == texto), None)
            if not match:
                mejor = self._match_label(texto, nombres, umbral=60)
                if mejor.get('label'):
                    match = next((a for a in activos if a.get('nombre_equipo') == mejor['label']), None)
            if not match:
                categorias = [a['categoria'] for a in activos if a.get('categoria')]
                mejor_cat = self._match_label(texto, categorias, umbral=60)
                if mejor_cat.get('label'):
                    match = next((a for a in activos if a.get('categoria') == mejor_cat['label']), None)
            if not match:
                tipos = [a['tipo_equipo'] for a in activos if a.get('tipo_equipo')]
                mejor_tipo = self._match_label(texto, tipos, umbral=60)
                if mejor_tipo.get('label'):
                    match = next((a for a in activos if a.get('tipo_equipo') == mejor_tipo['label']), None)
            if match:
                return match
        return {}

    def ocr_truck(self, image_source: list, fields: dict = {},
                           extra_instructions: str = None,
                           model: str = 'google/gemini-3.5-flash') -> dict:
        """
        Extrae los datos de una foto de un paquete para identificar, 
        Proveedor (paqueteria), Remitente, Destinatario.
        Si encuentra un telefono, intenta enviar un sms o whatsapp.
        Si ecuentra un correo intenta enviar un correo.
        Podemos ver si le pudiera marcar y platicado decirle llego tu 
        paquete de MercadoLibre. O llego tu comida.

        Args:
            image_source: URL remota o ruta local de la imagen.
            model:        Modelo OpenRouter a usar (opcional).
            MODEL = "anthropic/claude-haiku-4.5"  # excelente OCR, precio razonable
            MODEL = "google/gemini-3.5-flash"  # un escalón arriba, más caro pero mejor

        Returns:
            dict con:
                - status_code: 200/201/400/500
                - data: campos extraídos por el OCR
                - msg: mensaje de resultado

        Ejemplo de uso en script:
            response = acceso_obj.ocr_paquete(
                image_source="https://s3.../ine.jpg",
            )
        """
        system = (
            "You are a certified security guard and heavy transport specialist at a manufacturing plant. "
            "Your role is to process inbound and outbound truck check-ins following CTPAT compliance standards. "
            "You specialize in identifying all types of commercial vehicles, reading transport documents, "
            "driver IDs, bills of lading, and cargo manifests. "
            "Always respond with a single valid JSON object and nothing else — no markdown, no explanation, no preamble."
        )

        prompt = (
            "Analyze all provided images and/or PDF documents as a single combined inspection. "
            "Images may include: truck exterior (front, sides, rear, undercarriage), driver ID/license, "
            "cargo documents, invoices, manifests, or trailer/container photos. "
            "All inputs refer to ONE transport event. Extract every available field. "
            "If a field cannot be determined from the provided material, use null. "
            "For boolean inspection fields: true = no findings (OK), false = findings detected, null = not visible/not applicable. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"

            # ── TAB 1: VEHÍCULO ──────────────────────────────────────────
            '  "vehiculo": {\n'
            '    "transportista": "string — carrier company name",\n'
            '    "tipo_accion": "string — Entrega or Recoleccion",\n'
            '    "procedencia": "string — origin state/city",\n'
            '    "tipo_vehiculo": "string — torton, doble remolque, plataforma, caja seca, caja refrigerada, volteo, pipa, low-boy, dolly, etc.",\n'
            '    "marca": "string — truck brand (Kenworth, Freightliner, International, Volvo, etc.)",\n'
            '    "modelo": "string — truck model (T680, Cascadia, etc.)",\n'
            '    "anio": "string — model year if visible",\n'
            '    "color": "string — truck cab color",\n'
            '    "placa_vehiculo": "string — tractor/cab license plate",\n'
            '    "no_economico": "string — carrier-assigned unit number (numero economico / rotulo)",\n'
            '    "material": "string — cargo description",\n'
            '    "conductor": "string — driver full name",\n'
            '    "no_licencia": "string — driver license number"\n'
            '  },\n'

            # ── TAB 2: REMOLQUES / CONTENEDORES ──────────────────────────
            '  "remolques": [\n'
            '    {\n'
            '      "tipo_remolque": "string — caja seca, caja refrigerada, plataforma, contenedor, tanque, etc.",\n'
            '      "no_sello": "string — seal number",\n'
            '      "no_caja_contenedor": "string — box/container unit number",\n'
            '      "placas_caja": "string — trailer license plate",\n'
            '      "comentarios": "string — any comments about this trailer"\n'
            '    }\n'
            '  ],\n'

            # ── TAB 3A: INSPECCIÓN 17 PUNTOS (TRACTOR) ───────────────────
            '  "inspeccion_17_puntos": {\n'
            '    "1_defensa": true,\n'
            '    "2_motor_bateria_filtros": true,\n'
            '    "3_llantas_rines": true,\n'
            '    "4_piso_tractor": true,\n'
            '    "5_tanque_combustible": true,\n'
            '    "6_cabina_dormitorio_puertas_herramientas": true,\n'
            '    "7_tanque_aire": true,\n'
            '    "8_ejes_transmision": true,\n'
            '    "9_quinta_rueda": true,\n'
            '    "10_chasis": true,\n'
            '    "11_puertas_externa": true,\n'
            '    "12_piso_externo_trailer": true,\n'
            '    "13_paredes_externas": true,\n'
            '    "14_pared_frontal_externa": true,\n'
            '    "15_techo_externo": true,\n'
            '    "16_unidad_refrigeracion": true,\n'
            '    "17_escape_mofles": true\n'
            '  },\n'
            "  // Note: inspection booleans — true = OK/no findings, false = issue detected, null = not visible\n"

            # ── TAB 3B: INSPECCIÓN 7 PUNTOS CONTENEDOR ───────────────────
            '  "inspeccion_contenedor": {\n'
            '    "altura_interior": "string — e.g. 2.5m",\n'
            '    "ancho_interior": "string — e.g. 2.4m",\n'
            '    "longitud_interior": "string — e.g. 16.1m",\n'
            '    "puntos": {\n'
            '      "1_exterior_parte_inferior": {"suciedad": null, "plagas": null, "fauna": null},\n'
            '      "2_puertas_interiores_exteriores": {"suciedad": null, "plagas": null, "fauna": null},\n'
            '      "3_pared_interior_derecha": {"suciedad": null, "plagas": null, "fauna": null},\n'
            '      "4_pared_interior_izquierda": {"suciedad": null, "plagas": null, "fauna": null},\n'
            '      "5_pared_interior_frontal": {"suciedad": null, "plagas": null, "fauna": null},\n'
            '      "6_techo_cubierta_superior": {"suciedad": null, "plagas": null, "fauna": null},\n'
            '      "7_piso_interior": {"suciedad": null, "plagas": null, "fauna": null}\n'
            '    }\n'
            '  },\n'

            # ── METADATA ─────────────────────────────────────────────────
            '  "observaciones_generales": "string — CTPAT flags, anomalies, damage, or anything unusual",\n'
            '  "confianza": "string — high / medium / low — your confidence in the extracted data based on image quality"\n'
            "}"
        )
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        # 1. Extraer datos con el LLM
        # try:
        if True:
            raw_text = self.ai.ocr_general(image_source, system, prompt, model=model, max_tokens=2000)
        # except ValueError as e:
        #     return {'status_code': 500, 'msg': f'Error OCR: {e}'}
        # except Exception as e:
        #     return {'status_code': 500, 'msg': f'Error inesperado: {e}'}

        # 2. Normalizar — esto es código, no LLM
        datos = {}
        if raw_text.get('choices'):
            if isinstance(raw_text['choices'], list) and len(raw_text['choices']) >0:
                if raw_text['choices'][0].get('message',{}).get('content'):
                    datos = raw_text['choices'][0]['message']['content']
        print('datos=', datos)

        datos = self._ocr_normalizar(datos)

        # 3. Validar
        errores = self._ocr_validar_id(datos)
        if errores:
            return {
                'status_code': 206,  # partial content — extrajo pero hay campos inválidos
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }
        return {'status_code': datos.get('status_code', 200), 'msg': 'OK', 'data': datos}

    # Campos del panel de la etiqueta del cartón (datos generales, no por unidad).
    _PACKING_LIST_HEADER = ('tipo_equipo', 'marca', 'modelo', 'codigo_carton', 'sku',
                            'item', 'order', 'qty', 'code', 'notes', 'confianza')
    # Campos que solo trae la etiqueta de ZTE; solo se agregan a la respuesta si
    # vienen con valor, para no cambiar la respuesta de las demás etiquetas.
    _PACKING_LIST_EXTRA = ('lote', 'fecha_produccion', 'en_desde', 'en_hasta')

    # Rendimiento de ocr_packing_list (con 20 fotos en serie el request tardaba
    # 10+ min y el gateway respondía 502):
    # - Cuántas fotos se procesan a la vez. La mayor parte del tiempo es espera
    #   de la llamada al modelo. Medido con 25 fotos reales y un modelo simulado
    #   de 15 s: con 6 hilos alcanzaron 12 en 50 s, con 13 terminaron las 25 en
    #   ~47 s; con 25 fotos reales y el modelo real, 10 hilos tardaron 47.6 s.
    #   OpenRouter reserva saldo por cada llamada en curso (max_tokens completo):
    #   con poco saldo, 10 a la vez pueden dar 402 in_flight_budget (se reintenta).
    #   Cada hilo puede ocupar ~150 MB en su pico (foto + lectura de barras).
    #   Desde que el trabajo de CPU va por turnos (_PL_MAX_CPU) y las descargas
    #   tienen tope (_PL_MAX_EN_CURSO), los hilos casi solo esperan: se lanza uno
    #   por foto (hasta este tope) para que una foto que espera su lectura extra
    #   de barras no le quite el hilo a una que ni ha empezado. Las llamadas al
    #   modelo salen escalonadas por los turnos de CPU, no todas a la vez.
    _PL_MAX_WORKERS = 30
    # - Fotos que pueden estar a la vez entre la descarga y la llamada al modelo
    #   (con la foto a color completa en memoria, ~40 MB). Después de la llamada
    #   la foto se guarda en escala de grises (~13 MB) hasta terminar.
    _PL_MAX_EN_CURSO = 6
    # - Segundos máximos del proceso completo. Al cumplirse se responde 206 con
    #   lo ya procesado y las fotos faltantes en 'imagenes_pendientes', en vez de
    #   dejar que el gateway corte el request y se pierda todo.
    _PL_TIEMPO_LIMITE = 110
    # - Reintentos por foto cuando la llamada falla (402/429 de OpenRouter por
    #   llamadas simultáneas, respuesta truncada, timeout de red) o no regresa NS.
    #   Solo se reintenta si quedan al menos _PL_TIEMPO_MIN_INTENTO segundos antes
    #   del tiempo límite, esperando _PL_ESPERA_REINTENTO s x número de intento.
    _PL_INTENTOS = 3
    _PL_ESPERA_REINTENTO = 2
    _PL_TIEMPO_MIN_INTENTO = 15
    # - Lado mayor (px) de las imágenes que se mandan al modelo como data URL.
    #   Los códigos de barras se leen siempre sobre la foto original: reducirla
    #   antes hacía que se perdieran barras (hasta 6 de 32 en una foto).
    #   Con 3000 girar y codificar cada foto tardaba 2-6 s; los SN/MAC los lee el
    #   modelo en los recortes ampliados, la foto completa solo da el contexto.
    _PL_LADO_MAX = 2000
    # - Cuántos hilos pueden hacer a la vez trabajo pesado de CPU (lectura de
    #   barras, nitidez, giro, recortes). Las llamadas al modelo no cuentan: esas
    #   siguen hasta _PL_MAX_WORKERS. Con los 10 hilos compitiendo por la CPU, la
    #   lectura intensiva de barras (~2 s sola) tardaba 18-55 s, y al llegar el
    #   tiempo límite casi todas las fotos iban a medias. Con pocos a la vez las
    #   fotos terminan una tras otra y las que no alcanzan quedan sin empezar.
    _PL_MAX_CPU = 3
    # - Segundos máximos de la lectura intensiva y de la dirigida de barras, cada
    #   una. Se revisa entre pasadas: lo leído hasta ahí se conserva.
    _PL_TIEMPO_BARCODES_EXTRA = 12
    # - Cuando varias fotos esperan su lectura extra, el tiempo que queda se
    #   reparte entre ellas (sin bajar de este mínimo por foto), para que no se lo
    #   acaben las primeras y a las últimas no les toque nada.
    _PL_TIEMPO_BARCODES_EXTRA_MIN = 4
    # - Segundos antes del tiempo límite en que debe acabar la lectura extra de
    #   barras: si se pasa, la foto ya leída por el modelo cuenta como pendiente.
    _PL_MARGEN_FINAL = 3
    # - Tope de píxeles de las versiones ampliadas para leer códigos de barras.
    #   Sin tope, la lectura intensiva de una foto de 12.8 MP llegaba a ~200 MP y
    #   tardaba ~9 s; con 64 MP tarda ~1.8 s y lee los mismos códigos.
    _PL_MPX_BARCODES = 64_000_000
    # - Lado mayor (px) de cada recorte que se manda al modelo. El modelo reescala
    #   por dentro, ampliar más solo hace el payload más pesado.
    _PL_LADO_RECORTE = 2048
    # - Razonamiento del modelo (parámetro 'reasoning' de OpenRouter). Sin límite,
    #   gemini-3.5-flash llegaba a gastar 7680 de los 8000 tokens razonando y la
    #   respuesta salía truncada (y reintentar no lo arreglaba). Con effort 'low'
    #   la misma foto tarda ~5 s en vez de 25, cuesta ~1/4 y lee las 10 NS, todas
    #   verificadas con código de barras. None = no mandar el parámetro.
    _PL_REASONING = {'effort': 'low'}
    # - Segunda lectura: si después de los códigos de barras quedan NS/MAC sin
    #   verificar (o unidades que están en el código 2D pero no se leyeron), se
    #   le vuelven a pedir solo esas unidades al modelo con razonamiento alto, que
    #   confunde menos 'B'/'8'. Solo se hace si quedan _PL_TIEMPO_MIN_SEGUNDA s.
    _PL_SEGUNDA_REASONING = {'effort': 'high'}
    _PL_SEGUNDA_MAX_TOKENS = 16000
    _PL_TIEMPO_MIN_SEGUNDA = 40
    # - Duración máxima (s) de la segunda lectura. Si no alcanza, se queda la
    #   primera lectura con un aviso, en vez de perder la foto completa.
    _PL_SEGUNDA_TIMEOUT = 45
    # - Pasada dirigida de códigos de barras para fotos desenfocadas: promedia a
    #   lo largo de las barras y amplía solo en la dirección que las cruza.
    #   Combinaciones (largo del promedio px, ampliación, fuerza de nitidez,
    #   sigma); estas 4 cubren todo lo que leían 36 combinaciones probadas. En
    #   una foto borrosa leyó 13 códigos donde la lectura normal leía 2.
    _PL_COMBOS_DIRIGIDA = ((41, 4, 1.5, 1.2), (9, 5, 1, 1.8), (9, 4, 1, 1.2), (9, 4, 1.5, 1.2))
    # - Nitidez mínima de la foto (ver _nitidez), medida antes de enderezarla.
    #   Calibrado con 25 fotos reales: la que no dejó leer sus barras dio 1.27;
    #   una algo desenfocada que sí se leyó completa, 1.53; las nítidas, 2.46 a
    #   3.83. Con una sola foto borrosa de muestra, conviene revisarlo con más.
    _PL_NITIDEZ_MIN = 1.4

    def ocr_packing_list(self, image_source,
                          extra_instructions: str = None,
                          model: str = 'google/gemini-3.5-flash',
                          max_tokens: int = 8000,
                          tiempo_limite: float = None,
                          max_workers: int = None) -> dict:
        """
        Procesa una o varias fotos de etiquetas de cartón (una URL o una lista de
        URLs). Cada imagen se procesa por separado con _ocr_packing_list_carton y
        sus NS se juntan en una sola lista 'serials'. Si una NS aparece en más de
        una imagen se deja una sola vez y se reporta en el nodo 'duplicados' con
        la observación correspondiente.

        Las imágenes se procesan en paralelo (max_workers, default _PL_MAX_WORKERS),
        cada una con hasta _PL_INTENTOS intentos si falla, y el proceso completo se
        corta a los tiempo_limite segundos (default
        _PL_TIEMPO_LIMITE): las imágenes que no alcanzaron a terminar se regresan
        en data['imagenes_pendientes'] para volver a mandarlas en otra llamada.

        Returns:
            dict con:
                - status_code : 200 OK / 206 advertencias / 400 config / 500 error
                - data        : datos generales (de la primera imagen con datos),
                                'serials' de todas las imágenes, 'cartones' con el
                                detalle por imagen y 'duplicados' (si los hay)
                - msg         : mensaje de resultado
        """
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        if isinstance(image_source, str):
            image_source = [image_source]
        image_source = [
            img['file_url'] if isinstance(img, dict) else img
            for img in (image_source or [])
        ]
        image_source = [img for img in image_source if img]
        if not image_source:
            return {'status_code': 400, 'msg': 'Se requiere al menos una imagen'}

        tiempo_limite = tiempo_limite or self._PL_TIEMPO_LIMITE
        max_workers = max(1, min(max_workers or self._PL_MAX_WORKERS, len(image_source)))
        deadline = time.monotonic() + tiempo_limite

        # Nitidez de cada foto (url -> valor), la llenan los hilos en cuanto la miden.
        self._pl_nitidez = {}
        # Turnos de CPU y cupo de descargas compartidos por los hilos de esta
        # llamada (ver _pl_cpu y _pl_en_curso).
        self._pl_cpu_sem = _TurnosCPU(self._PL_MAX_CPU)
        self._pl_en_curso_sem = threading.Semaphore(self._PL_MAX_EN_CURSO)

        # Cada foto se procesa en su propio hilo; los resultados se juntan después
        # en el orden original para que la detección de duplicados no cambie.
        executor = ThreadPoolExecutor(max_workers=max_workers)
        futuros = {
            executor.submit(self._ocr_packing_list_carton_con_reintentos, url,
                            extra_instructions=extra_instructions, model=model,
                            max_tokens=max_tokens, deadline=deadline): idx
            for idx, url in enumerate(image_source, start=1)
        }
        _, sin_terminar = wait(futuros, timeout=max(0, deadline - time.monotonic()))
        # Las que no empezaron se cancelan; las que van a medias siguen en su hilo
        # y se descartan (el __main__ termina el proceso sin esperarlas).
        executor.shutdown(wait=False, cancel_futures=True)
        if sin_terminar:
            self._ocr_hilos_pendientes = True
        resultados = {idx: fut for fut, idx in futuros.items()}

        datos = {campo: None for campo in self._PACKING_LIST_HEADER}
        serials, cartones, warnings, correcciones = [], [], [], []
        pendientes = []  # URLs que no alcanzaron a procesarse en tiempo_limite
        vistos = {}      # sn -> serial (primera aparición)
        duplicados = {}  # sn -> {'sn', 'imagenes'} (nombres de archivo)

        def aviso_borrosa(idx, url):
            # Para las fotos que no terminaron: su aviso de borrosa venía en su
            # resultado, que no existe; se arma con la nitidez que alcanzó a medir.
            valor = self._pl_nitidez.get(str(url))
            if valor is not None and valor < self._PL_NITIDEZ_MIN:
                warnings.append(
                    f'Imagen {idx}: La foto se ve borrosa (nitidez {valor:.2f}, mínimo '
                    f'{self._PL_NITIDEZ_MIN}): las NS/MAC pueden no leerse bien, vuelve a '
                    'tomarla enfocando la etiqueta')

        for idx, url in enumerate(image_source, start=1):
            fut = resultados[idx]
            if fut in sin_terminar:
                pendientes.append(url)
                warnings.append(f'Imagen {idx}: no se alcanzó a procesar en el tiempo '
                                f'límite ({tiempo_limite:g} s)')
                aviso_borrosa(idx, url)
                continue
            try:
                res = fut.result()
            except TimeoutError as e:
                pendientes.append(url)
                warnings.append(f'Imagen {idx}: {e}')
                aviso_borrosa(idx, url)
                continue
            except Exception as e:
                print('>>> ocr_packing_list error en imagen', idx, url, e)
                warnings.append(f'Imagen {idx}: error al procesar ({e})')
                aviso_borrosa(idx, url)
                continue

            data = res.get('data') or {}
            if not data:
                warnings.append(f"Imagen {idx}: {res.get('msg', 'sin datos')}")
                continue
            # Una foto que no es etiqueta puede regresar JSON válido pero sin unidades.
            if not data.get('serials'):
                warnings.append(f'Imagen {idx}: no se encontraron NS')
                continue
            warnings.extend(f'Imagen {idx}: {w}' for w in res.get('warnings') or [])
            correcciones.extend(f'Imagen {idx}: {c}' for c in data.get('correcciones') or [])

            # Los datos generales se toman de la primera imagen que los traiga.
            for campo in self._PACKING_LIST_HEADER:
                if datos[campo] is None and data.get(campo) is not None:
                    datos[campo] = data[campo]
            extra = {c: data[c] for c in self._PACKING_LIST_EXTRA if data.get(c) is not None}
            for campo, valor in extra.items():
                datos.setdefault(campo, valor)

            # Nombre del archivo de la imagen, ej. 6abf1be4b3877b8ab33880c1.jpeg
            nombre_imagen = os.path.basename(urlparse(url).path) or url
            serials_imagen = data.get('serials') or []
            cartones.append({
                **{campo: data.get(campo) for campo in self._PACKING_LIST_HEADER},
                **extra,
                'imagen': nombre_imagen,
                'total_serials': len(serials_imagen),
                'nitidez': data.get('nitidez'),
                'foto_borrosa': bool(data.get('foto_borrosa')),
            })

            for serial in serials_imagen:
                sn = (serial.get('sn') or '').strip().upper()
                if sn and sn in vistos:
                    original = vistos[sn]
                    
                    # si el duplicado se encontro en la misma imagen se deja avanzar sin problema
                    nombre_imagen_original = original['imagen'][0]
                    if nombre_imagen == nombre_imagen_original:
                        print(f'duplicado {sn} es en la misma imagen {nombre_imagen}')
                        continue

                    dup = duplicados.setdefault(sn, {'sn': sn, 'imagenes': [nombre_imagen_original]})
                    dup['imagenes'].append(nombre_imagen)
                    if nombre_imagen not in original['imagen']:
                        original['imagen'].append(nombre_imagen)
                    continue
                serial['imagen'] = [nombre_imagen]
                serial['duplicado'] = False
                serial.setdefault('warning', False)
                serial.setdefault('message_warning', '')
                if sn:
                    vistos[sn] = serial
                serials.append(serial)

        print(f'>>> ocr_packing_list: {len(cartones)} de {len(image_source)} imágenes con '
              f'datos, {len(pendientes)} pendientes, '
              f'{tiempo_limite - (deadline - time.monotonic()):.1f} s')

        if not cartones:
            return {
                'status_code': 500,
                'msg': 'No se pudo procesar ninguna imagen',
                'warnings': warnings,
                'data': {'imagenes_pendientes': pendientes} if pendientes else {},
            }

        for sn, dup in duplicados.items():
            imagenes = ', '.join(dup['imagenes'])
            dup['observacion'] = f'La NS {sn} se encontró duplicada en las imágenes {imagenes}'
            vistos[sn]['duplicado'] = True

        datos['serials'] = serials
        datos['cartones'] = cartones
        if duplicados:
            datos['duplicados'] = list(duplicados.values())
        if correcciones:
            datos['correcciones'] = correcciones
        if pendientes:
            datos['imagenes_pendientes'] = pendientes
        datos['labelPhotos'] = image_source
        fecha_monterrey = datetime.now(timezone.utc).astimezone(
            ZoneInfo("America/Monterrey")
        )
        datos['confirmedAt'] = fecha_monterrey.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]

        if warnings:
            return {
                'status_code': 206,
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': warnings,
            }
        return {'status_code': 200, 'msg': 'OK', 'data': datos}

    @contextmanager
    def _pl_cpu(self, hasta: float = None, obligatorio: bool = True):
        """
        Turno de CPU para el trabajo pesado de una foto (ver _PL_MAX_CPU), con
        espera máxima hasta el time.monotonic() 'hasta'. Los obligatorios tienen
        prioridad sobre los opcionales (ver _TurnosCPU). Si no se consigue:
        - obligatorio=True lanza TimeoutError (la foto queda pendiente, igual que
          cuando no queda tiempo para llamar al modelo).
        - obligatorio=False entrega False para que quien llama se salte ese paso.
        Sin semáforo (llamada directa a _ocr_packing_list_carton) no limita nada.
        """
        sem = getattr(self, '_pl_cpu_sem', None)
        if sem is None:
            yield True
            return
        espera = max(0, hasta - time.monotonic()) if hasta else None
        if not sem.tomar(timeout=espera, prioritario=obligatorio):
            if obligatorio:
                raise TimeoutError('se alcanzó el tiempo límite esperando turno de CPU')
            yield False
            return
        try:
            yield True
        finally:
            sem.soltar()

    @contextmanager
    def _pl_en_curso(self, hasta: float = None):
        """
        Cupo para tener una foto a color en memoria, de la descarga a la llamada
        al modelo (ver _PL_MAX_EN_CURSO). Si no se consigue antes de 'hasta' la
        foto queda pendiente (TimeoutError).
        """
        sem = getattr(self, '_pl_en_curso_sem', None)
        if sem is None:
            yield
            return
        espera = max(0, hasta - time.monotonic()) if hasta else None
        if not sem.acquire(timeout=espera):
            raise TimeoutError('se alcanzó el tiempo límite esperando turno de descarga')
        try:
            yield
        finally:
            sem.release()

    def _packing_list_llamar_modelo(self, imagenes: list, system: str, prompt: str,
                                    model: str, max_tokens: int, reasoning='default',
                                    timeout: float = 60) -> dict:
        """
        Igual que self.ai.ocr_general, pero mandando además 'reasoning'
        (_PL_REASONING), que ocr_general de linkaform_api no permite pasar.
        Reutiliza los helpers del cliente para armar el mensaje y para validar
        la respuesta (detecta truncado y parsea el JSON del contenido).
        reasoning='default' usa _PL_REASONING; None no manda el parámetro.

        timeout es la duración TOTAL máxima de la llamada. El timeout de requests
        no sirve para eso: mide el tiempo entre bytes, y OpenRouter manda espacios
        en blanco cada pocos segundos mientras el modelo trabaja (una llamada con
        timeout=5 duró 11.5 s). Por eso la respuesta se lee por partes y se corta
        con TimeoutError al pasar el límite.
        """
        if reasoning == 'default':
            reasoning = self._PL_REASONING
        import json
        import requests
        from linkaform_api.integrations.openrouter import OPENROUTER_URL

        payload = {
            'model': model or self.ai.model,
            'messages': [
                {'role': 'system', 'content': system},
                {'role': 'user', 'content': self.ai._build_user_content(prompt, imagenes)},
            ],
            'max_tokens': max_tokens,
            'temperature': 0,
        }
        if reasoning:
            payload['reasoning'] = reasoning
        headers = dict(self.ai.headers, **{'X-Title': 'Clave10'})
        limite = time.monotonic() + max(1, timeout)
        # (conexión, entre bytes): si se deja de recibir del todo, requests corta.
        resp = requests.post(OPENROUTER_URL, headers=headers, json=payload,
                             timeout=(10, 30), stream=True)
        partes = []
        try:
            for parte in resp.iter_content(chunk_size=None):
                partes.append(parte)
                if time.monotonic() > limite:
                    raise TimeoutError(f'el modelo no respondió en {timeout:.0f} s')
        finally:
            resp.close()
        cuerpo = b''.join(partes).decode('utf-8', errors='replace')
        if resp.status_code != 200:
            raise RuntimeError(f'OpenRouter [{resp.status_code}]: {cuerpo}')
        return self.ai._parse_json(json.loads(cuerpo))

    def _ocr_packing_list_carton_con_reintentos(self, url, deadline: float = None,
                                                **kwargs) -> dict:
        """
        Llama a _ocr_packing_list_carton y, si truena o no regresa NS, lo vuelve a
        intentar (hasta _PL_INTENTOS veces) mientras quede tiempo antes de deadline.
        Si todos los intentos fallan, propaga el último error (o regresa el último
        resultado sin NS) para que ocr_packing_list lo reporte como antes.
        TimeoutError (no hubo tiempo para llamar al modelo) se propaga solo si no
        hubo un error previo más útil que reportar.
        """
        error, res, hechos = None, None, 0
        for intento in range(1, self._PL_INTENTOS + 1):
            if intento > 1:
                espera = self._PL_ESPERA_REINTENTO * (intento - 1)
                if deadline and time.monotonic() + espera + self._PL_TIEMPO_MIN_INTENTO > deadline:
                    print(f'>>> ocr_packing_list: sin tiempo para reintentar {url}')
                    break
                print(f'>>> ocr_packing_list: reintento {intento} de {url} '
                      f'({error or "sin NS"})'[:300])
                time.sleep(espera)
            hechos = intento
            try:
                res = self._ocr_packing_list_carton(url, deadline=deadline, **kwargs)
            except TimeoutError:
                if error is None:
                    raise
                break
            except Exception as e:
                error, res = e, None
                continue
            if (res.get('data') or {}).get('serials'):
                if intento > 1:
                    print(f'>>> ocr_packing_list: {url} OK en el intento {intento}')
                return res
            error = None
        if res is not None:
            return res
        raise RuntimeError(f'{hechos} intento(s): {error}') from error

    def _ocr_packing_list_carton(self, image_source,
                                 extra_instructions: str = None,
                                 model: str = 'google/gemini-3.5-flash',
                                 max_tokens: int = 8000,
                                 deadline: float = None) -> dict:
        """
        Extrae los datos de una foto de la etiqueta de un cartón/caja de equipo
        de telecomunicaciones (ej. ONTs Huawei): los datos generales impresos en
        el panel de la caja (modelo, marca, código de cartón, SKU, item, orden,
        cantidad) y, por cada unidad individual etiquetada dentro de la caja,
        su Prod ID, número de serie (SN) y dirección MAC.

        Args:
            image_source: URL remota, ruta local, o lista de imágenes (una por
                          cara del cartón, si las etiquetas de las unidades
                          continúan en más de una cara/foto).
            model:        Modelo OpenRouter a usar. Se usa 'flash' (no 'lite')
                          por default porque las etiquetas de las unidades son
                          densas y 'lite' tiende a omitir filas.
            max_tokens:   Sube este valor si el cartón trae muchas unidades
                          (varias caras/fotos o cajas grandes).
            deadline:     time.monotonic() a partir del cual ya no se llama al
                          modelo (TimeoutError) ni se hace la lectura intensiva
                          de códigos de barras.

        Returns:
            dict con:
                - status_code : 200 OK / 206 advertencias / 400 config / 500 error
                - data        : datos generales del cartón + lista de unidades
                                con su prod_id, sn y mac
                - msg         : mensaje de resultado
        """
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        # "system" le da el rol/contexto al modelo (quién es y cómo debe comportarse).
        # "prompt" (abajo) es la instrucción concreta de la tarea + el JSON exacto que
        # debe regresar. Separar ambos es el mismo patrón que usan ocr_equipo/ocr_vehiculo.
        system = (
            "You are a logistics specialist trained to read carton/box labels for "
            "telecommunications equipment (ONTs, modems, routers, network gear). "
            "These labels have a header panel with the equipment type, brand, model, "
            "carton code, SKU, item, order and quantity, followed by one small label "
            "per individual unit packed inside the carton, each with its own Prod ID, "
            "serial number (SN) and MAC address. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )

        # El JSON de abajo NO es el resultado: es el "molde"/schema que se le pide al
        # modelo que llene. Cada línea documenta qué campo de la etiqueta corresponde
        # a cada llave, para que el modelo sepa exactamente dónde leer cada dato.
        # - Los campos de nivel raíz (tipo_equipo, marca, modelo, ...) son datos del
        #   cartón completo (aparecen una sola vez en el panel de la etiqueta).
        # - "serials" es una lista con una entrada por cada mini-etiqueta de unidad
        #   individual (Prod ID / SN / MAC) impresa dentro/alrededor del cartón.
        prompt = (
            "Analyze the provided carton label image(s) as a single combined carton "
            "(if there are multiple images, treat them as different faces/photos of "
            "the SAME carton/box, since the individual unit labels can continue across "
            "faces). Transcribe the header panel data and, for EVERY individual unit "
            "label visible (each printed as 'PROD ID: ...' next to 'SN: ...' and "
            "'MAC: ...'), extract its three values exactly as printed — do not skip or "
            "summarize any unit, even if there are dozens of them. "
            "If a field cannot be determined from the image, use null. "
            "\n\n"
            "CHARACTER ACCURACY (critical): SN and MAC values are uppercase hexadecimal "
            "(only 0-9 and A-F; MACs are 12 chars). In this font the letter 'B' and the digit '8' look very similar, "
            "as do 'D' and '0': read every character individually, zooming in mentally. "
            "'B' has a straight, flat vertical stroke on its LEFT side and square corners "
            "on the left; '8' is rounded/curved on BOTH sides and narrower at the waist. "
            "'D' has a straight left side; '0' is an oval curved on both sides. "
            "Do NOT infer characters from the pattern of the other units' serials — "
            "transcribe exactly what is printed on each label. "
            "Do not include the 'SN:' / 'MAC:' prefixes, spaces, colons or hyphens in the values. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"
            '  "tipo_equipo": "string — equipment type description printed on the label, e.g. TERMINAL PARA RED DE FIBRA OPTICA, or null",\n'
            '  "marca": "string — MARCA field, e.g. HUAWEI, or null",\n'
            '  "modelo": "string — MODELO field, e.g. Huawei OptiXstar HG8141X7b-50, or null",\n'
            '  "codigo_carton": "string — CODIGO DE CARTON value, or null",\n'
            '  "sku": "string — SKU number printed next to its barcode, or null",\n'
            '  "item": "string — ITEM code, or null",\n'
            '  "order": "string — ORDER code, or null",\n'
            '  "qty": "number — QTY value printed on the label header, or null",\n'
            '  "code": "string — CODE value, or null",\n'
            '  "notes": "string — NOTES field, e.g. HECHO EN CHINA, or null",\n'
            '  "serials": [\n'
            '    {\n'
            '      "prod_id": "string — PROD ID of this unit label",\n'
            '      "sn": "string — SN (serial number) of this unit label",\n'
            '      "mac": "string — MAC address of this unit label, or null"\n'
            '    }\n'
            '  ],\n'
            '  "confianza": "string — alto / medio / bajo — overall confidence based on image clarity"\n'
            "}"
        )

        # Instrucciones extra opcionales (ej. "el Part No. siempre empieza con 5"),
        # se agregan al final del prompt tal cual las mande quien llama la función.
        if extra_instructions:
            prompt += f"\n\nAdditional instructions: {extra_instructions}"

        # Sanitizar image_source: ocr_general espera SIEMPRE una lista de URLs/rutas.
        # Si mandan un solo string lo envolvemos en lista; si mandan una lista de dicts
        # (ej. el formato de archivos adjuntos de LinkaForm: [{'file_url': '...'}]),
        # extraemos solo la URL de cada uno.
        if isinstance(image_source, str):
            image_source = [image_source]
        elif isinstance(image_source, list):
            image_source = [
                img['file_url'] if isinstance(img, dict) else img
                for img in image_source
            ]

        print('>>> ocr_packing_list image_source=', image_source)

        # Medición de tiempos por etapa. Cada foto corre en su propio hilo, así que
        # cada línea lleva el nombre del archivo; se imprime al terminar cada etapa
        # para que se vea hasta dónde llegó aunque luego truene o se acabe el tiempo.
        nombre = str(image_source[0]).rsplit('/', 1)[-1][:60] if image_source else '?'
        t_inicio = t_etapa = time.monotonic()

        def medir(etapa):
            nonlocal t_etapa
            ahora = time.monotonic()
            print(f'>>> tiempos [{nombre}] {etapa}: {ahora - t_etapa:.2f} s')
            t_etapa = ahora

        # Los códigos de barras se leen antes de llamar al modelo: sus valores sirven
        # para corregir el SN/MAC al final y su orientación para enderezar las fotos.
        # Cupo de fotos a color en memoria (ver _PL_MAX_EN_CURSO), de la descarga
        # hasta tener listo lo que se le manda al modelo.
        with self._pl_en_curso(deadline):
            medir('espera_descarga')
            imagenes = self._cargar_imagenes(image_source)
            medir('descarga')
            # Todo lo que sigue hasta la llamada al modelo es CPU: se hace con turno
            # (ver _PL_MAX_CPU). Si no llega el turno antes del límite la foto queda
            # pendiente.
            with self._pl_cpu(deadline):
                medir('espera_cpu')
                lectura = self._leer_barcodes(imagenes)
                medir('barcodes')
                # El código 2D (DataMatrix) del panel trae los PROD ID de todas las
                # unidades y se usa al final para confirmar la lista. Es barato
                # (~0.4 s) y se lee aquí, con turno prioritario, para que no se
                # quede sin leer si después no alcanza el tiempo.
                ids_2d = self._leer_codigo_2d(imagenes)
                medir('codigo_2d')
                # La nitidez se mide antes de enderezar: girar la foto la mueve hasta 0.35.
                nitidez = [self._nitidez(img) if img is not None else None for img in imagenes]
                medir('nitidez')
                # Se guarda por URL en cuanto se mide: si la foto no alcanza a terminar en
                # el tiempo límite, ocr_packing_list todavía puede avisar que está borrosa.
                if isinstance(getattr(self, '_pl_nitidez', None), dict):
                    for src, valor in zip(image_source, nitidez):
                        if valor is not None:
                            self._pl_nitidez[str(src)] = valor
                nitidez = [n for n in nitidez if n is not None]

                # Las etiquetas de ZTE tienen otro formato (sin Prod ID ni MAC por unidad),
                # se reconocen por sus S/N 'ZTEG...' en los códigos de barras y llevan su
                # propio prompt. Cualquier otra etiqueta sigue con el prompt de Huawei.
                if any(self._RE_SN_ZTE.fullmatch(b) for b in lectura['valores']):
                    print('>>> ocr_packing_list: formato ZTE')
                    system, prompt = self._packing_list_prompt_zte()
                    if extra_instructions:
                        prompt += f"\n\nAdditional instructions: {extra_instructions}"

                # Si la foto viene girada (ej. de cabeza) el modelo lee el texto al revés y
                # confunde más caracteres. Se endereza y se le manda la versión derecha.
                for i, grados in enumerate(lectura['orientaciones']):
                    if grados:
                        print(f'>>> ocr_packing_list: enderezando imagen {i + 1} ({grados}°)')
                        imagenes[i] = imagenes[i].rotate(-grados, expand=True)

                # Al modelo se le manda la foto que ya se descargó (reducida a _PL_LADO_MAX y
                # en base64) en vez de la URL, para que el proveedor no la vuelva a bajar de
                # Backblaze a resolución completa. Si no se pudo descargar, va la URL.
                imagenes_llm = [
                    self._imagen_a_data_url(img) if img is not None else src
                    for img, src in zip(imagenes, image_source)
                ]
                medir('data_url')

                # El modelo recibe la foto completa reducida y en caracteres tan pequeños
                # confunde 'B' con '8'. Además de las fotos originales se le mandan
                # recortes ampliados de cada foto para que lea los SN/MAC con más detalle.
                recortes = self._recortes_ampliados(imagenes)
                medir('recortes')
                # De aquí en adelante solo se leen códigos de barras, que trabajan
                # en escala de grises: se suelta la foto a color (~40 MB -> ~13 MB).
                imagenes = [img.convert('L') if img is not None else None
                            for img in imagenes]
        if recortes:
            prompt += (
                f"\n\nThe first {len(image_source)} image(s) are the full carton photo(s). "
                f"The remaining {len(recortes)} images are ZOOMED, overlapping sections of "
                "those same photos: use them to read every SN and MAC character by "
                "character. Units that appear in more than one section are the SAME unit — "
                "list each unit only once."
            )

        # Llamada al modelo de OpenRouter: le mandamos la(s) imagen(es) + system + prompt.
        # Si son varias imágenes (varias caras del cartón), el modelo las analiza como
        # un solo cartón, por eso el prompt dice "different faces/photos of the SAME carton".
        if deadline and time.monotonic() > deadline:
            raise TimeoutError('se alcanzó el tiempo límite antes de llamar al modelo')
        raw_text = self._packing_list_llamar_modelo(
            imagenes_llm + recortes, system, prompt, model=model, max_tokens=max_tokens,
            timeout=min(90, deadline - time.monotonic()) if deadline else 90)
        medir('modelo')

        # La respuesta viene con la forma típica de una API tipo OpenAI/OpenRouter:
        # {'choices': [{'message': {'content': <el JSON que pedimos>}}], ...}
        # Aquí solo navegamos esa estructura para sacar el contenido; si algo no viene
        # (ej. error del modelo), "datos" se queda como diccionario vacío.
        datos = {}
        if raw_text.get('choices'):
            choices = raw_text['choices']
            if isinstance(choices, list) and len(choices) > 0:
                content = choices[0].get('message', {}).get('content')
                if content:
                    datos = content

        print('ocr_packing_list datos=', datos)

        # _ocr_normalizar limpia texto (mayúsculas/espacios) en campos típicos de
        # identificación (curp, rfc, nombre). Un Packing List no trae esos campos,
        # así que aquí no cambia nada — se llama solo por consistencia con el resto
        # de las funciones de este archivo.
        datos = self._ocr_normalizar(datos)

        # Los recortes se traslapan, así que una unidad puede venir repetida.
        if recortes and isinstance(datos.get('serials'), list):
            unicos, vistos = [], set()
            for serial in datos['serials']:
                llave = (serial.get('prod_id') or serial.get('sn') or '').strip().upper()
                if llave and llave in vistos:
                    continue
                vistos.add(llave)
                unicos.append(serial)
            datos['serials'] = unicos

        # Igual que arriba: _ocr_validar_id valida formatos de CURP/RFC/fecha de
        # nacimiento. Para un Packing List siempre regresa una lista vacía (sin
        # advertencias), pero se deja para mantener el mismo flujo de respuesta
        # (200/206) que las demás funciones de OCR.
        errores = self._ocr_validar_id(datos)
        
        datos['labelPhotos'] = image_source
        fecha_monterrey = datetime.now(timezone.utc).astimezone(
            ZoneInfo("America/Monterrey")
        )
        datos['confirmedAt'] = fecha_monterrey.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]

        # El LLM a veces confunde 'B' con '8' (y 'D' con '0') en el SN/MAC. Cada
        # unidad trae su SN y MAC también en código de barras, así que cuando se
        # logran decodificar se usan para corregir lo leído por el modelo.
        # Una foto desenfocada casi no deja leer los códigos de barras y el modelo
        # confunde más caracteres: se avisa para que se vuelva a tomar.
        if nitidez:
            datos['nitidez'] = round(min(nitidez), 2)
            datos['foto_borrosa'] = datos['nitidez'] < self._PL_NITIDEZ_MIN
            if datos['foto_borrosa']:
                errores.append(
                    f"La foto se ve borrosa (nitidez {datos['nitidez']}, mínimo "
                    f"{self._PL_NITIDEZ_MIN}): las NS/MAC pueden no leerse bien, vuelve a "
                    "tomarla enfocando la etiqueta")

        def queda_tiempo(segundos=0):
            return not deadline or time.monotonic() + segundos < deadline

        if not lectura['disponible']:
            errores.append('No está instalada la lectura de códigos de barras (zxing-cpp): '
                           'las NS/MAC no se verificaron')
        else:
            medir('post_modelo')
            barcodes = set(lectura['valores'])
            correcciones, sin_verificar = self._packing_list_corregir_con_barcodes(
                datos, barcodes)
            # La pasada normal no siempre lee todas las barras (las más angostas
            # fallan) y entonces NS/MAC bien leídas por el LLM quedan sin verificar.
            # Solo en ese caso se hace la lectura extra (intensiva y, si siguen
            # faltando, dirigida), sobre las fotos ya enderezadas. Es CPU otra vez
            # y ya se tiene la lectura del modelo: si el turno no llega a tiempo se
            # salta (con las NS/MAC sin verificar como advertencia) en vez de perder
            # la foto completa. Todo debe acabar _PL_MARGEN_FINAL s antes del límite
            # para que la foto alcance a entrar.
            fin = (deadline - self._PL_MARGEN_FINAL) if deadline else None
            with self._pl_cpu(fin, obligatorio=False) if sin_verificar else nullcontext(False) as turno:
                if sin_verificar:
                    medir('espera_cpu_post')
                # Tiempo para esta foto: su parte de lo que queda entre las que esperan
                # turno, entre _PL_TIEMPO_BARCODES_EXTRA_MIN y lo que suman las dos
                # pasadas completas. La intensiva usa hasta la mitad y la dirigida lo
                # que reste. Con menos de 1 s no se intenta.
                tope = 0
                if turno:
                    ahora = time.monotonic()
                    tope = 2 * self._PL_TIEMPO_BARCODES_EXTRA
                    if fin:
                        sem = getattr(self, '_pl_cpu_sem', None)
                        otras = sem.opcionales_en_espera() if sem else 0
                        parte = (fin - ahora) * self._PL_MAX_CPU / (otras + self._PL_MAX_CPU)
                        tope = min(tope, max(self._PL_TIEMPO_BARCODES_EXTRA_MIN, parte),
                                   fin - ahora)
                if sin_verificar and tope < 1:
                    print('>>> ocr_packing_list: sin turno de CPU para la lectura extra de barras')
                    errores.append(f'No alcanzó el tiempo para la lectura extra de códigos '
                                   f'de barras ({len(sin_verificar)} NS/MAC sin verificar)')
                elif turno:
                    fin_foto = ahora + tope
                    print(f'>>> ocr_packing_list: lectura extra de barras, hasta {tope:.1f} s')

                    barcodes |= self._leer_barcodes(
                        imagenes, intensivo=True,
                        limite=min(ahora + tope / 2, ahora + self._PL_TIEMPO_BARCODES_EXTRA)
                    )['valores']
                    medir('barcodes_intensivo')
                    extra, sin_verificar = self._packing_list_corregir_con_barcodes(
                        datos, barcodes)
                    correcciones += extra
                    # Si siguen faltando (típico de una foto desenfocada), pasada dirigida.
                    if sin_verificar and time.monotonic() < fin_foto:
                        nuevos = self._leer_barcodes_dirigido(
                            imagenes, lectura['orientaciones'],
                            limite=min(fin_foto, time.monotonic() + self._PL_TIEMPO_BARCODES_EXTRA)
                        ) - barcodes
                        medir('barcodes_dirigido')
                        print('>>> ocr_packing_list: pasada dirigida, códigos nuevos=', nuevos)
                        if nuevos:
                            barcodes |= nuevos
                            extra, sin_verificar = self._packing_list_corregir_con_barcodes(
                                datos, barcodes)
                            correcciones += extra

            faltantes = []
            if ids_2d:
                extra, avisos_2d, faltantes = self._packing_list_verificar_prod_ids(datos, ids_2d)
                correcciones += extra
                errores.extend(avisos_2d)

            # Lo que siga sin verificar (o faltando) se le vuelve a pedir al modelo
            # con razonamiento alto. Si falla, se queda la primera lectura.
            por_releer = self._packing_list_sin_verificar(datos, barcodes)
            if (por_releer or faltantes) and not queda_tiempo(self._PL_TIEMPO_MIN_SEGUNDA):
                print('>>> ocr_packing_list: sin tiempo para la segunda lectura')
            elif por_releer or faltantes:
                restante = (deadline - time.monotonic() - 3) if deadline else self._PL_SEGUNDA_TIMEOUT
                try:
                    correcciones += self._packing_list_segunda_lectura(
                        datos, por_releer, faltantes, barcodes, imagenes_llm + recortes,
                        system, model=model, timeout=min(self._PL_SEGUNDA_TIMEOUT, restante))
                except Exception as e:
                    print('>>> ocr_packing_list: segunda lectura falló', e)
                    errores.append(f'No se pudo hacer la segunda lectura con el modelo ({e})'[:300])
                medir('segunda_lectura')
                extra, sin_verificar = self._packing_list_corregir_con_barcodes(datos, barcodes)
                correcciones += extra
                presentes = {(x.get('prod_id') or '').upper() for x in datos.get('serials') or []}
                faltantes = [f for f in faltantes if f not in presentes]

            for prod_id in faltantes:
                errores.append(f'La unidad con PROD ID {prod_id} está en el código 2D de la caja '
                               'pero no se encontró su etiqueta, revisarla manualmente')
            if correcciones:
                datos['correcciones'] = correcciones
            if barcodes:
                errores.extend(sin_verificar)
            else:
                errores.append('No se pudieron leer los códigos de barras de la foto: '
                               'las NS/MAC no se verificaron')

        modelo_series = datos.get('modelo') or ''
        marca_series = datos.get('marca') or ''
        # if modelo_series.lower() == 'huawei':
        if 'huawei' in modelo_series.lower() or 'huawei' in marca_series.lower():
            for serial in datos.get('serials', []):
                serial['sn'] = self._formatear_sn_huawei(serial.get('sn', ''))

        print(f'>>> tiempos [{nombre}] TOTAL: {time.monotonic() - t_inicio:.2f} s')

        if errores:
            return {
                'status_code': 206,
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }

        return {'status_code': datos.get('status_code', 200), 'msg': 'OK', 'data': datos}

    @staticmethod
    def _formatear_sn_huawei(sn: str):
        """
        El SN de Huawei viene con el prefijo 'HWTC' en hexadecimal (48575443);
        se reemplazan esos 8 caracteres por 'HWTC'. Si ya empieza por 'HWTC'
        se regresa tal cual.
        """
        if not sn:
            return None
        if sn.upper().startswith('HWTC'):
            return sn
        return f"HWTC{sn[8:]}"

    # Encabezados (ya normalizados por read_file: minúsculas, espacios -> '_')
    # que se aceptan como columna de NS.
    _COLUMNAS_SN = ('sn', 's/n', 'serial', 'serie', 'ns', 'n/s',
                    'numero_de_serie', 'número_de_serie', 'no._serie', 'num_serie')

    @staticmethod
    def _limpiar_sn(sn) -> str:
        """
        Normaliza un NS a texto: los float enteros pierden el '.0'
        (123456.0 -> '123456') y los int se pasan a str. Regresa '' si viene vacío.
        """
        if sn is None or isinstance(sn, bool):
            return ''
        if isinstance(sn, float):
            sn = int(sn) if sn.is_integer() else sn
        return str(sn).strip()

    def _serials_desde_excel(self, file_url: str) -> dict:
        """
        Lee el Excel de file_url con upfile.read_file y regresa en data los
        valores de la primera columna cuyo encabezado esté en _COLUMNAS_SN.
        """
        try:
            header, records = self.upfile.read_file(file_url=file_url)
        except Exception as e:
            return {'status_code': 400, 'msg': f'No se pudo leer el Excel de números de serie: {e}'}

        idx = next((i for i, col in enumerate(header) if col in self._COLUMNAS_SN), None)
        if idx is None:
            return {
                'status_code': 400,
                'msg': f'El Excel no tiene una columna de números de serie. Encabezados encontrados: {header}',
            }
        return {'status_code': 200, 'msg': 'OK', 'data': [row[idx] for row in records if len(row) > idx]}

    def formatear_serials(self, serials, marca: str = None) -> dict:
        """
        Recibe una lista de NS capturadas a mano (sin imagen) o la URL de un
        Excel con encabezado y una NS por renglón, y las regresa en el mismo
        formato que ocr_packing_list: data.serials como lista de {'sn': ...}.
        Si la marca es Huawei, a cada NS se le aplica el mismo formato que a
        las leídas de la etiqueta.
        """
        if isinstance(serials, str) and serials.strip().lower().startswith(('http://', 'https://')):
            excel = self._serials_desde_excel(serials.strip())
            if excel['status_code'] != 200:
                return excel
            serials = excel['data']
        elif isinstance(serials, str):
            serials = [serials]
        serials = [sn for sn in map(self._limpiar_sn, serials or []) if sn]
        if not serials:
            return {'status_code': 400, 'msg': 'Se requiere al menos un número de serie'}

        es_huawei = 'huawei' in (marca or '').lower()
        datos = {
            'marca': marca,
            'serials': [
                {'sn': self._formatear_sn_huawei(sn) if es_huawei else sn}
                for sn in serials
            ],
        }
        return {'status_code': 200, 'msg': 'OK', 'data': datos}

    # S/N de los módems ZTE, ej. ZTEG26193C9E ('ZTEG' + 8 hexadecimales).
    _RE_SN_ZTE = re.compile(r'ZTEG[0-9A-F]{8}')

    def _packing_list_prompt_zte(self) -> tuple:
        """
        Prompt para la etiqueta de cartón de ZTE: un panel con nombre del producto,
        modelo, cantidad, código de material, lote, fecha de producción, PO y SKU;
        un código de barras 'Telmex S/N' por unidad (sin Prod ID ni MAC) y al final
        los EN 'From'/'To' y el 'Carton Code'. Regresa el mismo JSON que el formato
        de Huawei (prod_id y mac en null) más los campos propios de ZTE.
        """
        system = (
            "You are a logistics specialist trained to read carton/box labels for "
            "telecommunications equipment (ONTs, modems, routers, network gear). "
            "This label is from ZTE: a header panel with product name, model, quantity, "
            "material code, production lot, production date, PO and SKU, followed by one "
            "barcode per unit packed inside the carton, each captioned 'Telmex S/N: ...', "
            "and at the bottom the 'From' / 'To' EN codes and the carton code. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )
        prompt = (
            "Analyze the provided carton label image(s) as a single combined carton "
            "(if there are multiple images, treat them as different faces/photos of "
            "the SAME carton/box). Transcribe the header panel data and, for EVERY "
            "'Telmex S/N: ...' caption visible, extract its serial number exactly as "
            "printed — do not skip or summarize any unit. "
            "If a field cannot be determined from the image, use null. "
            "\n\n"
            "CHARACTER ACCURACY (critical): each S/N is 'ZTEG' followed by 8 uppercase "
            "hexadecimal characters (only 0-9 and A-F), e.g. ZTEG26193C9E. In this font "
            "the letter 'B' and the digit '8' look very similar, as do 'D' and '0': read "
            "every character individually. "
            "Do NOT infer characters from the pattern of the other units' serials — "
            "transcribe exactly what is printed on each caption. "
            "Do not include the 'Telmex S/N:' / 'EN:' prefixes, spaces or colons in the values. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"
            '  "tipo_equipo": "string — Nombre del Producto, e.g. Módem Fibra Óptica, or null",\n'
            '  "marca": "string — always ZTE",\n'
            '  "modelo": "string — Modelo field, e.g. ZXHN F670L1FXS, or null",\n'
            '  "codigo_carton": "string — EN value under (Carton Code), e.g. EQUCT4FC1138, or null",\n'
            '  "sku": "string — SKU number, or null",\n'
            '  "item": "string — ZTE Codigo de Material value, or null",\n'
            '  "order": "string — PO value, or null",\n'
            '  "qty": "number — Cantidad value (only the number, e.g. 15), or null",\n'
            '  "code": null,\n'
            '  "notes": null,\n'
            '  "lote": "string — Lote de Produccion value, or null",\n'
            '  "fecha_produccion": "string — Fecha de Produccion value exactly as printed, e.g. 20260415, or null",\n'
            '  "en_desde": "string — EN value next to From, or null",\n'
            '  "en_hasta": "string — EN value next to To, or null",\n'
            '  "serials": [\n'
            '    {\n'
            '      "prod_id": null,\n'
            '      "sn": "string — Telmex S/N of this unit, e.g. ZTEG26193C9E",\n'
            '      "mac": null\n'
            '    }\n'
            '  ],\n'
            '  "confianza": "string — alto / medio / bajo — overall confidence based on image clarity"\n'
            "}"
        )
        return system, prompt

    # Caracteres que el OCR suele confundir entre sí en etiquetas hexadecimales.
    # Se normalizan a un mismo valor para comparar lo leído por el LLM contra
    # lo decodificado de los códigos de barras.
    _OCR_CONFUSIONES = str.maketrans({'B': '8', 'D': '0', 'O': '0'})

    def _cargar_imagenes(self, image_source: list) -> list:
        """
        Descarga/abre las fotos del cartón como imágenes PIL para poder generar
        recortes ampliados y leer códigos de barras. Regresa una lista alineada
        con image_source: si Pillow no está instalado o una foto no se puede abrir,
        en su lugar va None y el flujo sigue solo con lo que lea el LLM de la foto
        original.
        """
        try:
            import io
            import requests
            from PIL import Image, ImageOps
        except ImportError as e:
            print('>>> _cargar_imagenes: Pillow no disponible', e)
            return [None] * len(image_source)

        imagenes = []
        for src in image_source:
            try:
                if str(src).startswith('http'):
                    resp = requests.get(src, timeout=30)
                    resp.raise_for_status()
                    img = Image.open(io.BytesIO(resp.content))
                else:
                    img = Image.open(src)
                # Las fotos del celular guardan los píxeles acostados con la etiqueta
                # EXIF Orientation (ej. 6) para mostrarlos derechos; PIL no la aplica
                # sola. Se aplica aquí (giro sin pérdida) para trabajar la foto tal
                # como se tomó; el enderezado por códigos de barras sigue igual.
                img = ImageOps.exif_transpose(img)
                imagenes.append(img.convert('RGB'))
            except Exception as e:
                print('>>> _cargar_imagenes error en', src, e)
                imagenes.append(None)
        return imagenes

    def _imagen_a_data_url(self, img, quality: int = 85) -> str:
        """
        Convierte una imagen PIL en data URL JPEG para mandarla al modelo. Si pasa
        de _PL_LADO_MAX px por lado se manda una copia reducida: el modelo reescala
        por dentro y una foto completa de celular solo hace pesado el payload.
        """
        import base64
        import io
        from PIL import Image

        if max(img.size) > self._PL_LADO_MAX:
            img = img.copy()
            img.thumbnail((self._PL_LADO_MAX, self._PL_LADO_MAX), Image.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format='JPEG', quality=quality)
        b64 = base64.b64encode(buf.getvalue()).decode('utf-8')
        return f'data:image/jpeg;base64,{b64}'

    def _recortes_ampliados(self, imagenes: list, columnas: int = 2, filas: int = 2,
                            traslape: float = 0.12, escala: int = 2) -> list:
        """
        Divide cada foto en una cuadrícula de secciones que se traslapan (para no
        partir una etiqueta a la mitad) y amplía cada sección hasta 'escala' veces,
        sin pasar de _PL_LADO_RECORTE px por lado. Regresa los recortes
        como data URLs JPEG listos para mandarse al modelo junto con la foto original.
        """
        from PIL import Image

        recortes = []
        for img in imagenes:
            if img is None:
                continue
            ancho, alto = img.size
            paso_x, paso_y = ancho / columnas, alto / filas
            extra_x, extra_y = paso_x * traslape, paso_y * traslape
            for fila in range(filas):
                for col in range(columnas):
                    caja = (
                        int(max(0, col * paso_x - extra_x)),
                        int(max(0, fila * paso_y - extra_y)),
                        int(min(ancho, (col + 1) * paso_x + extra_x)),
                        int(min(alto, (fila + 1) * paso_y + extra_y)),
                    )
                    rec = img.crop(caja)
                    factor = min(escala, self._PL_LADO_RECORTE / max(rec.size))
                    if abs(factor - 1) > 0.01:
                        rec = rec.resize((int(rec.width * factor), int(rec.height * factor)),
                                         Image.LANCZOS)
                    recortes.append(self._imagen_a_data_url(rec))
        return recortes

    def _leer_barcodes(self, imagenes: list, intensivo: bool = False,
                       limite: float = None) -> dict:
        """
        Decodifica los códigos de barras Code128 de las imágenes del cartón.
        Las barras de cada unidad son pequeñas, por eso se intenta también con la
        imagen ampliada. Requiere zxing-cpp.

        Con intensivo=True se prueban más escalas, una versión con más nitidez y
        otro método de binarización (FixedThreshold). Lee barras que la pasada
        normal no logra (ej. las más angostas), pero tarda ~3 s por foto, por eso
        solo se usa cuando quedaron NS/MAC sin verificar.

        limite: time.monotonic() a partir del cual ya no se empieza otra pasada;
        se regresa lo leído hasta ahí.

        Returns:
            dict con:
                - disponible    : False si zxing-cpp no está instalado
                - valores       : set con el texto de todos los códigos leídos
                - orientaciones : por cada imagen (alineado con 'imagenes'), los
                                  grados (0/90/180/270) en que viene girada según
                                  sus códigos de barras, o None si no se leyó ninguno
        """
        from collections import Counter

        lectura = {
            'disponible': True,
            'valores': set(),
            'orientaciones': [None] * len(imagenes),
        }
        try:
            import zxingcpp
            from PIL import Image, ImageFilter, ImageOps
        except ImportError as e:
            print('>>> _leer_barcodes: lectura de códigos de barras deshabilitada', e)
            lectura['disponible'] = False
            return lectura

        def agotado():
            return limite is not None and time.monotonic() > limite

        for idx, img in enumerate(imagenes):
            if agotado():
                print('>>> _leer_barcodes: se alcanzó el límite de tiempo')
                break
            if img is None:
                continue
            giros = Counter()
            try:
                img = ImageOps.grayscale(img)
                if intensivo:
                    bases = (img, img.filter(ImageFilter.SHARPEN))
                    escalas = (1, 1.5, 2, 2.5, 3, 4)
                    binarizadores = (zxingcpp.Binarizer.LocalAverage,
                                     zxingcpp.Binarizer.FixedThreshold)
                else:
                    bases, escalas = (img,), (1, 2, 3)
                    binarizadores = (zxingcpp.Binarizer.LocalAverage,)
                # Las escalas que pasan de _PL_MPX_BARCODES se omiten (x1 siempre va).
                escalas = [e for e in escalas
                           if e == 1 or img.width * img.height * e * e <= self._PL_MPX_BARCODES]
                for base in bases:
                    for escala in escalas:
                        if agotado():
                            break
                        im = base if escala == 1 else base.resize(
                            (int(base.width * escala), int(base.height * escala)), Image.LANCZOS)
                        for binarizador in binarizadores:
                            if agotado():
                                break
                            # La intensiva no repite lo que ya hizo la pasada normal
                            # (foto sin filtro, x1/x2/x3, LocalAverage): leería lo mismo.
                            if (intensivo and base is img and escala in (1, 2, 3)
                                    and binarizador == zxingcpp.Binarizer.LocalAverage):
                                continue
                            for r in zxingcpp.read_barcodes(
                                    im, formats=zxingcpp.BarcodeFormat.Code128,
                                    binarizer=binarizador):
                                texto = (r.text or '').strip()
                                # Las etiquetas solo traen mayúsculas y dígitos; algo
                                # distinto (ej. '21z&080ADELLS...') es una lectura falsa.
                                if not re.fullmatch(r'[0-9A-Z]+', texto):
                                    continue
                                lectura['valores'].add(texto)
                                # La orientación viene en grados; se redondea al cuarto de
                                # vuelta más cercano para tolerar fotos un poco chuecas.
                                giros[round(r.orientation / 90) * 90 % 360] += 1
            except Exception as e:
                print('>>> _leer_barcodes error', e)
            if giros:
                lectura['orientaciones'][idx] = giros.most_common(1)[0][0]
        print('>>> _leer_barcodes valores=', lectura['valores'])
        print('>>> _leer_barcodes orientaciones=', lectura['orientaciones'])
        return lectura

    def _packing_list_corregir_con_barcodes(self, datos: dict, barcodes: set) -> tuple:
        """
        Corrige el SN y la MAC de cada unidad usando los códigos de barras.
        1. Se reemplaza un valor si existe exactamente un código de barras que
           coincide con él salvo por confusiones B/8, D/0, O/0 y que no es ya el
           SN/MAC de otra unidad.
        2. Lo que siga sin coincidir se compara contra los códigos de barras que
           no le corresponden a ninguna otra unidad: si exactamente uno difiere en
           un solo carácter (ej. 'B' leída en lugar de 'C', o un carácter de más o
           de menos), se usa ese.
        3. Por eliminación: si de un campo (sn o mac) queda un solo valor sin
           verificar y sobra un solo código de barras del mismo tipo (misma
           longitud y mismo prefijo, ej. '60A2C6'), ese código es el de la unidad.

        Returns:
            tupla (correcciones, sin_verificar): las correcciones hechas (para dejar
            rastro en la respuesta) y las advertencias de los valores que no
            coinciden con ningún código de barras leído.
        """
        avisos, pendientes = [], []
        # SN/MAC que ya tiene alguna unidad. Un código de barras que es el valor de
        # otra unidad no es candidato en ningún paso: con las confusiones B/8, D/0
        # ('...9B9DBA' y '...9B90BA' dan la misma clave) se le pondría a una unidad
        # el SN de otra, y su código, ya "libre", acabaría en una tercera por
        # eliminación. Se actualiza con cada corrección.
        usados = {
            re.sub(r'[\s:\-]', '', serial.get(campo) or '').upper()
            for serial in datos.get('serials') or [] for campo in ('sn', 'mac')
        }
        for serial in datos.get('serials') or []:
            # Se recalcula en cada llamada: la lectura intensiva puede verificar
            # un SN que la pasada normal había dejado sin verificar.
            serial.pop('warning', None)
            serial.pop('message_warning', None)
            for campo in ('sn', 'mac'):
                valor = re.sub(r'[\s:\-]', '', serial.get(campo) or '').upper()
                if not valor or valor in barcodes:
                    continue
                clave = valor.translate(self._OCR_CONFUSIONES)
                candidatos = [
                    b for b in barcodes - usados
                    if len(b) == len(valor) and b.translate(self._OCR_CONFUSIONES) == clave
                ]
                if len(candidatos) == 1:
                    serial[campo] = candidatos[0]
                    usados.add(candidatos[0])
                    avisos.append(f"{campo} corregido por código de barras: {valor} -> {candidatos[0]}")
                else:
                    pendientes.append((serial, campo, valor))

        # Códigos de barras que no son el valor de ninguna unidad: solo con esos se
        # intenta la corrección por un carácter, para no asignarle a una unidad el
        # SN/MAC de otra que difiera en un carácter.
        libres = barcodes - usados
        propuestas = []
        for serial, campo, valor in pendientes:
            candidatos = [b for b in libres if self._difiere_un_caracter(b, valor)]
            propuestas.append(candidatos[0] if len(candidatos) == 1 else None)

        restantes = []
        for (serial, campo, valor), propuesta in zip(pendientes, propuestas):
            # Si dos valores apuntan al mismo código de barras no se corrige ninguno.
            if propuesta and propuestas.count(propuesta) == 1:
                serial[campo] = propuesta
                libres.discard(propuesta)
                avisos.append(f"{campo} corregido por código de barras: {valor} -> {propuesta}")
            else:
                restantes.append((serial, campo, valor))

        sin_verificar = []
        for serial, campo, valor in restantes:
            mismo_campo = [r for r in restantes if r[1] == campo]
            del_tipo = [b for b in libres if len(b) == len(valor) and b[:6] == valor[:6]]
            if len(mismo_campo) == 1 and len(del_tipo) == 1:
                serial[campo] = del_tipo[0]
                avisos.append(f"{campo} corregido por código de barras (por eliminación): "
                              f"{valor} -> {del_tipo[0]}")
            else:
                mensaje = (f"{campo} {valor} no se pudo verificar con código de barras (no se "
                           "leyó su código o el valor está mal leído), revisarlo manualmente")
                sin_verificar.append(mensaje)
                # Solo el SN se marca en la unidad.
                if campo == 'sn':
                    serial['warning'] = True
                    serial['message_warning'] = 'SN' + mensaje[len(campo):]
        return avisos, sin_verificar

    @staticmethod
    def _limpiar_valor(valor) -> str:
        """SN/MAC/PROD ID sin espacios, dos puntos ni guiones, en mayúsculas."""
        return re.sub(r'[\s:\-]', '', str(valor or '')).upper()

    def _nitidez(self, img):
        """
        Qué tan enfocada está la foto, medido en las zonas con más contraste (la
        etiqueta): varianza del Laplaciano entre el contraste al cuadrado, sobre
        la foto reducida a 2000 px para que no dependa de la cámara. Una foto
        enfocada da ~2.5 o más; una desenfocada, ~1.3. None si falta OpenCV.
        """
        try:
            import cv2
            import numpy as np
            from PIL import Image
        except ImportError:
            return None
        im = img.convert('L')
        im.thumbnail((2000, 2000), Image.LANCZOS)
        g = np.asarray(im, dtype=np.float64)
        lap = cv2.Laplacian(g, cv2.CV_64F)
        t = 62
        celdas = [
            (lap[y:y + t, x:x + t].var(), g[y:y + t, x:x + t].std())
            for y in range(0, g.shape[0] - t, t) for x in range(0, g.shape[1] - t, t)
        ]
        if not celdas:
            return None
        celdas.sort(key=lambda c: c[1])
        top = celdas[-max(1, len(celdas) // 10):]
        return float(np.median([v / (c * c + 1e-6) for v, c in top]))

    def _leer_barcodes_dirigido(self, imagenes: list, orientaciones: list,
                                limite: float = None) -> set:
        """
        Lectura de Code128 pensada para fotos desenfocadas: en una foto borrosa
        las barras más delgadas (~1.7 px) se funden. Se promedia a lo largo de
        las barras (limpia ruido sin perder información), se amplía solo en la
        dirección que las cruza y se le da nitidez en esa dirección. Las fotos ya
        vienen enderezadas (barras verticales); si no se supo su orientación se
        prueba también girada 90°. ~1 s por foto. Requiere OpenCV.
        limite: time.monotonic() a partir del cual ya no se empieza otra pasada.
        """
        try:
            import cv2
            import numpy as np
            import zxingcpp
        except ImportError as e:
            print('>>> _leer_barcodes_dirigido: deshabilitada', e)
            return set()
        valores = set()
        for img, giro in zip(imagenes, orientaciones):
            if img is None:
                continue
            g = np.asarray(img.convert('L'))
            variantes = [g] if giro is not None else [g, cv2.rotate(g, cv2.ROTATE_90_CLOCKWISE)]
            try:
                for base in variantes:
                    for largo, fx, fuerza, sigma in self._PL_COMBOS_DIRIGIDA:
                        if limite is not None and time.monotonic() > limite:
                            print('>>> _leer_barcodes_dirigido: se alcanzó el límite de tiempo')
                            return valores
                        if base.size * fx > self._PL_MPX_BARCODES:
                            continue
                        im = cv2.blur(base, (1, largo))
                        im = cv2.resize(im, None, fx=fx, fy=1, interpolation=cv2.INTER_CUBIC)
                        borrosa = cv2.GaussianBlur(im, (0, 0), sigmaX=fx * sigma, sigmaY=0.1)
                        im = cv2.addWeighted(im, 1 + fuerza, borrosa, -fuerza, 0)
                        for binarizador in (zxingcpp.Binarizer.LocalAverage,
                                            zxingcpp.Binarizer.GlobalHistogram):
                            for r in zxingcpp.read_barcodes(
                                    im, formats=zxingcpp.BarcodeFormat.Code128,
                                    binarizer=binarizador):
                                texto = (r.text or '').strip()
                                if re.fullmatch(r'[0-9A-Z]+', texto):
                                    valores.add(texto)
            except Exception as e:
                print('>>> _leer_barcodes_dirigido error', e)
        return valores

    def _leer_codigo_2d(self, imagenes: list) -> set:
        """
        Lee el código 2D (DataMatrix/QR) del panel de la etiqueta. En las cajas
        Huawei trae los PROD ID de todas las unidades, uno por línea, y por su
        tamaño se lee aun con la foto borrosa. Regresa el set de valores.
        """
        try:
            import zxingcpp
        except ImportError:
            return set()
        valores = set()
        for img in imagenes:
            if img is None:
                continue
            try:
                for r in zxingcpp.read_barcodes(
                        img, formats=zxingcpp.BarcodeFormat.DataMatrix | zxingcpp.BarcodeFormat.QRCode):
                    for linea in re.split(r'[\r\n,;]+', r.text or ''):
                        linea = self._limpiar_valor(linea)
                        if re.fullmatch(r'[0-9A-Z]{8,}', linea):
                            valores.add(linea)
            except Exception as e:
                print('>>> _leer_codigo_2d error', e)
        print('>>> _leer_codigo_2d valores=', valores)
        return valores

    def _packing_list_verificar_prod_ids(self, datos: dict, ids_2d: set) -> tuple:
        """
        Compara los PROD ID leídos por el modelo con los del código 2D. Solo se
        aplica si el código 2D parece la lista de PROD ID de la caja (al menos la
        mitad coinciden tal cual); si no, se ignora.
        - Un PROD ID que no está en el 2D se corrige si exactamente uno de los
          que sobran difiere en un carácter o en una confusión B/8, D/0, O/0.
        - Los del 2D que no aparecen en ninguna unidad se regresan como faltantes.

        Returns:
            tupla (correcciones, avisos, faltantes)
        """
        serials = [x for x in datos.get('serials') or [] if x.get('prod_id')]
        if not serials:
            return [], [], []
        if sum(self._limpiar_valor(x['prod_id']) in ids_2d for x in serials) < len(serials) / 2:
            print('>>> ocr_packing_list: el código 2D no coincide con los PROD ID, se ignora')
            return [], [], []
        correcciones, avisos = [], []
        libres = ids_2d - {self._limpiar_valor(x['prod_id']) for x in serials}
        for serial in serials:
            valor = self._limpiar_valor(serial['prod_id'])
            if valor in ids_2d:
                continue
            clave = valor.translate(self._OCR_CONFUSIONES)
            candidatos = [
                b for b in libres
                if self._difiere_un_caracter(b, valor)
                or (len(b) == len(valor) and b.translate(self._OCR_CONFUSIONES) == clave)
            ]
            if len(candidatos) == 1:
                serial['prod_id'] = candidatos[0]
                libres.discard(candidatos[0])
                correcciones.append(f'prod_id corregido por código 2D: {valor} -> {candidatos[0]}')
            else:
                avisos.append(f'prod_id {valor} no está en el código 2D de la caja, '
                              'revisarlo manualmente')
        return correcciones, avisos, sorted(libres)

    def _packing_list_sin_verificar(self, datos: dict, barcodes: set) -> list:
        """Unidades (con PROD ID) cuyo SN o MAC no coincide con ningún código de barras."""
        return [
            x for x in datos.get('serials') or []
            if x.get('prod_id') and any(
                self._limpiar_valor(x.get(campo)) and self._limpiar_valor(x.get(campo)) not in barcodes
                for campo in ('sn', 'mac'))
        ]

    def _packing_list_segunda_lectura(self, datos: dict, por_releer: list, faltantes: list,
                                      barcodes: set, imagenes: list, system: str,
                                      model: str = None, timeout: float = 90) -> list:
        """
        Le vuelve a pedir al modelo, con razonamiento alto, el SN y la MAC solo de
        las unidades sin verificar (por_releer) y de las que están en el código 2D
        pero no se leyeron (faltantes). Reemplaza los valores que no estaban
        verificados por código de barras y agrega las unidades faltantes que
        encuentre. Regresa la lista de correcciones hechas.
        """
        prod_ids = [self._limpiar_valor(x['prod_id']) for x in por_releer] + list(faltantes)
        prompt = (
            "The images are photo(s) of a telecommunications equipment carton label, "
            "followed by ZOOMED sections of the same photo(s). Each individual unit label "
            "shows 'PROD ID: ...' next to 'SN: ...' and 'MAC: ...'. For EACH of the "
            f"following PROD IDs, find its unit label and transcribe its SN and MAC: "
            f"{', '.join(prod_ids)}.\n\n"
            "CHARACTER ACCURACY (critical): SN and MAC are uppercase hexadecimal (only 0-9 "
            "and A-F; MACs are 12 chars). The letter 'B' and the digit '8' look very similar, "
            "as do 'D' and '0': read every character individually in the zoomed sections. "
            "'B' has a straight, flat vertical stroke on its LEFT side; '8' is rounded on "
            "BOTH sides. 'D' has a straight left side; '0' is an oval. Do NOT infer "
            "characters from other units' serials. Do not include the 'SN:' / 'MAC:' "
            "prefixes, spaces, colons or hyphens. If a PROD ID or a value is not visible, "
            "use null.\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            '{"serials": [{"prod_id": "string", "sn": "string or null", "mac": "string or null"}]}'
        )
        raw = self._packing_list_llamar_modelo(
            imagenes, system, prompt, model=model, max_tokens=self._PL_SEGUNDA_MAX_TOKENS,
            reasoning=self._PL_SEGUNDA_REASONING, timeout=timeout)
        contenido = ((raw.get('choices') or [{}])[0].get('message') or {}).get('content') or {}
        leidos = {
            self._limpiar_valor(x.get('prod_id')): x
            for x in (contenido.get('serials') if isinstance(contenido, dict) else None) or []
            if isinstance(x, dict) and x.get('prod_id')
        }
        print('>>> ocr_packing_list: segunda lectura=', leidos)

        correcciones = []
        for serial in por_releer:
            nuevo = leidos.get(self._limpiar_valor(serial['prod_id']))
            if not nuevo:
                continue
            for campo in ('sn', 'mac'):
                actual = self._limpiar_valor(serial.get(campo))
                valor = self._limpiar_valor(nuevo.get(campo))
                if valor and valor != actual and actual not in barcodes:
                    serial[campo] = valor
                    correcciones.append(f'{campo} corregido por segunda lectura del modelo: '
                                        f'{actual} -> {valor}')
        for prod_id in faltantes:
            nuevo = leidos.get(prod_id)
            if nuevo and (nuevo.get('sn') or nuevo.get('mac')):
                datos.setdefault('serials', []).append({
                    'prod_id': prod_id,
                    'sn': self._limpiar_valor(nuevo.get('sn')) or None,
                    'mac': self._limpiar_valor(nuevo.get('mac')) or None,
                })
                correcciones.append(f'unidad {prod_id} agregada por segunda lectura del modelo '
                                    '(estaba en el código 2D)')
        return correcciones

    @staticmethod
    def _difiere_un_caracter(a: str, b: str) -> bool:
        """True si a y b difieren en exactamente un carácter: uno cambiado,
        uno de más o uno de menos."""
        if len(a) == len(b):
            return sum(x != y for x, y in zip(a, b)) == 1
        if abs(len(a) - len(b)) != 1:
            return False
        corto, largo = sorted((a, b), key=len)
        return any(largo[:i] + largo[i + 1:] == corto for i in range(len(largo)))


if __name__ == "__main__":
    acceso_obj = Accesos(settings, sys_argv=sys.argv)
    acceso_obj.console_run()

    # ── Datos de entrada ──────────────────────────────────────
    print('acceso_obj.data=',acceso_obj.data)
    data   = acceso_obj.data.get('data', {})
    form_id   = acceso_obj.data.get('form_id')
    option = data.get('option', '')
    nombre = data.get('nombre', data.get('name'))
    is_employee = data.get('is_employee', data.get('is_employee'))

    # image_source: URL remota o ruta local de la imagen
    # Ejemplos:
    #   "https://f001.backblazeb2.com/file/app-linkaform/.../ine.jpg"
    #   "/tmp/identificacion.png"
    image_source = data.get('image_source', '')
    # form_id destino donde se creará el registro (opcional)
    # Si no se manda, solo extrae y retorna el JSON sin crear registro
    print('data=', data)
    # Campos extra a extraer en modo ocr genérico (opcional)
    # Ejemplo: ["numero_factura", "total", "fecha", "rfc_emisor"]
    fields = data.get('fields', [])

    # Instrucciones adicionales al modelo (opcional)
    extra_instructions = data.get('extra_instructions', '')

    # Modelo de OpenRouter a usar (opcional, usa el default del config)

    # ── Router de opciones ────────────────────────────────────
    print('option=', option)
    is_employee = True
    
    if option == 'formatear_serials':
        # No usa imagen ni OpenRouter: solo da formato a NS capturadas a mano
        # o leídas de un Excel (con encabezado; columna según _COLUMNAS_SN).
        # data.serials: ["48575443A1B2C3D4", ...] o "https://.../serials.xlsx"
        # data.marca: "huawei" u otra
        response = acceso_obj.formatear_serials(
            serials=data.get('serials', []),
            marca=data.get('marca'),
        )

    elif not acceso_obj.ai:
        # El usuario no configuró OPENROUTER_API_KEY en account_settings.py
        response = {
            'status_code': 400,
            'msg': 'OpenRouter no está configurado. Agrega OPENROUTER_API_KEY en account_settings.py'
        }

    elif not image_source:
        print('data---', data)
        response = {
            'status_code': 400,
            'msg': 'Se requiere image_source en data'
        }
        acceso_obj.LKFException(response)

    elif option == 'ocr_id':
        # Extrae datos de una identificación (INE, pasaporte, licencia)
        # Retorna JSON con los campos del documento
        response = acceso_obj.ocr_identificacion(
            image_source=image_source,
            form_id=form_id,
            name=nombre,
            is_employee=is_employee
        )

    elif option == 'ocr_doc':
        # OCR genérico — extrae campos específicos de cualquier imagen
        response = acceso_obj.ocr_documento(
            image_source=image_source,
            fields=fields,
            extra_instructions=extra_instructions,
            form_id=form_id,
        )
    elif option == 'ocr_articulo_perdido':
        # OCR genérico — extrae campos específicos de cualquier imagen
        response = acceso_obj.ocr_articulo_perdido(
            image_source=image_source
        )
    elif option == 'ocr_articulo':
        # OCR genérico — extrae campos específicos de cualquier imagen
        response = acceso_obj.ocr_articulo_concesionado(
            image_source=image_source
        )
    elif option == 'ocr_paquete':
        # OCR genérico — extrae campos específicos de cualquier imagen
        response = acceso_obj.ocr_paquete(
            image_source=image_source,
            fields=fields,
            extra_instructions=extra_instructions,
        )
    elif option == 'ocr_batch':
        # Procesa una lista de imágenes en batch
        # image_source puede ser lista de URLs o ruta a archivo .txt
        images = data.get('images', [])
        if not images and image_source:
            # Si mandaron un solo image_source, lo ponemos en lista
            images = [image_source]
        response = acceso_obj.ocr_batch(
            images=images,
            option_type=data.get('ocr_type', 'ocr_id'),
            form_id=form_id,
            model=model or None,
        )
    elif option == 'ocr_truck':
        # Procesa una lista de imágenes en batch
        # image_source puede ser lista de URLs o ruta a archivo .txt
        images = data.get('images', [])
        if not images and image_source:
            # Si mandaron un solo image_source, lo ponemos en lista
            images = [image_source]
        response = acceso_obj.ocr_truck(
            image_source=image_source,
            fields=fields,
            extra_instructions=extra_instructions,
        )
    elif option == 'ocr_vehiculo':
        response = acceso_obj.ocr_vehiculo(
            image_source=image_source,
            fields=fields,
            extra_instructions=extra_instructions,
        )
    elif option == 'ocr_persona':
        response = acceso_obj.ocr_persona(
            image_source=image_source,
            extra_instructions=extra_instructions,
        )
    elif option == 'ocr_equipo':
        response = acceso_obj.ocr_equipo(
            image_source=image_source,
            extra_instructions=extra_instructions,
        )
    elif option == 'ocr_acceso_transportista':
        response = acceso_obj.ocr_acceso_transportista(
            image_source=image_source,
            extra_instructions=extra_instructions,
        )
    elif option == 'ocr_packing_list':
        # image_source puede ser una URL o una lista de URLs (una por cartón)
        images = data.get('images') or image_source
        if isinstance(images, (str, dict)):
            images = [images]
        response = acceso_obj.ocr_packing_list(
            image_source=images,
            extra_instructions=extra_instructions,
            tiempo_limite=data.get('tiempo_limite'),
            max_workers=data.get('max_workers'),
        )
    else:
        response = {'msg': 'Empty', 'valid_options': ['ocr_id', 'ocr_doc', 'ocr_batch', 'ocr_paquete', 'ocr_truck', 'ocr_vehiculo', 'ocr_persona', 'ocr_equipo', 'ocr_articulo_perdido', 'ocr_articulo', 'ocr_packing_list', 'formatear_serials']}

    acceso_obj.HttpResponse({'data': response})

    # ocr_packing_list deja hilos a medias cuando corta por tiempo límite. Python
    # esperaría a que terminen antes de salir (y con eso volvería el 502), así que
    # se vacía la salida y se termina el proceso sin esperarlos.
    if getattr(acceso_obj, '_ocr_hilos_pendientes', False):
        sys.stdout.flush()
        os._exit(0)
