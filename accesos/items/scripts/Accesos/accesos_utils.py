# -*- coding: utf-8 -*-
import pytz,threading, random, re, time, unicodedata, tempfile, os
import sys, simplejson, json, pytz, base64, requests

from datetime import datetime, timedelta, date
from math import ceil
from bson import ObjectId
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor, as_completed

from linkaform_api import base, generar_qr
from lkf_addons.addons.accesos.app import Accesos

class Accesos(Accesos):
    print('Entra a accesos_utils')

    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)
        self.f.update({
            'duracion_rondin':'6639b47565d8e5c06fe97cf3',
            'duracion_traslado_area':'6760a9581e31b10a38a22f1f',
            'fecha_inspeccion_area':'6760a908a43b1b0e41abad6b',
            'fecha_inicio_rondin':'6760a8e68cef14ecd7f8b6fe',
            'status_user':'6639b2744bb44059fc59eb62',
            'nombre_recorrido':'6644fb97e14dcb705407e0ef',
            
            'option_checkin': '663bffc28d00553254f274e0',
            'image_checkin': '6855e761adab5d93274da7d7',
            'comment_checkout': '68798dd1205f333d8f53a1c7',
            'start_shift': '6879828d0234f02649cad390',
            'end_shift': '6879828d0234f02649cad391',
            'foto_end': '6879823d856f580aa0e05a3b',
            
            'dias_libres': '68bb20095035e61c5745de05',
            'nombre_horario': '68b6427cc8f94827ebfed695',
            'hora_entrada': '68b6427cc8f94827ebfed696',
            'hora_salida': '68b6427cc8f94827ebfed697',
            'tolerancia_retardo': '68b6427cc8f94827ebfed698',
            'retardo_maximo': '68b642e2bc17e2713cabe019',
            'grupo_turnos': '68b6427cc8f94827ebfed699',
            'horas_trabajadas': '68d6b0d5f7865907a86c37d7',
            'status_turn': '68d5bbb57691dec5a7640358',
            
            'tipo_guardia': '68acee270f2af5e173b7f92e',
            'nombre_guardia_suplente': '68acb67685a044b5fdd869b2',
            'estatus_guardia': '663bffc28d00553254f274e0',
            'foto_inicio_turno': '6855e761adab5d93274da7d7',
            'foto_cierre_turno': '6879823d856f580aa0e05a3b',
            'fecha_inicio_turno': '6879828d0234f02649cad390',
            'fecha_cierre_turno': '6879828d0234f02649cad391',
            'comentario_inicio_turno': '66a5b9bed0c44910177eb724',
            'comentario_cierre_turno': '68798dd1205f333d8f53a1c7',
            'nombre_horario': '68b6427cc8f94827ebfed695',
            'hora_entrada': '68b6427cc8f94827ebfed696',
            'hora_salida': '68b6427cc8f94827ebfed697',
            'dias_de_la_semana': '68b861ba34290efdd49ab24f',
            'tolerancia_retardo': '68b6427cc8f94827ebfed698',
            'retardo_maximo': '68b642e2bc17e2713cabe019',
            'grupo_ubicaciones_horario': '68b6427cc8f94827ebfed699',
            'dias_libres_empleado': '68bb20095035e61c5745de05',
            'duracion_estimada': '6854459836ea891d9d2be7d9',
            
            'grupo_comentarios_generales': '6927a0cdc03f0f8e5355437a',
            'grupo_comentarios_generales_fecha': '6927a0ea1c378cbd7f60a135',
            'grupo_comentarios_generales_texto': '6927a0ea1c378cbd7f60a136',
            'grupo_comentarios_generales_evidencia': '6b052817b27ada50a003132e',
            'grupo_comentarios_generales_documento': '6b057e04ab0f44fb054c8b38',
            'nombre_suplente': '6927a1176c60848998a157a2',
            'documento_check': '692a1b4e005c84ce5cd5167f',
            'datos_requeridos': '6769756fc728a0b63b8431ea',
            'envio_por': '6810180169eeaca9517baa5b',
            'configuracion_de_accesos': '696e6dda9517e760679e71eb',
            'tipo_de_notificacion': '699dfe3b82be0dbe0319d38c',
            'tipo_rondin': '69b9b98d2a02f4a0dd35f5c1'
        })

        self.CONFIGURACION_RECORRIDOS = self.lkm.catalog_id('configuracion_de_recorridos')
        self.CONFIGURACION_RECORRIDOS_ID = self.CONFIGURACION_RECORRIDOS.get('id')
        self.CONFIGURACION_RECORRIDOS_OBJ_ID = self.CONFIGURACION_RECORRIDOS.get('obj_id')
        self.REGISTRO_ASISTENCIA = self.lkm.form_id('registro_de_asistencia','id')
        self.FORMATO_VACACIONES = self.lkm.form_id('formato_vacaciones_aviso','id')
        self.USUARIOS_FORM = self.lkm.form_id('usuarios', 'id')
        self.ENVIO_DE_NOTIFICACIONES_FORM = self.lkm.form_id('envio_de_notificaciones', 'id')
        self.CONFIGURACION_DE_RECORRIDOS_FORM = self.lkm.form_id('configuracion_de_recorridos','id')
        self.CONF_MODULO_SEGURIDAD = self.lkm.form_id('configuracion_modulo_seguridad','id')
        self.BITACORA_TRANSPORTISTAS = self.lkm.form_id('bitacora_de_transportistas','id')
        # OJO: el slug real registrado en Linkaform es "configuracin..." (sin "ó") —
        # Linkaform le quitó el acento de forma imperfecta al generar el nombre técnico
        # a partir de "Configuración de Flujo de Transportistas". No "corregir" esto sin
        # antes confirmar el item_name real en LKFModules.
        self.CONFIGURACION_FLUJO_TRANSPORTISTAS = self.lkm.form_id('configuracin_de_flujo_de_transportistas','id')

        self.INSPECCION_ENTRADA_CTPAT_TRACTOR = self.lkm.form_id('inspeccion_de_entrada_ctpat_tractor_cabezal','id')
        self.INSPECCION_ENTRADA_CTPAT_REMOLQUE = self.lkm.form_id('inspeccion_de_entrada_ctpat_remolque','id')
        self.INSPECCION_ENTRADA_CTPAT_CONTENEDOR = self.lkm.form_id('inspeccion_de_entrada_ctpat_contenedor','id')
        self.INSPECCION_SELLO = self.lkm.form_id('inspeccion_de_sello','id')

        self.f.update({
            'areas_del_rondin': '66462aa5d4a4af2eea07e0d1',
            'comentario_area_rondin': '66462b9d7124d1540f962088',
            'comentario_check_area': '681144fb0d423e25b42818d4',
            'estatus_del_recorrido': '6639b2744bb44059fc59eb62',
            'fecha_hora_inspeccion_area': '6760a908a43b1b0e41abad6b',
            'fecha_programacion':'6760a8e68cef14ecd7f8b6fe',
            'fecha_hora_fin':'6760a8e68cef14ecd7f8b6ff',
            'foto_evidencia_area': '681144fb0d423e25b42818d2',
            'foto_evidencia_area_rondin': '66462b9d7124d1540f962087',
            'grupo_de_areas_recorrido': '6645052ef8bc829a5ccafaf5',
            'nombre_area':'663e5d44f5b8a7ce8211ed0f',
            'nombre_del_recorrido': '6645050d873fc2d733961eba',
            'crear_incidencias_automatico': '6b054279f621f2130d31d298',
            'nombre_del_recorrido_en_catalog': '6644fb97e14dcb705407e0ef',
            'ubicacion_recorrido': '663e5c57f5b8a7ce8211ed0b',
            'fecha_inicio_rondin': '6818ea068a7f3446f1bae3b3',
            'fecha_fin_rondin': '6760a8e68cef14ecd7f8b6ff',
            'check_status': '681fa6a8d916c74b691e174b',
            'grupo_incidencias_check': '681144fb0d423e25b42818d3',
            'incidente_open': '6811455664dc22ecae83f75b',
            'incidente_area': '663e5d44f5b8a7ce8211ed0f',
            'incidente_location': '663e5c57f5b8a7ce8211ed0b',
            'incidente_evidencia': '681145323d9b5fa2e16e35cd',
            'incidente_documento': '685063ba36910b2da9952697',
            'url_registro_rondin': '6750adb2936622aecd075607',
            'url_inspeccion_area_rondin': '69df158c24393b4604e5171d',
            'bitacora_rondin_incidencias': '686468a637d014b9e0ab5090',
            'personalizacion_pases': '695d2e1f6be562c3da95c4a7',
            'pases': '695d31b503ccc7766ac28507',
            'grupo_alertas': '695d35b618a37ea04899524f',
            'nombre_alerta': '695d36605f78faab793f497b',
            'accion_alerta': '695d36605f78faab793f497c',
            'llamar_num_alerta': '695d36605f78faab793f497d',
            'email_alerta': '695d36605f78faab793f497e',
            'free_day_start': '55887b7e01a4de2ea71c5ab4',
            'free_day_end': '55887b7e01a4de2ea71c5ab5',
            'free_day_type': '55887b7e01a4de2ea71c5ab2',
            'free_day_autorization': '55887b7e01a4de2ea71c5ab8',
            'grupo_incluir': '69974d3806cc6d6a17f8b1fa',
            'pases_incluir': '69974d55879296015c1cd8d2',
            'prefijo_telefonico':'6a221532db633d0cf4faf12f',
            'grupo_requisitos':"676975321df93a68a609f9ce",
        })
        
        self.checkin_fields.update({
            'nombre_suplente':'6927a1176c60848998a157a2'
        })

        self.pase_entrada_fields.update({
            'grupo_vehiculos':'663e446cadf967542759ebba',
        })

        self.envio_correo_fields.update({
            'phone_to': '699f302213e8f8740c465bfc',
            'tipo_de_notificacion': '699dfe3b82be0dbe0319d38c'
        })
        self.cons_f.update({
            'quien_recibe_otro': '69c47a1ce96590f9dbf494b0',
        })

        self.configuracion_area = {
            'area': '663e5d44f5b8a7ce8211ed0f',
            'create_area': '688a33d9e61fcd2c299ff39e',
            'comentarios': '68504a3fd3ebdc2e9b9869d2',
            'foto_area': '68487646684fe30a8f9f3ef4',
            'nombre_nueva_area': '688a33d9e61fcd2c299ff39f',
            'option': '68487646684fe30a8f9f3ef2',
            'status': '689a46342038ded0e949be07',
            'status_comment': '689a46342038ded0e949be08',
            'qr_area': '68487646684fe30a8f9f3ef3',
            'tag_id': '68487646684fe30a8f9f3ef3',
            'ubicacion': '663e5c57f5b8a7ce8211ed0b',
        }

        self.area_update = {
            'foto_area': '6763096aa99cee046ba766ad',
            'tag_id_area': '6762f7b0922cc2a2f57d4044',
            'tipo_area': '663e5e68f5b8a7ce8211ed18',
            'nombre_direccion': '663a7e0fe48382c5b1230901',
            'estatus_area': '663e5e4bf5b8a7ce8211ed15',
            'estatus': '663e5e4bf5b8a7ce8211ed14',
            'qr_area': '663e5e4bf5b8a7ce8211ed13',
            'pais_area': '663a7ca6e48382c5b12308fa',
            'ciudad_area': '6654187fc85ce22aaf8bb070',
            'colonia_area': '663a7f79e48382c5b123090a',
            'direccion_area': '663a7e0fe48382c5b1230902',
            'geolocalizacion_area': '663e5c8cf5b8a7ce8211ed0c',
            'geolocalizacion_area_ubicacion': '688bac1ecfdcf8b16eb209b5',
        }

        self.incidence_filter = {
            'reporta_incidencia': "",
            'fecha_hora_incidencia':"",
            'ubicacion_incidencia':"",
            'area_incidencia': "",
            'incidencia':"",
            'comentario_incidencia': "",
            'tipo_dano_incidencia': "",
            'dano_incidencia':"",
            'evidencia_incidencia': [],
            'documento_incidencia':[],
            'prioridad_incidencia':"",
            'notificacion_incidencia':"",
            'datos_deposito_incidencia': [],
            'tags':[],
            'categoria':"",
            'sub_categoria':"",
            'incidente':"",
            'nombre_completo_persona_extraviada':"",
            'edad':"",
            'color_piel':"",
            'color_cabello':"",
            'estatura_aproximada':"",
            'descripcion_fisica_vestimenta':"",
            'nombre_completo_responsable':"",
            'parentesco':"",
            'num_doc_identidad':"",
            'telefono':"",
            'info_coincide_con_videos':"",
            'responsable_que_entrega':"",
            'responsable_que_recibe':"",
            'afectacion_patrimonial_incidencia':[],
            'personas_involucradas_incidencia': [],
            'acciones_tomadas_incidencia':[],
            'seguimientos_incidencia':[],
            'valor_estimado':"",
            'pertenencias_sustraidas':"",
            'placas':"",
            'tipo':"",
            'marca':"",
            'modelo':"",
            'color':"",
        }
        
        self.check_area_filter = {
            "tag_id": "",
            "ubicacion": "",
            "area": "",
            "tipo_de_area": "",
            "foto_del_area": [],
            "evidencia_incidencia": [],
            "documento_incidencia": [],
            "incidencias": [],
            "comentario_check_area": "",
            "status_check_area": "",
        }
        
        self.f.update({
            'bitacora_rondin_url': '690cefdca2dff2f469da17e0',
            'cantidad_areas_inspeccionadas': '68a7b68a22ac030a67b7f8f8',
            'checked_at': '68a7b68a22ac030a67b7f8f8',
            'form_name':'5d810a982628de5556500d55',
            'form_id':'5d810a982628de5556500d56',
        })
        
        self.IMAGE_EXTENSIONS = {'.png', '.jpg', '.jpeg', '.gif', '.webp', '.bmp', '.heic'}

        self.pass_fields_transportista = {
            "tipo_de_operacion": "6a1ddb53f5a36ba1c7dd029c",

            "nombre_crea_el_pase": "6a20741046cc9cdddf3b3c07",
            "email_crea_el_pase": "6a20741046cc9cdddf3b3c08",
            "telefono_crea_el_pase": "6a20741046cc9cdddf3b3c09",

            "proveedor": "6a1ddb53f5a36ba1c7dd029d",
            "proveedor_email": "6a207762cd730fb838ce1bb1",
            "proveedor_telefono": "6a207762cd730fb838ce1bb2",
            "empresa_transportista": "6a09fdc32fa9d55259ae9d2b",

            "grupo_documentos_para_ocr": "6a2ae394b8e5ca8fd73705dc",
            "tipo_de_documento": "6a2ae3d8cf0be6f60c19f85d",
            "no_de_documento": "6a2ae3d8cf0be6f60c19f85e",
            "documento_para_ocr": "6a2ae3d8cf0be6f60c19f85f",

            "proveedor_cliente_material": "6a207762cd730fb838ce1bb4",
            "orden_de_compra": "6a1ddb53f5a36ba1c7dd02a0",
            "grupo_materiales": "6a2714954a54077ffa2394e6",
            "contenedor": "6a2714eeca6ac6897ef55d92",
            "sello":      "6a2714eeca6ac6897ef55d93",
            "tipo":       "6a2714eeca6ac6897ef55d94",
            "cantidad":   "6a2714eeca6ac6897ef55d95",
            "peso":       "6a2714eeca6ac6897ef55d96",
            "volumen":    "6a2714eeca6ac6897ef55d97",
            "producto":      "6a3a6c2c9d500676ec5e3fbf",
            "lote":          "6ade55ab470ae4e36395ba2b",
            "no_referencia": "6a5b4fc9651b28e19d6352a2",

            "direccion_de_recoleccion": "6a1ddb53f5a36ba1c7dd02a1",
            "fecha_pase_transportista_desde": "6a1ddcba20dadbb04a29b59f",
            "fecha_pase_transportista_hasta": "6a1f15aec19e655f79987c34",
            "hora_inicial": "6a1f15aec19e655f79987c36",
            "hora_final": "6a1f15aec19e655f79987c37",

            "lugar_de_recoleccion": "6a2079343d463b1222e5d794",
            "direccion_lugar_de_recoleccion": "6a2079343d463b1222e5d795",
            "fecha_de_recoleccion": "6a2079343d463b1222e5d796",
            "hora_inicial_recoleccion": "6a2079343d463b1222e5d797",
            "hora_final_recoleccion": "6a2079343d463b1222e5d798",
            "anden_recoleccion": "6a2079343d463b1222e5d799",
            "responsable": "6a2079343d463b1222e5d79a",
            "responsable_email": "6a2079343d463b1222e5d79b",
            "responsable_telefono": "6a2079343d463b1222e5d79c",
            "metodo_de_embarque": "6a2079343d463b1222e5d79d",
            "incoterm": "6a2079343d463b1222e5d79e",

            "url_del_pase_transportista": "6a20d4a39ebbf58470fe73b5",
            "qr_del_pase_transportista": "6a20a8e138dff4ad8155c325",
            "estado_transportista": "6a20bb99782fe54a2681fc56",
            "token_transportista": "6a20c1811b6edd566116f483",

            "conductor_foto_licencia": "6a2add8342320b4d1b66db84",
            "conductor_nombre": "6a2adc08877c6087f9c2326b",
            "conductor_no_licencia": "6a2adc08877c6087f9c2326c",
            "conductor_lugar_expedicion": "6a2adc08877c6087f9c2326d",
            "conductor_vigencia": "6a2adc08877c6087f9c2326e",
            "ayudante_foto_licencia": "6a2add8342320b4d1b66db85",
            "ayudante_nombre": "6a2adc08877c6087f9c2326f",
            "ayudante_no_licencia": "6a2adc08877c6087f9c23270",
            "ayudante_lugar_expedicion": "6a2adc08877c6087f9c23271",
            "ayudante_vigencia": "6a2adc08877c6087f9c23272",
            "vehiculo_tarjeta_circulacion": "6a2add8342320b4d1b66db86",
            "vehiculo_linea": "6a2add8342320b4d1b66db87",
            "vehiculo_tipo_unidad": "6a2add8342320b4d1b66db88",
            "vehiculo_marca": "6a2add8342320b4d1b66db89",
            "vehiculo_modelo": "6a2add8342320b4d1b66db8a",
            "vehiculo_year": "6a2add8342320b4d1b66db8b",
            "vehiculo_placas": "6a2add8342320b4d1b66db8c",
            "vehiculo_no_economico": "6a2add8342320b4d1b66db8d",
            "vehiculo_niv": "6a2add8342320b4d1b66db8e",
            "vehiculo_color": "6afbbf71031d00fe8bd50a41",
            "conductor_rfc": "6a2c387c7df9203d2f98fcec",
            "foto_contenedores": "6a2b045ed8034654f212c1bc",
            "grupo_contenedores": "6a2add8342320b4d1b66db8f",
            "contenedor_numero": "6a2addcfcee6b93e39ab8a51",
            "contenedor_sello": "6a2addcfcee6b93e39ab8a52",
            "contenedor_tipo": "6a2addcfcee6b93e39ab8a53",
        }

        self.bitacora_transportista_fields = {
            'estatus': '6a31921f07fb9cb5840d1f22',
            'fecha_hora_ingreso': '6a3bee0a7829a4ca9572d39e',
            'fecha_hora_descarga': '6a3bee0a7829a4ca9572d39f',
            'fecha_hora_terminado': '6a710409eaef5abc8b1a1a69',

            'grupo_fotos_y_documentos': '6a3bee0a7829a4ca9572d3a0',
            'tipo_de_documento': '6a3bee394a7a0748a6fc9a56',
            'documento': '6a3bee394a7a0748a6fc9a57',

            'num_de_pase': '6a31921f07fb9cb5840d1f23',
            'empresa_transportista': '6a31929d0bf8c5fc715d7424',
            'tipo_de_operacion': '6a31929d0bf8c5fc715d7425',
            'procedencia': '6a3193dccf1326ad4b7a9a52',
            'tipo_de_vehiculo': '6a3193dccf1326ad4b7a9a53',
            'placas_de_vehiculo': '6a31921f07fb9cb5840d1f24',
            'placas_de_vehiculo_tarjeta_circulacion': '6a5018081d7498e16bbb4b75',
            'marca_vehiculo': '6a4415c7b7ce8af39efb3aa8',
            'year_vehiculo': '6a4415c7b7ce8af39efb3aa9',
            'color_vehiculo': '6a4415c7b7ce8af39efb3aaa',
            'num_eco_num_rotulo': '6a3193dccf1326ad4b7a9a56',
            'conductor': '6a3193dccf1326ad4b7a9a57',
            # Celular del chofer para avisarle el andén (2610-1323). No es
            # requerido en la forma: el obligatorio vive en el front web.
            'telefono_conductor': '6acd5b62a7d563ebafeb8762',
            'ayudante': '6a42cd6385b4d5aa41c2a922',
            'num_licencia': '6a3193dccf1326ad4b7a9a58',
            'vigencia_licencia': '6a42e2eab55463ad9f31abf3',
            'rfc_conductor': '6a42e5143f8adeaa55ef9a4a',
            'firma_conductor': '6a3193dccf1326ad4b7a9a5b',
            'anden_asignado': '6a31929d0bf8c5fc715d7427',

            'proveedor_cliente': '6a42dfd48e70db919887e4b0',
            'orden_de_compra': '6a42dfd48e70db919887e4b1',

            'grupo_materiales': '6a42c5e02196461994770602',
            'lugar_material': '6a42c7a7a1555d53d6b9194c', # Opciones: vehiculo, remolque, contenedor
            'no_referencia_material': '6a42c7a7a1555d53d6b9194d',
            'producto_material': '6a44091a4e3983d839de22ee',
            'lote_material': '6a4409523a38bb598a0a18a0',
            'cantidad_material': '6a42c7a7a1555d53d6b91950',
            'cantidad_fisica_material': '6a454fb37ddcb3993dd90107',
            'cantidad_buena_material': '6a6ac379fab960f8931dcc77',
            'cantidad_danada_material': '6a6ac35a71f64d908af42f69',
            'cantidad_faltante_material': '6a7a4ee0e6092a8d37f6d448',
            'peso_material': '6a42c7a7a1555d53d6b91951',
            'volumen_material': '6a42c7a7a1555d53d6b91952',
            'evidencia_material': '6a9f34d31c217e8c3f8c1702',
            'comentario_material': '6a9f34d31c217e8c3f8c1703',

            'grupo_remolques': '6a31959ed11ece87f2b0052d',
            'tipo_remolque': '6a319693884bec802c94fa44',
            'no_referencia_remolque': '6a443aa0f4bede456259a441',
            'num_sello': '6a319693884bec802c94fa45',
            # Origen del sello esperado de la unidad: ia | logistica | manual.
            'origen_sello': '6b11c785bcd0f9fcb044ba6f',
            'num_caja_contenedor': '6a319693884bec802c94fa46',
            'placas_de_caja': '6a319693884bec802c94fa47',
            'color_remolque_contenedor': '6a440b059581538d55b3565e',
            'comentarios': '6a319693884bec802c94fa48',

            'grupo_sellos': '6a42c65c03f125df7ad28601',

            'grupo_desglose_empaque': '6a6a4abe639ed7cad54be377',
            'no_referencia_material_desglose': '6a6a4adc169fc82c5fae8668',
            'nivel_desglose': '6a6a4b64c6fd2eaaf5f8c0b6',
            'tipo_unidad_empaque_desglose': '6a6a4b64c6fd2eaaf5f8c0b7',
            'cantidad_desglose': '6a6a4b64c6fd2eaaf5f8c0b8',
            'cantidad_acumulada_desglose': '6a6a4b64c6fd2eaaf5f8c0b9',

            'grupo_inspecciones': '6a42a7068dcfbf362329a972',
            'tipo_inspeccion': '6a42c80b03f125df7ad2862b',
            'url_inspeccion': '6a42a71aec3f7153a3d2aea3',
        }

        self.conf_flujo_transportistas_fields = {
            'etapas_activas': '6a75056924f23eef843cd01b',
            'kanban_view': '6aa8333f6cbc9b9bbd08fa2d',
            'configuracion_de_inspecciones': '6a7509cd6e87e5935b853b7b',
            'tipo_de_inspeccion': '6a750a1afd4ed68d7c57c24d',
            'norma': '6a7e2c5c23fb366f1918dea8',
            'subtipo': '6a7e2c5c23fb366f1918dea9',
        }

        self.inspeccion_entrada_tractor_fields = {
            'fotos_y_documentos': '6a5fcf869160bd10e1b0b323',
            'tipo_de_documento': '6a5fe2b0a5af7dac33061ea9',
            'documento': '6a5fe2b0a5af7dac33061eaa',

            'defensa': '20e7950eaac0054dbb8ca133',  # 1. Defensa (Si/No/N.A)
            'defensa_comentarios': '7aa52ec9ded1f199a3bfa307',
            'defensa_evidencia': '529623abe2be9e64816dec78',

            'motor_caja_de_la_bateria_caja_y_filtros_de_aire': '2aa45df8132536520b2a2bdd',  # 2. Motor, caja de la bateria, caja y filtros de aire (Si/No/N.A)
            'motor_caja_de_la_bateria_caja_y_filtros_de_aire_comentarios': '4604526acf0bf06c658add75',
            'motor_caja_de_la_bateria_caja_y_filtros_de_aire_evidencia': '8f12a402e6094434d6028246',

            'llantas_y_rines_tractor_y_remolque': '4b58a0007c1730a1ff9cc56f',  # 3. Llantas y rines (tractor y remolque) (Si/No/N.A)
            'llantas_y_rines_tractor_y_remolque_comentarios': '8e2645d9b0117869c0b93bc1',
            'llantas_y_rines_tractor_y_remolque_evidencia': 'a9be932860ceeb9face9b24d',

            'piso_tractor': 'acba826a28a8d1d48b743b53',  # 4. Piso (tractor) (Si/No/N.A)
            'piso_tractor_comentarios': '5e5cc9112d6c74a8c0d96c6b',
            'piso_tractor_evidencia': '5e0e635e8e5e7788793dc632',

            'tanque_de_combustible': '72e1fe8cf4fad9736fbb141c',  # 5. Tanque de combustible (Si/No/N.A)
            'tanque_de_combustible_comentarios': 'ddd7b180bcb8a98c556c67ef',
            'tanque_de_combustible_evidencia': 'cef55b76f55eed057cf64cad',

            'cabina_dormitorio_puertas_y_compartimientos_de_herramientas_seccion_de_pasajero_y_techo': '83ceff5fda79787b48219268',  # 6. Cabina, dormitorio, puertas y compartimientos de herramientas, seccion de pasajero y techo (Si/No/N.A)
            'cabina_dormitorio_puertas_y_compartimientos_de_herramientas_seccion_de_pasajero_y_techo_comentarios': '700d1c62d264a6c3039f65c1',
            'cabina_dormitorio_puertas_y_compartimientos_de_herramientas_seccion_de_pasajero_y_techo_evidencia': '6cb1dd20ae67dff1e20b08bd',

            'tanque_de_aire': 'ac82529cb6081ee6327ee04f',  # 7. Tanque de aire (Si/No/N.A)
            'tanque_de_aire_comentarios': '9cdc267b92fe4c144de7c370',
            'tanque_de_aire_evidencia': 'e01e5ac0be30514b35bd3d13',

            'ejes_de_transmision': 'bcb4e55eddda4821b9db0304',  # 8. Ejes de transmision (Si/No/N.A)
            'ejes_de_transmision_comentarios': '8e5bc150c3791c9917314b92',
            'ejes_de_transmision_evidencia': '5b72adefa1c7c716e0f24941',

            'quinta_rueda': '3ad0cca2f6449042ad664cfd',  # 9. Quinta rueda (Si/No/N.A)
            'quinta_rueda_comentarios': 'cedf4d6e6f7120c152d9c0fb',
            'quinta_rueda_evidencia': '35ccd51789e6260465d17ea7',

            'chasis': 'd08cc0f655036b4fb2a09056',  # 10. Chasis (Si/No/N.A)
            'chasis_comentarios': 'db0dd2a781343effa2a7153d',
            'chasis_evidencia': 'e957e4cb96e1ef8f999a5938',

            'puertas_externa': '5c100788b4211b8122e4395c',  # 11. Puertas externa (Si/No/N.A)
            'puertas_externa_comentarios': '87fffff1f65ef97ddc4d23bf',
            'puertas_externa_evidencia': '666ce737007a5ccc57c9f369',

            'piso_externo_trailer_contenedor_caja': 'f87fd7be1133ee21cc723f7c',  # 12. Piso externo (trailer, contenedor, caja) (Si/No/N.A)
            'piso_externo_trailer_contenedor_caja_comentarios': 'de6dffa1def019fe589a329a',
            'piso_externo_trailer_contenedor_caja_evidencia': 'e7c54e4187ee035e6bb3be7b',

            'paredes_externa': 'fc63e8996ccf5c91a80c0e2f',  # 13. Paredes externa (Si/No/N.A)
            'paredes_externa_comentarios': '531d51796e724cc7f14cb496',
            'paredes_externa_evidencia': 'b2d3aaf29aa9374130881632',

            'pared_frontal_externa': '731b4abf0672038c57d8d516',  # 14. Pared frontal externa (Si/No/N.A)
            'pared_frontal_externa_comentarios': '1f3c15fb61a4a143f773809d',
            'pared_frontal_externa_evidencia': '56d9b00ce47ae297a64aa90b',

            'techo_externo': '8b18d4aa1d62615cacf2776f',  # 15. Techo externo (Si/No/N.A)
            'techo_externo_comentarios': '85df5aa6a444e9490f14ce86',
            'techo_externo_evidencia': '5b82b568466ceebc18d49dd3',

            'unidad_de_refrigeracion': '8b4e8a6dec2392c9f267e179',  # 16. Unidad de refrigeracion (Si/No/N.A)
            'unidad_de_refrigeracion_comentarios': '747090a5b505163130df82e4',
            'unidad_de_refrigeracion_evidencia': '5544eaaccb74e9d09b7e2f77',

            'escape_mofles': '48de45705387f226f6551c1b',  # 17. Escape / Mofles (Si/No/N.A)
            'escape_mofles_comentarios': '0307abb04ee4f8b3786cca23',
            'escape_mofles_evidencia': '32f0559232cbc31f5cc6a472',
        }

        self.inspeccion_entrada_ctpat_contenedor_fields = {
            'fotos_y_documentos': '6a5fde6455cec5f5e85ea2a0',
            'tipo_de_documento': '6a5fe2b0a5af7dac33061ea9',
            'documento': '6a5fe2b0a5af7dac33061eaa',

            'altura_interior': 'd412fb9f428dfc231c9bc3f0',  # Altura interior (text)
            'ancho_interior': '6477c73222d9b7e8dd1de3b9',  # Ancho interior (text)
            'longitud_interior': 'd7c19cbd2cfe6b19f848d697',  # Longitud interior (text)
            'exterior_parte_inferior_del_contenedor_bastidor_o_chasis': '4a819aa25c6e76080f76317a',  # Exterior / parte inferior del contenedor (bastidor o chasis) (checkbox: Todos/Suciedad/Plagas/Fauna)
            'puertas_interiores_exteriores': 'b4f2b497790d8fa30739ab05',  # Puertas interiores / exteriores (checkbox: Todos/Suciedad/Plagas/Fauna)
            'pared_interior_lado_derecho': 'c334bc2360c643779bdcd495',  # Pared interior lado derecho (checkbox: Todos/Suciedad/Plagas/Fauna)
            'pared_interior_lado_izquierdo': '4c90dcc67f8e9f029878502c',  # Pared interior lado izquierdo (checkbox: Todos/Suciedad/Plagas/Fauna)
            'pared_interior_frontal': '14aea746aadf15c99edb8592',  # Pared interior frontal (checkbox: Todos/Suciedad/Plagas/Fauna)
            'techo_cubierta_superior': 'bc75ab3fdb2258286b0b41c0',  # Techo / cubierta superior (checkbox: Todos/Suciedad/Plagas/Fauna)
            'piso_interior': '371a7d9c3ae8a40a32b3762a',  # Piso (interior) (checkbox: Todos/Suciedad/Plagas/Fauna)
        }

        self.inspeccion_entrada_ctpat_remolque_fields = {
            'fotos_y_documentos': '6a5fde3b04fdbbdbcfdfc2a2',
            'tipo_de_documento': '6a5fe2b0a5af7dac33061ea9',
            'documento': '6a5fe2b0a5af7dac33061eaa',

            'altura_interior': '6703c4acd45242ffb0eb0839',  # Altura interior (text)
            'ancho_interior': '7bfa6fe868c1cbec93a051e5',  # Ancho interior (text)
            'longitud_interior': '2624dc82316e99315084d385',  # Longitud interior (text)

            'tanque_de_aire': 'd1fae4d0b2ec9569fbcf8770',  # 1. Tanque de aire (Si/No)
            'tanque_de_aire_comentarios': 'd2bacb536ead1a15f56bbe6c',
            'tanque_de_aire_evidencia': '28538bb0340a0eccc15e150b',

            'ejes_de_transmision': 'd57c0e9a92f8b3b552f2b66a',  # 2. Ejes de transmision (Si/No)
            'ejes_de_transmision_comentarios': '9f6a0733c5c36bcc4e6051de',
            'ejes_de_transmision_evidencia': '089e40849794b1edbe667291',

            'quinta_rueda': 'aeed49c20dd20d18904ac28f',  # 3. Quinta rueda (Si/No)
            'quinta_rueda_comentarios': '481f00fd61a55c0b9aef99e4',
            'quinta_rueda_evidencia': 'c86cf900756ed0667122d999',

            'chasis': '9a6743b2e92e16e2b727e667',  # 4. Chasis (Si/No)
            'chasis_comentarios': '6aa6dabeb1430c92bf9c36a9',
            'chasis_evidencia': 'c420045f52f188fcbd616165',

            'puertas_externa': 'b0dca85ed86edd92560f634c',  # 5. Puertas externa (Si/No)
            'puertas_externa_comentarios': '3b85b7104be1df0dbe8762e7',
            'puertas_externa_evidencia': '608def717f6c6f14e1f8ab6e',

            'piso_externo_trailer_contenedor_caja': '2cb78278523b502800a47e2e',  # 6. Piso externo (trailer, contenedor, caja) (Si/No)
            'piso_externo_trailer_contenedor_caja_comentarios': '7bc7a9a7a58d45946c2e70a6',
            'piso_externo_trailer_contenedor_caja_evidencia': 'c16b8d4dfc22709c7785cc63',

            'paredes_externa': '198cf876dc13d7bd658a4cbd',  # 7. Paredes externa (Si/No)
            'paredes_externa_comentarios': '8a9af06c2c1045f46dfa44d2',
            'paredes_externa_evidencia': '8af47b03f950e87661b5835b',

            'pared_frontal_externa': '36b4b172e38a3dc1b8b226d1',  # 8. Pared frontal externa (Si/No)
            'pared_frontal_externa_comentarios': 'bb279c901f91c114d1220452',
            'pared_frontal_externa_evidencia': 'ddff798b400d03d48b9ef808',

            'techo_externo': 'bbc21e44dec3040d81e005f2',  # 9. Techo externo (Si/No)
            'techo_externo_comentarios': 'e2e3ae0dbf920b1c44502fbb',
            'techo_externo_evidencia': '59bf2262a664e2b16ba1a299',

            'unidad_de_refrigeracion': 'cbb1c127c08011c3d7d4c344',  # 10. Unidad de refrigeracion (Si/No)
            'unidad_de_refrigeracion_comentarios': '80ad083a0f6319e6fd63d681',
            'unidad_de_refrigeracion_evidencia': 'd0240215edecf39a02c5a891',

            'escape_mofles': '545c0b134ab1d2f11cef90a9',  # 11. Escape / Mofles (Si/No)
            'escape_mofles_comentarios': '736b1fe2e2609d47beef2a03',
            'escape_mofles_evidencia': 'b7618c209a113ef54ec2b58b',
        }

        self.inspeccion_de_sello_fields = {
            'numero_de_sello_fisico': 'ad57d9e43537244dc2f66280',  # Numero de sello fisico (text)
            'numero_de_sello_esperado_revisado': '22e2974e099b937e4c9c7094',  # Numero de sello esperado (revisado) (text)
            'tipo_de_sello_clasificacion_iso_17712': '1e534c51db80d867b1922c86',  # Tipo de sello (clasificacion ISO 17712) (radio: Indicative/Security/High Security)
            'matriz_vttt_marca_cada_accion_verificada': '92ab37dbe06381e6100f88f0',  # Matriz VTTT - Marca cada accion verificada (checkbox: View/Verify/Tug/Twist)
            '1_foto_del_sello': '1defc3e446a9ebd00c649dbc',  # 1. Foto del sello (images)
            '2_sello_colocado_en_las_puertas': '26f5f07d55f304e9015ae64d',  # 2. Sello colocado en las puertas (images)
            '3_puertas_completas_del_remolque': 'be928c48d8a6353077ec5eba',  # 3. Puertas completas del remolque (images)
            '4_placas_o_economico': 'd7479071e6aabdeaa10ce41b',  # 4. Placas o economico (images)
            '5_identificacion_del_operador': '718a0a37c5a6965b2127d2c0',  # 5. Identificacion del operador (images)
            'comentarios': '0e009f7829544463cbf89e1e',  # Comentarios (textarea)
        }


    def flatten_roles(self, roles_raw):
        """
        Se aplana la estructura de roles (viene como [{ROL_CATALOG_OBJ_ID: {rol: 'Gerente'}}, ...])
        a una lista simple de strings (['Gerente', ...]) para el frontend.

        Nota: roles_raw ya pasó por format_cr/_labels, que aplana
        {ROL_CATALOG_OBJ_ID: {rol_field_id: valor}} a {'rol': valor}.
        """
        return [r.get('rol') for r in roles_raw if r.get('rol')]

    def create_pass_transportista(self, data):
        print(simplejson.dumps(data, indent=3))
        f = self.pass_fields_transportista
        metadata = self.lkf_api.get_metadata(form_id=self.PASE_ENTRADA_TRANSPORTISTA)
        metadata.update({
            'id': self.object_id(),
            'properties': {
                'device_properties': {
                    'System': 'Script',
                    'Module': 'Accesos',
                    'Process': 'Pase Transportista',
                    'Action': 'create_pass_transportista',
                    'File': 'modules/accesos/items/scripts/Accesos/accesos_utils.py',
                }
            }
        })
        pass_id = metadata['id']

        crea  = data.get('crea_el_pase', {})
        recibe = data.get('recibe_el_pase', {})
        mat   = data.get('material', {})
        lugar = data.get('lugar_entrega_recepcion', {})

        horario = lugar.get('horario_disponible', '') or ''
        hora_inicio, hora_fin = '', ''
        if '-' in horario:
            partes = horario.split('-')
            hora_inicio = partes[0].strip()
            hora_fin    = partes[1].strip()

        dominio = data.get('dominio', 'http://localhost:3000')
        parent_id = self.user.get('parent_id')
        url_pase_transportista = f"{dominio}/transportistas/preview/transportista/{pass_id}?p_id={parent_id}"
        qr_pase_transportista = self.create_custom_qr(
            url_pase_transportista,
            f"qr_code_pase_transportista_{pass_id}",
            self.PASE_ENTRADA_TRANSPORTISTA,
            f['qr_del_pase_transportista'])

        answers = {
            self.pase_entrada_fields['creado_desde']: data.get('creado_desde', 'pase_de_entrada_web'),
            f['tipo_de_operacion']:              data.get('tipo_de_operacion', ''),
            f['nombre_crea_el_pase']:            crea.get('nombre', ''),
            f['email_crea_el_pase']:             crea.get('email', ''),
            f['telefono_crea_el_pase']:          crea.get('telefono', ''),
            f['proveedor']:                      recibe.get('nombre', ''),
            f['proveedor_email']:                recibe.get('email', ''),
            f['proveedor_telefono']:             recibe.get('telefono', ''),
            f['empresa_transportista']:          data.get('empresa_transportista', ''),
            f['proveedor_cliente_material']:     mat.get('proveedor_cliente', ''),
            f['orden_de_compra']:                mat.get('orden_compra', ''),
            f['grupo_documentos_para_ocr']:       [
                {
                    f['tipo_de_documento']:  doc.get('tipo', ''),
                    f['no_de_documento']:    doc.get('no_doc', ''),
                    f['documento_para_ocr']: [{'file_name': doc.get('file_name', ''), 'file_url': doc.get('file_url', '')}] if doc.get('file_url') else [],
                }
                for doc in mat.get('documentos', [])
            ],
            f['grupo_materiales']:               [
                {
                    f['tipo']:       item.get('tipo', ''),
                    f['cantidad']:   item.get('cantidad', ''),
                    f['volumen']:    item.get('volumen', ''),
                    f['peso']:       item.get('peso', ''),
                    f['sello']:      item.get('sello', ''),
                    f['contenedor']: item.get('contenedor', ''),
                    f['producto']:      item.get('producto', ''),
                    f['lote']:          item.get('lote', ''),
                    f['no_referencia']: item.get('no_referencia', ''),
                }
                for item in mat.get('items', [])
            ],
            self.UBICACIONES_CAT_OBJ_ID: {
                self.mf['ubicacion']:            lugar.get('ubicacion', ''),
                self.f['address_name']:          [lugar.get('direccion', '')],
            },
            self.AREAS_DE_LAS_UBICACIONES_SALIDA_OBJ_ID: {
                self.mf['nombre_area_salida']:   lugar.get('area', '')
            },
            f['fecha_pase_transportista_desde']: lugar.get('fecha_pase_transportista_desde', ''),
            f['fecha_pase_transportista_hasta']: lugar.get('fecha_pase_transportista_hasta', ''),
            f['hora_inicial']:                   hora_inicio + ':00' if hora_inicio else '',
            f['hora_final']:                     hora_fin    + ':00' if hora_fin    else '',
            self.AREAS_DE_LAS_UBICACIONES_CAT_OBJ_ID: {
                self.mf['nombre_area']: lugar.get('anden', ''),
            },
            f['url_del_pase_transportista']: url_pase_transportista,
            f['qr_del_pase_transportista']: qr_pase_transportista,
            f['estado_transportista']: "pendiente"
        }

        # lugar_recoleccion — solo tipos 2 y 3
        recoleccion = data.get('lugar_recoleccion', {})
        if recoleccion:
            transporte   = recoleccion.get('transporte', {})
            horario_rec  = recoleccion.get('horario', '') or ''
            hora_ini_rec, hora_fin_rec = '', ''
            if '-' in horario_rec:
                partes       = horario_rec.split('-')
                hora_ini_rec = partes[0].strip()
                hora_fin_rec = partes[1].strip()
            answers.update({
                f['lugar_de_recoleccion']:          recoleccion.get('lugar', ''),
                f['direccion_lugar_de_recoleccion']: recoleccion.get('direccion', ''),
                f['fecha_de_recoleccion']:          recoleccion.get('fecha', ''),
                f['hora_inicial_recoleccion']:      hora_ini_rec + ':00' if hora_ini_rec else '',
                f['hora_final_recoleccion']:        hora_fin_rec + ':00' if hora_fin_rec else '',
                f['anden_recoleccion']:             recoleccion.get('anden', ''),
                f['responsable']:                   transporte.get('responsable', ''),
                f['responsable_email']:             transporte.get('email', ''),
                f['responsable_telefono']:          transporte.get('telefono', ''),
                # f['metodo_de_embarque']:            recoleccion.get('metodo_embarque', '').lower(),
                # f['incoterm']:                      recoleccion.get('incoterm', '').lower(),
            })

        metadata.update({'answers': answers})
        print(simplejson.dumps(answers, indent=3))
        res = self.lkf_api.post_forms_answers(metadata)
        if res.get('status_code') not in [200, 201, 202]:
            self.LKFException({'title': 'Error al crear pase transportista', 'msg': res})
        res['qr_pase_transportista'] = qr_pase_transportista

        # Reserva visible en el kanban de bitácora (columna "Programados") desde
        # que se crea el pase — se liga por num_de_pase y se sustituye por el
        # registro real de arribo en create_visit_transportista.
        try:
            bf = self.bitacora_transportista_fields
            fecha_programada = (lugar.get('fecha_pase_transportista_desde') or '').strip()
            if fecha_programada and ' ' not in fecha_programada:
                fecha_programada = f'{fecha_programada} 00:00:00'
            # La bitácora solo acepta "entrega"/"recolección" (binario); el pase
            # maneja 4 valores (entrega_de_materia_prima, recoleccion_de_..., etc.)
            tipo_operacion_pase = data.get('tipo_de_operacion', '') or ''
            tipo_operacion_bitacora = 'recolección' if tipo_operacion_pase.startswith('recoleccion') else 'entrega'
            b_metadata = self.lkf_api.get_metadata(form_id=self.BITACORA_TRANSPORTISTAS)
            b_metadata.update({
                'properties': {
                    'device_properties': {
                        'System': 'Script',
                        'Module': 'Accesos',
                        'Process': 'Pase Transportista',
                        'Action': 'create_pass_transportista',
                        'File': 'modules/accesos/items/scripts/Accesos/accesos_utils.py',
                    }
                },
                'answers': {
                    bf['estatus']:               'programado',
                    bf['fecha_hora_ingreso']:    fecha_programada,
                    bf['num_de_pase']:           pass_id,
                    bf['tipo_de_operacion']:     tipo_operacion_bitacora,
                    bf['empresa_transportista']: data.get('empresa_transportista', ''),
                    bf['proveedor_cliente']:     mat.get('proveedor_cliente', ''),
                    bf['orden_de_compra']:       mat.get('orden_compra', ''),
                    bf['anden_asignado']:        lugar.get('anden', ''),
                },
            })
            res_stub = self.lkf_api.post_forms_answers(b_metadata)
            if res_stub.get('status_code') not in [200, 201, 202]:
                print(f'No se pudo crear el registro programado de bitácora para el pase {pass_id}: {res_stub}')
        except Exception as e:
            print(f'No se pudo crear el registro programado de bitácora para el pase {pass_id}: {e}')

        return res

    def create_visit_transportista(self, data):
        f = self.bitacora_transportista_fields
        print(simplejson.dumps(data, indent=3))
        metadata = self.lkf_api.get_metadata(form_id=self.BITACORA_TRANSPORTISTAS)
        metadata.update({
            'properties': {
                'device_properties': {
                    'System': 'Script',
                    'Module': 'Accesos',
                    'Process': 'Bitácora Transportista',
                    'Action': 'create_visit_transportista',
                    'File': 'modules/accesos/items/scripts/Accesos/accesos_utils.py',
                }
            }
        })

        vehiculo  = data.get('vehiculo', {}) or {}
        conductor = data.get('conductor', {}) or {}
        embarque  = data.get('embarque', {}) or {}
        firma     = conductor.get('firma') or {}

        tz_name = self.user.get('timezone', 'America/Mexico_City')
        tz = pytz.timezone(tz_name)
        fecha_ingreso = datetime.now(tz).strftime('%Y-%m-%d %H:%M:%S')

        answers = {
            f['estatus']:               'arribo',
            f['fecha_hora_ingreso']:    fecha_ingreso,
            f['num_de_pase']:           data.get('num_de_pase', ''),
            f['tipo_de_operacion']:     (data.get('tipo_operacion') or '').lower().replace(' ', '_'),
            f['empresa_transportista']: vehiculo.get('transportista', ''),
            f['procedencia']:           vehiculo.get('procedencia', ''),
            f['tipo_de_vehiculo']:      vehiculo.get('tipo_vehiculo', ''),
            f['placas_de_vehiculo']:                    vehiculo.get('placa', ''),
            f['placas_de_vehiculo_tarjeta_circulacion']: vehiculo.get('placa_tarjeta_circulacion', ''),
            f['num_eco_num_rotulo']:                    vehiculo.get('no_economico', ''),
            f['marca_vehiculo']:        vehiculo.get('marca', ''),
            f['year_vehiculo']:         vehiculo.get('modelo', ''),
            f['color_vehiculo']:        vehiculo.get('color', ''),
            f['conductor']:             conductor.get('nombre', ''),
            f['telefono_conductor']:    conductor.get('celular') or '',
            f['ayudante']:              conductor.get('acompanante', ''),
            f['num_licencia']:          conductor.get('no_licencia', ''),
            f['vigencia_licencia']:     self.normalizar_fecha(conductor.get('vigencia_licencia'), 'vigencia_licencia'),
            f['rfc_conductor']:         conductor.get('rfc', ''),
            f['firma_conductor']:       firma,
            f['proveedor_cliente']:     embarque.get('proveedor_cliente', ''),
            f['orden_de_compra']:       embarque.get('no_orden_compra', ''),
        }

        # Ubicación + área del turno activo desde donde se registró la visita — se
        # usa después para resolver qué forma de inspección aplica en ese sitio.
        # Campo "Áreas de las Ubicaciones" agregado por Paco a esta forma (mismo
        # catálogo que usan paquetería/incidencias/casetas).
        ubicacion = data.get('ubicacion')
        area = data.get('area')
        if ubicacion or area:
            answers[self.AREAS_DE_LAS_UBICACIONES_CAT_OBJ_ID] = {
                self.mf['ubicacion']: ubicacion or '',
                self.mf['nombre_area']: area or '',
            }

        remolques    = data.get('remolques', []) or []
        contenedores = data.get('contenedores', []) or []
        grupo = remolques + contenedores
        if grupo:
            answers[f['grupo_remolques']] = [
                {
                    f['tipo_remolque']:             item.get('tipo', ''),
                    # Los remolques solo traen no_caja; los contenedores traen
                    # además no_contenedor (su propio ID/ISO), que se prefiere
                    # cuando está presente — si no, ambos comparten esta columna.
                    f['num_caja_contenedor']:        item.get('no_contenedor') or item.get('no_caja', ''),
                    f['num_sello']:                  item.get('no_sello', ''),
                    **self.origen_sello_answer(item),
                    f['placas_de_caja']:             item.get('placas', ''),
                    f['color_remolque_contenedor']:  item.get('color', ''),
                    f['no_referencia_remolque']:     item.get('ref_remolque', ''),
                    f['comentarios']:                item.get('comentarios', ''),
                }
                for item in grupo
            ]

        docs = data.get('documentos_adicionales', []) or []
        if docs:
            answers[f['grupo_fotos_y_documentos']] = [
                {
                    f['tipo_de_documento']: doc.get('tipo', '').lower().replace(' ', '_'),
                    f['documento']:         [{'file_name': doc.get('file_name', ''), 'file_url': doc['file_url']}] if doc.get('file_url') else [],
                }
                for doc in docs
            ]

        materiales = data.get('materiales', []) or []
        if materiales:
            answers[f['grupo_materiales']] = [
                {
                    f['producto_material']:        m.get('producto', ''),
                    f['lote_material']:            m.get('lote', ''),
                    f['cantidad_material']:        m.get('cant_esperada', ''),
                    f['cantidad_fisica_material']: m.get('cant_fisica', ''),
                    f['peso_material']:            m.get('peso', ''),
                    f['volumen_material']:         m.get('volumen', ''),
                    f['no_referencia_material']:   m.get('ref', ''),
                    f['lugar_material']:           'contenedor' if str(m.get('ref', '')).startswith('contenedor') else 'remolque' if str(m.get('ref', '')).startswith('remolque') else 'vehiculo',
                }
                for m in materiales
            ]

        num_de_pase = data.get('num_de_pase')
        programado = None
        if num_de_pase:
            programado = self.cr.find_one({
                'form_id': self.BITACORA_TRANSPORTISTAS,
                'deleted_at': {'$exists': False},
                f'answers.{f["num_de_pase"]}': num_de_pase,
                f'answers.{f["estatus"]}': 'programado',
            })

        if programado:
            # El pase ya reservó su lugar en el kanban (columna "Programados") al
            # crearse — actualizamos ese mismo registro a "arribo" en vez de crear
            # uno duplicado. patch_forms_answers reescribe el documento de answers
            # completo, así que hay que mezclar con lo que ya existía (ej. andén)
            # o se pierde cualquier campo que este payload no vuelva a mandar.
            merged_answers = {**programado.get('answers', {}), **answers}
            metadata.update({'answers': merged_answers, '_id': programado['_id']})
            res = self.net.patch_forms_answers(metadata)
            if res.get('status_code') not in [200, 201, 202]:
                self.LKFException({'title': 'Error al actualizar visita de transportista', 'msg': res})
            res['id'] = str(programado['_id'])
            res['folio'] = programado.get('folio')
            res['created_at'] = self.get_date_str(programado.get('created_at'))
        else:
            metadata.update({'answers': answers})
            res = self.lkf_api.post_forms_answers(metadata)
            if res.get('status_code') not in [200, 201, 202]:
                self.LKFException({'title': 'Error al crear visita de transportista', 'msg': res})

        if num_de_pase:
            try:
                self.lkf_api.patch_multi_record(
                    answers={self.pass_fields_transportista['estado_transportista']: 'completado'},
                    form_id=self.PASE_ENTRADA_TRANSPORTISTA,
                    record_id=[num_de_pase],
                )
            except Exception as e:
                print(f'No se pudo marcar el pase {num_de_pase} como completado: {e}')

        return res

    # ---- Transportistas / Control de patio (movidos desde transportistas.py) ----

    def get_andenes(self):
        query = [
            {'$match': {
                'form_id': self.AREAS_DE_LAS_UBICACIONES,
                'deleted_at': {'$exists': False},
                f'answers.{self.Location.TIPO_AREA_OBJ_ID}.{self.f["tipo_de_area"]}': 'Andén',
            }},
            {'$project': {
                '_id': 0,
                'area': f'$answers.{self.f["area"]}',
            }},
            {'$sort': {'area': 1}},
        ]
        resultado = self.format_cr(self.cr.aggregate(query))
        return [r['area'] for r in resultado if r.get('area')]

    ORIGENES_SELLO = ('ia', 'logistica', 'manual')

    def origen_sello_answer(self, item):
        """{field_id: origen} para una fila del grupo de remolques, o {} si el
        campo origen_sello aún no existe en la forma o el origen no es válido."""
        field = self.bitacora_transportista_fields.get('origen_sello')
        origen = str(item.get('origen_sello') or '').strip().lower()
        if not field or origen not in self.ORIGENES_SELLO:
            return {}
        return {field: origen}

    def get_bitac_transportista_record(self, record_id):
        f = self.bitacora_transportista_fields
        origen_sello_expr = f'$$r.{f["origen_sello"]}' if f.get('origen_sello') else None
        query = [
            {'$match': {
                'form_id': self.BITACORA_TRANSPORTISTAS,
                'deleted_at': {'$exists': False},
                '_id': ObjectId(record_id),
            }},
            {'$project': {
                '_id': 1,
                'folio': 1,
                'created_at': 1,
                'estatus':               f'$answers.{f["estatus"]}',
                'fecha_hora_ingreso':    f'$answers.{f["fecha_hora_ingreso"]}',
                'fecha_hora_descarga':   f'$answers.{f["fecha_hora_descarga"]}',
                'fecha_hora_terminado':  f'$answers.{f["fecha_hora_terminado"]}',
                'num_de_pase':           f'$answers.{f["num_de_pase"]}',
                'empresa_transportista': f'$answers.{f["empresa_transportista"]}',
                'tipo_de_operacion':     f'$answers.{f["tipo_de_operacion"]}',
                'procedencia':           f'$answers.{f["procedencia"]}',
                'tipo_de_vehiculo':      f'$answers.{f["tipo_de_vehiculo"]}',
                'placas_de_vehiculo':                    f'$answers.{f["placas_de_vehiculo"]}',
                'placas_de_vehiculo_tarjeta_circulacion': f'$answers.{f["placas_de_vehiculo_tarjeta_circulacion"]}',
                'num_eco_num_rotulo':    f'$answers.{f["num_eco_num_rotulo"]}',
                'marca_vehiculo':        f'$answers.{f["marca_vehiculo"]}',
                'year_vehiculo':         f'$answers.{f["year_vehiculo"]}',
                'color_vehiculo':        f'$answers.{f["color_vehiculo"]}',
                'conductor':             f'$answers.{f["conductor"]}',
                'telefono_conductor':    f'$answers.{f["telefono_conductor"]}',
                'ayudante':              f'$answers.{f["ayudante"]}',
                'num_licencia':          f'$answers.{f["num_licencia"]}',
                'firma_conductor':       f'$answers.{f["firma_conductor"]}',
                'anden_asignado':        f'$answers.{f["anden_asignado"]}',
                'proveedor_cliente':     f'$answers.{f["proveedor_cliente"]}',
                'orden_de_compra':       f'$answers.{f["orden_de_compra"]}',
                'ubicacion':             f'$answers.{self.AREAS_DE_LAS_UBICACIONES_CAT_OBJ_ID}.{self.mf["ubicacion"]}',
                'area':                  f'$answers.{self.AREAS_DE_LAS_UBICACIONES_CAT_OBJ_ID}.{self.mf["nombre_area"]}',
                'documentos': {'$map': {
                    'input': {'$ifNull': [f'$answers.{f["grupo_fotos_y_documentos"]}', []]},
                    'as': 'doc',
                    'in': {
                        'tipo':      f'$$doc.{f["tipo_de_documento"]}',
                        'documento': f'$$doc.{f["documento"]}',
                    },
                }},
                'materiales': {'$map': {
                    'input': {'$ifNull': [f'$answers.{f["grupo_materiales"]}', []]},
                    'as': 'm',
                    'in': {
                        'lugar':             f'$$m.{f["lugar_material"]}',
                        'no_referencia':     f'$$m.{f["no_referencia_material"]}',
                        'producto':          f'$$m.{f["producto_material"]}',
                        'lote':              f'$$m.{f["lote_material"]}',
                        'cantidad':          f'$$m.{f["cantidad_material"]}',
                        'cantidad_fisica':   f'$$m.{f["cantidad_fisica_material"]}',
                        'cantidad_buena':    f'$$m.{f["cantidad_buena_material"]}',
                        'cantidad_danada':   f'$$m.{f["cantidad_danada_material"]}',
                        'cantidad_faltante': f'$$m.{f["cantidad_faltante_material"]}',
                        'peso':              f'$$m.{f["peso_material"]}',
                        'volumen':           f'$$m.{f["volumen_material"]}',
                        'evidencia':         {'$ifNull': [f'$$m.{f["evidencia_material"]}', []]},
                        'comentario':        f'$$m.{f["comentario_material"]}',
                    },
                }},
                'desglose_empaque': {'$map': {
                    'input': {'$ifNull': [f'$answers.{f["grupo_desglose_empaque"]}', []]},
                    'as': 'd',
                    'in': {
                        'no_referencia_material': f'$$d.{f["no_referencia_material_desglose"]}',
                        'nivel':                  f'$$d.{f["nivel_desglose"]}',
                        'tipo_unidad_empaque':    f'$$d.{f["tipo_unidad_empaque_desglose"]}',
                        'cantidad':               f'$$d.{f["cantidad_desglose"]}',
                        'cantidad_acumulada':     f'$$d.{f["cantidad_acumulada_desglose"]}',
                    },
                }},
                'remolques': {'$map': {
                    'input': {'$ifNull': [f'$answers.{f["grupo_remolques"]}', []]},
                    'as': 'r',
                    'in': {
                        'tipo_remolque': f'$$r.{f["tipo_remolque"]}',
                        'no_referencia_remolque': f'$$r.{f["no_referencia_remolque"]}',
                        'no_sello':      f'$$r.{f["num_sello"]}',
                        'origen_sello':  origen_sello_expr,
                        'no_caja':       f'$$r.{f["num_caja_contenedor"]}',
                        'placas_caja':   f'$$r.{f["placas_de_caja"]}',
                        'color':         f'$$r.{f["color_remolque_contenedor"]}',
                        'comentarios':   f'$$r.{f["comentarios"]}',
                    },
                }},
                'inspecciones': {'$map': {
                    'input': {'$ifNull': [f'$answers.{f["grupo_inspecciones"]}', []]},
                    'as': 'i',
                    'in': {
                        'tipo': f'$$i.{f["tipo_inspeccion"]}',
                        'url':  f'$$i.{f["url_inspeccion"]}',
                    },
                }},
            }},
        ]
        return self.format_cr(self.cr.aggregate(query), get_one=True)

    def transportistas_search_fields(self):
        f = self.bitacora_transportista_fields
        estatus = f'answers.{f["estatus"]}'
        # Llaves = las del panel de filtros (filters.py, option transportistas).
        return {
            'folio': {'label': 'Folio', 'paths': ['folio']},
            'placas': {'label': 'Placas', 'paths': [f'answers.{f["placas_de_vehiculo"]}']},
            'conductor': {'label': 'Conductor', 'paths': [f'answers.{f["conductor"]}']},
            'proveedor_cliente': {'label': 'Proveedor / cliente', 'paths': [f'answers.{f["proveedor_cliente"]}']},
            'estatus': {
                'label': 'Estatus',
                'paths': [estatus],
                'options': lambda: self.facet_distinct_options(self.BITACORA_TRANSPORTISTAS, estatus),
            },
            'tipo_de_operacion': {'label': 'Operación', 'paths': [f'answers.{f["tipo_de_operacion"]}']},
            'tipo_de_vehiculo': {'label': 'Tipo de vehículo', 'paths': [f'answers.{f["tipo_de_vehiculo"]}']},
            'anden_asignado': {'label': 'Andén', 'paths': [f'answers.{f["anden_asignado"]}']},
            'material': {'label': 'Material', 'paths': [f'answers.{f["grupo_materiales"]}.{f["producto_material"]}']},
        }

    def transportistas_base_match(self, date_from=None, date_to=None):
        f = self.bitacora_transportista_fields
        match_filters = {
            'form_id': self.BITACORA_TRANSPORTISTAS,
            'deleted_at': {'$exists': False},
        }
        fecha_field = f'answers.{f["fecha_hora_ingreso"]}'
        # El front manda el rango ya resuelto; un date_to de solo día ("AAAA-MM-DD")
        # se extiende al final del día porque las fechas se comparan como texto.
        if date_to and len(date_to) == 10:
            date_to = f"{date_to} 23:59:59"
        if date_from and date_to:
            match_filters[fecha_field] = {'$gte': date_from, '$lte': date_to}
        elif date_from:
            match_filters[fecha_field] = {'$gte': date_from}
        elif date_to:
            match_filters[fecha_field] = {'$lte': date_to}
        return match_filters

    def get_bitac_transportista_records(self, date_from=None, date_to=None,
                                         tipo_de_vehiculo=None, proveedor_cliente=None, anden_asignado=None,
                                         estatus=None, tipo_de_operacion=None, conductor=None, material=None,
                                         search=None, skip=0, limit=None, pagination=False, facets=[]):
        f = self.bitacora_transportista_fields
        match_filters = self.transportistas_base_match(date_from, date_to)
        # Buscador avanzado: los filtros del panel y las búsquedas llegan como facets.
        facet_conditions = self.build_facets_match(self.transportistas_search_fields(), facets)
        if facet_conditions:
            match_filters['$and'] = facet_conditions

        if tipo_de_vehiculo:
            values = tipo_de_vehiculo if isinstance(tipo_de_vehiculo, list) else [tipo_de_vehiculo]
            match_filters[f'answers.{f["tipo_de_vehiculo"]}'] = {'$in': values}
        if proveedor_cliente:
            values = proveedor_cliente if isinstance(proveedor_cliente, list) else [proveedor_cliente]
            match_filters[f'answers.{f["proveedor_cliente"]}'] = {'$in': values}
        if anden_asignado:
            values = anden_asignado if isinstance(anden_asignado, list) else [anden_asignado]
            match_filters[f'answers.{f["anden_asignado"]}'] = {'$in': values}
        if estatus:
            values = estatus if isinstance(estatus, list) else [estatus]
            match_filters[f'answers.{f["estatus"]}'] = {'$in': values}
        if tipo_de_operacion:
            values = tipo_de_operacion if isinstance(tipo_de_operacion, list) else [tipo_de_operacion]
            match_filters[f'answers.{f["tipo_de_operacion"]}'] = {'$in': values}
        if conductor:
            values = conductor if isinstance(conductor, list) else [conductor]
            match_filters[f'answers.{f["conductor"]}'] = {'$in': values}
        if material:
            values = material if isinstance(material, list) else [material]
            match_filters[f'answers.{f["grupo_materiales"]}'] = {
                '$elemMatch': {f['producto_material']: {'$in': values}}
            }
        if search:
            search_regex = {'$regex': search, '$options': 'i'}
            match_filters['$or'] = [
                {'folio': search_regex},
                {f'answers.{f["placas_de_vehiculo"]}': search_regex},
                {f'answers.{f["conductor"]}': search_regex},
                {f'answers.{f["proveedor_cliente"]}': search_regex},
            ]

        query = [
            {'$match': match_filters},
            {'$project': {
                '_id': 1,
                'folio':              1,
                'anden_asignado':     f'$answers.{f["anden_asignado"]}',
                'placas':             f'$answers.{f["placas_de_vehiculo"]}',
                'proveedor_cliente':  f'$answers.{f["proveedor_cliente"]}',
                'conductor':          f'$answers.{f["conductor"]}',
                'tipo_de_operacion':  f'$answers.{f["tipo_de_operacion"]}',
                'tipo_de_vehiculo':   f'$answers.{f["tipo_de_vehiculo"]}',
                'estatus':            f'$answers.{f["estatus"]}',
                'num_de_pase':        f'$answers.{f["num_de_pase"]}',
                'fecha_hora_ingreso': f'$answers.{f["fecha_hora_ingreso"]}',
                'material': {
                    '$let': {
                        'vars': {'primer': {'$arrayElemAt': [f'$answers.{f["grupo_materiales"]}', 0]}},
                        'in': f'$$primer.{f["producto_material"]}',
                    }
                },
                'documentos': {
                    '$let': {
                        'vars': {
                            'grupo': {'$ifNull': [f'$answers.{f["grupo_fotos_y_documentos"]}', []]},
                        },
                        'in': {
                            '$map': {
                                'input': {
                                    '$cond': {
                                        'if': {'$isArray': '$$grupo'},
                                        'then': '$$grupo',
                                        'else': {
                                            '$map': {
                                                'input': {'$objectToArray': '$$grupo'},
                                                'as': 'kv',
                                                'in': '$$kv.v',
                                            }
                                        },
                                    }
                                },
                                'as': 'row',
                                'in': {
                                    'tipo':      f'$$row.{f["tipo_de_documento"]}',
                                    'file_url':  {'$arrayElemAt': [f'$$row.{f["documento"]}.file_url', 0]},
                                    'file_name': {'$arrayElemAt': [f'$$row.{f["documento"]}.file_name', 0]},
                                },
                            }
                        },
                    }
                },
            }},
            {'$sort': {'_id': -1}},
        ]

        # Gate temporal: la app móvil aún no entiende el shape paginado
        # ({records, total_records, ...}) y espera la lista plana de siempre.
        # Solo se activa el nuevo comportamiento si el caller manda pagination=True.
        if not pagination:
            return self.format_cr(self.cr.aggregate(query))

        count_query = [{'$match': match_filters}, {'$count': 'total'}]
        count_result = self.format_cr(self.cr.aggregate(count_query))
        total_count = count_result[0]['total'] if count_result else 0

        if limit:
            query.append({'$skip': skip or 0})
            query.append({'$limit': limit})
        records = self.format_cr(self.cr.aggregate(query))

        current_page = ((skip or 0) // limit) + 1 if limit else 1
        total_pages = ceil(total_count / limit) if limit else 1

        return {
            'records': records,
            'total_records': total_count,
            'total_pages': total_pages,
            'actual_page': current_page,
            'records_on_page': len(records),
        }

    def get_pass_transportista(self, record_id=None, token=None, folio=None):
        f = self.pass_fields_transportista
        match = {
            'form_id': self.PASE_ENTRADA_TRANSPORTISTA,
            'deleted_at': {'$exists': False},
        }
        if record_id and not ObjectId.is_valid(record_id):
            folio = folio or record_id
            record_id = None
        if record_id:
            match['_id'] = ObjectId(record_id)
        elif token:
            match[f'answers.{f["token_transportista"]}'] = token
        elif folio:
            match['folio'] = folio
        else:
            self.LKFException({'title': 'Se requiere record_id, token o folio', 'status_code': 400})
        query = [
            {'$match': match},
            {'$project': {
                '_id': 1,
                'created_at': 1,
                'folio':          '$folio',
                'creado_desde':   f'$answers.{self.pase_entrada_fields["creado_desde"]}',
                'tipo_de_operacion': f'$answers.{f["tipo_de_operacion"]}',

                # quien crea el pase
                'nombre_crea_el_pase':   f'$answers.{f["nombre_crea_el_pase"]}',
                'email_crea_el_pase':    f'$answers.{f["email_crea_el_pase"]}',
                'telefono_crea_el_pase': f'$answers.{f["telefono_crea_el_pase"]}',

                # transportista que recibe
                'proveedor':          f'$answers.{f["proveedor"]}',
                'proveedor_email':    f'$answers.{f["proveedor_email"]}',
                'proveedor_telefono': f'$answers.{f["proveedor_telefono"]}',
                'empresa_transportista': f'$answers.{f["empresa_transportista"]}',

                # material
                'proveedor_cliente_material': f'$answers.{f["proveedor_cliente_material"]}',
                'orden_de_compra':            f'$answers.{f["orden_de_compra"]}',
                'documentos': {'$map': {
                    'input': f'$answers.{f["grupo_documentos_para_ocr"]}',
                    'as':    'doc',
                    'in': {
                        'tipo':      f'$$doc.{f["tipo_de_documento"]}',
                        'no_doc':    f'$$doc.{f["no_de_documento"]}',
                        'archivo':   f'$$doc.{f["documento_para_ocr"]}',
                    },
                }},
                'materiales': {'$map': {
                    'input': f'$answers.{f["grupo_materiales"]}',
                    'as':    'item',
                    'in': {
                        'tipo':       f'$$item.{f["tipo"]}',
                        'cantidad':   f'$$item.{f["cantidad"]}',
                        'volumen':    f'$$item.{f["volumen"]}',
                        'peso':       f'$$item.{f["peso"]}',
                        'sello':      f'$$item.{f["sello"]}',
                        'contenedor': f'$$item.{f["contenedor"]}',
                        'producto':      f'$$item.{f["producto"]}',
                        'lote':          f'$$item.{f["lote"]}',
                        'no_referencia': f'$$item.{f["no_referencia"]}',
                    },
                }},

                # lugar entrega / recepción
                'ubicacion':    f'$answers.{self.UBICACIONES_CAT_OBJ_ID}.{self.mf["ubicacion"]}',
                'direccion':    {'$first': f'$answers.{self.UBICACIONES_CAT_OBJ_ID}.{self.f["address_name"]}'},
                'anden':        f'$answers.{self.AREAS_DE_LAS_UBICACIONES_CAT_OBJ_ID}.{self.mf["nombre_area"]}',
                'fecha_desde':  f'$answers.{f["fecha_pase_transportista_desde"]}',
                'fecha_hasta':  f'$answers.{f["fecha_pase_transportista_hasta"]}',
                'hora_inicial': f'$answers.{f["hora_inicial"]}',
                'hora_final':   f'$answers.{f["hora_final"]}',

                # lugar recolección (tipos 2 y 3)
                'lugar_recoleccion':         f'$answers.{f["lugar_de_recoleccion"]}',
                'direccion_recoleccion':     f'$answers.{f["direccion_lugar_de_recoleccion"]}',
                'fecha_recoleccion':         f'$answers.{f["fecha_de_recoleccion"]}',
                'hora_inicial_recoleccion':  f'$answers.{f["hora_inicial_recoleccion"]}',
                'hora_final_recoleccion':    f'$answers.{f["hora_final_recoleccion"]}',
                'anden_recoleccion':         f'$answers.{f["anden_recoleccion"]}',
                'responsable':               f'$answers.{f["responsable"]}',
                'responsable_email':         f'$answers.{f["responsable_email"]}',
                'responsable_telefono':      f'$answers.{f["responsable_telefono"]}',
                'metodo_de_embarque':        f'$answers.{f["metodo_de_embarque"]}',
                'incoterm':                  f'$answers.{f["incoterm"]}',

                # conductor
                'conductor_nombre':           f'$answers.{f["conductor_nombre"]}',
                'conductor_no_licencia':      f'$answers.{f["conductor_no_licencia"]}',
                'conductor_lugar_expedicion': f'$answers.{f["conductor_lugar_expedicion"]}',
                'conductor_vigencia':         f'$answers.{f["conductor_vigencia"]}',
                'conductor_rfc':              f'$answers.{f["conductor_rfc"]}',
                'conductor_foto_licencia':    f'$answers.{f["conductor_foto_licencia"]}',

                # ayudante
                'ayudante_nombre':            f'$answers.{f["ayudante_nombre"]}',
                'ayudante_no_licencia':       f'$answers.{f["ayudante_no_licencia"]}',
                'ayudante_lugar_expedicion':  f'$answers.{f["ayudante_lugar_expedicion"]}',
                'ayudante_vigencia':          f'$answers.{f["ayudante_vigencia"]}',
                'ayudante_foto_licencia':     f'$answers.{f["ayudante_foto_licencia"]}',

                # vehículo
                'vehiculo_linea':               f'$answers.{f["vehiculo_linea"]}',
                'vehiculo_tipo_unidad':         f'$answers.{f["vehiculo_tipo_unidad"]}',
                'vehiculo_marca':               f'$answers.{f["vehiculo_marca"]}',
                'vehiculo_modelo':              f'$answers.{f["vehiculo_modelo"]}',
                'vehiculo_year':                f'$answers.{f["vehiculo_year"]}',
                'vehiculo_placas':              f'$answers.{f["vehiculo_placas"]}',
                'vehiculo_no_economico':        f'$answers.{f["vehiculo_no_economico"]}',
                'vehiculo_niv':                 f'$answers.{f["vehiculo_niv"]}',
                'vehiculo_color':               f'$answers.{f["vehiculo_color"]}',
                'vehiculo_tarjeta_circulacion': f'$answers.{f["vehiculo_tarjeta_circulacion"]}',

                # contenedores
                'foto_contenedores': f'$answers.{f["foto_contenedores"]}',
                'contenedores': {'$map': {
                    'input': {'$ifNull': [f'$answers.{f["grupo_contenedores"]}', []]},
                    'as':    'row',
                    'in': {
                        'numero': f'$$row.{f["contenedor_numero"]}',
                        'sello':  f'$$row.{f["contenedor_sello"]}',
                        'tipo':   f'$$row.{f["contenedor_tipo"]}',
                    },
                }},

                # control
                'estado_transportista': f'$answers.{f["estado_transportista"]}',
                'url_del_pase':         f'$answers.{f["url_del_pase_transportista"]}',
                'qr':                   f'$answers.{f["qr_del_pase_transportista"]}',
                'token':                f'$answers.{f["token_transportista"]}',
            }},
        ]
        result = self.format_cr(self.cr.aggregate(query), get_one=True)
        if not result and (record_id or folio):
            # El folio/_id buscado puede ser el de la bitácora (visible en el
            # kanban) y no el del pase — se liga por num_de_pase al _id del pase.
            bf = self.bitacora_transportista_fields
            bitac_match = {
                'form_id': self.BITACORA_TRANSPORTISTAS,
                'deleted_at': {'$exists': False},
            }
            if record_id:
                bitac_match['_id'] = ObjectId(record_id)
            else:
                bitac_match['folio'] = folio
            bitac = self.cr.find_one(bitac_match, {f'answers.{bf["num_de_pase"]}': 1})
            pase_record_id = bitac and bitac.get('answers', {}).get(bf['num_de_pase'])
            if pase_record_id:
                return self.get_pass_transportista(record_id=pase_record_id)
        if result and result.get('_id'):
            # Bitácora ligada a este pase (stub "programado" creado desde que
            # se generó el pase, ver create_pass_transportista) — permite que
            # el frontend redirija a la pantalla de detalle de acceso real en
            # vez de quedarse en la vista pública del pase.
            bf = self.bitacora_transportista_fields
            bitac = self.cr.find_one(
                {
                    'form_id': self.BITACORA_TRANSPORTISTAS,
                    'deleted_at': {'$exists': False},
                    f'answers.{bf["num_de_pase"]}': result['_id'],
                },
                {'_id': 1},
            )
            result['bitacora_id'] = str(bitac['_id']) if bitac else None
        return result

    @staticmethod
    def normalizar_fecha(valor, campo=''):
        """
        Normaliza una fecha a 'YYYY-MM-DD' para un campo tipo fecha de LinkaForm.

        LinkaForm rechaza el registro completo ("Este campo debe ser una
        fecha") si un campo fecha trae otro formato, y la vigencia de licencia
        a veces llega como la lee la IA (p. ej. "2034-2034"). Misma regla que
        normalizarFecha del front (clave10/src/lib/utils.ts):
          - 'YYYY-MM-DD' (lo que siga a la fecha se ignora) o 'D/M/YYYY' con
            separador '/', '.' o '-'.
          - La fecha debe existir (31/02 no sirve).
        Si no sirve regresa '' y deja log: nunca rechaza el alta. No valida
        que la fecha esté vencida; eso es solo aviso en el front.
        """
        v = str(valor or '').strip()
        if not v:
            return ''
        iso = re.match(r'^(\d{4})-(\d{1,2})-(\d{1,2})', v)
        dmy = None if iso else re.match(r'^(\d{1,2})[/.-](\d{1,2})[/.-](\d{4})$', v)
        if iso:
            y, m, d = iso.groups()
        elif dmy:
            d, m, y = dmy.groups()
        else:
            y = m = d = None
        if y:
            try:
                return date(int(y), int(m), int(d)).isoformat()
            except ValueError:
                pass
        print(f'===== log: fecha no valida en {campo or "campo fecha"}: {valor!r}; se guarda vacia')
        return ''

    def update_information_transportista(self, data):
        f = self.pass_fields_transportista
        record_id  = data.get('record_id')
        conductor  = data.get('conductor')
        ayudante   = data.get('ayudante')
        vehiculo   = data.get('vehiculo')
        foto_cont  = data.get('foto_contenedores')
        contenedores = data.get('contenedores')

        answers = {}

        if conductor:
            foto = conductor.get('foto') or {}
            answers.update({
                f['conductor_nombre']:           conductor.get('nombre', ''),
                f['conductor_no_licencia']:      conductor.get('licencia', ''),
                f['conductor_lugar_expedicion']: conductor.get('lugar_expedicion', ''),
                f['conductor_vigencia']:         self.normalizar_fecha(conductor.get('vigencia'), 'conductor_vigencia'),
                f['conductor_rfc']:              conductor.get('rfc', ''),
                f['conductor_foto_licencia']:    [{'file_name': foto.get('file_name', ''), 'file_url': foto['file_url']}] if foto.get('file_url') else [],
            })

        if ayudante:
            foto = ayudante.get('foto') or {}
            answers.update({
                f['ayudante_nombre']:            ayudante.get('nombre', ''),
                f['ayudante_no_licencia']:       ayudante.get('licencia', ''),
                f['ayudante_lugar_expedicion']:  ayudante.get('lugar_expedicion', ''),
                f['ayudante_vigencia']:          self.normalizar_fecha(ayudante.get('vigencia'), 'ayudante_vigencia'),
                f['ayudante_foto_licencia']:     [{'file_name': foto.get('file_name', ''), 'file_url': foto['file_url']}] if foto.get('file_url') else [],
            })

        if vehiculo:
            foto = vehiculo.get('foto') or {}
            answers.update({
                f['vehiculo_linea']:               vehiculo.get('linea', ''),
                f['vehiculo_tipo_unidad']:         vehiculo.get('tipo', ''),
                f['vehiculo_marca']:               vehiculo.get('marca', ''),
                f['vehiculo_modelo']:              vehiculo.get('modelo', ''),
                f['vehiculo_year']:                vehiculo.get('año', ''),
                f['vehiculo_placas']:              vehiculo.get('placas', ''),
                f['vehiculo_no_economico']:        vehiculo.get('economico', ''),
                f['vehiculo_niv']:                 vehiculo.get('niv', ''),
                f['vehiculo_color']:               vehiculo.get('color', ''),
                f['vehiculo_tarjeta_circulacion']: [{'file_name': foto.get('file_name', ''), 'file_url': foto['file_url']}] if foto.get('file_url') else [],
            })

        if foto_cont:
            answers[f['foto_contenedores']] = [{'file_name': foto_cont.get('file_name', ''), 'file_url': foto_cont['file_url']}] if foto_cont.get('file_url') else []

        if contenedores:
            answers[f['grupo_contenedores']] = {
                -(i + 1): {
                    f['contenedor_numero']: c.get('numero', ''),
                    f['contenedor_sello']:  c.get('sello', ''),
                    f['contenedor_tipo']:   c.get('tipo', ''),
                }
                for i, c in enumerate(contenedores)
            }

        print(simplejson.dumps(answers, indent=3))
        res = self.lkf_api.patch_multi_record(
            answers=answers,
            form_id=self.PASE_ENTRADA_TRANSPORTISTA,
            record_id=[record_id],
        )
        if res.get('status_code') not in [201, 202]:
            self.LKFException({'title': 'Error al actualizar información del transportista', 'msg': res})
        return res

    def save_bitac_transportista_record(self, record_id, data):
        print(simplejson.dumps(data, indent=3))
        # breakpoint()
        f = self.bitacora_transportista_fields
        answers = {}

        if data.get('estatus'):
            answers[f['estatus']] = data['estatus']
            tz_name = self.user.get('timezone', 'America/Mexico_City')
            fecha_hora_actual = datetime.now(pytz.timezone(tz_name)).strftime('%Y-%m-%d %H:%M:%S')
            if data['estatus'] == 'carga_/_descarga':
                answers[f['fecha_hora_descarga']] = fecha_hora_actual
            elif data['estatus'] == 'terminado':
                answers[f['fecha_hora_terminado']] = fecha_hora_actual

        vehiculo = data.get('vehiculo') or {}
        if vehiculo:
            answers.update({
                f['placas_de_vehiculo']: vehiculo.get('placas_de_vehiculo', ''),
                f['num_eco_num_rotulo']: vehiculo.get('num_eco_num_rotulo', ''),
                f['tipo_de_vehiculo']:   vehiculo.get('tipo_de_vehiculo', ''),
                f['marca_vehiculo']:     vehiculo.get('marca', ''),
                f['year_vehiculo']:      vehiculo.get('modelo', ''),
                f['color_vehiculo']:     vehiculo.get('color', ''),
            })

        if 'anden' in data:
            answers[f['anden_asignado']] = data['anden'] or ''

        embarque = data.get('embarque') or {}
        if embarque:
            answers.update({
                f['procedencia']:           embarque.get('procedencia', ''),
                f['proveedor_cliente']:     embarque.get('proveedor_cliente', ''),
                f['orden_de_compra']:       embarque.get('no_orden_compra', ''),
            })

        # contenedores y remolques van al mismo grupo
        remolques    = data.get('remolques', []) or []
        contenedores = data.get('contenedores', []) or []
        grupo = remolques + contenedores
        if grupo:
            answers[f['grupo_remolques']] = {
                (item['index'] if item.get('index') is not None else -(i + 1)): {
                    f['tipo_remolque']:            item.get('tipo', ''),
                    # Los remolques solo traen no_caja; los contenedores traen
                    # además no_contenedor (su propio ID/ISO), que se prefiere
                    # cuando está presente — si no, ambos comparten esta columna.
                    f['num_caja_contenedor']:      item.get('no_contenedor') or item.get('no_caja', ''),
                    f['num_sello']:                item.get('no_sello', ''),
                    **self.origen_sello_answer(item),
                    f['placas_de_caja']:           item.get('placas', ''),
                    f['color_remolque_contenedor']: item.get('color', ''),
                    f['no_referencia_remolque']:   item.get('ref_remolque', ''),
                    f['comentarios']:              item.get('comentarios', ''),
                }
                for i, item in enumerate(grupo)
            }

        # La inspección solo se escribe si viene: el patch mezcla los campos de la
        # fila, así que lo que no se manda conserva lo guardado (2612-1933).
        inspeccion_material = {
            'cant_fisica':   f['cantidad_fisica_material'],
            'cant_buena':    f['cantidad_buena_material'],
            'cant_danada':   f['cantidad_danada_material'],
            'cant_faltante': f['cantidad_faltante_material'],
            'evidencia':     f['evidencia_material'],
            'comentario':    f['comentario_material'],
        }
        materiales = data.get('materiales', []) or []
        if materiales:
            answers[f['grupo_materiales']] = {
                (m['index'] if m.get('index') is not None else -(i + 1)): {
                    f['producto_material']:        m.get('producto', ''),
                    f['lote_material']:            m.get('lote', ''),
                    f['cantidad_material']:        m.get('cant_esperada', ''),
                    f['peso_material']:            m.get('peso', ''),
                    f['volumen_material']:         m.get('volumen', ''),
                    f['no_referencia_material']:   m.get('ref', ''),
                    f['lugar_material']:           'contenedor' if str(m.get('ref', '')).startswith('contenedor') else 'remolque' if str(m.get('ref', '')).startswith('remolque') else 'vehiculo',
                    **{campo: m[clave] for clave, campo in inspeccion_material.items() if clave in m},
                }
                for i, m in enumerate(materiales)
            }

        # El front siempre reenvía el set completo del desglose (no ediciones
        # incrementales a filas existentes), así que se reemplaza el grupo
        # entero en vez de usar patch_multi_record con índices negativos
        # (eso solo inserta filas nuevas y duplicaría el desglose en cada guardado).
        if 'desglose_empaque' in data:
            nuevo_grupo_desglose = [
                {
                    f['no_referencia_material_desglose']: d.get('no_referencia_material', ''),
                    f['nivel_desglose']:                  d.get('nivel', ''),
                    f['tipo_unidad_empaque_desglose']:    d.get('tipo_unidad_empaque', ''),
                    f['cantidad_desglose']:               d.get('cantidad', ''),
                    f['cantidad_acumulada_desglose']:     d.get('cantidad_acumulada', ''),
                }
                for d in (data.get('desglose_empaque') or [])
            ]
            self.cr.update_one(
                {'_id': ObjectId(record_id), 'form_id': self.BITACORA_TRANSPORTISTAS, 'deleted_at': {'$exists': False}},
                {'$set': {f'answers.{f["grupo_desglose_empaque"]}': nuevo_grupo_desglose}}
            )

        documentos_raw = data.get('documentos_adicionales') or []
        if isinstance(documentos_raw, dict):
            documentos_raw = [documentos_raw]
        if documentos_raw:
            new_counter = -1
            docs_patch = {}
            for doc in documentos_raw:
                idx = doc.get('index')
                if idx is not None:
                    key = idx
                else:
                    key = new_counter
                    new_counter -= 1
                docs_patch[key] = {
                    f['tipo_de_documento']: doc.get('tipo', '').lower().replace(' ', '_'),
                    f['documento']: [{'file_name': doc['file_name'], 'file_url': doc['file_url']}],
                }
            answers[f['grupo_fotos_y_documentos']] = docs_patch

        if data.get('delete_remolques') or data.get('delete_contenedores') or data.get('delete_materiales') or data.get('delete_documentos'):
            self.delete_bitac_transportista_items(record_id, data)

        if answers:
            print(simplejson.dumps(answers, indent=3))
            res = self.lkf_api.patch_multi_record(
                answers=answers,
                form_id=self.BITACORA_TRANSPORTISTAS,
                record_id=[record_id],
            )
            print('ressssssssssss', res)
            if res.get('status_code') not in [201, 202, 203]:
                self.LKFException({'title': 'Error al guardar registro de bitácora', 'msg': res})
            return res

        return {'status_code': 200, 'msg': 'OK'}

    def delete_bitac_transportista_items(self, record_id, data):
        print(simplejson.dumps(data, indent=3))
        f = self.bitacora_transportista_fields
        current = None

        delete_remolques    = data.get('delete_remolques', []) or []
        delete_contenedores = data.get('delete_contenedores', []) or []
        delete_materiales   = data.get('delete_materiales', []) or []
        delete_documentos   = data.get('delete_documentos', []) or []

        if delete_remolques or delete_contenedores:
            current = self.get_bitac_transportista_record(record_id)
            indexes_borrar = set(delete_remolques + delete_contenedores)
            nuevo_grupo = [
                {
                    f['tipo_remolque']:             r.get('tipo_remolque', ''),
                    f['num_caja_contenedor']:       r.get('no_caja', ''),
                    f['num_sello']:                 r.get('no_sello', ''),
                    **self.origen_sello_answer(r),
                    f['placas_de_caja']:            r.get('placas_caja', ''),
                    f['color_remolque_contenedor']: r.get('color', ''),
                    f['no_referencia_remolque']:    r.get('no_referencia_remolque', ''),
                    f['comentarios']:               r.get('comentarios', ''),
                }
                for i, r in enumerate(current.get('remolques', []))
                if i not in indexes_borrar
            ]
            print('nuevo grupo_remolques=', simplejson.dumps(nuevo_grupo, indent=3))
            self.cr.update_one(
                {'_id': ObjectId(record_id), 'form_id': self.BITACORA_TRANSPORTISTAS, 'deleted_at': {'$exists': False}},
                {'$set': {f'answers.{f["grupo_remolques"]}': nuevo_grupo}}
            )

        if delete_materiales:
            if current is None:
                current = self.get_bitac_transportista_record(record_id)
            indexes_borrar = set(delete_materiales)
            nuevo_grupo = [
                {
                    f['lugar_material']:           m.get('lugar', ''),
                    f['no_referencia_material']:   m.get('no_referencia', ''),
                    f['producto_material']:        m.get('producto', ''),
                    f['lote_material']:            m.get('lote', ''),
                    f['cantidad_material']:        m.get('cantidad', ''),
                    f['cantidad_fisica_material']: m.get('cantidad_fisica', ''),
                    f['cantidad_buena_material']:   m.get('cantidad_buena', ''),
                    f['cantidad_danada_material']:  m.get('cantidad_danada', ''),
                    f['cantidad_faltante_material']: m.get('cantidad_faltante', ''),
                    f['peso_material']:            m.get('peso', ''),
                    f['volumen_material']:         m.get('volumen', ''),
                    f['evidencia_material']:       m.get('evidencia', []),
                    f['comentario_material']:      m.get('comentario', ''),
                }
                for i, m in enumerate(current.get('materiales', []))
                if i not in indexes_borrar
            ]
            print('nuevo grupo_materiales=', simplejson.dumps(nuevo_grupo, indent=3))
            self.cr.update_one(
                {'_id': ObjectId(record_id), 'form_id': self.BITACORA_TRANSPORTISTAS, 'deleted_at': {'$exists': False}},
                {'$set': {f'answers.{f["grupo_materiales"]}': nuevo_grupo}}
            )

        if delete_documentos:
            if current is None:
                current = self.get_bitac_transportista_record(record_id)
            indexes_borrar = set(delete_documentos)
            nuevo_grupo = [
                {
                    f['tipo_de_documento']: d.get('tipo', ''),
                    f['documento']:         d.get('documento', []),
                }
                for i, d in enumerate(current.get('documentos', []))
                if i not in indexes_borrar
            ]
            print('nuevo grupo_fotos_y_documentos=', simplejson.dumps(nuevo_grupo, indent=3))
            self.cr.update_one(
                {'_id': ObjectId(record_id), 'form_id': self.BITACORA_TRANSPORTISTAS, 'deleted_at': {'$exists': False}},
                {'$set': {f'answers.{f["grupo_fotos_y_documentos"]}': nuevo_grupo}}
            )

        return {'status_code': 200, 'msg': 'OK'}


    def create_custom_qr(self, url_for_qr, name_qr, form_id, img_field_id):
        lkf_qr = generar_qr.LKF_QR(self.settings)
        qr_generado = lkf_qr.procesa_qr(url_for_qr, name_qr, form_id, img_field_id)
        return qr_generado

    def ocr_acceso_transportista(self, image_source,
                                  extra_instructions: str = None,
                                  model: str = 'google/gemini-3.5-flash') -> dict:
        """
        Analiza uno o varios archivos de un acceso de transportista.
        Acepta mezcla de imágenes y documentos (PDFs, JPGs, PNGs).

        Tipos de archivos soportados:
        - Foto de placas / vehículo
        - Foto del conductor
        - Licencia de conducir
        - Tarjeta de circulación (tractor o remolque)
        - Bill of Lading (BL) / conocimiento de embarque
        - Pedimento de importación temporal
        - Orden de compra / factura / manifiesto de carga
        - Documento de autorización de salida de puerto
        - Foto o documento del contenedor

        Args:
            image_source: URL, ruta local, o lista. Acepta imágenes y PDFs remotos.
                          Cada elemento puede ser un string (URL) o un dict
                          {'file_url': ..., 'file_name': ..., 'tipo_hint': ...} —
                          `tipo_hint` es opcional: una etiqueta legible (en español)
                          que el usuario ya asignó a ese archivo antes de analizar,
                          usada como prior de alta confianza (no reemplaza la
                          verificación contra el contenido real de la imagen).
            model:        Modelo OpenRouter ('google/gemini-3.5-flash' recomendado para docs).

        Returns:
            dict con status_code, data, msg.
        """
        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        system = (
            "You are a certified security supervisor and CTPAT compliance specialist at an industrial facility. "
            "You process transport access events by analyzing any combination of: vehicle photos, license plates, "
            "driver photos, driver licenses, vehicle registration cards (tarjeta de circulación) for both tractors "
            "and trailers, Bills of Lading, temporary import permits (pedimentos), port release documents, "
            "purchase orders, cargo manifests, and container photos. "
            "All inputs refer to ONE transport access event, which may include MULTIPLE remolques and MULTIPLE "
            "contenedores, each with its own tarjeta de circulación or documentation, and each potentially carrying "
            "DIFFERENT cargo. "
            "You ONLY extract information that is clearly visible or printed in the provided files. "
            "You NEVER invent, estimate, or hallucinate data, and you NEVER let data from one vehicle, remolque, "
            "contenedor, or cargo line overwrite or merge with data belonging to a different one. "
            "If a field is not present in any document, return null — never guess. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )

        prompt = (
            "Analyze all provided files (images and/or documents) as a single transport access event. "
            "The files are provided in order: the first is imagen_1, the second is imagen_2, and so on — "
            "this numbering is PER FILE, not per page. A single file can be a multi-page PDF containing "
            "several distinct photos or document pages (e.g. a PDF with 9 different evidence photos, or a "
            "PDF with 3 pages: cover letter, invoice, packing list). When that happens, EVERY page/photo "
            "found inside that one file still gets the SAME `fuente` value (that file's imagen_N) — never "
            "invent a new imagen_N for a page just because it is the file's 2nd, 3rd, etc. internal page. "
            "Use the `pagina` field on each `documentos_detectados` entry to indicate which page/photo "
            "number WITHIN that file it corresponds to (1 for the first page/photo of that file, 2 for the "
            "second, etc.), so a page can still be told apart from others in the same file. "
            "WORKED EXAMPLE: suppose the input list has 2 files — file 1 is a 3-page PDF (a driver photo, a "
            "container photo, and a Carta de Ruta) and file 2 is a 1-page Bill of Lading. The CORRECT output "
            "has THREE `documentos_detectados` entries with `fuente`:\"imagen_1\" (using `pagina` 1, 2, and 3 "
            "respectively, one per internal page, each with its own `tipo`), and ONE entry with "
            "`fuente`:\"imagen_2\", `pagina`:1. It would be WRONG to output fuente values imagen_1, imagen_2, "
            "imagen_3, imagen_4 for that example — there are only 2 actual files, so fuente can never exceed "
            "the number of files provided, no matter how many total pages/photos are found across all of them. "
            "HARD RULE: count the DISTINCT `fuente` values you use across the entire `documentos_detectados` "
            "array — that count must be EXACTLY equal to the number of files given to you, never more. Before "
            "moving on to describe the next page/photo you find, first check whether it belongs to a file whose "
            "imagen_N you already used for a previous entry — if so, reuse that same `fuente` and only increase "
            "`pagina`; only introduce a new, higher `fuente` value once you have moved on to inspecting the next "
            "actual file in the input list. "
            "Files may include vehicle photos, driver photos, driver licenses, vehicle registration cards, "
            "Bills of Lading, pedimentos, port documents, purchase orders, container photos, or a Carta de "
            "Ruta (Dominican customs internal-transit authorization). "
            "Extract every field you can find. If a field is absent from all provided files, use null. "
            "\n\n"
            "IMPORTANT ON CARGO-TO-UNIT LINKING: when a document (Bill of Lading, packing list, manifest) breaks "
            "down cargo per container or trailer — e.g. a container number is followed by its own weight, volume, "
            "package count, and product description — that cargo line belongs EXCLUSIVELY inside that container's "
            "own `materiales` array (nested inside its entry in `contenedores[]`), matched by container number "
            "first, or by the weight/volume/package figures printed right next to that container's row if the "
            "number match is unclear. Do the same for remolques when cargo is described per-trailer. "
            "A cargo line may also carry its OWN purchase-order reference distinct from the shipment-level PO — "
            "capture it in that material's own `no_orden_compra` field when present, without overwriting "
            "`embarque.no_orden_compra`. "
            "If a summary line states a type/quantity that applies to multiple units (e.g. '2 x 40HC CONTAINER' "
            "before individual container rows), apply that type to EACH of those containers' `tipo` field unless a "
            "specific row overrides it — do not leave it null just because it was only stated once at the top. "
            "Only use the top-level `materiales` array as a FALLBACK, for cargo that cannot be attributed to any "
            "specific contenedor or remolque (e.g. loose cargo directly on a rigid vehicle with no container/trailer "
            "breakdown, or a generic document that does not specify per-unit contents). Never duplicate the same "
            "cargo line in both a specific unit's materiales and the top-level materiales. "
            "\n\n"
            "IMPORTANT ON REPEATING ITEM#/PART-NUMBER SHIPMENT MANIFESTS (e.g. OEM/EDI-style forms with a "
            "'Details' section listing multiple ITEM#, SERIAL#, SHIPPED QTY, PO# blocks — common in automotive/"
            "GM-style shipment paperwork such as ASN or MGO shipment forms): each such block is ONE DISTINCT "
            "cargo line — extract it as its own entry in `materiales`, never merge multiple blocks into one "
            "entry or drop all but one. Map `producto` to that block's ITEM#/part number (or its description if "
            "one is printed), `cant_esperada` to that block's SHIPPED QTY with its unit, and `no_orden_compra` to "
            "that block's own PO# — when the PO# differs between blocks, record each on its own material rather "
            "than collapsing them into a single shipment-level PO. Do NOT invent a new contenedor or remolque "
            "entry per ITEM# block — these forms usually describe cargo riding on a SINGLE trailer/container "
            "already identified elsewhere in the same event (e.g. by a CARRIER REF NO, CONVEYANCE IDENTIF., or a "
            "remolque number matching another document). Attach all these materiales entries to that one unit's "
            "`materiales` array (or to the top-level `materiales` fallback if no unit is otherwise identified) — "
            "never one manufactured contenedor/remolque per row. "
            "A field like 'PACKAGE TYPE' or 'CONTAINER QTY' on this kind of form describes HOW the cargo is "
            "packaged (a packaging code, or a count of packages) — it is NEVER a unique container/box "
            "identifier, even if the exact same value repeats identically across every row. Never copy it into "
            "`no_caja` or `no_contenedor` just because it sits in a container-labeled column; only put a value "
            "there when it is a genuinely distinct identifier per unit (an ISO container number, an internal "
            "asset/box number, etc.) — otherwise leave it null. "
            "`producto` must always be an actual description of the cargo/goods (an item or part description, a "
            "part number, or a commodity name) — never a company name (carrier, shipper/remitente, consignee/"
            "destinatario, customer, or any party name) copied over from a different field or a different "
            "document in the same batch. If the manifest itself provides no product description, use its ITEM#/"
            "part number as `producto` instead of leaving it null, and only use null if that cargo line has "
            "truly no identifying text at all. This rule OVERRIDES any company/party name that also appears "
            "elsewhere in the same batch of documents — a shipper/remitente name belongs ONLY in "
            "`embarque.proveedor_cliente`, and must never be substituted as `producto` for a cargo line just "
            "because no better description was found; using the ITEM#/part number is always preferable to using "
            "a party name. WORKED EXAMPLE: a 'Details' table with 3 blocks — ITEM# 85750949 / RECORD YEAR 6 / "
            "SHIPPED QTY 98 Each / PO# 3NF801G0, ITEM# 85750950 / RECORD YEAR 6 / SHIPPED QTY 49 Each / PO# "
            "3NF801G0, ITEM# 85757065 / RECORD YEAR 6 / SHIPPED QTY 49 Each / PO# 3NF801GV — must produce THREE "
            "materiales: {producto: \"85750949\", cant_esperada: \"98 Each\", no_orden_compra: \"3NF801G0\"}, "
            "{producto: \"85750950\", cant_esperada: \"49 Each\", no_orden_compra: \"3NF801G0\"}, {producto: "
            "\"85757065\", cant_esperada: \"49 Each\", no_orden_compra: \"3NF801GV\"} — never the shipper's "
            "company name as producto, and never RECORD YEAR (a record-keeping/catalog year, unrelated to "
            "quantity) as cant_esperada. `cant_esperada` must come EXCLUSIVELY from a field explicitly labeled as "
            "a quantity/qty/amount shipped (SHIPPED QTY, CYTD QTY, cantidad, etc.) — never from RECORD YEAR, "
            "ITEM#, PO#, or any other unrelated numeric field on the same row, even if it is the closest number "
            "to the quantity column. "
            "\n\n"
            "IMPORTANT ON CLOSED-LIST FIELDS (tipo_vehiculo, remolques[].tipo, contenedores[].tipo): these values "
            "feed a form with FIXED dropdown options — there is NO 'otro' catch-all option available downstream. "
            "If the document clearly states a type that matches one of the listed options, use that exact listed "
            "value. If the document states a type that does NOT match any listed option (e.g. 'furgón' when it's "
            "not in the list), do NOT force it into the closest option and do NOT return null — instead return the "
            "type EXACTLY as written/stated in the document, as free text, so a human can review and map it "
            "manually. Only return null if no type information is present at all. "
            "\n\n"
            "IMPORTANT ON VEHICLE ARTICULATION (camion vs. trailer): "
            "A camion (rigid/straight truck) has the cab and cargo box built on ONE single chassis — they cannot "
            "be separated. A trailer (tractocamion articulado) is TWO separable pieces joined by a fifth wheel "
            "(quinta rueda): the tracto (cab + engine, no cargo box of its own) pulling a semirremolque (the box, "
            "which can be unhitched and stands alone on its own landing gear). "
            "DECISION RULE: if the vehicle has a separable remolque (i.e. you will be listing one or more entries "
            "in remolques[]), set vehiculo.tipo_vehiculo to \"trailer\" — do NOT also describe the box type "
            "(caja_seca, plataforma, etc.) at the vehiculo level, that belongs exclusively in remolques[].tipo. "
            "If there is NO separable remolque (rigid single-chassis vehicle), set vehiculo.tipo_vehiculo to "
            "whichever rigid type applies (torton, camion, van, pick_up, pipa, volteo), following the closed-list "
            "rule above. Leave remolques[] empty in that case. "
            "\n\n"
            "IMPORTANT: remolques are trailers/flatbeds pulled by the truck. "
            "contenedores are ISO shipping containers (they have an alphanumeric container number like ECMU7740351, "
            "distinct from any internal box/asset number the facility may also assign). "
            "A remolque may carry a contenedor — if so, list the trailer in remolques and the container in "
            "contenedores. There may be MORE THAN ONE remolque and MORE THAN ONE contenedor in the same event — "
            "keep each one as a separate entry in its array, never merge two different units into one entry. "
            "\n\n"
            "IMPORTANT ON PLATES: a plate value must come from a field EXPLICITLY labeled as a plate (\"PLACAS\", "
            "\"No. de Placas\", a physical plate photo, etc.). Do NOT confuse a plate with a nearby barcode, folio, "
            "or document-verification code — these are different alphanumeric strings that often sit next to a "
            "barcode graphic for document authentication purposes, not the physical plate, even if their format "
            "superficially resembles a plate. When in doubt, prefer the value under an explicit plate label over "
            "any other nearby code. "
            "A single physical vehicle or remolque can have its plate appear in more than one source — a photo of "
            "the plate itself, an incidental mention in another document, AND its own tarjeta de circulación / "
            "pedimento. These are DIFFERENT sources describing the SAME plate, and must be kept in SEPARATE fields, "
            "never overwriting one another: use `placa`/`placas` for what you read from a photo or an incidental/ "
            "general mention, and `placa_tarjeta_circulacion`/`placas_tarjeta_circulacion` EXCLUSIVELY for the plate "
            "printed under an explicit plate label on that specific entity's own registration/import document. "
            "If there are multiple remolques, each with its own tarjeta/pedimento document, match each document to "
            "the correct remolque using its no_caja/unit number/no_economico or contextual order. If you cannot "
            "confidently match a document to a specific remolque, still record its plate value in the most likely "
            "remolque's `placas_tarjeta_circulacion` and note the ambiguity in that remolque's `comentarios` — never "
            "drop the value just because the match is uncertain. "
            "\n\n"
            "IMPORTANT ON SEAL NUMBERS (no_sello_documento / no_sello_fisico): a container or trailer can show MORE "
            "THAN ONE physical seal in photos (e.g. a carrier lock seal, a security tag, AND the official customs/"
            "shipper seal), and their numbers will differ from what is printed in text documents — this is normal "
            "and does not mean any of them is wrong. Do NOT try to decide which one is 'the real seal' yourself: "
            "just report each source into its own field, exactly as it appears there. `no_sello_documento` is "
            "whatever seal number is printed in text on a BL/factura/packing list/carta de ruta/pedimento/"
            "manifiesto for that unit — leave it null if no document prints one. `no_sello_fisico` is whatever seal "
            "number you read directly off a photograph of a physical seal/tag on that unit — leave it null if no "
            "such photo is provided. Fill BOTH independently whenever both kinds of source exist, even if their "
            "values disagree; the decision of which one to trust is made downstream in code, not by you. "
            "\n\n"
            "IMPORTANT ON DRIVER IDENTIFICATION (conductor.nombre / conductor.no_licencia): `no_licencia` must come "
            "EXCLUSIVELY from an official government-issued driving license/permit document. Never use a number "
            "from a company badge, employee ID card, lanyard, or gafete as `no_licencia` — those are internal/"
            "corporate identifiers, not driving licenses; if that is the only ID-like number visible, leave "
            "`no_licencia` null and, if useful, mention the badge number in `observaciones` instead. "
            "`conductor.nombre`, in contrast, is NOT limited to license/permit documents — it can also appear on an "
            "official transit/customs authorization document such as a Carta de Ruta, which typically lists the "
            "assigned driver by name alongside the container/seal/carrier data. These forms are often photographed "
            "at an angle where a column's header label is cropped or unreadable, but the name value itself is still "
            "legible — in that case, use the document's standard layout and the surrounding fields (container "
            "number, seal, compañía transportista, sindicato de camioneros) to infer that a legible person's name "
            "sitting in that position is the driver, and fill `conductor.nombre` accordingly rather than returning "
            "null just because the column label itself was cut off. "
            "\n\n"
            "IMPORTANT ON DATES: interpret dates according to the document's own convention before converting to "
            "YYYY-MM-DD — English-language documents (BL, invoices) typically use MM/DD/YYYY, Mexican documents "
            "(pedimentos, tarjetas, licencias) typically use DD/MM/YYYY. If the convention is genuinely ambiguous "
            "for a given date, keep the original string as printed instead of guessing day vs. month. "
            "If different documents in the same event show dates that are inconsistent with each other in a way "
            "that cannot be explained by normal shipment lead times (e.g. a loading date years apart from the "
            "invoice or BL issue date), do not silently pick one and treat it as resolved — report the value you "
            "found and flag the inconsistency in `observaciones`, and let it lower `confianza` accordingly. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"

            # ── VEHÍCULO ──────────────────────────────────────────────────
            '  "vehiculo": {\n'
            '    "transportista": "string — carrier company name (e.g. TRAMO TRANSPORTES MONTERREY SA DE CV), or null",\n'
            '    "procedencia": "string — city or state of origin of the vehicle/shipment if visible on any document, or null",\n'
            '    "tipo_vehiculo": "string — one of: torton, camion, van, pick_up, pipa, volteo, trailer, or null. See DECISION RULE and CLOSED-LIST rule above. Never use caja_seca/caja_refrigerada/plataforma/etc here — those belong to remolques[].tipo.",\n'
            '    "marca": "string — truck/tractor brand (Kenworth, Freightliner, International, Volvo, etc.), or null",\n'
            '    "modelo": "string — truck model year if visible (e.g. 2019), or null",\n'
            '    "color": "string — main cab color. PRIORITY: extract visually from vehicle/plate photos if provided. Fall back to text on registration card only if no vehicle photo is present. Use Spanish color names (Blanco, Negro, Rojo, Azul, Gris, Verde, Amarillo, Naranja, Cafe, Plateado, etc.), or null",\n'
            '    "placa": "string — tractor/cab license plate as read from a vehicle/plate photo or an incidental mention in another document, exactly as printed, or null",\n'
            '    "placa_tarjeta_circulacion": "string — tractor/cab license plate extracted EXCLUSIVELY from an explicit plate label on a tarjeta_circulacion_vehiculo document, exactly as printed, or null",\n'
            '    "no_economico": "string — carrier economic number / rótulo on the vehicle, or null"\n'
            '  },\n'

            # ── CONDUCTOR ─────────────────────────────────────────────────
            '  "conductor": {\n'
            '    "nombre": "string — driver full name from license or permit document, or null",\n'
            '    "no_licencia": "string — driver license number exactly as printed, or null",\n'
            '    "vigencia_licencia": "string — license expiration date in YYYY-MM-DD format, or null",\n'
            '    "rfc": "string — RFC if shown on any document, or null",\n'
            '    "acompanante": "string — co-driver or helper full name if visible on any document, or null"\n'
            '  },\n'

            # ── REMOLQUES ─────────────────────────────────────────────────
            '  "remolques": [\n'
            '    {\n'
            '      "tipo": "string — trailer box type: caja_seca, plataforma, caja_refrigerada, ganadero, basculante, portavehiculos, caravana, or null. This is a CLOSED LIST (no otro option downstream) — see CLOSED-LIST rule above.",\n'
            '      "no_caja": "string — trailer box/unit number (número económico de caja) from registration card or visible on unit, or null",\n'
            '      "no_sello_documento": "string — seal number for this trailer EXACTLY as printed in any text document (BL, factura, packing list, carta de ruta, pedimento, manifiesto), or null if no document states one. See IMPORTANT ON SEAL NUMBERS below — do NOT put a photo-only reading here.",\n'
            '      "no_sello_fisico": "string — seal number read directly off a photograph of the physical seal/tag on this trailer, or null if no such photo is provided or none is legible.",\n'
            '      "placas": "string — trailer license plate as read from a photo or an incidental mention, exactly as printed, or null",\n'
            '      "placas_tarjeta_circulacion": "string — trailer license plate extracted EXCLUSIVELY from an explicit plate label on this trailer\'s own tarjeta/pedimento document, exactly as printed, or null",\n'
            '      "color": "string — trailer color in Spanish (Blanco, Gris, Rojo, etc.), or null",\n'
            '      "comentarios": "string — any relevant note about this trailer (damage, anomaly, ambiguous document match, tipo that did not match the closed list, etc.), or null",\n'
            '      "materiales": [\n'
            '        {\n'
            '          "producto": "string — cargo/product description, or null",\n'
            '          "lote": "string — lot or batch number if stated, or null",\n'
            '          "cant_esperada": "string — expected quantity with unit if stated, or null",\n'
            '          "peso": "string — gross weight with unit, or null",\n'
            '          "volumen": "string — volume with unit if stated, or null",\n'
            '          "no_orden_compra": "string — PO number specific to THIS cargo line, if different from embarque.no_orden_compra, or null"\n'
            '        }\n'
            '      ]\n'
            '    }\n'
            '  ],\n'

            # ── CONTENEDORES ──────────────────────────────────────────────
            '  "contenedores": [\n'
            '    {\n'
            '      "tipo": "string — ISO container type: 20GP, 40GP, 40HC, 20RF, 40RF, 40HR, 20OT, 40OT, 20FR, 40FR, iso_tank, 20VH, open_side, or null. This is a CLOSED LIST (no otro option downstream) — see CLOSED-LIST rule above. Remember to apply a type stated once in a summary line to every matching container (see CARGO-TO-UNIT LINKING above).",\n'
            '      "no_contenedor": "string — official ISO container number exactly as printed (e.g. ECMU7740351, EGHU9785216), or null",\n'
            '      "no_caja": "string — internal facility box/asset number for this container, if separately assigned and distinct from no_contenedor, or null",\n'
            '      "no_sello_documento": "string — seal number for this container EXACTLY as printed in any text document (BL, factura, packing list, carta de ruta, pedimento, manifiesto), or null if no document states one. See IMPORTANT ON SEAL NUMBERS below — do NOT put a photo-only reading here.",\n'
            '      "no_sello_fisico": "string — seal number read directly off a photograph of the physical seal/tag on this container, or null if no such photo is provided or none is legible.",\n'
            '      "placas": "string — chassis plate if visible, or null",\n'
            '      "color": "string — container color in Spanish, or null",\n'
            '      "comentarios": "string — any relevant note about this container (damage, anomaly, tipo that did not match the closed list, etc.), or null",\n'
            '      "materiales": [\n'
            '        {\n'
            '          "producto": "string — cargo/product description for THIS container specifically (e.g. from its own row in the BL), or null",\n'
            '          "lote": "string — lot or batch number if stated, or null",\n'
            '          "cant_esperada": "string — expected quantity with unit as stated for THIS container (e.g. 1820 CAS), or null",\n'
            '          "peso": "string — gross weight with unit for THIS container (e.g. 22944.063 KG), or null",\n'
            '          "volumen": "string — volume with unit for THIS container (e.g. 32.684 M3), or null",\n'
            '          "no_orden_compra": "string — PO number specific to THIS cargo line, if different from embarque.no_orden_compra, or null"\n'
            '        }\n'
            '      ]\n'
            '    }\n'
            '  ],\n'

            # ── MATERIALES SIN ASIGNAR ──────────────────────────────────
            '  "materiales": [\n'
            '    {\n'
            '      "producto": "string — cargo/product description that could NOT be attributed to a specific contenedor or remolque, or null",\n'
            '      "lote": "string — lot or batch number if stated, or null",\n'
            '      "cant_esperada": "string — expected quantity with unit if stated, or null",\n'
            '      "peso": "string — gross weight with unit, or null",\n'
            '      "volumen": "string — volume with unit if stated, or null"\n'
            '    }\n'
            '  ],\n'

            # ── EMBARQUE ──────────────────────────────────────────────────
            '  "embarque": {\n'
            '    "proveedor_cliente": "string — shipper, supplier or consignee company name, or null",\n'
            '    "no_orden_compra": "string — shipment-level purchase order / OC number, or null. If multiple containers each carry their own distinct PO, list those in each material\'s own no_orden_compra instead, and put here only a PO that applies to the whole shipment (or leave null if there is none at that level).",\n'
            '    "no_bl": "string — Bill of Lading number, or null",\n'
            '    "no_pedimento": "string — pedimento or customs document number, or null",\n'
            '    "no_autorizacion_puerto": "string — port release authorization number, or null",\n'
            '    "origen": "string — place/port of loading or origin, or null",\n'
            '    "destino": "string — place/port of discharge or delivery, or null",\n'
            '    "fecha_embarque": "string — on-board or shipment date (YYYY-MM-DD if possible), or null"\n'
            '  },\n'

            # ── METADATA ──────────────────────────────────────────────────
            '  "documentos_detectados": [\n'
            '    {\n'
            '      "fuente": "string — imagen_1 / imagen_2 / imagen_3 ... — the position of the FILE in the input list (never a running page count across files — see numbering rule at the top of this prompt)",\n'
            '      "pagina": "integer — page/photo number WITHIN that file (1 for the first page/photo of that file, 2 for the second, etc.), so distinct pages of the same multi-page file can be told apart even though they share the same fuente",\n'
            '      "tipo": "string — one of: identificacion_chofer, licencia, foto_conductor, tarjeta_circulacion_vehiculo, tarjeta_circulacion_remolque, carta_porte, carta_de_ruta, factura_orden_compra, foto_placa_vehiculo, evidencia_carga, conocimiento_embarque_bl. IMPORTANT: identificacion_chofer is an official ID document (INE, passport, company badge) showing the driver\'s personal data; a driver\'s license is licencia, not identificacion_chofer. foto_conductor is a photo of the driver\'s face. tarjeta_circulacion_vehiculo belongs to the tractor/cab; tarjeta_circulacion_remolque belongs to a trailer (this also covers a pedimento de importación temporal de remolques, which functions like a trailer registration document) — never confuse the two, and never confuse either with identificacion_chofer / foto_conductor. carta_de_ruta is a Dominican Ministerio de Hacienda / Dirección General de Aduanas internal-transit authorization (fields typically include propietario, sello control, número de contenedor, chofer, compañía transportista, sindicato de camioneros) — this is DIFFERENT from carta_porte (a waybill/manifest), do not conflate the two. THIS FIELD HAS NO otro CATCH-ALL: this value is shown directly to the end user as a label under the uploaded file in the access form, so it must always be informative. If a file does not clearly match any of the listed types, do NOT return \'otro\' — instead return a short, specific description in Spanish of what the document/photo actually is (e.g. \'foto general del contenedor\', \'manifiesto de carga\', \'foto de sello de seguridad\', \'documento no identificado — ilegible\'), written the way a person reviewing the access would want to see it as a label, so it is never a dead-end value like \'otro\'."\n'
            '    }\n'
            '  ],\n'
            '  "observaciones": "string — CTPAT flags, anomalies, damage, incomplete docs, ambiguous plate/document matches, tipos that did not match a closed list, cargo that could not be attributed to a specific unit, or anything security-relevant, or null",\n'
            '  "confianza": "string — alto: all key documents present and legible, no null in critical fields (vehiculo.placa, conductor.nombre, at least one remolque or contenedor if cargo is present), and no unresolved conflicts | medio: 1-2 documents illegible or secondary fields missing | bajo: key documents missing/illegible, or inconsistencies (e.g. unmatched tarjeta/plate, unlinked cargo, conflicting seal numbers, conflicting dates) across sources"\n'
            "}"
        )

        if extra_instructions:
            prompt += f"\n\nAdditional instructions: {extra_instructions}"

        hints = {}
        if isinstance(image_source, str):
            image_source = [image_source]
        elif isinstance(image_source, list):
            hints = {
                f'imagen_{i+1}': img['tipo_hint']
                for i, img in enumerate(image_source)
                if isinstance(img, dict) and img.get('tipo_hint')
            }
            image_source = [
                img['file_url'] if isinstance(img, dict) else img
                for img in image_source
            ]

        if hints:
            hint_lines = "\n".join(f"- {k}: {v}" for k, v in hints.items())
            prompt += (
                "\n\nUser-provided type hints per file (high-confidence priors from the "
                "person uploading, but still verify against the actual visual content — "
                "if an image clearly does not match its hint, trust the image and note the "
                f"discrepancy in `observaciones`):\n{hint_lines}"
            )

        sources = []
        for src in image_source:
            if isinstance(src, str) and src.lower().endswith('.pdf') and src.startswith('http'):
                r = requests.get(src, timeout=30)
                r.raise_for_status()
                b64 = base64.b64encode(r.content).decode('utf-8')
                sources.append(f'data:application/pdf;base64,{b64}')
            else:
                sources.append(src)

        source_index = {f'imagen_{i+1}': src for i, src in enumerate(image_source)}
        print('>>> ocr_acceso_transportista sources=', [s[:80] for s in sources])

        try:
            raw_text = self.ai.ocr_general(sources, system, prompt, model=model, max_tokens=6000)
        except ValueError as e:
            return {'status_code': 500, 'msg': f'Error al parsear respuesta del modelo: {e}'}
        except RuntimeError as e:
            return {'status_code': 500, 'msg': f'Error al llamar a OpenRouter: {e}'}

        datos = {}
        if raw_text.get('choices'):
            choices = raw_text['choices']
            if isinstance(choices, list) and len(choices) > 0:
                content = choices[0].get('message', {}).get('content')
                if content:
                    datos = content

        print('ocr_acceso_transportista datos=', simplejson.dumps(datos, indent=3))

        datos = self._ocr_normalizar(datos)

        # Enriquecer documentos_detectados con la URL original de cada fuente
        if isinstance(datos, dict) and isinstance(datos.get('documentos_detectados'), list):
            for doc in datos['documentos_detectados']:
                fuente = doc.get('fuente', '')
                if fuente in source_index:
                    doc['url'] = source_index[fuente]

        # Resolver no_sello de forma determinista (código, no el LLM) — el LLM solo
        # reporta lo que ve en cada fuente (no_sello_documento / no_sello_fisico); el
        # sello impreso en documentos de texto (BL/factura/carta de ruta) siempre gana
        # sobre uno leído únicamente de una foto, porque suele repetirse/confirmarse en
        # varios documentos independientes mientras que la foto es una sola lectura.
        if isinstance(datos, dict):
            for unidad in (datos.get('remolques') or []) + (datos.get('contenedores') or []):
                if not isinstance(unidad, dict):
                    continue
                sello_doc = unidad.pop('no_sello_documento', None)
                sello_foto = unidad.pop('no_sello_fisico', None)
                if sello_doc:
                    unidad['no_sello'] = sello_doc
                    if sello_foto and sello_foto != sello_doc:
                        nota = f"Sello fotografiado ({sello_foto}) no coincide con el sello documentado ({sello_doc}); se usó el documentado."
                        unidad['comentarios'] = f"{unidad['comentarios']} {nota}" if unidad.get('comentarios') else nota
                else:
                    unidad['no_sello'] = sello_foto or None

        errores = self._ocr_validar_id(datos)

        # Validación determinista: si el propio modelo reportó una observación o una
        # confianza no-alta, no confiar en que ya resolvió el conflicto en el campo
        # correspondiente (p.ej. no_sello) — forzar revisión humana en vez de aceptarlo.
        if isinstance(datos, dict):
            if datos.get('observaciones'):
                errores.append(f"Observación del modelo: {datos['observaciones']}")
            if datos.get('confianza') and datos['confianza'].lower() != 'alto':
                errores.append(f"Confianza reportada por el modelo: {datos['confianza']}")

        if errores:
            return {
                'status_code': 206,
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }

        return {'status_code': datos.get('status_code', 200), 'msg': 'OK', 'data': datos}
    # PRUEBAS

    def ocr_persona(self, image_source,
                    extra_instructions: str = None,
                    model: str = 'google/gemini-3.5-flash-lite') -> dict:
        """
        Analiza una foto para detectar si hay una persona visible
        y extrae sus características físicas descriptivas.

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
            "You are a security system specialist trained to analyze images "
            "and determine whether a person is present, and describe their "
            "visible physical characteristics for identification purposes. "
            "You are objective and descriptive. Never make assumptions about "
            "identity, ethnicity, or personal data beyond what is visually evident. "
            "Always respond with a single valid JSON object and nothing else — "
            "no markdown, no backticks, no explanation, no preamble."
        )

        prompt = (
            "Analyze the provided image and determine if a person is visible. "
            "If a person is present, extract all visible physical characteristics. "
            "If no person is detected, return es_persona: false and all other fields as null. "
            "\n\n"
            "Return ONLY a JSON object with this exact structure:\n"
            "{\n"
            '  "es_persona": true,\n'
            '  "cantidad_personas": "integer — number of people visible in the image",\n'
            '  "rostro_visible": "boolean — true if face is clearly visible",\n'
            '  "genero_aparente": "string — masculino / femenino / no determinado",\n'
            '  "edad_estimada": "string — estimated age range e.g. 20-30",\n'
            '  "complexion": "string — delgado / normal / robusto / corpulento",\n'
            '  "estatura_estimada": "string — bajo / mediano / alto based on context clues",\n'
            '  "color_piel": "string — descriptive skin tone in Spanish",\n'
            '  "color_cabello": "string — hair color in Spanish, or null if not visible",\n'
            '  "tipo_cabello": "string — corto / mediano / largo / calvo, or null",\n'
            '  "color_ojos": "string — eye color if visible, else null",\n'
            '  "rasgos_faciales": "string — notable facial features: beard, glasses, mustache, etc., or null",\n'
            '  "ropa_superior": "string — describe upper garment color and type, or null",\n'
            '  "ropa_inferior": "string — describe lower garment color and type, or null",\n'
            '  "accesorios": "string — hat, backpack, bag, jewelry, or null",\n'
            '  "postura": "string — de pie / sentado / en movimiento / acostado, or null",\n'
            '  "calidad_imagen": "string — buena / regular / mala",\n'
            '  "observaciones": "string — anything unusual, suspicious behavior, or notable context",\n'
            '  "confianza": "string — alto / medio / bajo"\n'
            "}"
        )
        prompt += (
            "\n\nKeep every field extremely concise (1-4 words max per field, "
            "except 'observaciones' which can be a short phrase). "
            "Never omit the closing brace of the JSON object."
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

        print('>>> ocr_persona image_source=', image_source)

        try:
            raw_text = self.ai.ocr_general(image_source, system, prompt, model=model, max_tokens=1500)
        except ValueError as e:
            return {'status_code': 500, 'msg': f'Error al parsear respuesta del modelo: {e}'}
        except RuntimeError as e:
            return {'status_code': 500, 'msg': f'Error al llamar a OpenRouter: {e}'}

        datos = {}
        if raw_text.get('choices'):
            choices = raw_text['choices']
            if isinstance(choices, list) and len(choices) > 0:
                content = choices[0].get('message', {}).get('content')
                if content:
                    datos = content

        print('ocr_persona datos=', datos)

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

    def ocr_identificacion(self, image_source: str, form_id: int = None,
                           model: str = 'google/gemini-3.5-flash-lite', 
                           name: str = None, is_employee: bool = False) -> dict:
        """
        Extrae los datos de una identificación (INE, pasaporte, licencia, etc.)
        y opcionalmente crea el registro en LinkaForm.

        Args:
            image_source: URL remota o ruta local de la imagen.
            form_id:      Si se proporciona, crea el registro en ese formulario.
            model:        Modelo OpenRouter a usar (opcional).
            MODEL = "anthropic/claude-haiku-4.5"  # excelente OCR, precio razonable
            MODEL = "google/gemini-3.5-flash"  # un escalón arriba, más caro pero mejor
            name:         Si se indica, valida que la identificación pertenezca a esa persona.
            is_employee:  Si es True, busca a la persona de la identificación en el
                          catálogo de empleados (self.Employee.get_employee_data por
                          nombre) y agrega 'es_empleado' (bool) y 'datos_empleado' a
                          cada identificación extraída.

        Returns:
            dict con:
                - status_code: 200/201/400/500
                - data: campos extraídos por el OCR (incluye 'es_empleado' si is_employee=True)
                - folio: folio del registro creado (si se pasó form_id)
                - msg: mensaje de resultado

        Ejemplo de uso en script:
            response = acceso_obj.ocr_identificacion(
                image_source="https://s3.../ine.jpg",
                form_id=self.EMPLEADOS_FORM,
            )
        """

        if not self.ai:
            return {'status_code': 400, 'msg': 'OpenRouter no configurado'}

        # 1. Extraer datos con el LLM
        try:
            raw_text = self.ai.ocr_id(image_source, model=model, name=name)
        except ValueError as e:
            return {'status_code': 500, 'msg': f'Error OCR: {e}'}
        except Exception as e:
            return {'status_code': 500, 'msg': f'Error inesperado: {e}'}

        # 2. Normalizar — esto es código, no LLM
        datos = {}
        if raw_text.get('choices'):
            if isinstance(raw_text['choices'], list) and len(raw_text['choices']) >0:
                if raw_text['choices'][0].get('message',{}).get('content'):
                    datos = raw_text['choices'][0]['message']['content']

        datos = self._ocr_normalizar(datos)
        # 2.5 Verificar si la persona de la identificación es empleado (opcional)
        if is_employee:
            datos = self._ocr_verificar_empleado(datos)

        # 3. Validar
        errores = self._ocr_validar_id(datos)
        if errores:
            return {
                'status_code': 206,  # partial content — extrajo pero hay campos inválidos
                'msg': 'Extracción con advertencias',
                'data': datos,
                'warnings': errores,
            }
        # 4. Crear registro en LinkaForm si se solicitó
        if form_id:
            try:
                result = self._ocr_crear_registro(datos, form_id)
                return {
                    'status_code': 201,
                    'msg': 'Registro creado exitosamente',
                    'data': datos,
                    'folio': result.get('folio'),
                }
            except Exception as e:
                return {
                    'status_code': 500,
                    'msg': f'OCR OK pero error al crear registro: {e}',
                    'data': datos,
                }

        status = 200 if isinstance(datos, list) else datos.get('status_code', 200)
        return {'status_code': status, 'msg': 'OK', 'data': datos}
