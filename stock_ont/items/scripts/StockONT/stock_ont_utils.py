# -*- coding: utf-8 -*-
import sys, simplejson, random, requests
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime
from pytz import timezone, utc

sys.path.append('/srv/scripts/addons/modules/accesos/items/scripts/Accesos')
from accesos_utils import Accesos as AccesosUtils

sys.path.append('/srv/scripts/addons/modules/stock/items/scripts/Stock')
from stock_utils import Stock as StockUtils

from lkf_addons.addons.stock.app import Stock

class Stock(Stock):
    def __init__(self, settings, sys_argv=None, use_api=False, **kwargs):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)

        self.CATALOG_ID_USUARIOS_ALMACEN = 165977
        self.CATALOG_ID_TRANSPORTISTAS = 164728
        self.CATALOG_ID_SKU = 133015
        self.CATALOG_ID_WH_LOCATIONS = 133014
        self.CATALOG_ID_CONTRATISTAS = 59273

        self.FORM_ID_TRANSFERENCIAS = 166688
        self.FORM_BITACORA_TRANSPORTISTA_ID = 165688
        self.FORM_FIRMAS_EXTERNAS = 180412

        self.FORM_ID_SALIDAS = 179244
        self.FORM_ID_VALES_MATERIALES = 130402
        self.FORM_ID_AREAS_VALES_AUTOMATICOS = 198151

        self.FORMS_ID_FTTH = [11044, 16343, 21954, 21953, 147977]
        self.FORMS_ID_COBRE = [10540, 25927, 25928, 25929, 147978]

        # Folios con material en metros (mts) que se acumulan antes de surtirlo, ver apply_regla_metraje()
        self.cant_minima_folios_para_metraje = 5

        self.FORM_ID_KITS = 164757 # 164626 # PREPROD
        self.CATALOG_ID_TIPOS_TAREA = 56269 # Este se va a consultar la info que está en Admin.

        # field_id del catalogo de Tipos de Tarea (aplica material / ONT / modem)
        self.catalogo_tipos_tarea_fields = {
            'tipo_de_tarea': '5ec44fd1ac6a37c45828230a',
            'aplica_bajante_cobre': '686815963859301cd95a58a7',
            'aplica_bajante_fibra': '687e7edea637578f0fda2216',
            'aplica_ont': '687e7edea637578f0fda2217',
            'aplica_modem': '687e7edea637578f0fda2218',
        }

        # field_id de la forma de Kits (FORM_ID_KITS)
        self.sku_catalog_obj_id = '6824e631aa87c4ed5f18bcaa'
        self.kits_fields = {
            'tecnologia': '68819db58b1b1ab2e1d5ef2b',
            'tipo': '68819e548b1b1ab2e1d5ef31',
            'tipo_material': '68819e1b9e38c6f0be9066c3',
            'grupo_productos': '68819f06fd736f4a03d5eece',
            'cantidad': '68819f7b5bf2a425981fef5b',
            'unidad_medida_obj': '6824e60fb2d7f2425a31357a',
            'unidad_medida': '669efc6f47920d1b51663d29',
        }

        self.f.update({
            # campos para el Almacen Destino
            "obj_almacen_destino": "6a8e2d1ee08b6d156660ea46",
            "field_nombre_usuario_almacen_destino": "6a8e2de6c6ba624ee2e84aaf",
            "field_id_usuario_almacen_destino": "6a8e2de6c6ba624ee2e84ab0",
            "field_location_almacen_destino": "65c12749cfed7d3a0e1a341b",
            "field_wh_name_almacen_destino": "65bdc71b3e183f49761a33b9",

            # Campos para el proveedor
            "obj_wh_locations": "6824e62e7c8af42c04a73d28",
            "field_wh_name_transportista": "6442e4831198daf81456f274",
            "field_location_transportista": "65ac6fbc070b93e656bd7fbe",
            "field_origen_material": "6acd6a2cf09a02cd11643ddb",

            # Campos para catalogo del transportista
            "obj_ubi_transportista": "6a83326c1aad519fd56c1ca8",
            "field_nombre_transportista": "6a83326c1aad519fd56c1ca9",

            # Campos para el catalogo de contratistas
            "obj_catalog_contratistas": "6a87cc65e0e66741ade17c19",
            "field_nombre_contratista": "5f344a0476c82e1bebc991d7",
            "field_correo_contratista": "5f344a0476c82e1bebc991d8",
            "field_razon_social_contratista": "5f344a0476c82e1bebc991db",

            # Desglose onts
            "field_grp_onts": "6a8f11770f16c3ecf722fd8e",
            "field_no_tarima": "6a8f119594112d8156b9c1b5",
            "field_no_series": "6a8f119594112d8156b9c1b6",

            # grupo de inspecciones
            "field_grp_inspecciones": "6a42a7068dcfbf362329a972",
            "field_fotos_carta_porte": "6a4589aea6675c48f34bb270",
            "field_fotos_factura": "6a4589aea6675c48f34bb271",
            "field_fotos_pedimento": "6a4589aea6675c48f34bb272",
            "field_fotos_orden_compra": "6a8f113d9aaa4417a1e93a96",
            "field_fotos_packing_list": "6acd28f95650733502b797fe",
            "field_fotos_docs_transportista": "6a8f113d9aaa4417a1e93a97",

            # campos del producto
            "obj_products": "6824e631aa87c4ed5f18bcaa",
            "field_sku": "65dec64a3199f9a040829243",
            "field_product_code": "61ef32bcdf0ec2ba73dec33d",
            "field_product_name": "61ef32bcdf0ec2ba73dec33e",
            "field_unidad_medida": "65dec8423199f9a040829246",

            # Bitacora de eventos
            "field_grp_bitacora": "6a90703a358feca0f30c1ccd",
            "field_fecha_evento": "6a90705ccd63fed585bc6eae",
            "field_tipo_evento": "6a9072b4ee23adcc3f752ea9",
            "field_detalle_evento": "6a90705ccd63fed585bc6eaf",

            'capture_num_serie': '66c75e0c0810217b0b5593ca',
            'tipo_material': '66b10b87a1d4483b5369f409',

            ### Campos para la Transferencia de Material ###
            'field_status_transferencia': '6a31921f07fb9cb5840d1f22',
            'field_transfer_date_from': '6a95bcb168696b683d55112f',
            'field_transfer_date_to': '6a95bcb168696b683d551130',

            'field_grp_missing_report': '6a9989a484b5b4e7dbd27359',
            'field_missing_sku': '6a998aaff3ed00ab7c7aa8ff',
            'field_missing_product_code': '6a998aaff3ed00ab7c7aa900',
            'field_missing_product_name': '6a998aaff3ed00ab7c7aa901',
            'field_missing_quantity': '6a998bd60909c0efcfb730a8',
            'field_missing_note': '6a998bd60909c0efcfb730a9',
            'field_missing_evidence': '6a998bd60909c0efcfb730aa',
            'field_missing_at': '6a998bfbcc618b7776d69e62',
            'field_missing_by': '6a998bfbcc618b7776d69e63',

            'field_box_bool_loose_unit': '6a9a1db1ba0b8de77af0d07c',
            'field_box_id': '6a9a196b8f084d0a0bbe1631',
            'field_box_id_pallet': '6a9a196b8f084d0a0bbe1632',
            'field_box_evidence': '6a9a196b8f084d0a0bbe1633',
            'field_box_position': '6a9a196b8f084d0a0bbe1634',
            'field_box_at': '6a9a196b8f084d0a0bbe1635',
            'field_box_by': '6a9a196b8f084d0a0bbe1636',
            'field_box_sku': '6a9d62f7a53f0c0b2896b7d5',

            'field_serie_box_id': '6a9a181cceff751bc0311a34',
            'field_serie_sku': '6a998d651c34062b10a9765c',
            'field_serie_product_id': '6a998d651c34062b10a9765d',
            'field_serie_product_name': '6a998d651c34062b10a9765e',
            'field_serie_num_serie': '6a8f119594112d8156b9c1b6',
            'field_serie_reacondicionado': '6a9a181cceff751bc0311a31',
            'field_serie_source': '6a9a181cceff751bc0311a32',
            'field_serie_corrected_manually': '6a9a181cceff751bc0311a33',
            'field_serie_evidence': '6a9a19a65258221f2528cf9a',
            'field_serie_position': '6a9a1ceea1016d22900f3fe2',

            'field_grp_tarimas': '6a9a1a739c43aaa5c435d7b5',
            'field_pallet_id': '6a9a1a8831743950c27599f9',
            'field_pallet_count': '6aa8c8e2c744764c9641c1aa',
            'field_boxes_by_pallet': '6aa8c8e2c744764c9641c1ab',
            'field_units_by_box': '6aa8c8e2c744764c9641c1ac',
            'field_grp_boxes': '6a9a1862d30d583834257566',
            'field_sku_pallet_association': '6aa8e7a2f2f9a0546363c048',

            'field_grp_stages': '6a9a36d231743950c2759a2a',
            'field_stage_name': '6a9a392dc725d11c0c356f7b',
            'field_stage_at': '6a9a392dc725d11c0c356f7c',
            'field_stage_by': '6a9a392dc725d11c0c356f7d',
            'field_started_at': '6aafdf4162fba9897ccdc20b',
            'field_started_by': '6aafdf4162fba9897ccdc20c',
            'field_stage_canceled_reason': '6a9a392dc725d11c0c356f7e',

            'field_delivery_estimated_date': '6a95c9b2dec9e900acd6facc',
            'field_delivery_signature': '6a95c9b2dec9e900acd6fad0',
            'field_delivery_signature_at': '6a9a2415d30d58383425756b',
            'field_delivery_ev_transport': '6a95c9b2dec9e900acd6facd',
            'field_delivery_ev_plates': '6a95c9b2dec9e900acd6face',
            'field_delivery_ev_material': '6a95c9b2dec9e900acd6facf',

            'field_actual_quantity': '6ab1df9924a4eecce2eea38e',

            # Ajustes de material en la Transferencia
            'adjust_prev_quantity': '6a9893e11186e5b473216a19',
            'adjust_note': '6a98aa9ad277f6e00aa3534c',
            'adjust_at': '6a9893e11186e5b473216a1d',
            'adjust_by': '6a9893e11186e5b473216a1c',
            'adjust_reason': '6a9893e11186e5b473216a1b',

            ### Campos para la Salida de Material ###
            'recipient_type': '6aafd7a1837118d5d01ddf87',
            "dispatch_info_at": "6aaf5d61052e7f8f50f4b8ce",
            "dispatch_info_by": "6aaf5d61052e7f8f50f4b8cf",
            'delivery_type': '6aaf5f89ea22354af8f15b19',
            'captured_via': '6aaf61a923eb005a57bcc4c7',
            'confirmed_by': '6aaf622685349c45b99e71d1',
            'field_delivery_ev_ine': '6aaf62a8166aa311df7c41b2',
            'field_delivery_ev_license': '6aaf62a8166aa311df7c41b3',
            'field_supervisor': '6abad8e1a21c4f6501e0b3b1',

            'recipient_stock': '6aafdb657b4e5542019b3f24',
            'recipient_production': '6aafdb657b4e5542019b3f25',

            'field_supervisor_at': '6aafd1d1857ac404277ab85b',
            'field_supervisor_by': '6aafd1d1857ac404277ab85c',
            'field_supervisor_ev_security_seal': '6aafd1d1857ac404277ab85d',
            'field_supervisor_ev_wrap': '6aafd1d1857ac404277ab85e',
            'field_supervisor_ev_printed_voucher': '6aafd1d1857ac404277ab85f',

            'field_final_delivery_at': '6aafd3d33a6b1b1d8d13b0c6',
            'field_final_delivery_by': '6aafd3d33a6b1b1d8d13b0c7',
            'field_final_delivery_signature': '6aafd3d33a6b1b1d8d13b0c5',
            'field_final_delivery_captured_at': '6ab0ada077d43414d84a1682',
            'field_final_delivery_captured_via': '6ab0ada077d43414d84a1683',

            # Campos para la forma de firmas de usuarios externos
            'field_public_id_folio': '6abbe8b0e9d959e350cee926',
            'field_public_tipo_operacion': '6abbe8b0e9d959e350cee927',
            'field_public_firma': '6abd345af63bb66f491ad573',
            'field_public_fecha_firma': '6abd352aedbaa505923a8d6b',
            'field_public_nombre_firma': '6abd352aedbaa505923a8d6c',
            'field_public_estatus': '6abd352aedbaa505923a8d6d',

            ### Campos para la forma vales de materiales ###
            # area, tecnologia, periodo y num_instalaciones tienen el mismo id en la forma de Salida
            'field_vale_area': '68e6ffccf2be866f14ee57d7',
            'field_vale_tecnologia': '68ffcd20fa8718eda2ef02ed',
            'field_vale_periodo': '68ff976ef1bcefbefaef026e',
            'field_vale_num_instalaciones': '689268ca4fbc02ec732c1641',
            'field_vale_fecha_corte': '686df40dea45ebbc6a049285',
            'obj_vale_contratista': '5f344a0476c82e1bebc991d5',
            'obj_vale_wh_origen': '66881dacbc4fe9d135e82a87',
            'obj_vale_wh_destino': '66881daa15f531ebda59dbf5',
            'field_vale_grp_materiales': '67cef5c1ba32f128036ae851',
            'obj_vale_sku': '66881da1becbd45ac5122f61',
            'field_vale_cantidad': '67cef5fa66b66341d27a249b',

            # Folio del Vale de Materiales generado (solo en la forma de Salida)
            'field_salida_folio_vale': '6ac719fefced217e102d49cd',
            # Tipo de vale: "extraordinario" o "automático" (solo en la forma de Salida)
            'field_tipo_vale': '6b355256be2478ec855d5264',
            # Comentarios del proceso de entrega (folios generados o errores)
            'field_salida_comentarios_entrega': '6b129c2a955c25fb16980a91',

            ### Campos para la forma Areas vales automaticos ###
            'field_vale_auto_area': '6b188429847a6d5579998d2d',
            'field_generacion_vales': '6b1b3d49b8a07a5c01ff9937',
        })

        # Esto lo debería jalar de accesos_utils
        self.bitacora_transportista_fields = {
            'estatus': '6a31921f07fb9cb5840d1f22',
            'fecha_hora_ingreso': '6a3bee0a7829a4ca9572d39e',
            'fecha_hora_descarga': '6a3bee0a7829a4ca9572d39f',
            'fecha_hora_terminado': '6a710409eaef5abc8b1a1a69',

            'grupo_fotos_y_documentos': '6a3bee0a7829a4ca9572d3a0',
            'tipo_de_documento': '6a3bee394a7a0748a6fc9a56',
            'documento': '6a3bee394a7a0748a6fc9a57',
            'is_applicable': '6aa880446724ca7cf3c2091e',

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

            'grupo_remolques': '6a31959ed11ece87f2b0052d',
            'tipo_remolque': '6a319693884bec802c94fa44',
            'no_referencia_remolque': '6a443aa0f4bede456259a441',
            'num_sello': '6a319693884bec802c94fa45',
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
            'cantidad_sugerida_desglose': '6a6a4b64c6fd2eaaf5f8c015',
            'cantidad_acumulada_desglose': '6a6a4b64c6fd2eaaf5f8c0b9',
            "cantidad_unidades_sueltas": "6aa8c9398e3c227d7141c1aa",

            'grupo_inspecciones': '6a42a7068dcfbf362329a972',
            'tipo_inspeccion': '6a42c80b03f125df7ad2862b',
            'url_inspeccion': '6a42a71aec3f7153a3d2aea3',
        }
        
        
        self.kwargs['MODULES'] = self.kwargs.get('MODULES',[])
        if self.__class__.__name__ not in kwargs:
            self.kwargs['MODULES'].append(self.__class__.__name__)

        if not hasattr(self, 'accs'):
            # self.load() solo puede importar lkf_addons.addons.accesos.app.Accesos
            # (el core del addon) y no ve el override de accesos_utils.py, que es
            # donde vive BITACORA_TRANSPORTISTAS. Por eso se instancia manual aqui,
            # igual que hacen los reports que ya cruzan de un modulo a otro.
            self.accs = AccesosUtils(self.settings, sys_argv=self.sys_argv, use_api=self.use_api)
            if 'Accesos' not in self.kwargs['MODULES']:
                self.kwargs['MODULES'].append('Accesos')

        if not hasattr(self, 'stk'):
            # Mismo caso: este override tambien se llama "Stock" (choca con el nombre
            # de esta propia clase), asi que se instancia aparte y se guarda en un
            # atributo con otro nombre para no pisar el self.f / metodos de esta clase.
            self.stk = StockUtils(self.settings, sys_argv=self.sys_argv, use_api=self.use_api)

        self.f.update( self.stk.f )

        # El catalogo de Contratistas (CATALOG_ID_CONTRATISTAS) exige la jwt
        # admin. Las credenciales de Admin quedan en atributos para que los scripts
        # que heredan de aqui las reusen (p.ej. la conexion a Mongo de Admin).
        self.ADMIN_USER = 'adminpclink@operacionpci.com.mx'
        self.ADMIN_APIKEY = '398bd78880b1675a4a8d06d8a89e712ad9b499fb'

        self.config['JWT_ADMIN'] = self.lkf_api.get_jwt(
            api_key=self.ADMIN_APIKEY,
            user=self.ADMIN_USER
        )
        self.settings.config.update(self.config)

        self.current_user = self.get_data_current_user()
        print('--- current_user =',self.current_user)
        self.current_user_id = self.current_user.get('user_id')

        # --- IDs de grupos para administracion de SIGA
        self.id_group_super_admin = 460
        self.id_group_national_admin = 461
        self.id_group_wh_coordinator = 462
        self.id_group_wh_manager_puebla = 464
        self.id_group_wh_manager_camarones = 468
        self.id_group_wh_operator_puebla = 471
        self.id_group_wh_operator_camarones = 470
        self.id_group_wh_admin_assistant_camarones = 465
        self.id_group_wh_admin_assistant_puebla = 466

        # El orden define la prioridad del rol que regresa is_user_admin()
        self.siga_admin_groups = [
            ('super_admin', self.id_group_super_admin),
            # ('national_admin', self.id_group_national_admin),
            ('warehouse_coordinator', self.id_group_wh_coordinator),
        ]

        self.siga_wh_manager_groups = [
            ('wh_manager_puebla', self.id_group_wh_manager_puebla),
            ('wh_manager_camarones', self.id_group_wh_manager_camarones),
        ]

        self.siga_wh_operator_groups = [
            ('wh_operator_puebla', self.id_group_wh_operator_puebla),
            ('wh_operator_camarones', self.id_group_wh_operator_camarones),
        ]

        self.siga_wh_admin_assistant_groups = [
            ('wh_admin_assistant_camarones', self.id_group_wh_admin_assistant_camarones),
            ('wh_admin_assistant_puebla', self.id_group_wh_admin_assistant_puebla),
        ]

        # Se consultan bajo demanda en is_user_admin(), para que los scripts
        # que no validan permisos no paguen las consultas de grupos.
        self._users_by_group = {}

        # Catalogo Warehouse Location Destination (WAREHOUSE_LOCATION_DEST)
        self.CATALOG_ID_WH_LOCATIONS_DEST = 133013

        # Clasificacion de recipient.type (ver classify_recipient_type())
        self.NOMBRES_TECNICO_PROPIO = {"Tecnicos PC Carso", "Tecnicos PC Metro", "Tecnicos PC Sureste"}
        self.NOMBRES_SOCIO_COMERCIAL = {
            "IASA - Diana Lidia Reyes García",
            "SR - Guadalupe Avalos Sánchez",
            "ENDA Blanca Saldaña Solares",
            "LAT - Carlos Hernández García"
        }

    def load_txt_payload(self):
        """
        Cuando hay demasiado material para mandarlo en el payload, el Front
        manda en `txt_items` la URL de un .txt con un JSON objeto que trae los
        nodos que faltan (p.ej. {"items": [...]}). Se descarga y sus llaves se
        mezclan con self.data; si una llave viene en los dos, gana el txt.
        """
        if not isinstance(self.data, dict) or not self.data.get('txt_items'):
            return

        url_txt = self.data.pop('txt_items')
        try:
            resp_txt = requests.get(url_txt, timeout=60)
            resp_txt.raise_for_status()
            data_txt = simplejson.loads(resp_txt.content.decode('utf-8'))
        except Exception as e:
            self.LKFException(f"No se pudo leer el txt de txt_items ({url_txt}): {e}")

        if not isinstance(data_txt, dict):
            self.LKFException(f"El txt de txt_items no es un objeto JSON ({url_txt})")

        self.data.update(data_txt)
        print(f"--- txt_items: llaves agregadas = {list(data_txt.keys())}, items = {len(self.data.get('items') or [])}")

    def get_registros_areas_vales_automaticos(self):
        """
        Registros de la forma Areas vales automaticos
        (FORM_ID_AREAS_VALES_AUTOMATICOS), uno por Generacion de vales / Area /
        Warehouse, con sus Locations. Generacion y Area son checkbox (o
        selects en registros anteriores): con $unwind cada valor de la lista
        sale en su propio renglon; un string suelto sale tal cual.

        Returns:
            list[dict]: [{generacion, area, warehouse, locations}], con
            generacion y area en valor interno ("san_luis_potosi").
        """
        obj_wh_dest = self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID
        field_generacion = f"$answers.{self.f['field_generacion_vales']}"
        field_area = f"$answers.{self.f['field_vale_auto_area']}"

        query = [
            {'$match': {
                'form_id': self.FORM_ID_AREAS_VALES_AUTOMATICOS,
                'deleted_at': {'$exists': False},
            }},
            {'$unwind': field_generacion},
            {'$unwind': field_area},
            {'$group': {
                '_id': {
                    'generacion': field_generacion,
                    'area': field_area,
                    'warehouse': f"$answers.{obj_wh_dest}.{self.stk.WH.f['warehouse_dest']}",
                },
                'locations': {'$addToSet': f"$answers.{obj_wh_dest}.{self.stk.WH.f['warehouse_location_dest']}"},
            }},
            {'$sort': {'_id.generacion': 1, '_id.area': 1, '_id.warehouse': 1}},
        ]

        registros = []
        for row in self.cr.aggregate(query):
            generacion = self.unlist(row['_id'].get('generacion'))
            area = self.unlist(row['_id'].get('area'))
            warehouse = self.unlist(row['_id'].get('warehouse'))
            if not generacion or not area or not warehouse:
                continue
            registros.append({
                'generacion': generacion,
                'area': area,
                'warehouse': warehouse,
                'locations': [self.unlist(l) for l in row.get('locations') or [] if self.unlist(l)],
            })
        return registros

    def classify_recipient_type(self, nombre_contratista, supervisor=None):
        """
        Clasifica recipient.type para el reporte 'vale_por_contratista'.
        Prioridad: tecnico_propio, socio_comercial, supervisor (si el cope del contratista tiene supervisor_responsable).
        """
        if nombre_contratista in self.NOMBRES_TECNICO_PROPIO:
            return 'tecnico_propio'
        if nombre_contratista in self.NOMBRES_SOCIO_COMERCIAL:
            return 'socio_comercial'
        if supervisor:
            return 'supervisor'
        return 'contratista'

    def get_data_current_user(self):
        """
        Decodifica el jwt que viene en el payload. Si no viene, esta expirado
        o es invalido, regresa {} para que is_user_admin() lo trate como
        'no_user_found' en lugar de tronar el script.
        """
        from linkaform_api import jwt_utils
        token = self.data.get("Bearer", self.data.get("jwt", ''))
        try:
            return jwt_utils.decode_jwt_token(token) or {}
        except Exception as e:
            print(f"ADVERTENCIA: no se pudo decodificar el jwt del usuario: {e}")
            return {}

    def get_data_group(self, id_group):
        """
        Regresa {id_usuario: username} de los usuarios del grupo `id_group`.
        Si la consulta falla (status distinto de 200), imprime una advertencia
        y regresa un dict vacio.
        """
        url_data_group = f"{self.net.api_url.dest_url}/api/infosync/group/{id_group}/"
        response = self.net.dispatch(url=url_data_group, method='GET', jwt_settings_key='JWT_ADMIN')

        if response.get('status_code') != 200:
            print(f"ADVERTENCIA: no se pudo consultar el grupo {id_group}: "
                  f"status={response.get('status_code')} data={response.get('data')}")
            return {}

        return {
            u.get('id'): u.get('username')
            for u in response.get('data', {}).get('users', [])
            if u.get('id')
        }

    def _get_users_group(self, id_group):
        if id_group not in self._users_by_group:
            self._users_by_group[id_group] = self.get_data_group(id_group)
        return self._users_by_group[id_group]

    def is_user_admin(self):
        if not self.current_user_id:
            return False, 'no_user_found'

        for role, id_group in self.siga_admin_groups:
            if self.current_user_id in self._get_users_group(id_group):
                return True, role

        return False, ''

    def is_user_siga_materiales(self):
        """
        True si quien envia es la cuenta siga_materiales (account_id 17860).
        Se compara por user_id y, por si el jwt no lo trae, por username/email.
        """
        user = self.current_user or {}
        if self.current_user_id == 17860:
            return True
        return 'siga_materiales' in (user.get('username'), user.get('email'))

    def is_user_national_admin(self):
        """
        national_admin ya no forma parte de siga_admin_groups: cada script
        decide que permisos le da (ver generar_salidas_por_contratista.py,
        actualizar_salida_de_materiales.py y transferencia_de_materiales.py).
        """
        if not self.current_user_id:
            return False
        return self.current_user_id in self._get_users_group(self.id_group_national_admin)

    def assign_record_to_group(self, record_id, id_group):
        """
        Asigna el registro `record_id` al grupo `id_group` (para que solo los
        usuarios de ese grupo puedan verlo).

        Args:
            record_id (str): id del registro a asignar.
            id_group (int|list): id(s) del grupo de usuarios.

        Returns:
            bool: True si se asigno correctamente, False si hubo error.
        """
        if not isinstance(id_group, list):
            id_group = [id_group]

        record_id_to_assign = f"/api/infosync/form_answer/{record_id}/"
        for group_id in id_group:
            resp_assign = self.lkf_api.assigne_group_records(group_id, [record_id_to_assign])
            print(f"--- asignando registro {record_id} al grupo {group_id}: {resp_assign}")

        return True
    
    def testing_stock_ont(self):
        print('+++ Importado desde Accesos = ',self.accs.support_guard)
        print('+++ Importado desde Accesos Utils = ',self.accs.BITACORA_TRANSPORTISTAS)
        print('+++ Importado desde Stock Utils = ',self.stk.NUEVA_VARIABLE)
        stop

    def format_fecha_evento(self, val, tz_name='America/Monterrey'):
        """
        Convierte una fecha ISO 8601 del payload ("YYYY-MM-DDTHH:MM:SS[.fff]")
        al formato de la forma ("YYYY-MM-DD HH:MM:SS"). Si trae zona horaria
        ("Z" o un offset como "-06:00"), se convierte a America/Monterrey;
        si no trae, se toma como que ya esta en hora local y solo se le da
        formato. Lo que no tenga "T" o no se pueda interpretar se regresa
        igual (o solo con el formato, sin convertir).
        """
        if not val or not isinstance(val, str) or "T" not in val:
            return val

        fecha, hora = val.split("T", 1)
        if not (hora.endswith('Z') or '+' in hora or '-' in hora):
            return f"{fecha} {hora.split('.')[0]}"

        # Se quitan los milisegundos antes de parsear: fromisoformat no acepta
        # cualquier numero de decimales en todas las versiones de Python.
        offset = 'Z' if hora.endswith('Z') else hora[max(hora.rfind('+'), hora.rfind('-')):]
        hora_sin_tz = hora[:len(hora) - len(offset)].split('.')[0]
        try:
            fecha_utc = datetime.fromisoformat(f"{fecha}T{hora_sin_tz}{'+00:00' if offset == 'Z' else offset}")
        except ValueError:
            return f"{fecha} {hora_sin_tz}"
        return fecha_utc.astimezone(timezone(tz_name)).strftime('%Y-%m-%d %H:%M:%S')

    def format_created_at(self, created_at, str_format='%Y-%m-%d %H:%M:%S'):
        """
        Convierte el `created_at` de un registro (datetime en UTC guardado en
        mongo) a string en hora de America/Monterrey.

        Args:
            created_at (datetime | None): `created_at` del registro.

        Returns:
            str | None
        """
        if not created_at:
            return None
        if not created_at.tzinfo:
            created_at = utc.localize(created_at)
        return created_at.astimezone(timezone('America/Monterrey')).strftime(str_format)

    def find_transportista_catalog(self, nombre_transportista):
        field_map = {
            'nombre_transportista': self.f['field_nombre_transportista']
        }
        return self._find_catalog_record(
            self.CATALOG_ID_TRANSPORTISTAS, self.f['field_nombre_transportista'],
            nombre_transportista, field_map
        )

    def create_transportista_catalog(self, nombre_transportista):
        """
        Crea el registro del transportista en CATALOG_ID_TRANSPORTISTAS
        con su nombre.

        Args:
            nombre_transportista (str): nombre del transportista (carrierName).

        Returns:
            dict | None: {field_nombre_transportista: nombre}, o None si no se
            recibio nombre o no se pudo crear el registro.
        """
        if not nombre_transportista:
            return None

        metadata = self.lkf_api.get_catalog_metadata(catalog_id=self.CATALOG_ID_TRANSPORTISTAS)
        metadata['answers'] = {
            self.f['field_nombre_transportista']: nombre_transportista,
        }
        res = self.lkf_api.post_catalog_answers(metadata, jwt_settings_key='APIKEY_JWT_KEY')
        if res.get('status_code') not in (200, 201, 202):
            print(f"ADVERTENCIA: no se pudo crear el transportista '{nombre_transportista}' en catalogo: {res}")
            return None

        print(f"Se creo el transportista '{nombre_transportista}' en el catalogo {self.CATALOG_ID_TRANSPORTISTAS}")
        return {self.f['field_nombre_transportista']: nombre_transportista}

    def find_contratista_catalog(self, nombre_contratista):
        field_map = {
            'nombre_contratista': self.f['field_nombre_contratista'],
            'correo_contratista': self.f['field_correo_contratista'],
            'razon_social_contratista': self.f['field_razon_social_contratista'],
        }
        # print(f"+++ buscando contratista {nombre_contratista} en catalogo {self.CATALOG_ID_CONTRATISTAS}")
        # print(f"+++ usando field {self.f['field_nombre_contratista']}")
        return self._find_catalog_record(
            self.CATALOG_ID_CONTRATISTAS, self.f['field_nombre_contratista'],
            nombre_contratista, field_map, jwt_settings_key='JWT_ADMIN'
        )

    def find_warehouse_location_catalog(self, location):
        """
        Busca en el catalogo de Warehouse Locations
        (self.stk.WH.WAREHOUSE_LOCATION_ID) el registro cuyo campo Location
        coincida con `location`. Compartido por Transferencia y Salida de
        Material (ambas usan almacen de origen).

        Args:
            location (str): valor a buscar en el campo Location del catalogo.

        Returns:
            dict | None: {location, warehouse}, o None si no se encontro.
        """
        field_map = {
            'location': self.stk.WH.f['warehouse_location'],
            'warehouse': self.stk.WH.f['warehouse'],
        }
        return self._find_catalog_record(
            self.stk.WH.WAREHOUSE_LOCATION_ID,
            self.stk.WH.f['warehouse_location'],
            location,
            field_map,
            rdOnly_fields=False
        )

    def find_warehouse_dest_catalog(self, location, find_by_wh=False):
        """
        Busca en el catalogo de Warehouse Dest (self.stk.WH.WAREHOUSE_LOCATION_DEST_ID)
        el registro cuyo campo Location coincida con `location`.

        Args:
            location (str): valor a buscar en el campo Location del catalogo.

        Returns:
            dict | None: {location}, o None si no se encontro.
        """
        field_map = {
            'location': self.stk.WH.f['warehouse_location_dest'],
            'warehouse': self.stk.WH.f['warehouse_dest'],
        }

        field_filter = self.stk.WH.f['warehouse_location_dest']
        extra_filter = None
        if find_by_wh:
            field_filter = self.stk.WH.f['warehouse_dest']
            extra_filter = {self.stk.WH.f['warehouse_location_dest']: {"$eq": 'Almacen Fibra'}}

        return self._find_catalog_record(
            self.stk.WH.WAREHOUSE_LOCATION_DEST_ID,
            field_filter,
            location,
            field_map,
            rdOnly_fields=False,
            extra_filter=extra_filter
        )

    def _find_catalog_record(self, catalog_id, filter_field, filter_value, field_map, rdOnly_fields=True, field_as_select=[], extra_filter=None, jwt_settings_key='APIKEY_JWT_KEY'):
        """
        Busca el primer registro de un catalogo cuyo campo `filter_field`
        sea igual a `filter_value`, y devuelve solo los campos indicados
        en `field_map`.

        Args:
            catalog_id (int): id del catalogo a consultar (p.ej. self.CATALOG_ID_USUARIOS_ALMACEN).
            filter_field (str): field_id (ObjectId) por el que se filtra.
            filter_value: valor a buscar en `filter_field`.
            field_map (dict): mapeo {nombre_legible: field_id} con los campos
                del registro que se quieren regresar.

        Returns:
            dict | None: {nombre_legible: valor, ...} del primer registro
            encontrado, o None si no hay coincidencias.
        """

        # print(f"===== ===== consultando el catalogo {catalog_id} {filter_field} {filter_value}")

        mango_query = {
            "selector": {
                "answers": {
                    filter_field: {"$eq": filter_value},
                },
            },
            "limit": 1,
            "skip": 0,
        }
        if extra_filter:
            mango_query['selector']['answers'].update(extra_filter)
        
        # Al generar muchas Salidas se busca el mismo almacen / contratista en cada
        # una: se guarda la fila cruda durante la ejecucion. Lo que no se encuentra
        # no se guarda, porque puede crearse despues (ver create_transportista_catalog()).
        if not hasattr(self, '_catalog_rows'):
            self._catalog_rows = {}
        cache_key = simplejson.dumps([catalog_id, mango_query['selector'], jwt_settings_key], sort_keys=True, default=str)
        row = self._catalog_rows.get(cache_key)
        if row is None:
            record = self.lkf_api.search_catalog(catalog_id, mango_query, jwt_settings_key=jwt_settings_key)
            if not record:
                return None
            row = self._catalog_rows[cache_key] = record[0]

        return self._format_catalog_row(row, filter_field, field_map, rdOnly_fields, field_as_select)

    def _format_catalog_row(self, row, filter_field, field_map, rdOnly_fields=True, field_as_select=[]):
        """
        Da el formato de _find_catalog_record() a una fila ya leida del
        catalogo (solo los campos de `field_map`, con los no filtrados como
        lista si rdOnly_fields).
        """
        data_catalog_found = {}
        for key, field_id in field_map.items():
            value = self.unlist( row.get(field_id) )

            if not rdOnly_fields:
                data_catalog_found[field_id] = value
            elif field_as_select:
                if (field_id == filter_field) or (field_id in field_as_select):
                    data_catalog_found[field_id] = value
                else:
                    data_catalog_found[field_id] = [value]
            else:
                data_catalog_found[ field_id ] = value if field_id == filter_field else [value]

        return data_catalog_found

    def find_material_catalog_sku(self, sku, field_as_select=[]):
        field_map = {
            'sku': self.f['field_sku'],
            'product_code': self.f['field_product_code'],
            'product_name': self.f['field_product_name'],
            'unidad_medida': self.f['field_unidad_medida'],
        }

        if field_as_select:
            field_map['capturar_serie'] = self.f['capture_num_serie']
            field_map['tipo_material'] = self.f['tipo_material']

        # Un mismo sku se resuelve varias veces por ejecucion (desglose, traspaso,
        # Vale): se guarda la fila cruda y solo se le da formato en cada llamada.
        cache = self._get_sku_catalog_cache()
        if sku not in cache:
            mango_query = {
                "selector": {"answers": {self.f['field_sku']: {"$eq": sku}}},
                "limit": 1,
                "skip": 0,
            }
            records = self.lkf_api.search_catalog(self.CATALOG_ID_SKU, mango_query, jwt_settings_key='APIKEY_JWT_KEY')
            cache[sku] = records[0] if records else None

        row = cache[sku]
        if not row:
            return None
        return self._format_catalog_row(row, self.f['field_sku'], field_map, field_as_select=field_as_select)

    def _get_sku_catalog_cache(self):
        if not hasattr(self, '_sku_catalog_rows'):
            self._sku_catalog_rows = {}
        return self._sku_catalog_rows

    def prefetch_material_catalog(self, skus):
        """
        Carga en una sola consulta ($in) las filas del catalogo de productos
        de los skus indicados, para que find_material_catalog_sku() no haga
        una peticion por sku. Los skus que no regrese la consulta no se
        cachean: find_material_catalog_sku() los busca uno a uno como antes.
        """
        cache = self._get_sku_catalog_cache()
        pending = list({sku for sku in skus if sku and sku not in cache})
        if not pending:
            return

        mango_query = {
            "selector": {"answers": {self.f['field_sku']: {"$in": pending}}},
            "limit": len(pending) * 5,
            "skip": 0,
        }
        records = self.lkf_api.search_catalog(self.CATALOG_ID_SKU, mango_query, jwt_settings_key='APIKEY_JWT_KEY') or []
        for row in records:
            # setdefault: si hay filas duplicadas se queda la primera, como el limit 1.
            cache.setdefault(self.unlist(row.get(self.f['field_sku'])), row)

    def get_product_code_by_skus(self, skus):
        """
        Consulta de una sola vez el catalogo de productos (CATALOG_ID_SKU) y
        regresa {sku: product_code} para los skus indicados.
        """
        skus = list({sku for sku in skus if sku})
        if not skus:
            return {}

        mango_query = {
            "selector": {"answers": {self.f['field_sku']: {"$in": skus}}},
            "limit": len(skus),
            "skip": 0,
        }
        records = self.lkf_api.search_catalog(self.CATALOG_ID_SKU, mango_query, jwt_settings_key='APIKEY_JWT_KEY') or []
        return {
            self.unlist(r.get(self.f['field_sku'])): self.unlist(r.get(self.f['field_product_code']))
            for r in records
        }

    def get_stock_by_skus(self, product_code_by_sku, warehouse, location):
        """
        Existencia actual (`actuals`) de varios skus en un almacen/ubicacion
        con 4 aggregates en total, en vez de llamar get_product_stock() del
        modulo stock por cada sku (~6 operaciones en Mongo cada uno).

        Replica la formula de get_product_stock() sin fechas ni lote:
            actuals = move_in - move_out - scrap - cuarentin + adjustments
        con los mismos filtros del core (stock_one_many_one,
        stock_adjustments_moves y stock_scrap). Diferencias conocidas:
        no lee el cache de stock (el core lo lee y lo borra), y la merma se
        toma por product_code igual que en el core (no filtra por sku).
        Los movimientos (move_in/move_out) cuentan con todo el historial; el
        corte a 2025-12-01 quedo comentado en el $match.

        Args:
            product_code_by_sku (dict): {sku: product_code}; product_code puede
                ser None (entonces el sku no lleva merma, como en el core).
            warehouse (str): warehouse de origen.
            location (str): location de origen.

        Returns:
            dict: {sku: actuals}. Vacio si falta warehouse o location.
        """
        skus = [sku for sku in product_code_by_sku if sku]
        if not skus or not warehouse or not location:
            return {}

        stk = self.stk
        f = stk.f
        sku_obj_id = stk.Product.SKU_OBJ_ID
        inv_obj_id = stk.STOCK_INVENTORY_OBJ_ID
        stock = {sku: 0 for sku in skus}

        def sum_by_pair(rows, sign):
            # Solo cuenta la pareja (product_code, sku) esperada, igual que el
            # core que filtra por ambos; si no se conoce el product_code, solo por sku.
            for r in rows:
                sku = self.unlist(r['_id'].get('sku'))
                if sku not in stock:
                    continue
                expected_code = product_code_by_sku.get(sku)
                if expected_code and self.unlist(r['_id'].get('product_code')) != expected_code:
                    continue
                stock[sku] = self.round_qty(stock[sku] + sign * (r.get('total') or 0))

        # move_in / move_out (stock_one_many_one)
        move_group = f['move_group']
        queries_moves = []
        for move_type in ('in', 'out'):
            if move_type == 'in':
                wh_obj, wh_field, loc_field = stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID, f['warehouse_dest'], f['warehouse_location_dest']
            else:
                wh_obj, wh_field, loc_field = stk.WH.WAREHOUSE_LOCATION_OBJ_ID, f['warehouse'], f['warehouse_location']

            query = [
                {'$match': {
                    # Equivale a deleted_at $exists False, pero sin que Mongo pueda elegir
                    # el indice deleted_at_1: con el recorria toda la coleccion (~3M de
                    # registros) en lugar de solo los de estas formas (~24 mil).
                    '$expr': {'$eq': [{'$type': '$deleted_at'}, 'missing']},
                    'form_id': {'$in': stk.STOCK_ONE_MANY_ONE_FORMS},
                    f"answers.{wh_obj}.{wh_field}": warehouse,
                    f"answers.{wh_obj}.{loc_field}": location,
                    f"answers.{f['stock_status']}": 'done',
                    # Fecha de corte desactivada: sin un ajuste de inventario inicial a
                    # esa fecha, descartaba el saldo previo y daba existencias negativas
                    # (ej. F1468270 en PCI Puebla: -26,599 vs 96,742 reales).
                    # Se deja comentada por si hay que restaurarla.
                    # f"answers.{f['grading_date']}": {'$gte': '2025-12-01'},
                }},
                {'$unwind': f"$answers.{move_group}"},
                {'$match': {
                    f"answers.{move_group}.{f['inv_adjust_grp_status']}": 'done',
                    '$or': [
                        {f"answers.{move_group}.{inv_obj_id}.{f['sku']}": {'$in': skus}},
                        {f"answers.{move_group}.{sku_obj_id}.{f['sku']}": {'$in': skus}},
                    ],
                }},
                {'$group': {
                    '_id': {
                        'product_code': {'$ifNull': [
                            f"$answers.{move_group}.{inv_obj_id}.{f['product_code']}",
                            f"$answers.{move_group}.{sku_obj_id}.{f['product_code']}",
                        ]},
                        'sku': {'$ifNull': [
                            f"$answers.{move_group}.{inv_obj_id}.{f['sku']}",
                            f"$answers.{move_group}.{sku_obj_id}.{f['sku']}",
                        ]},
                    },
                    'total': {'$sum': f"$answers.{move_group}.{f['move_group_qty']}"},
                }},
            ]
            queries_moves.append(query)

        # Son las consultas mas pesadas y no dependen entre si: se lanzan a la vez
        with ThreadPoolExecutor(max_workers=2) as executor:
            rows_in, rows_out = executor.map(lambda q: list(stk.cr.aggregate(q)), queries_moves)
        sum_by_pair(rows_in, 1)
        sum_by_pair(rows_out, -1)

        # adjustments (stock_adjustments_moves)
        grading_group = f['grading_group']
        query = [
            {'$match': {
                'deleted_at': {'$exists': False},
                'form_id': stk.ADJUIST_FORM_ID,
                f"answers.{f['inv_adjust_status']}": {'$ne': 'cancel'},
                f"answers.{stk.WH.WAREHOUSE_LOCATION_OBJ_ID}.{f['warehouse']}": warehouse,
                f"answers.{stk.WH.WAREHOUSE_LOCATION_OBJ_ID}.{f['warehouse_location']}": location,
            }},
            {'$unwind': f"$answers.{grading_group}"},
            {'$match': {f"answers.{grading_group}.{sku_obj_id}.{f['sku']}": {'$in': skus}}},
            {'$group': {
                '_id': {
                    'product_code': f"$answers.{grading_group}.{sku_obj_id}.{f['product_code']}",
                    'sku': f"$answers.{grading_group}.{sku_obj_id}.{f['sku']}",
                },
                'total': {'$sum': {'$subtract': [
                    {'$ifNull': [f"$answers.{grading_group}.{f['inv_adjust_grp_in']}", 0]},
                    {'$ifNull': [f"$answers.{grading_group}.{f['inv_adjust_grp_out']}", 0]},
                ]}},
            }},
        ]
        sum_by_pair(stk.cr.aggregate(query), 1)

        # scrap + cuarentin (stock_scrap): por product_code, sin sku
        product_codes = list({code for code in product_code_by_sku.values() if code})
        if product_codes:
            query = [
                {'$match': {
                    'deleted_at': {'$exists': False},
                    'form_id': stk.SCRAP_FORM_ID,
                    f"answers.{inv_obj_id}.{f['product_code']}": {'$in': product_codes},
                    f"answers.{inv_obj_id}.{f['warehouse']}": warehouse,
                    f"answers.{inv_obj_id}.{f['warehouse_location']}": location,
                    f"answers.{f['inv_scrap_status']}": 'done',
                }},
                {'$group': {
                    '_id': f"$answers.{inv_obj_id}.{f['product_code']}",
                    'scrap': {'$sum': f"$answers.{f['inv_scrap_qty']}"},
                    'cuarentin': {'$sum': f"$answers.{f['inv_cuarentin_qty']}"},
                }},
            ]
            scrap_by_code = {}
            for r in stk.cr.aggregate(query):
                code = self.unlist(r['_id'])
                scrap_by_code[code] = scrap_by_code.get(code, 0) + (r.get('scrap') or 0) + (r.get('cuarentin') or 0)

            for sku in skus:
                stock[sku] = self.round_qty(stock[sku] - scrap_by_code.get(product_code_by_sku.get(sku), 0))

        return stock

    def get_tipos_tarea_aplica_material(self):
        """
        Consulta el catalogo de Tipos de Tarea y regresa solo los que aplican material/ONT/modem
        """
        f = self.catalogo_tipos_tarea_fields
        records_tipos_tarea = self.lkf_api.search_catalog(self.CATALOG_ID_TIPOS_TAREA, jwt_settings_key='JWT_ADMIN')

        dict_tipos_tarea_material = {}
        for r in records_tipos_tarea:
            aplica_bajante_cobre = r.get(f['aplica_bajante_cobre'])
            aplica_bajante_fibra = r.get(f['aplica_bajante_fibra'])
            aplica_ont = r.get(f['aplica_ont'])
            aplica_modem = r.get(f['aplica_modem'])

            if not any([aplica_bajante_cobre, aplica_bajante_fibra, aplica_ont, aplica_modem]):
                continue

            dict_tipos_tarea_material[r.get(f['tipo_de_tarea'])] = {
                'aplica_bajante_cobre': aplica_bajante_cobre or 'No',
                'aplica_bajante_fibra': aplica_bajante_fibra or 'No',
                'aplica_ont': aplica_ont or 'No',
                'aplica_modem': aplica_modem or 'No',
            }
        return dict_tipos_tarea_material

    def get_kits(self):
        """
        Consulta la forma de Kits y arma un diccionario:
        { tecnologia: { tipo: { tipo_material: [productos...] } } }
        """
        f = self.kits_fields
        query = [
            {'$match': {
                'form_id': self.FORM_ID_KITS,
                'deleted_at': {'$exists': False},
            }},
            {'$project': {
                'tecnologia': f'$answers.{f["tecnologia"]}',
                'tipo': f'$answers.{f["tipo"]}',
                'tipo_material': {'$ifNull': [f'$answers.{f["tipo_material"]}', 'telmex/condumex']},
                'productos': {
                    '$map': {
                        'input': f'$answers.{f["grupo_productos"]}',
                        'as': 'producto',
                        'in': {
                            'clave_producto': f'$$producto.{self.sku_catalog_obj_id}.{self.f["field_product_code"]}',
                            'cantidad': f'$$producto.{f["cantidad"]}',
                            'unidad_medida': f'$$producto.{f["unidad_medida_obj"]}.{f["unidad_medida"]}',
                        },
                    },
                },
            }},
            {'$group': {
                '_id': {
                    'tecnologia': '$tecnologia',
                    'tipo': '$tipo',
                    'tipo_material': '$tipo_material',
                },
                'productos': {'$push': '$productos'},
            }},
            {'$project': {
                'tecnologia': '$_id.tecnologia',
                'tipo': '$_id.tipo',
                'productos': {'$reduce': {
                    'input': '$productos',
                    'initialValue': [],
                    'in': {'$concatArrays': ['$$value', '$$this']},
                }},
            }},
            {'$unwind': '$_id.tipo_material'},
        ]

        kits = {}
        for kit in self.cr.aggregate(query):
            kits.setdefault(kit['tecnologia'], {}) \
                .setdefault(kit['tipo'], {}) \
                .setdefault(kit['_id']['tipo_material'], []) \
                .extend(kit.get('productos', []))
        return kits

    def get_kit_products_os(self, form_id, tipo_tarea, tipos_tarea_para_material, kits_products, tipo_material='telmex/condumex'):
        """
        Productos que le corresponden a una Orden de Servicio segun su Tipo de
        Tarea y los Kits: el kit de su tecnologia si aplica bajante, mas el de
        ONT (fibra) / modem (cobre) si aplica.

        Args:
            form_id (int): forma de la OS (FORMS_ID_FTTH o FORMS_ID_COBRE).
            tipo_tarea (str): Tipo de Tarea de la OS.
            tipos_tarea_para_material (dict): get_tipos_tarea_aplica_material().
            kits_products (dict): get_kits().
            tipo_material (str): llave del kit por tipo de material.

        Returns:
            tuple: (list_productos, None) si aplica, o (None, motivo) si no aplica.
        """
        os_cobre = form_id in self.FORMS_ID_COBRE
        tipo_os = 'cobre' if os_cobre else 'fibra'

        info_tipo_tarea_aplica = tipos_tarea_para_material.get(tipo_tarea)
        if not info_tipo_tarea_aplica:
            return None, f"no aplica por Tipo de Tarea {tipo_tarea}"

        aplica_material = info_tipo_tarea_aplica.get(f"aplica_bajante_{tipo_os}") == 'Sí'
        aplica_ont_modem = info_tipo_tarea_aplica.get('aplica_modem' if os_cobre else 'aplica_ont') == 'Sí'
        if not (aplica_material or aplica_ont_modem):
            return None, "no aplica material"

        list_productos = []
        if aplica_material:
            list_productos = deepcopy(kits_products.get(tipo_os, {}).get('kit', {}).get(tipo_material, []))
        if aplica_ont_modem:
            product_ont_modem = deepcopy(kits_products.get(tipo_os, {}).get('ont_/_modem', {}).get(tipo_material, []))
            if product_ont_modem:
                list_productos.extend(product_ont_modem)

        return list_productos, None

    def apply_regla_metraje(self, cantidad_producto, unidad_medida, tipo_os, count_folios_metraje):
        """
        Regla de metraje: el material en metros (mts) no se surte en cada
        folio sino al juntar cant_minima_folios_para_metraje; los primeros
        valen 0 y al llegar al minimo se surten todos juntos. Despues cada
        folio vale su cantidad. Modifica count_folios_metraje ({tipo_os: int}).
        """

        # TODO : 20261109 solicitan que de momento no se considere la regla de metraje, sino que se surta cada folio aunque sea mts.
        # quitar la siguiente linea cuando se reanude la regla de metraje
        return cantidad_producto

        if unidad_medida != "mts":
            return cantidad_producto

        count_folios_metraje[tipo_os] += 1
        if count_folios_metraje[tipo_os] < self.cant_minima_folios_para_metraje:
            return 0
        if count_folios_metraje[tipo_os] == self.cant_minima_folios_para_metraje:
            return cantidad_producto * self.cant_minima_folios_para_metraje
        return cantidad_producto

    def get_source_and_destination_warehouse_names(self, wh_origen):
        """
        Determina el nombre del almacén origen y destino según el valor recibido en el formulario.
        """
        if not wh_origen or wh_origen == 'PCI Puebla':
            return "Puebla", "Camarones"
        if wh_origen == "Camarones":
            return "Camarones", "Puebla"
        return wh_origen, "Camarones"
    
    def get_copes_to_filter(self, wh_origen=None, es_salida=False):
        """
        Consulta el catálogo de COPES segun el Tipo de Corte (Semanal, Mensual o Todo)

        En Transferencias el almacén origen se busca en WH Origen del catálogo.
        En Salidas (es_salida=True) el filtro se invierte: el material sale del
        almacén, así que el almacén origen se busca en WH Destino del catálogo
        (ej. salida desde Camarones -> WH Origen = Puebla, WH Destino = Camarones).
        """
        FIELD_WH_ORIGEN = "6aa8238ae98ccc0950307a03"
        FIELD_WH_DESTINO = "6aa8238ae98ccc0950307a04"

        val_wh_origen, val_wh_destino = self.get_source_and_destination_warehouse_names(wh_origen)
        if es_salida:
            val_wh_origen, val_wh_destino = val_wh_destino, val_wh_origen

        answers_filter = {"$and":[
            {FIELD_WH_ORIGEN: val_wh_origen},
            {FIELD_WH_DESTINO: val_wh_destino},
        ]}

        records_catalog = self.lkf_api.search_catalog_answers(46944, answers_filter, jwt_settings_key='JWT_ADMIN')
        
        return { 
            rec_cat['5d641731ddd3adcc24778a9d'].lower().replace(' ', '_'): {
                'area_almacen': rec_cat.get('6923bec17d1ad7bfa869dc59'),
                'supervisor_responsable': rec_cat.get(self.f['field_supervisor']),
            } 
            for rec_cat in records_catalog 
            if rec_cat.get('5d641731ddd3adcc24778a9d') 
        }

    def round_qty(self, value):
        """
        Redondea a 2 decimales una cantidad calculada, para que las sumas no
        dejen residuos (1.9500000000000002 -> 1.95). Lo que no sea float
        (enteros, None, texto) se regresa igual.
        """
        return round(value, 2) if isinstance(value, float) else value

    def get_delivered_quantity(self, item):
        """
        Cantidad entregada de un item (receivedQuantity, o expectedQuantity si
        no hay). Se usa en el traspaso de stock y en el Vale de Materiales
        para que ambos registros cuadren.
        """
        return item.get('receivedQuantity') or item.get('expectedQuantity', 0)

    def _get_item_serials(self, item):
        """
        Junta los numeros de serie capturados para un item (cajas escaneadas +
        la unidad suelta, si aplica).

        Args:
            item (dict): un elemento de self.data['items'].

        Returns:
            list[dict]: lista de series (cada una con al menos 'value').
        """
        serials = []
        for box in item.get('boxScans') or []:
            serials.extend(box.get('serials') or [])

        loose_unit = item.get('looseUnitScan')
        if loose_unit:
            serials.extend(loose_unit.get('serials') or [])

        return serials

    def build_move_group_lines(self, items=None):
        """
        Arma las filas del grupo repetitivo `move_group` de STOCK_ONE_MANY_ONE
        a partir de los items (por defecto self.data['items']), separando las
        ONTs del resto del material. Las ONTs (sku con "Captura serie" = Si y
        con series capturadas) generan una linea por serie con cantidad 1,
        agrupadas por producto, porque stock_move_many_2_one procesa las ONTs
        con un registro por producto (ver detect_proceso_onts). El resto genera
        una linea por serie, o una sola linea con la cantidad recibida si es
        material a granel.

        Returns:
            dict: {'onts': {(product_code, sku): [filas]}, 'materiales': [filas]}
        """
        if items is None:
            items = self.data.get('items', [])

        onts_lines = {}
        move_group_lines = []
        for item in items:
            sku = item.get('sku')
            info_catalog_sku = self.find_material_catalog_sku(sku, field_as_select=[self.f['product_code']])
            if not info_catalog_sku:
                print(f"ADVERTENCIA: no se encontro el sku '{sku}' en el catalogo")
                continue

            product_info = {
                self.f['product_code']: self.unlist(info_catalog_sku.get(self.f['product_code'])),
                self.f['sku']: self.unlist(info_catalog_sku.get(self.f['field_sku'])),
                self.f['product_name']: [self.unlist(info_catalog_sku.get(self.f['product_name']))]
            }

            serials = self._get_item_serials(item)
            captura_serie = str(self.unlist(info_catalog_sku.get(self.f['capture_num_serie'])) or '').strip().lower() in ('si', 'sí')
            if serials and captura_serie:
                product_key = (product_info[self.f['product_code']], product_info[self.f['sku']])
                for serial in serials:
                    onts_lines.setdefault(product_key, []).append({
                        self.CATALOG_INVENTORY_OBJ_ID: {
                            **product_info,
                            self.f['lot_number']: serial.get('value'),
                        },
                        self.f['move_group_qty']: 1,
                    })
            elif serials:
                for serial in serials:
                    move_group_lines.append({
                        self.CATALOG_INVENTORY_OBJ_ID: {
                            **product_info,
                            self.f['lot_number']: serial.get('value'),
                        },
                        self.f['move_group_qty']: 1,
                    })
            else:
                product_info[self.f['lot_number']] = "LotePCI001"
                move_group_lines.append({
                    self.CATALOG_INVENTORY_OBJ_ID: product_info,
                    self.f['move_group_qty']: self.get_delivered_quantity(item),
                })

        return {'onts': onts_lines, 'materiales': move_group_lines}

    def post_stock_one_many_one_split(self, base_answers, device_properties):
        """
        Crea las salidas en STOCK_ONE_MANY_ONE separando ONTs y material: un
        registro por cada producto de ONTs (para que stock_move_many_2_one
        active proceso_onts) y uno con el resto del material. Se postean
        primero las ONTs; al primer error se detiene.

        Si un registro ya se creo y uno posterior falla, el stock del primero
        ya se movio y no se revierte: solo se reporta en la respuesta.

        Args:
            base_answers (dict): respuestas sin `move_group` (almacenes, fecha,
                status, comentario).
            device_properties (dict): ver post_stock_one_many_one.

        Returns:
            dict: {'status_code', 'onts': [respuestas], 'materiales': respuesta};
            status_code es 201 solo si todos los registros se crearon.
        """
        lines = self.build_move_group_lines()
        comment = base_answers.get(self.f['stock_move_comments'], '')
        response = {'status_code': 201, 'onts': [], 'materiales': None}

        for (product_code, sku), onts in lines['onts'].items():
            answers = deepcopy(base_answers)
            answers[self.f['stock_move_comments']] = f"{comment} (ONTs {sku})"
            answers[self.f['move_group']] = onts
            res = self.post_stock_one_many_one(answers, device_properties)
            response['onts'].append(res)
            if res.get('status_code') != 201:
                response['status_code'] = res.get('status_code') or 400
                return response

        if lines['materiales']:
            answers = deepcopy(base_answers)
            answers[self.f['move_group']] = lines['materiales']
            res = self.post_stock_one_many_one(answers, device_properties)
            response['materiales'] = res
            if res.get('status_code') != 201:
                response['status_code'] = res.get('status_code') or 400

        return response

    def post_stock_one_many_one(self, answers, device_properties):
        """
        Crea el registro de salida de almacen en STOCK_ONE_MANY_ONE
        (forma 'Salida Multiple Productos a una ubicacion').

        Args:
            answers (dict): respuestas {field_id: valor} a guardar.
            device_properties (dict): process/action/script/function del
                proceso que genera el traspaso.

        Returns:
            dict: respuesta de `lkf_api.post_forms_answers`.
        """
        metadata = self.lkf_api.get_metadata(self.STOCK_ONE_MANY_ONE, user_id=self.record_user_id)
        metadata.update({
            'properties': {
                "device_properties": {
                    "system": "Script",
                    "module": "stock_ont",
                    **device_properties,
                }
            },
            'answers': answers,
        })
        metadata['folio'] = f"TRASPASO-{str(int(random.random() * 1000))}"
        # siga_materiales es la cuenta duenia de la forma: postea con sus propias
        # credenciales. Cualquier otro usuario necesita la jwt de Admin.
        jwt_key = False if self.is_user_siga_materiales() else 'JWT_ADMIN'
        return self.lkf_api.post_forms_answers(metadata, jwt_settings_key=jwt_key)

    def get_record_firma_externa(self, folio, tipo_operacion):
        """
        Busca el registro de Firmas de Usuarios Externos (FORM_FIRMAS_EXTERNAS)
        ligado al folio del registro padre (Transferencia o Salida).

        Args:
            folio (str): folio del registro padre.
            tipo_operacion (str): 'transferencia' o 'salida'.

        Returns:
            dict | None: registro encontrado o None.
        """
        return self.cr.find_one(
            {
                'form_id': self.FORM_FIRMAS_EXTERNAS,
                'deleted_at': {'$exists': False},
                f"answers.{self.f['field_public_id_folio']}": folio,
                f"answers.{self.f['field_public_tipo_operacion']}": tipo_operacion,
            },
            {'_id': 1, 'folio': 1, 'answers': 1},
            sort=[('created_at', -1)],
        )

    def create_record_firma_externa(self, folio, tipo_operacion, script_name):
        """
        Crea el registro en la forma de Firmas de Usuarios Externos
        (form_id FORM_FIRMAS_EXTERNAS) ligado al folio de un registro de
        Transferencias o Salidas. Los campos de firma se dejan vacios porque
        se llenan despues con actualizar_firma_externa.py. Si ya existe un
        registro de firma para el mismo folio y tipo de operacion (pendiente
        o firmado), no se crea otro.

        Args:
            folio (str): folio del registro de Transferencia o Salida.
            tipo_operacion (str): 'transferencia' o 'salida'.
            script_name (str): script que genera el registro.

        Returns:
            dict | None: respuesta de `lkf_api.post_forms_answers`, o None si
            no se recibio el folio o la firma ya existia.
        """
        if self.get_record_firma_externa(folio, tipo_operacion):
            return None

        metadata = self.build_metadata_firma_externa(folio, tipo_operacion, script_name)
        if not metadata:
            return None
        return self.lkf_api.post_forms_answers(metadata, jwt_settings_key='APIKEY_JWT_KEY')

    def build_metadata_firma_externa(self, folio, tipo_operacion, script_name):
        """
        Arma la metadata del registro de Firmas de Usuarios Externos
        (form_id FORM_FIRMAS_EXTERNAS) sin crearlo, para poder crearlo uno a
        uno (create_record_firma_externa) o varios de golpe con
        `lkf_api.post_forms_answers_list`.

        Args:
            folio (str): folio del registro de Transferencia o Salida.
            tipo_operacion (str): 'transferencia' o 'salida'.
            script_name (str): script que genera el registro.

        Returns:
            dict | None: metadata lista para enviar, o None si no se recibio
            el folio.
        """
        if not folio:
            print(f"ADVERTENCIA: no se crea la firma externa de {tipo_operacion}, no se recibio el folio")
            return None

        metadata = self.lkf_api.get_metadata(self.FORM_FIRMAS_EXTERNAS, user_id=self.record_user_id)
        metadata.update({
            'properties': {
                "device_properties": {
                    "system": "Script",
                    "process": "Firmas Externas",
                    "action": f"Crear Firma Externa de {tipo_operacion}",
                    "from_folio": folio,
                    "script": script_name,
                    "module": "stock_ont",
                    "function": "create_record_firma_externa",
                }
            },
            'answers': {
                self.f['field_public_id_folio']: folio,
                self.f['field_public_tipo_operacion']: tipo_operacion,
                self.f['field_public_estatus']: 'pendiente',
            },
        })
        return metadata

    def get_damage_reports(self, damage_list):
        if not damage_list:
            return {}

        total_quantity, total_notes, total_evidences = 0, [], []
        for damage in damage_list:
            total_quantity += ( damage.get('quantity') or 0 )
            if damage.get('note'):
                total_notes.append(damage['note'])
            if damage.get('evidence'):
                total_evidences.extend(damage.get('evidence', []))

        damage_report = {
            '6a8f105cf579313536b1984d': self.round_qty(total_quantity),
            '6a8f10acae2709fa995fc6be': self.list_to_str(total_notes)
        }

        if total_evidences:
            damage_report['6a8f10acae2709fa995fc6bd'] = total_evidences

        # print(simplejson.dumps(damage_report, indent=4))
        # stop

        return damage_report

    def get_adjustment_data(self, adjustment):
        if not adjustment or not isinstance( adjustment, dict ):
            return {}

        return {
            self.f['adjust_prev_quantity']: adjustment.get('previousQuantity'),
            self.f['adjust_note']: adjustment.get('note', ''),
            self.f['adjust_at']: self.format_fecha_evento(adjustment.get('adjustedAt')),
            self.f['adjust_by']: adjustment.get('adjustedBy', ''),
            self.f['adjust_reason']: adjustment.get('reason', '').replace('_', ' ').title(),
        }

    def make_missing_report(self, sku_data, list_missing):
        data_product_missing = {
            self.f['field_missing_sku']: self.unlist( sku_data.get( self.f['field_sku'] ) ),
            self.f['field_missing_product_code']: self.unlist( sku_data.get( self.f['field_product_code'] ) ),
            self.f['field_missing_product_name']: self.unlist( sku_data.get( self.f['field_product_name'] ) ),
        }
        
        missing_products = []
        for missing in list_missing:
            missing_info = deepcopy( data_product_missing )
            missing_info.update({
                self.f['field_missing_quantity']: missing.get('quantity'),
                self.f['field_missing_note']: missing.get('note'),
                self.f['field_missing_evidence']: missing.get('evidence'),
                self.f['field_missing_at']: self.format_fecha_evento( missing.get('createdAt') ),
                self.f['field_missing_by']: missing.get('createdBy'),
            })
            missing_products.append(missing_info)

        return missing_products

    def format_bool_value(self, value):
        if value:
            return 'sí'
        return 'no'

    def make_series_data(self, box_id, sku_data, list_serials):
        if not list_serials:
            return []
        
        data_num_serie = {
            self.f['field_serie_sku']: self.unlist( sku_data.get( self.f['field_sku'] ) ),
            self.f['field_serie_product_id']: self.unlist( sku_data.get( self.f['field_product_code'] ) ),
            self.f['field_serie_product_name']: self.unlist( sku_data.get( self.f['field_product_name'] ) ),
        }

        if box_id:
            data_num_serie[ self.f['field_serie_box_id'] ] = box_id

        group_series = []
        for serial in list_serials:
            serial_info = deepcopy(data_num_serie)
            serial_info.update({
                self.f['field_serie_num_serie']: serial.get('value'),
                self.f['field_serie_reacondicionado']: self.format_bool_value(serial.get('reacondicionado')),
                self.f['field_serie_source']: serial.get('source'),
                self.f['field_serie_corrected_manually']: self.format_bool_value(serial.get('correctedManually')),
                # self.f['field_serie_evidence']: 
                # self.f['field_serie_position']: 
            })
            group_series.append(serial_info)

        return group_series

    def get_materials_scan(self, sku_data, list_boxes):
        if not list_boxes:
            return [], set(), []

        list_fields_box = []
        pallets = set()
        list_series_box = []
        sku_producto = self.unlist( sku_data.get(self.f['field_sku']) ) if sku_data else None
        for box in list_boxes:
            box_id = box.get('id')
            pallet_id = box.get('groupId')

            data_box = {}

            # Si no hay id de caja ni de tarima, se entiende que es una unidad suelta.
            # No trae un id propio, asi que se usa el sku del producto como box_id
            # sintetico: permite ligar sus series (field_serie_box_id) de vuelta a
            # esta caja/producto al consultar, igual que se hace con cajas normales.
            if not box_id and not pallet_id:
                data_box[ self.f['field_box_bool_loose_unit'] ] = 'sí'
                box_id = sku_producto

            data_box[self.f['field_box_id']] = box_id
            data_box[self.f['field_box_id_pallet']] = pallet_id
            # Se guarda el sku del producto en la propia caja (tenga o no series)
            # para poder reagruparla de vuelta a su item al consultar, sin depender
            # de que tenga algun serial asociado.
            data_box[self.f['field_box_sku']] = sku_producto
            data_box[self.f['field_box_evidence']] = box.get('labelPhotos', [])
            data_box[self.f['field_box_position']] = box.get('position')
            data_box[self.f['field_box_at']] = self.format_fecha_evento( box.get('scannedAt') )
            data_box[self.f['field_box_by']] = box.get('scannedBy')
            list_fields_box.append(data_box)
            
            if pallet_id:
                pallets.add(pallet_id)

            series = self.make_series_data( box_id, sku_data, box.get('serials') )
            list_series_box.extend(series)

        return list_fields_box, pallets, list_series_box

    def build_grp_materiales(self, materiales_data, is_transfer=False):
        """
        Arma el desglose de materiales recibidos, resolviendo cada SKU
        contra el catalogo de productos. Si un SKU no se encuentra,
        imprime una advertencia y deja el producto como None.

        Args:
            materiales_data (list[dict]): seccion `items` del payload, cada
            uno con `sku`, `expectedQuantity`, `receivedQuantity` y, si
            `is_transfer`, `distribution` ({'palletGroups': [{'id',
            'palletCount', 'boxesPerPallet', 'unitsPerBox'}], 'looseUnits'}).

        Returns:
            list[dict]: filas para el campo `grupo_desglose_empaque`. Si
            `is_transfer`, regresa ademas (grp_boxes, grp_pallets, grp_series,
            grp_missing), donde grp_pallets es {pallet_id: {palletCount,
            boxesPerPallet, unitsPerBox, sku}}; `sku` es el sku normalizado
            del catalogo del item al que pertenece la tarima, para poder
            reagruparla de vuelta a su item al consultar.
        """
        grp_materiales, grp_missing = [], []
        grp_boxes, grp_pallets, grp_series = [], {}, []
        for data_material in materiales_data:
            info_catalog_sku = self.find_material_catalog_sku( data_material.get('sku') )
            if not info_catalog_sku:
                print(f"ADVERTENCIA: no se encontro el sku '{data_material.get('sku')}' en el catalogo")
            info_material = {
                self.f['obj_products']: info_catalog_sku
            }
            info_material[ self.bitacora_transportista_fields['cantidad_desglose'] ] = data_material.get('expectedQuantity', 0)
            info_material[ self.bitacora_transportista_fields['cantidad_sugerida_desglose'] ] = self.round_qty(data_material.get('suggestedQuantity', 0))
            info_material[ self.bitacora_transportista_fields['cantidad_acumulada_desglose'] ] = data_material.get('receivedQuantity', 0)
            info_material.update( self.get_damage_reports( data_material.get('damageReports', []) ) )

            # Datos que aplican para el proceso de Transferencias
            if is_transfer:
                # Se integran los ajustes
                info_material.update( self.get_adjustment_data( data_material.get('adjustment') ) )
                # se obtienen los elementos faltantes en la recepcion
                missing_reports = self.make_missing_report( info_catalog_sku, data_material.get('missingReports', []) )
                grp_missing.extend(missing_reports)
                # se obtienen las Tarimas, Cajas y Núms. de Serie
                boxes, pallets, series = self.get_materials_scan( info_catalog_sku, data_material.get('boxScans') )
                # Puede ser que también haya Unidades sueltan, por tanto hay que integrarlas al grupo de series
                loose_units = data_material.get('looseUnitScan')
                if loose_units:
                    boxes_loose_units, _, loose_units_found = self.get_materials_scan( info_catalog_sku, [loose_units] )
                    series.extend(loose_units_found)
                    boxes.extend(boxes_loose_units)

                # Se acumulan (no se reasignan) para no perder cajas/series de items anteriores
                grp_boxes += boxes
                grp_series += series

                # sku normalizado del catalogo, igual al que se guarda en field_box_sku,
                # para poder reagrupar las tarimas de vuelta a su item al consultar.
                sku_producto = self.unlist( info_catalog_sku.get(self.f['field_sku']) ) if info_catalog_sku else None
                for pallet_id in pallets:
                    grp_pallets.setdefault(pallet_id, {'sku': sku_producto})

                # Distribucion planeada del item: unidades sueltas y tarimas
                # (palletCount/boxesPerPallet/unitsPerBox por cada groupId).
                distribution = data_material.get('distribution') or {}
                info_material[ self.bitacora_transportista_fields['cantidad_unidades_sueltas'] ] = distribution.get('looseUnits', 0)
                for pallet_group in distribution.get('palletGroups', []):
                    pallet_id = pallet_group.get('id')
                    if not pallet_id:
                        continue
                    grp_pallets[pallet_id] = {
                        'palletCount': pallet_group.get('palletCount'),
                        'boxesPerPallet': pallet_group.get('boxesPerPallet'),
                        'unitsPerBox': pallet_group.get('unitsPerBox'),
                        'sku': sku_producto,
                    }

            grp_materiales.append(info_material)

        if is_transfer:
            return grp_materiales, grp_boxes, grp_pallets, grp_series, grp_missing

        return grp_materiales

    def build_grp_tarimas(self, grp_pallets):
        """
        Arma el grupo repetitivo de Tarimas (field_grp_tarimas) a partir de
        los pallets acumulados en build_grp_materiales, con la informacion
        de distribucion (palletCount/boxesPerPallet/unitsPerBox) que venga
        en items[].distribution.palletGroups. Cada tarima guarda ademas el
        sku del item al que pertenece (field_sku_pallet_association), para
        poder reagruparla de vuelta a su item al consultar.

        Args:
            grp_pallets (dict): {pallet_id: {palletCount, boxesPerPallet,
            unitsPerBox, sku}}, tal como lo regresa build_grp_materiales.

        Returns:
            list[dict]: filas para el campo `field_grp_tarimas`.
        """
        return [{
            self.f['field_pallet_id']: pallet_id,
            self.f['field_pallet_count']: info.get('palletCount'),
            self.f['field_boxes_by_pallet']: info.get('boxesPerPallet'),
            self.f['field_units_by_box']: info.get('unitsPerBox'),
            self.f['field_sku_pallet_association']: info.get('sku'),
        } for pallet_id, info in grp_pallets.items()]

    def build_grp_bitacora(self, eventos):
        """
        Arma el grupo repetitivo de eventos de la bitacora (fecha, tipo
        y detalle de cada evento registrado durante el recibo).

        Args:
            eventos (list[dict]): seccion `events` del payload, cada uno
            con `at`, `type` y `detail`.

        Returns:
            list[dict]: filas para el campo `field_grp_bitacora`.
        """
        grp_bitacora = []
        for evento in eventos:
            grp_bitacora.append({
                self.f['field_fecha_evento']: self.format_fecha_evento( evento.get('at') ),
                self.f['field_tipo_evento']: evento.get('type', '').replace('_', ' ').title(),
                self.f['field_detalle_evento']: evento.get('detail')
            })
        return grp_bitacora