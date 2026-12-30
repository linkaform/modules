# -*- coding: utf-8 -*-
"""
Adaptado de infosync_scripts/PCI/crear_vales_de_materiales.py

Calcula el material estimado (por Conexion / Area / Tecnologia / Location) a
partir de las Ordenes de Servicio de un periodo y los Kits de productos
configurados, pero a diferencia del script original NO crea registros de
Vales de Materiales ni cierra las Ordenes de Servicio: solo consulta y adjunta
el resultado como Excel al registro actual.

NOTA: Los form_id y field_id de __init__ son los MISMOS que usa el script
original de PCI (crear_vales_de_materiales.py). Se respetaron tal cual a
peticion, pero pertenecen a las formas/catalogos de la cuenta de PCI: hay que
confirmar que sean los correctos para la forma/catalogos de Accesos que
disparen este script (marcados con TODO donde no hay una forma equivalente
clara en el original).
"""
import sys, re, time, itertools, pyexcel
from linkaform_api import settings
from datetime import datetime
from dateutil.relativedelta import relativedelta
from copy import deepcopy

from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

from account_settings import *

# from accesos_utils import Accesos
from stock_ont_utils import Stock

class Stock(Stock):

    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)

        # True si la petición se hizo desde el Front de SIGA
        self.front_request = not self.current_record
        self.data = self.data.get('data',{})

        self.process_outputs = self.data.get('tipo_reporte') == 'vale_por_contratista'

        # Salida por tecnico (ver split_folios_by_tecnico()): catalogo de Locations
        # (se consulta al primer uso) y tecnicos de las OS que no son Location del contratista.
        self._locations_by_warehouse = None
        self.tecnicos_sin_location = []
        # Solo para generar_salidas_por_contratista.py: no volver a calcular las
        # areas que ya van en una Salida pendiente del periodo (ver
        # get_salidas_pendientes()); las saltadas quedan en areas_omitidas.
        self.excluir_salidas_pendientes = False
        self.areas_omitidas = {}
        # Solo para generar_salidas_por_contratista.py: {(area, warehouse): [generacion]}
        # para sacar una Salida por Generacion de vales (ver split_folios_by_generacion()).
        # None = no se separa por generacion.
        self.indice_generaciones = None
        # Location por default de las Salidas (ver salida_de_materiales.py); como filtro equivale a no filtrar
        self.LOCATION_DEFAULT = 'Almacen Fibra'

        # form_id / catalog_id (iguales a crear_vales_de_materiales.py)
        self.CATALOG_ID_SKU = 133015 # Este ya está OK en Prod y Preprod.
        # Catalogo de COPES (mismo que get_copes_to_filter() en stock_ont_utils.py)
        self.CATALOG_ID_COPES = 46944
        self.FIELD_COPES_AREA = '5d641731ddd3adcc24778a9c'           # AREA (la que se guarda en la OS)
        self.FIELD_COPES_AREA_ALMACEN = '6923bec17d1ad7bfa869dc59'   # Areas Almacen (la que manda el Front)
        self.FORM_ID_EXP_TECNICOS = 63122

        self.map_form_name = {
            11044: "Orden de servicio METRO - FTTH",
            16343: "Orden de servicio SUR - FTTH",
            21954: "Orden de servicio NORTE - FTTH",
            21953: "Orden de servicio OCCIDENTE - FTTH",
            147977: "Orden de servicio TELNOR - FTTH",
            10540: "Orden de servicio METRO - COBRE",
            25927: "Orden de servicio SUR - COBRE",
            25928: "Orden de servicio NORTE - COBRE",
            25929: "Orden de servicio OCCIDENTE - COBRE",
            147978: "Orden de servicio TELNOR - COBRE",
        }

        # JWT_ADMIN, ADMIN_USER y ADMIN_APIKEY vienen de stock_ont_utils.Stock

        # field_id del catalogo de Contratistas/Conexiones
        self.catalogo_contratistas_fields = {
            'email': '5f344a0476c82e1bebc991d8',
            'nombre': '5f344a0476c82e1bebc991d7',
            'razon_social': '5f344a0476c82e1bebc991db',
            'id_user': '5f344a0476c82e1bebc991d6',
        }


        self.field_id_catalog_email = self.catalogo_contratistas_fields['email']
        self.field_id_catalog_nombre = self.catalogo_contratistas_fields['nombre']
        self.field_id_catalog_razon_social = self.catalogo_contratistas_fields['razon_social']
        self.field_id_catalog_id_user = self.catalogo_contratistas_fields['id_user']

        # field_id de Tipo de Tarea (por tecnologia) y Tipo de Material en la Orden de Servicio
        self.tipo_tarea_fields = {
            'ftth': 'f1054000a010000000000021',
            'cobre': 'f1054000a0100000000000a4',
        }
        self.field_id_tipo_material = '6346f10c24cc48504673c5d9'

        # field_id del catalogo de Productos/SKU
        self.catalogo_productos_fields = {
            'codigo': '61ef32bcdf0ec2ba73dec33d',
            'sku': '65dec64a3199f9a040829243',
            'nombre': '61ef32bcdf0ec2ba73dec33e',
            'tipo_de_material': '66b10b87a1d4483b5369f409',
            'unidad_medida': '65dec8423199f9a040829246',
            'relevancia': '6914a477499b225caf66fedc',
            'capture_num_serie': self.f['capture_num_serie'],
        }

        # NOMBRES_TECNICO_PROPIO / NOMBRES_SOCIO_COMERCIAL y classify_recipient_type()
        # viven en stock_ont_utils.Stock

        # field_id de las formas de Orden de Servicio (FORMS_ID_FTTH / FORMS_ID_COBRE)
        self.orden_servicio_fields = {
            'connection_email_1': 'f1054000a0100000000000d6',
            'connection_email_2': 'f1054000a010000000000007',
            'area': 'f1054000a0100000000000a2',
            'cope': 'f1054000a010000000000002',
        }
        # Dias antes de `desde` en que pudo crearse una OS del periodo. Los campos de
        # answers (fecha de liquidacion, COPE, tecnico) no tienen indice y son millones
        # de OS; con created_at se usa el indice form_id + created_at. Las OS se cargan
        # ya liquidadas o pocos dias antes (maximo visto: 14 dias en fibra, 34 en cobre).
        self.DIAS_MARGEN_CREACION_OS = 60
        # Campos de la OS cuyo id cambia segun la tecnologia de la forma
        self.orden_servicio_fields_by_tecnologia = {
            'fibra': {
                'expediente': 'f1054000a0100000000000d6',
                'fecha_liquidacion': 'f1054000a02000000000fa02',
                'tecnico': '5eb091915ae0d087df1163de', # Tecnico PIC: siempre viene lleno, f1054000a02000000000fa04 no
            },
            'cobre': {
                'expediente': 'f1054000a010000000000007',
                'fecha_liquidacion': '5a1eecfbb43fdd65914505a1',
                'tecnico': '59e1280bb43fdd7cd6fc9f63',
            },
        }

        # field_id donde se adjunta el Excel de resultado y de la forma que dispara este script
        # TODO: confirmar que esta forma sea la que se usara en Accesos para disparar la consulta
        self.field_id_file_estimacion = '6a02cc52f6e31b83d643468b'
        self.material_estimado_fields = {
            'desde': '6869fde18c41efc6988f6f32',
            'hasta': '6869fde18c41efc6988f6f33',
            'tecnologia': '6a06075ed4a7b1e477b59990',
            'estatus': '6869fe202a52ec91362e9d3e',
            'mensaje': '6869fe202a52ec91362e9d3f',
        }

        self.header_xls_fibra = [
            "Nombre de la forma", "Folio", "Conexión", "Tipo de Tarea", "Teléfono", "AREA", "COPE", "Distrito", 
            "Expediente Del Tecnico", "Técnico TAC", "Fecha de Carga Contratista", "Tipo de Material", "Alfanumérico TAC", 
            "Alfanumérico Contratista", "Alfanumérico Técnico", "Tipo de Instalación", "Metros Bajante", "Metraje Adicional", 
            "Fecha Liquidada", "Tecnico", "Estatus de Orden", "Tipo de Expediente", 
        ]

        self.header_xls_cobre = [
            "Nombre de la forma", "Folio", "Conexión", "Tipo de Tarea", "AREA", "COPE", "Distrito", "Telefono", "Tecnico", 
            "Expediente del Tecnico", "Técnico TAC", "Fecha de Carga Contratista", "Modem - Numero de Serie", 
            "Numero de Serie Contratista", "Numero de Serie Técnico", "Metros Bajante", "Fecha de Liquidacion", 
            "Estatus de Orden", "Tipo de Expediente", 
        ]

        self.header_material = [
            'Conexión', 'Area', 'Tecnología', 'Código de Producto', 'SKU', 'Nombre del producto',
            'Unidad de Medida', 'Cantidad estimada'
        ]

        # Conexión a Mongo de Admin
        from pci_get_connection_api import CollectionConnection
        colection_connection = CollectionConnection(
            1259, self.settings, username=self.ADMIN_USER, api_key=self.ADMIN_APIKEY
        )
        self.cr_admin = colection_connection.get_collections_connection()

    def validar_periodo(self, inicio: str, fin: str, formato: str = "%Y-%m-%d"):
        """
        Valida un periodo de fechas.

        Args:
            inicio (str): Fecha de inicio, formato 'YYYY-MM-DD'.
            fin (str): Fecha de fin, formato 'YYYY-MM-DD'.
            formato (str): Formato de las fechas de entrada.

        Returns:
            tuple[bool, str|None]: (es_valido, mensaje_error).
            Si es_valido es True, mensaje_error es None.

        Raises:
            ValueError: Si alguna fecha no cumple el formato esperado.
        """
        if self.front_request:
            # Si no dan fin, se usa hoy
            fecha_fin = datetime.strptime(fin, formato) if fin else datetime.now()
            # Si no dan inicio, se calcula un mes y medio antes de fin
            if inicio:
                fecha_inicio = datetime.strptime(inicio, formato)
            else:
                fecha_inicio = fecha_fin - relativedelta(months=1, days=15)
        else:
            if not inicio or not fin:
                return False, "Se requieren las fechas de Inicio y Fin."
            
            fecha_inicio = datetime.strptime(inicio, formato)
            fecha_fin = datetime.strptime(fin, formato)

        # 1 y 2: inicio no puede ser mayor a fin (equivalente a: fin no puede ser anterior a inicio)
        if fecha_inicio > fecha_fin:
            return False, "La fecha de inicio no puede ser posterior a la fecha de fin."

        # 3: el periodo no puede exceder un mes y medio (1 mes + 15 días)
        limite = fecha_inicio + relativedelta(months=1, days=15)
        if fecha_fin > limite:
            return False, "El periodo no puede exceder un mes y medio."

        return True, { 'inicio': fecha_inicio.strftime(formato), 'fin': fecha_fin.strftime(formato) }

    def clean_value(self, value):
        if isinstance(value, str):
            return ILLEGAL_CHARACTERS_RE.sub("", value)
        return value

    def fix_encoding(self, text):
        if not isinstance(text, str):
            return text

        if text.startswith("="):
            return ""

        try:
            return text.encode("latin1").decode("utf-8")
        except Exception:
            return text

    def make_excel_file(self, rows, content_sheets={}):
        date = datetime.now().strftime("%Y_%m_%d_%H_%M_%S_%f")
        file_path = f"/tmp/output_{date}.xlsx"
        if content_sheets:
            pyexcel.get_book(bookdict=content_sheets).save_as(file_path)
        else:
            pyexcel.save_as(array=rows, dest_file_name=file_path)
        return file_path

    def create_xls_file(self, form_id, file_field_id, header=[], rows_records=[], content_sheets={}, name_to_file=''):
        """
        Crea el registro de excel y lo sube a Linkaform en la forma y campo dado
        """
        if rows_records:
            rows_records = [header] + rows_records

        for row_record in rows_records:
            for c_idx, cell in enumerate(row_record):
                row_record[c_idx] = self.fix_encoding( self.clean_value(cell) )

        content_sheets = {
            sheet: [[self.fix_encoding( self.clean_value(cell) ) for cell in row] for row in rows]
            for sheet, rows in content_sheets.items()
        }

        archivo_file_name = self.make_excel_file(rows_records, content_sheets=content_sheets)
        csv_file = open(archivo_file_name, 'rb')
        csv_file_dir = {'File': csv_file}
        try:
            upload_url = self.lkf_api.post_upload_file(
                data={'form_id': form_id, 'field_id': file_field_id},
                up_file=csv_file_dir
            )
        except Exception:
            csv_file.close()
            return "No se pudo generar el archivo de resultado"

        csv_file.close()
        try:
            file_date = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")
            return {
                file_field_id: [{
                    'file_name': f"{name_to_file}.xlsx" if name_to_file else f'Material estimado {file_date}.xlsx',
                    'file_url': upload_url['data']['file'],
                }]
            }
        except KeyError:
            return 'No se pudo guardar el archivo, favor de reprocesar'

    def set_status(self, status, msg=''):
        if self.front_request:
            return {status: msg}

        f = self.material_estimado_fields
        self.current_record['answers'][f['estatus']] = status
        self.current_record['answers'][f['mensaje']] = msg
        return self.lkf_api.patch_record(self.current_record, self.record_id)

    def id_user_to_int(self, val):
        if isinstance(val, int):
            return val
        return int( val.strip() )

    def get_all_products(self):
        """
        Consulta el catalogo de Productos/SKU y regresa un diccionario con clave = codigo de producto
        """
        f = self.catalogo_productos_fields
        records_products = self.lkf_api.search_catalog(self.CATALOG_ID_SKU, jwt_settings_key='APIKEY_JWT_KEY')
        return {
            str(r[f['codigo']]): {
                'sku': r.get(f['sku']),
                'nombre': self.unlist(r.get(f['nombre'])),
                'tipo_de_material': r.get(f['tipo_de_material']),
                'unidad_medida': self.unlist(r.get(f['unidad_medida'])),
                'relevancia': r.get(f['relevancia']),
                'capture_num_serie': self.unlist(r.get(f['capture_num_serie'])),
            }
            for r in records_products
            if r.get(f['codigo'])
        }

    def get_supervisor_from_copes(self, copes_contratista, data_copes):
        """
        Regresa el primer supervisor_responsable encontrado en el catalogo de COPES para los copes del contratista
        """
        for cope in copes_contratista:
            supervisor = data_copes.get(cope, {}).get('supervisor_responsable')
            if supervisor:
                return supervisor
        return None

    def normalizar_tecnologias(self, tecnologia):
        """
        Tecnologias pedidas como set de {'fibra', 'cobre'}. Acepta un string
        (Front) o una lista (checkbox de la forma); "all", vacio o las dos
        juntas equivalen a todas. Los valores no reconocidos se regresan aparte.

        Returns:
            tuple[set[str], list[str]]: (tecnologias, valores no validos)
        """
        tecnologias, no_validos = set(), []
        for valor in self.as_list(tecnologia):
            valor = valor.strip().lower() if isinstance(valor, str) else valor
            if valor in ('', 'all'):
                return {'fibra', 'cobre'}, []
            if valor in ('fibra', 'cobre'):
                tecnologias.add(valor)
            else:
                no_validos.append(valor)
        return tecnologias or {'fibra', 'cobre'}, no_validos

    def get_tecnologia_filtro(self):
        """
        Filtro `tecnologia` del Front: "fibra", "cobre", "all" o vacio (= all).
        Solo se consultan las formas de Orden de Servicio de esa tecnologia
        (ver get_forms_by_tecnologia()).

        Returns:
            tuple[set[str], str|None]: (tecnologias, mensaje de error)
        """
        tecnologias, no_validos = self.normalizar_tecnologias(self.data.get('tecnologia'))
        if no_validos:
            lista = ', '.join(f'"{v}"' for v in no_validos)
            return tecnologias, f'Tecnología no válida: {lista}. Se acepta "fibra", "cobre" o "all"'
        return tecnologias, None

    def get_forms_by_tecnologia(self, tecnologia):
        """ Formas de Orden de Servicio de la(s) tecnologia(s) (ver normalizar_tecnologias()). """
        tecnologias, _ = self.normalizar_tecnologias(tecnologia)
        forms = []
        if 'fibra' in tecnologias:
            forms += self.FORMS_ID_FTTH
        if 'cobre' in tecnologias:
            forms += self.FORMS_ID_COBRE
        return forms

    def get_records_orden_de_servicio(self, desde, hasta, tecnologia, conexiones=None, copes=None, expedientes=None, areas=None, tecnicos=None):
        """
        Consulta los registros de Orden de Servicio dentro del periodo indicado y los agrupa por conexion.

        Se hace un query por tecnologia y se juntan los resultados: fecha de
        liquidacion, expediente y tecnico tienen otro id en fibra que en cobre, y
        en un solo query obligaban a usar $or. Una conexion con OS de ambas sale en
        dos grupos; get_conexiones_orden_servicio() los junta.
        """
        tecnologias, _ = self.normalizar_tecnologias(tecnologia)
        nombres_tecnicos = self.get_nombres_tecnicos_os(tecnicos)
        return itertools.chain.from_iterable(
            self.get_records_os_by_tecnologia(
                desde, hasta, tec, conexiones=conexiones, copes=copes, expedientes=expedientes,
                areas=areas, nombres_tecnicos=nombres_tecnicos
            )
            for tec in ('fibra', 'cobre') if tec in tecnologias
        )

    def get_nombres_tecnicos_os(self, tecnicos):
        """
        Nombres para filtrar el Tecnico de la OS con un $in exacto (sin regex, que
        no aprovecha bien los indices): el normalizado (MAYUSCULAS, sin espacios de
        mas) y, si es distinto, como esta escrito en el catalogo de Locations.
        """
        nombres = list(tecnicos or [])
        if nombres:
            for locations in self.get_locations_by_warehouse().values():
                nombres.extend(locations[t] for t in tecnicos if t in locations and locations[t] not in nombres)
        return nombres

    def get_records_os_by_tecnologia(self, desde, hasta, tecnologia, conexiones=None, copes=None, expedientes=None, areas=None, nombres_tecnicos=None):
        """ Query de get_records_orden_de_servicio() para una sola tecnologia ("fibra" o "cobre"). """
        print(f'... consultando OS de {tecnologia} desde {desde} hasta {hasta}')
        f = self.orden_servicio_fields
        f_tec = self.orden_servicio_fields_by_tecnologia[tecnologia]
        forms_os = self.get_forms_by_tecnologia(tecnologia)

        data_project = {
            'alfanumerico_contratista': '$answers.68e4619b219b1bd06a01a272',
            'alfanumerico_tac': {'$ifNull': ['$answers.f1054000a0200000000000a3', '$answers.f1054000a020000000000003']},
            'alfanumerico_tecnico': '$answers.68e5920a535224073205c2f3',
            'area': f'$answers.{f["area"]}',
            'connection_email': {
                '$ifNull': [
                    '$connection_email',
                    {'$ifNull': [f'$answers.{f["connection_email_1"]}', f'$answers.{f["connection_email_2"]}']}
                ]
            },
            'connection_id': '$connection_id', 
            'cope': f'$answers.{f["cope"]}',
            "distrito": {'$ifNull': ['$answers.f1054000a0100000000000d5', '$answers.f1054000a010000000000003']},
            'estatus_orden': '$answers.f1054000a030000000000002',
            'expediente': {'$ifNull': ['$answers.f1054000a0100000000000d6', '$answers.f1054000a010000000000007']},
            'fecha_carga_contratista': '$answers.5f0e23eaca2ca23aa12f21a9',
            'fecha_liquidacion': {'$ifNull': ['$answers.f1054000a02000000000fa02', '$answers.5a1eecfbb43fdd65914505a1']},
            'folio': '$folio', 
            'form_id': '$form_id', 
            'metros_bajante': {'$ifNull': ['$answers.f1054000a0200000000000d7', '$answers.f1054000a020000000000007']},
            'mts_adicionales': '$answers.f1054000a020000000000bd7',
            'record_id': '$_id',
            'tecnico': f'$answers.{f_tec["tecnico"]}',
            'tecnico_pic': '$answers.5eb091915ae0d087df1163de',
            'telefono': '$answers.f1054000a010000000000005',
            # 'tipo_de_material': {'$ifNull': [f'$answers.{self.field_id_tipo_material}', 'telmex/condumex']},
            'tipo_de_material': 'telmex/condumex',
            'tipo_de_tarea': {'$ifNull': [f'$answers.{self.tipo_tarea_fields["ftth"]}', f'$answers.{self.tipo_tarea_fields["cobre"]}']},
            'tipo_instalacion': '$answers.f1054000a020000000000004'
        }
        data_push = {i_proj: f"${i_proj}" for i_proj in data_project}

        match_query = {
            'form_id': {'$in': forms_os},
            'deleted_at': {'$exists': False},
            'created_at': {'$gte': datetime.strptime(str(desde)[:10], '%Y-%m-%d') - relativedelta(days=self.DIAS_MARGEN_CREACION_OS)},
            # 'answers.633d9f63eb936fb6ec9bf580': {'$nin': ['degradado']}, # 20260821 Gil solicita que si salgan los degradados
            # 'answers.6a0be77a2b38ce3a6333e3fc': {'$nin': ['sí']}, # ¿Vale de Materiales? # 20260821 Gil solicita que salgan estos datos
            f'answers.{f_tec["fecha_liquidacion"]}': {'$gte': f'{desde}', '$lte': f'{hasta} 23:59:59'},
        }

        # Para la intefaz de SIGA si deben estar activos los filtros de degradados y vale de materiales
        if self.front_request:
            match_query[f'answers.633d9f63eb936fb6ec9bf580'] = {'$nin': ['degradado']}
            match_query[f'answers.6a0be77a2b38ce3a6333e3fc'] = {'$nin': ['sí']}

        if expedientes is not None:
            # Filtro por contratista: la OS entra si su connection_id es del
            # contratista o, en su defecto (sin connection_id), si su expediente
            # es de uno de sus tecnicos. Asi nunca se traen OS de otra conexion.
            # El expediente se manda como int y str (en la OS puede venir como texto).
            exps = list(expedientes) + [str(e) for e in expedientes]
            match_query['$or'] = [
                {'connection_id': {'$in': conexiones or []}},
                {
                    'connection_id': None, # no existe o es null -> se asigna por expediente
                    f'answers.{f_tec["expediente"]}': {'$in': exps},
                },
            ]
        elif conexiones:
            match_query['connection_id'] = {'$in': conexiones}
        if copes:
            match_query[f'answers.{f["cope"]}'] = {'$in': copes}
        if areas:
            # En la OS el area se guarda en valor interno: "SAN LUIS POTOSI" -> "san_luis_potosi"
            match_query[f'answers.{f["area"]}'] = {'$in': [a.lower().replace(' ', '_') for a in areas]}
        if nombres_tecnicos:
            match_query[f'answers.{f_tec["tecnico"]}'] = {'$in': nombres_tecnicos}

        # print('+++ +++ +++ match_query =',match_query)
        # stop

        t_inicio = time.time()
        records = self.cr_admin.aggregate([
            {'$match': match_query},
            {'$project': data_project},
            {'$group': {
                '_id': {'connection_email': '$connection_email'},
                'folios': {'$push': data_push},
            }},
        ], allowDiskUse=True)
        print(f'[TIEMPO] query de OS {tecnologia}: {time.time() - t_inicio:.1f}s', flush=True)
        return records

    def get_contratista_by_expediente(self, expediente_os):
        """
        Consulta en la forma de Expedientes de Tecnicos y se devuelve un diccionario con el expediente y el id y email del contratista
        Args:
            expediente_os (int): Expediente de la OS
        Return:
            (None|str): Email del contratista
        """
        record_expediente = self.cr_admin.find_one({
            'form_id': self.FORM_ID_EXP_TECNICOS,
            'deleted_at': {'$exists': False},
            'answers.590a4761f851c20e60ac168c': 'activo',
            'answers.f1216500a010000000000001': int(expediente_os)
        },{
            'answers.5f344a0476c82e1bebc991d5.5f344a0476c82e1bebc991d8': 1, # Correo Electronico de la conexion
            f'answers.5f344a0476c82e1bebc991d5.{self.field_id_catalog_id_user}': 1, # ID de la conexion
            'folio': 1
        })
        if not record_expediente:
            return None, None
        
        correo_conexion = self.unlist( 
            record_expediente.get('answers', {}).get('5f344a0476c82e1bebc991d5', {}).get('5f344a0476c82e1bebc991d8') 
        )
        
        id_user_conexion = self.id_user_to_int( 
            self.unlist( 
                record_expediente.get('answers', {}).get('5f344a0476c82e1bebc991d5', {}).get(self.field_id_catalog_id_user) 
            ) 
        )
        
        return correo_conexion, id_user_conexion

    def es_expediente(self, valor):
        """
        Valida si el valor es un email, entero o contiene solo números
        Args:
            valor (str|int): Valor del expediente
        Return:
            bool: True si es entero o contiene solo números, False en cualquier otro caso
        """
        if isinstance(valor, int):
            return True
        if isinstance(valor, str):
            return valor.isdigit() and '@' not in valor
        return False

    def get_conexiones_orden_servicio(self, records_orden_servicio):
        """
        Agrupa las Ordenes de Servicio por Conexion / Area / Tecnologia / Location
        """
        grupo_conexiones, email_id_expediente = {}, {}
        folios_reclamados_y_expediente = {'reclamados': 0, 'por_expediente': 0}
        default_location = self.LOCATION_DEFAULT
        # Un expediente puede venir en fibra y en cobre: se busca una sola vez
        conexion_by_expediente = {}

        for orden_servicio in records_orden_servicio:
            email_o_expediente = orden_servicio.get('_id', {}).get('connection_email')

            # Si el registro no tiene conexión se debe obtener a quien le pertenece el registro con el expediente
            if self.es_expediente(email_o_expediente):
                expediente = int(email_o_expediente)
                if expediente not in conexion_by_expediente:
                    conexion_by_expediente[expediente] = self.get_contratista_by_expediente(expediente)
                email_connection, id_connection = conexion_by_expediente[expediente]
                # 20260821 Gil solicita que salgan los folios aunque su expediente no exista en Exp de Tecnicos
                # if not email_connection:
                #     print(f'[ERROR] No se pudo encontrar el email para el expediente = {email_o_expediente}')
                #     continue
                email_id_expediente[email_connection] = id_connection
            else:
                email_connection = email_o_expediente

            grupo_conexiones.setdefault(email_connection, {})

            for orden in orden_servicio.get('folios', []):
                tecnologia_os = 'fibra' if orden['form_id'] in self.FORMS_ID_FTTH else 'cobre'

                if orden.get('connection_id'):
                    email_id_expediente[email_connection] = orden['connection_id']
                    folios_reclamados_y_expediente['reclamados'] += 1
                else:
                    folios_reclamados_y_expediente['por_expediente'] += 1

                grupo_conexiones[email_connection] \
                    .setdefault(orden.get('area'), {}) \
                    .setdefault(tecnologia_os, {}) \
                    .setdefault(default_location, []) \
                    .append(orden)

        return grupo_conexiones, email_id_expediente, folios_reclamados_y_expediente

    def normalizar_area(self, area):
        """
        Regresa el area en el formato que se muestra (MAYUSCULAS, sin guiones bajos),
        para que 'metro_norte' y 'METRO NORTE' caigan en la misma llave al agrupar.
        """
        return (area or '').upper().replace('_', ' ').strip()

    def consolidar_by_area(self, rows_by_area):
        """
        Junta los rows por area de todos los batches (conexion/area/tecnologia/location)
        en uno solo por area, sumando produccion y sugerido.
        """
        consolidado = {}
        for row in rows_by_area:
            data_area = consolidado.setdefault(row['area'], {'area': row['area'], 'produccion': 0, 'sugerido': 0})
            data_area['produccion'] += row['produccion']
            data_area['sugerido'] += row['sugerido']

        for data_area in consolidado.values():
            data_area['sugerido'] = round(data_area['sugerido'], 2)
        return list(consolidado.values())

    def apply_sort_to_products(self, list_productos, productos):
        for data_product in list_productos:
            data_product['relevancia'] = productos.get(data_product['clave_producto'], {}).get('relevancia') or 0
        return sorted(list_productos, key=lambda x: x['relevancia'])

    


    def get_all_contratistas_catalog(self):
        """
        Consulta el catalogo de Contratistas 1.0 se obtienen todos los registros y se regresa un diccionario
        con la información de cada contratista en el catalogo
        Return:
            (dict): Diccionario con el email, nombre y razon social de los contratistas en el catalogo
        """
        records_contratistas = self.lkf_api.search_catalog(59273, jwt_settings_key='JWT_ADMIN')
        return {
            self.id_user_to_int( r[ self.field_id_catalog_id_user ] ): {
                'nombre': r.get(self.field_id_catalog_nombre),
                'razon_social': r.get(self.field_id_catalog_razon_social),
                'email': r[ self.field_id_catalog_email ]
            }
            for r in records_contratistas
            if r.get(self.field_id_catalog_id_user)
        }

    def as_list(self, valor):
        """ Valor del payload como lista: un string suelto -> [string], None/'' -> []. """
        if not valor:
            return []
        if isinstance(valor, (list, tuple, set)):
            return list(valor)
        return [valor]

    def get_filtro_payload(self, *keys):
        """
        Junta en una lista los valores del payload de todas las `keys` (cada
        una puede venir como lista o como un solo string), en orden.
        """
        valores = []
        for key in keys:
            valores.extend(self.as_list(self.data.get(key)))
        return valores

    def limpiar_contratistas(self, nombres):
        """ Nombres de contratista sin espacios en las orillas, sin vacios ni repetidos, en orden. """
        contratistas = []
        for nombre in nombres:
            nombre = nombre.strip() if isinstance(nombre, str) else None
            if nombre and nombre not in contratistas:
                contratistas.append(nombre)
        return contratistas

    def limpiar_tecnicos(self, nombres):
        """
        Tecnicos normalizados (normalizar_tecnico()), sin repetidos. "Almacen
        Fibra" se ignora: es la Location por default, equivale a no filtrar.
        """
        location_default = self.normalizar_tecnico(self.LOCATION_DEFAULT)
        tecnicos = []
        for nombre in nombres:
            nombre = self.normalizar_tecnico(nombre)
            if nombre and nombre != location_default and nombre not in tecnicos:
                tecnicos.append(nombre)
        return tecnicos

    def get_filtro_recipients(self):
        """
        Filtro de contratistas / tecnicos que manda el Front, en uno de dos formatos:

        - `recipients` (nuevo, mismos nombres que recipient de cada vale):
              [{"finalContratista": "Contratista X"},
               {"finalContratista": "Tecnicos PC Carso", "finalLocation": "JUAN PEREZ"}]
          Cada contratista lleva sus propios tecnicos. Sin finalLocation (o con
          "Almacen Fibra") se toman todas sus OS. finalLocation solo se acepta
          para contratistas de tecnicos propios (su Salida va por tecnico).
          Con "allAreas": true no se filtran sus OS por `areas` (los demas si).
        - Listas sueltas (formato anterior, por compatibilidad): `finalContratista`
          / `contratistas` / `contratista` y `finalLocation` / `tecnicos`. Los
          tecnicos aplican a todos los contratistas, como antes.

        Si viene `recipients` se ignoran las listas sueltas.

        Return:
            dict: {
                grupos: [{contratistas, tecnicos, todas_areas}] -> una consulta de OS por grupo,
                contratistas: list[str]             -> todos los contratistas pedidos,
                tecnicos: list[str]                 -> todos los tecnicos pedidos,
                tecnicos_por_contratista: dict|None -> None = los tecnicos aplican a todos,
                contratistas_todas_areas: list[str] -> completos con allAreas: sin filtro de area,
                tecnicos_todas_areas: dict          -> {contratista: [tecnicos con allAreas]},
                error: str|None,
            }
        """
        recipients = self.data.get('recipients')
        if recipients:
            return self.build_filtro_por_recipients(self.as_list(recipients))

        contratistas = self.limpiar_contratistas(self.get_filtro_payload('finalContratista', 'contratistas', 'contratista'))
        tecnicos = self.limpiar_tecnicos(self.get_filtro_payload('finalLocation', 'tecnicos'))
        return {
            'grupos': [{'contratistas': contratistas, 'tecnicos': tecnicos, 'todas_areas': False}],
            'contratistas': contratistas,
            'tecnicos': tecnicos,
            'tecnicos_por_contratista': None,
            'contratistas_todas_areas': [],
            'tecnicos_todas_areas': {},
            'error': None,
        }

    def es_all_areas(self, recipient):
        """ allAreas del recipient: solo true (o "true"); cualquier otro valor = false. """
        valor = recipient.get('allAreas')
        return valor is True or (isinstance(valor, str) and valor.strip().lower() == 'true')

    def build_filtro_por_recipients(self, recipients):
        """
        Arma el filtro de get_filtro_recipients() a partir de `recipients`.
        Se separan en grupos, una consulta de OS cada uno:
            - con tecnico: contratistas con finalLocation, filtrados por sus tecnicos.
            - completos: contratistas sin finalLocation (o "Almacen Fibra"), todas sus OS.
        y cada uno de esos, segun `allAreas`:
            - con areas: solo las OS de las `areas` del payload (si vienen).
            - todas las areas (allAreas: true): sin filtro de area.
        allAreas aplica a lo que pide su recipient: sin finalLocation, al
        contratista; con finalLocation, solo a esos tecnicos (los demas tecnicos
        del mismo contratista siguen con `areas`). Un tecnico no puede estar en
        dos consultas (sus OS se sumarian dos veces): si viene con y sin
        allAreas, gana allAreas. Por lo mismo, un contratista que viene con y
        sin finalLocation se queda solo en completos (todas sus OS ya incluyen
        las de sus tecnicos), con allAreas si alguno de sus recipients lo trae.
        """
        completos, todas_areas, errores = [], [], []
        tecnicos_por_contratista, tecnicos_todas_areas = {}, {}
        for recipient in recipients:
            if not isinstance(recipient, dict):
                errores.append(f'Elemento de recipients no válido: {recipient}')
                continue

            nombres = self.limpiar_contratistas(self.as_list(recipient.get('finalContratista')))
            if not nombres:
                errores.append('Cada elemento de recipients debe traer finalContratista')
                continue

            all_areas = self.es_all_areas(recipient)
            tecnicos = self.limpiar_tecnicos(self.as_list(recipient.get('finalLocation')))
            for nombre in nombres:
                if all_areas and nombre not in todas_areas:
                    todas_areas.append(nombre)
                if not tecnicos:
                    if nombre not in completos:
                        completos.append(nombre)
                elif self.classify_recipient_type(nombre) != 'tecnico_propio':
                    errores.append(
                        f'"{nombre}" no es de técnicos propios: su Salida va a "{self.LOCATION_DEFAULT}", '
                        f'no se puede filtrar por finalLocation'
                    )
                else:
                    lista = tecnicos_por_contratista.setdefault(nombre, [])
                    lista.extend(t for t in tecnicos if t not in lista)
                    if all_areas:
                        lista_todas = tecnicos_todas_areas.setdefault(nombre, [])
                        lista_todas.extend(t for t in tecnicos if t not in lista_todas)

        for nombre in completos:
            tecnicos_por_contratista.pop(nombre, None)
            tecnicos_todas_areas.pop(nombre, None)

        con_tecnico = list(tecnicos_por_contratista)
        todos_tecnicos = []
        for tecnicos in tecnicos_por_contratista.values():
            todos_tecnicos.extend(t for t in tecnicos if t not in todos_tecnicos)

        grupos = []
        for es_todas_areas in (False, True):
            con_tecnico_grupo, tecnicos_grupo = [], []
            for nombre in con_tecnico:
                todas = tecnicos_todas_areas.get(nombre, [])
                tecnicos = [t for t in tecnicos_por_contratista[nombre] if (t in todas) == es_todas_areas]
                if tecnicos:
                    con_tecnico_grupo.append(nombre)
                    tecnicos_grupo.extend(t for t in tecnicos if t not in tecnicos_grupo)
            if con_tecnico_grupo:
                grupos.append({'contratistas': con_tecnico_grupo, 'tecnicos': tecnicos_grupo, 'todas_areas': es_todas_areas})
            completos_grupo = [n for n in completos if (n in todas_areas) == es_todas_areas]
            if completos_grupo:
                grupos.append({'contratistas': completos_grupo, 'tecnicos': [], 'todas_areas': es_todas_areas})

        return {
            'grupos': grupos,
            'contratistas': con_tecnico + completos,
            'tecnicos': todos_tecnicos,
            'tecnicos_por_contratista': tecnicos_por_contratista,
            # allAreas: contratistas completos y, de los de tecnico, solo esos tecnicos
            'contratistas_todas_areas': [n for n in completos if n in todas_areas],
            'tecnicos_todas_areas': tecnicos_todas_areas,
            'error': '; '.join(errores) if errores else None,
        }

    def es_todas_areas(self, filtro, nombre_contratista, location=None):
        """
        True si las OS del contratista (o, en la salida por tecnico, las de esa
        Location) no se filtran por area: allAreas en su recipient.
        """
        if nombre_contratista in filtro.get('contratistas_todas_areas', []):
            return True
        if location:
            return self.normalizar_tecnico(location) in filtro.get('tecnicos_todas_areas', {}).get(nombre_contratista, [])
        return False

    def tiene_todas_areas(self, filtro, nombre_contratista):
        """ True si alguna parte del contratista (el o alguno de sus tecnicos) viene con allAreas. """
        return (nombre_contratista in filtro.get('contratistas_todas_areas', [])
                or bool(filtro.get('tecnicos_todas_areas', {}).get(nombre_contratista)))

    def get_contratistas_todas_areas_txt(self, filtro):
        """ Para describir_filtro(): completos con allAreas y los de tecnico con todos sus tecnicos en allAreas. """
        nombres = list(filtro.get('contratistas_todas_areas', []))
        for nombre, todas in filtro.get('tecnicos_todas_areas', {}).items():
            if set(filtro['tecnicos_por_contratista'].get(nombre, [])) <= set(todas) and nombre not in nombres:
                nombres.append(nombre)
        return nombres

    def get_tecnicos_de_contratista(self, filtro, nombre_contratista):
        """
        Tecnicos a filtrar en las OS de un contratista (ver split_folios_by_tecnico()).
        Con `recipients` son solo los suyos (vacia = todos); con el formato
        anterior, los mismos para todos los contratistas.
        """
        if filtro['tecnicos_por_contratista'] is None:
            return filtro['tecnicos']
        return filtro['tecnicos_por_contratista'].get(nombre_contratista, [])

    def get_contratistas_filtro(self):
        """
        Todos los contratistas pedidos por el Front (ver get_filtro_recipients()).

        Return:
            list[str]: nombres a filtrar; vacia = sin filtro (todos).
        """
        return self.get_filtro_recipients()['contratistas']

    def get_areas_filtro(self):
        """
        Areas Almacen que manda el Front (`areas`, lista o un solo string), cada
        una normalizada con normalizar_area() ("san_luis_potosi" -> "SAN LUIS POTOSI").
        No se filtran directo en las OS: se traducen a las AREA de la OS con
        get_areas_os_by_areas_almacen().

        Return:
            list[str]: areas normalizadas; vacia = sin filtro (todas).
        """
        areas = []
        for area in self.as_list(self.data.get('areas')):
            area = self.normalizar_area(area) if isinstance(area, str) else ''
            if area and area not in areas:
                areas.append(area)
        return areas

    def get_areas_os_by_areas_almacen(self, areas_almacen):
        """
        Traduce las Areas Almacen del Front a las AREA de las Ordenes de
        Servicio usando el catalogo de COPES: se toman los COPES cuyo campo
        Areas Almacen es alguna de `areas_almacen` y se junta su campo AREA,
        que es el que se filtra en la OS.

        Se compara en Python con normalizar_area() (y no en el query del
        catalogo) para no depender de como se guarda cada campo: valor interno
        "san_luis_potosi", texto "San Luis Potosi" o lista.

        Args:
            areas_almacen (list[str]): areas normalizadas (get_areas_filtro()).
        Returns:
            tuple[list[str], list[str]]: (AREA normalizadas para la OS,
            Areas Almacen sin ningun COPE en el catalogo)
        """
        if not areas_almacen:
            return [], []

        records_copes = self.lkf_api.search_catalog(self.CATALOG_ID_COPES, jwt_settings_key='JWT_ADMIN')

        areas_os, encontradas = [], set()
        for record in records_copes:
            areas_record = {
                self.normalizar_area(a) for a in self.as_list(record.get(self.FIELD_COPES_AREA_ALMACEN))
                if isinstance(a, str)
            }
            coinciden = areas_record & set(areas_almacen)
            area_os = self.unlist(record.get(self.FIELD_COPES_AREA))
            area_os = self.normalizar_area(area_os) if isinstance(area_os, str) else ''
            if not coinciden or not area_os:
                continue
            encontradas |= coinciden
            if area_os not in areas_os:
                areas_os.append(area_os)

        no_encontradas = [a for a in areas_almacen if a not in encontradas]
        print(f'... areas almacen {areas_almacen} -> areas OS {areas_os}')
        return areas_os, no_encontradas

    def get_tecnicos_filtro(self):
        """
        Todos los tecnicos pedidos por el Front (ver get_filtro_recipients()),
        normalizados. Aunque en el payload se llamen `finalLocation`, se comparan
        contra el Tecnico de la OS, no contra cualquier Location del catalogo.

        Return:
            list[str]: nombres normalizados; vacia = sin filtro (todos).
        """
        return self.get_filtro_recipients()['tecnicos']

    def normalizar_tecnico(self, nombre):
        """ Nombre de tecnico para comparar: MAYUSCULAS y sin espacios de mas. """
        return ' '.join(nombre.split()).upper() if isinstance(nombre, str) else ''

    def get_locations_by_warehouse(self):
        """
        Locations del catalogo Warehouse Location Destination por Warehouse:
        {warehouse: {LOCATION_NORMALIZADA: location_como_esta_en_el_catalogo}}.
        Se consulta una sola vez por ejecucion.
        """
        if self._locations_by_warehouse is None:
            self._locations_by_warehouse = {}
            for record in self.lkf_api.search_catalog(self.CATALOG_ID_WH_LOCATIONS_DEST):
                warehouse = self.unlist(record.get(self.f['field_wh_name_almacen_destino']))
                location = self.unlist(record.get(self.f['field_location_almacen_destino']))
                if warehouse and location:
                    self._locations_by_warehouse.setdefault(warehouse, {})[self.normalizar_tecnico(location)] = location
        return self._locations_by_warehouse

    def area_interna(self, area):
        """ Area en valor interno de checkbox/select: "SAN LUIS POTOSI" -> "san_luis_potosi". """
        return self.normalizar_area(area).lower().replace(' ', '_') if isinstance(area, str) else ''

    def get_area_almacen_os(self, orden, data_copes):
        """
        Area Almacen (valor interno) de una OS, segun su COPE en el catalogo de
        COPES. Se toma por COPE y no por el AREA de la OS porque una misma AREA
        puede tener COPES de varias Areas Almacen (ej. TLAXCALA: TLAXCALA y TEHUACAN).
        """
        return self.area_interna(self.unlist((data_copes.get(orden.get('cope')) or {}).get('area_almacen')))

    def get_copes_by_areas_almacen(self, data_copes, areas_almacen):
        """
        COPES de `data_copes` que son de alguna de las Areas Almacen pedidas
        (get_areas_filtro()), para no mandar todos los del almacen al query de OS.
        """
        return [
            cope for cope, data in data_copes.items()
            if any(self.normalizar_area(a) in areas_almacen for a in self.as_list(data.get('area_almacen')) if isinstance(a, str))
        ]

    def get_areas_almacen(self, copes, data_copes):
        """ Areas Almacen (valor interno, sin repetidos) de una lista de COPES. """
        areas = []
        for cope in copes or []:
            area = self.area_interna(self.unlist((data_copes.get(cope) or {}).get('area_almacen')))
            if area and area not in areas:
                areas.append(area)
        return areas

    def get_salidas_pendientes(self, periodo, contratistas=None):
        """
        Salidas de Material (FORM_ID_SALIDAS) no entregadas del periodo, en una
        sola consulta, para no volver a generar las areas que ya llevan (ver
        filtrar_os_salida()). Con `contratistas`, solo las de esos. El
        contratista se guarda en dos catalogos (ver build_answers_recipient()
        en salida_de_materiales.py), por eso se leen los dos.

        Returns:
            list[dict]: [{folio, contratistas: set, location, tecnologias: set|None,
            areas: set|None}]. tecnologias / areas en None = la Salida no tiene
            el campo (anterior a el) y cuenta para todas.
        """
        obj_wh_dest = self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID
        field_wh_dest = self.stk.WH.f['warehouse_dest']
        field_location_dest = self.stk.WH.f['warehouse_location_dest']
        obj_contratista = self.f['obj_catalog_contratistas']
        field_contratista = self.f['field_nombre_contratista']

        query_answers = {
            f"answers.{self.f['field_status_transferencia']}": {"$ne": "entregado"},
            f"answers.{self.f['field_vale_periodo']}": periodo,
        }
        if contratistas:
            query_answers['$or'] = [
                {f"answers.{obj_contratista}.{field_contratista}": {'$in': contratistas}},
                {f"answers.{obj_wh_dest}.{field_wh_dest}": {'$in': contratistas}},
            ]

        records = self.cr.find({
            'form_id': self.FORM_ID_SALIDAS,
            'deleted_at': {'$exists': False},
            **query_answers,
        }, {
            'folio': 1,
            f'answers.{obj_contratista}': 1,
            f'answers.{obj_wh_dest}': 1,
            f"answers.{self.f['field_vale_tecnologia']}": 1,
            f"answers.{self.f['field_vale_auto_area']}": 1,
        })

        pendientes = []
        for record in records:
            answers = record.get('answers', {})
            data_contratista = answers.get(obj_contratista) or {}
            data_wh_dest = answers.get(obj_wh_dest) or {}
            nombres = {
                self.unlist(data_contratista.get(field_contratista)),
                self.unlist(data_wh_dest.get(field_wh_dest)),
            } - {None, ''}

            tecnologias = answers.get(self.f['field_vale_tecnologia']) or ''
            if isinstance(tecnologias, str):
                tecnologias = re.split(r'[,\s]+', tecnologias)
            tecnologias = {t.strip().upper() for t in tecnologias if isinstance(t, str) and t.strip()}

            areas = {self.area_interna(a) for a in self.as_list(answers.get(self.f['field_vale_auto_area']))} - {''}

            pendientes.append({
                'folio': record.get('folio'),
                'contratistas': nombres,
                'location': self.unlist(data_wh_dest.get(field_location_dest)),
                'tecnologias': tecnologias or None,
                'areas': areas or None,
            })
        print(f'... salidas pendientes del periodo {periodo}: {[p["folio"] for p in pendientes]}')
        return pendientes

    def get_salida_pendiente_os(self, salidas_pendientes, nombre_contratista, location, tecnologia, area_almacen):
        """
        Salida pendiente que ya cubre una OS: del mismo contratista y, en la
        salida por tecnico (location), de la misma Location; que comparta la
        tecnologia y el Area Almacen de la OS. Las Salidas sin tecnologia o sin
        Area(s) (anteriores a esos campos) cubren todas.

        Returns:
            dict | None: elemento de get_salidas_pendientes().
        """
        for pendiente in salidas_pendientes:
            if nombre_contratista not in pendiente['contratistas']:
                continue
            if location and self.normalizar_tecnico(pendiente['location']) != self.normalizar_tecnico(location):
                continue
            if pendiente['tecnologias'] is not None and (tecnologia or '').upper() not in pendiente['tecnologias']:
                continue
            if pendiente['areas'] is not None and area_almacen not in pendiente['areas']:
                continue
            return pendiente
        return None

    def filtrar_os_salida(self, folios_os, nombre_contratista, location, tecnologia, data_copes, areas_filtro, salidas_pendientes):
        """
        OS de un lote (contratista / area / tecnologia / location) que si van en
        la Salida (tipo_reporte 'vale_por_contratista'):
            - con `areas_filtro` (Areas Almacen del payload; vacia para los de
              allAreas), solo las OS cuyo COPE es de esas Areas Almacen;
            - sin las que ya cubre una Salida pendiente del periodo; esas se
              acumulan en self.areas_omitidas por contratista / location /
              folio, con sus Areas Almacen.
        """
        areas_filtro = {self.area_interna(a) for a in areas_filtro or []}
        folios_salida = []
        for orden in folios_os:
            area_almacen = self.get_area_almacen_os(orden, data_copes)
            if areas_filtro and area_almacen not in areas_filtro:
                continue
            pendiente = self.get_salida_pendiente_os(salidas_pendientes, nombre_contratista, location, tecnologia, area_almacen)
            if pendiente:
                areas = self.areas_omitidas.setdefault((nombre_contratista, location, pendiente['folio']), [])
                if area_almacen and area_almacen not in areas:
                    areas.append(area_almacen)
                continue
            folios_salida.append(orden)
        return folios_salida

    def get_generaciones_area(self, area, warehouse):
        """
        Generacion(es) de vales de un Area Almacen para un warehouse
        (contratista), segun self.indice_generaciones. Si el area no esta se
        usa el registro con area "all" de ese warehouse.
        """
        indice = self.indice_generaciones or {}
        return indice.get((area, warehouse)) or indice.get(('all', warehouse)) or []

    def split_folios_by_generacion(self, folios_os, nombre_contratista, data_copes):
        """
        Reparte las OS de un lote por la Generacion de vales de su Area Almacen:
        el campo de la Salida es un selector, solo admite una. Las OS de areas
        sin generacion quedan juntas en la llave (), para que
        generar_salidas_por_contratista.py las reporte sin afectar a las demas.

        Returns:
            dict: {(generacion, ...): [OS, ...]}, o {None: folios_os} si no se
            pidio separar por generacion.
        """
        if self.indice_generaciones is None:
            return {None: folios_os}
        folios_by_generacion = {}
        for orden in folios_os:
            area = self.get_area_almacen_os(orden, data_copes)
            generaciones = tuple(sorted(self.get_generaciones_area(area, nombre_contratista)))
            folios_by_generacion.setdefault(generaciones, []).append(orden)
        return folios_by_generacion

    def split_folios_by_tecnico(self, folios_os, nombre_contratista, tecnicos_filtro):
        """
        Reparte las OS de una conexion de tecnicos propios por su Tecnico, que es
        la Location del contratista en el catalogo Warehouse Location Destination.
        Las OS cuyo tecnico no es Location del contratista se descartan y se
        acumulan en self.tecnicos_sin_location.

        Returns:
            dict: {location: [OS, ...]}
        """
        locations = self.get_locations_by_warehouse().get(nombre_contratista, {})
        folios_by_location, sin_location = {}, {}
        for orden in folios_os:
            tecnico = self.normalizar_tecnico(orden.get('tecnico'))
            # Red de seguridad: solo los tecnicos solicitados (el query ya viene filtrado)
            if tecnicos_filtro and tecnico not in tecnicos_filtro:
                continue
            location = locations.get(tecnico)
            if location:
                folios_by_location.setdefault(location, []).append(orden)
            else:
                sin_location[tecnico] = sin_location.get(tecnico, 0) + 1

        for tecnico, ordenes_count in sin_location.items():
            reporte = next((r for r in self.tecnicos_sin_location
                            if r['contratista'] == nombre_contratista and r['tecnico'] == tecnico), None)
            if reporte:
                reporte['ordenesCount'] += ordenes_count
            else:
                self.tecnicos_sin_location.append({
                    'contratista': nombre_contratista, 'tecnico': tecnico, 'ordenesCount': ordenes_count
                })
        return folios_by_location

    def describir_filtro(self, contratistas, areas, tecnicos=None, contratistas_todas_areas=None):
        """
        'los contratistas "A", "B" en las áreas "TLAXCALA" de los técnicos "X"', para los mensajes de error.
        Los de allAreas van aparte: '... y el contratista "C" en todas las áreas'.
        """
        todas_areas = [c for c in contratistas or [] if c in (contratistas_todas_areas or [])]
        contratistas = [c for c in contratistas or [] if c not in todas_areas]

        partes = []
        if contratistas:
            partes.append(self.format_nombres_contratistas(contratistas))
        if areas and (contratistas or not todas_areas):
            lista = ', '.join(f'"{a}"' for a in areas)
            partes.append(f'el área {lista}' if len(areas) == 1 else f'las áreas {lista}')
        texto = ' en '.join(partes)
        if todas_areas:
            txt_todas = f'{self.format_nombres_contratistas(todas_areas)} en todas las áreas'
            texto = f'{texto} y {txt_todas}' if texto else txt_todas
        if tecnicos:
            lista = ', '.join(f'"{t}"' for t in tecnicos)
            txt_tecnicos = f'el técnico {lista}' if len(tecnicos) == 1 else f'los técnicos {lista}'
            # 'de el' -> 'del'
            texto = f'{texto} de {txt_tecnicos}'.replace(' de el ', ' del ') if texto else txt_tecnicos
        return texto

    def format_nombres_contratistas(self, nombres):
        """ 'el contratista "A"' o 'los contratistas "A", "B"', para los mensajes de error. """
        lista = ', '.join(f'"{n}"' for n in nombres)
        return f'el contratista {lista}' if len(nombres) == 1 else f'los contratistas {lista}'

    def get_filtro_contratista(self, nombres_contratistas, dict_contratistas):
        """
        Obtiene los id_user de los contratistas (por nombre, en el catalogo de
        Contratistas 1.0) y los Numeros de Expediente de sus tecnicos activos
        en la forma de Expedientes de Tecnicos, para filtrar el query de
        Ordenes de Servicio (ver get_records_orden_de_servicio()).
        Args:
            nombres_contratistas (list[str]): Nombres de los contratistas
            dict_contratistas (dict): Resultado de get_all_contratistas_catalog()
        Return:
            tuple[list[int], list[int], list[str]]: (ids de usuario, expedientes,
            nombres que no existen en el catalogo).
        """
        nombres_catalogo = {data.get('nombre') for data in dict_contratistas.values()}
        no_encontrados = [n for n in nombres_contratistas if n not in nombres_catalogo]

        ids = [id_user for id_user, data in dict_contratistas.items() if data.get('nombre') in nombres_contratistas]
        if not ids:
            return [], [], no_encontrados

        records_expedientes = self.cr_admin.find({
            'form_id': self.FORM_ID_EXP_TECNICOS,
            'deleted_at': {'$exists': False},
            'answers.590a4761f851c20e60ac168c': 'activo',
            f'answers.5f344a0476c82e1bebc991d5.{self.field_id_catalog_id_user}': {'$in': ids + [str(i) for i in ids]},
        }, {
            'answers.f1216500a010000000000001': 1, # Numero de Expediente
        })

        expedientes = []
        for record in records_expedientes:
            expediente = record.get('answers', {}).get('f1216500a010000000000001')
            if expediente not in (None, '') and expediente not in expedientes:
                expedientes.append(expediente)

        print(f'... contratistas {nombres_contratistas}: ids = {ids} expedientes = {len(expedientes)}')
        return ids, expedientes, no_encontrados
    
    def get_row_for_xls(self, folio_os, data_os, name_conexion, tipo_de_tarea, version=1):
        if version == 1:
            return [
                self.map_form_name.get( data_os.get('form_id'), '' ),
                folio_os, # Folio
                name_conexion, # Conexión
                tipo_de_tarea, # Tipo de Tarea
                data_os.get('telefono', ''), # Teléfono
                data_os.get('area', '').upper().replace('_', ' '), # AREA
                data_os.get('cope', '').upper().replace('_', ' '), # COPE
                data_os.get('distrito', ''),
                data_os.get('expediente', ''), # Expediente Del Tecnico
                data_os.get('tecnico_pic', ''), # Técnico PIC
                data_os.get('fecha_carga_contratista', ''), # Fecha de Carga Contratista
                data_os.get('tipo_de_material', ''), # Tipo de Material
                data_os.get('alfanumerico_tac', ''), # Alfanumérico TAC
                data_os.get('alfanumerico_contratista', ''), # Alfanumérico Contratista
                data_os.get('alfanumerico_tecnico', ''), # Alfanumérico Tecnico
                data_os.get('tipo_instalacion', ''), # Tipo de Instalacion
                data_os.get('metros_bajante', ''), # Metros Bajante
                data_os.get('mts_adicionales', ''), # Metraje Adicional
                data_os.get('fecha_liquidacion', ''), # Fecha Liquidada
                data_os.get('tecnico', ''), # Tecnico
                data_os.get('estatus_orden', ''), # Estatus de Orden
                'Calculado por Conexión' if data_os.get('connection_id') else 'Calculado por Expediente'
            ]
        elif version == 2:
            return [
                self.map_form_name.get( data_os.get('form_id'), '' ),
                folio_os, # Folio
                name_conexion, # Conexión
                tipo_de_tarea, # Tipo de Tarea
                data_os.get('area', '').upper().replace('_', ' '), # AREA
                data_os.get('cope', '').upper().replace('_', ' '), # COPE
                data_os.get('distrito'), # Distrito
                data_os.get('telefono', ''), # Teléfono
                data_os.get('tecnico_pic', ''), # Técnico PIC
                data_os.get('expediente', ''), # Expediente Del Tecnico
                data_os.get('tecnico_pic', ''), # Técnico PIC
                data_os.get('fecha_carga_contratista', ''), # Fecha de Carga Contratista
                data_os.get('alfanumerico_tac', ''), # Alfanumérico TAC
                data_os.get('alfanumerico_contratista', ''), # Alfanumérico Contratista
                data_os.get('alfanumerico_tecnico', ''), # Alfanumérico Tecnico
                data_os.get('metros_bajante', ''), # Metros Bajante
                data_os.get('fecha_liquidacion', ''), # Fecha Liquidada
                data_os.get('estatus_orden', ''), # Estatus de Orden
                'Calculado por Conexión' if data_os.get('connection_id') else 'Calculado por Expediente'
            ]

    def calcular_material_estimado(self, ordenes_de_servicio, productos, tipos_tarea_para_material, kits_products, nombre_conexion, type_report):
        """
        Recorre las ordenes de servicio de una Conexion y calcula el material estimado que le corresponde.
        A diferencia del script original, esta funcion NO crea ningun registro: solo regresa el calculo.
        """
        msgs_no_aplica, folios_aplicados_fibra, folios_aplicados_cobre = [], [], []

        folios_no_aplicados_fibra, folios_no_aplicados_cobre = [], []

        materiales_to_record = {}
        count_folios_metraje = {'fibra': 0, 'cobre': 0}
        areas, tecnologias, copes = set(), set(), []

        report_produccion_nacional = type_report == 'produccion_nacional_by_area'
        report_produccion_nacional_global = type_report == 'produccion_nacional_global'
        report_produccion_nacional_completo = type_report == 'produccion_nacional'
        report_vale_por_contratista = type_report == 'vale_por_contratista'

        is_report_produccion_nacional = report_produccion_nacional or report_produccion_nacional_global or report_produccion_nacional_completo

        group_by_area = {}

        for orden_servicio in ordenes_de_servicio:
            os_cobre = orden_servicio['form_id'] in self.FORMS_ID_COBRE
            folio_os = orden_servicio['folio']
            tipo_tarea = orden_servicio.get('tipo_de_tarea')
            tipo_os = 'cobre' if os_cobre else 'fibra'
            # Tipo de Material para fibra siempre será telmex/condumex
            tipo_material = orden_servicio.get('tipo_de_material') if os_cobre else 'telmex/condumex'

            list_productos, no_aplica_por = self.get_kit_products_os(
                orden_servicio['form_id'], tipo_tarea, tipos_tarea_para_material, kits_products, tipo_material
            )

            if list_productos is None:
                if os_cobre:
                    folios_no_aplicados_cobre.append( self.get_row_for_xls( folio_os, orden_servicio, nombre_conexion, tipo_tarea, version=2 ) )
                else:
                    folios_no_aplicados_fibra.append( self.get_row_for_xls(folio_os, orden_servicio, nombre_conexion, tipo_tarea) )
                msgs_no_aplica.append( f"Folio {folio_os} {no_aplica_por}" )
                continue

            tecnologias.add(tipo_os.upper())

            list_products_sorted = self.apply_sort_to_products(list_productos, productos)
            area_orden_servicio = orden_servicio.get('area', '')
            areas.add(area_orden_servicio)

            cope_orden_servicio = orden_servicio.get('cope')
            if cope_orden_servicio and cope_orden_servicio not in copes:
                copes.append(cope_orden_servicio)


            if os_cobre:
                folios_aplicados_cobre.append( self.get_row_for_xls( folio_os, orden_servicio, nombre_conexion, tipo_tarea, version=2 ) )
            else:
                folios_aplicados_fibra.append( self.get_row_for_xls(folio_os, orden_servicio, nombre_conexion, tipo_tarea) )

            if is_report_produccion_nacional:
                area_key = self.normalizar_area(area_orden_servicio)
                group_by_area.setdefault(area_key, {
                    'produccion': 0,
                    'sugerido': 0,
                    'count_productos': len(list_products_sorted),
                })
                group_by_area[area_key]['produccion'] += 1

            for data_product in list_products_sorted:
                product = data_product['clave_producto']
                info_product = productos.get(product)
                cantidad_producto = self.apply_regla_metraje(
                    data_product.get('cantidad') or 0, data_product.get('unidad_medida'), tipo_os, count_folios_metraje
                )

                if is_report_produccion_nacional:
                    group_by_area[area_key]['sugerido'] += cantidad_producto
                    # El reporte completo ademas necesita el desglose normal por material
                    # (para el nodo `by_material`), asi que no se salta este material.
                    if not report_produccion_nacional_completo:
                        continue

                materiales_to_record.setdefault(product, {
                    'nombre': info_product.get('nombre'),
                    'sku': info_product.get('sku'),
                    'unidad_medida': info_product.get('unidad_medida'),
                    'cantidad_estimada': 0,
                    'capture_num_serie': info_product.get('capture_num_serie'),
                })
                materiales_to_record[product]['cantidad_estimada'] += cantidad_producto

        rows_materiales = []
        if report_produccion_nacional:
            for area, data_area in group_by_area.items():
                rows_materiales.append({
                    "area": area,
                    "produccion": data_area['produccion'],
                    "sugerido": self.round_qty(data_area['sugerido']),
                })
            return rows_materiales, folios_aplicados_fibra, folios_aplicados_cobre, folios_no_aplicados_fibra, folios_no_aplicados_cobre, msgs_no_aplica

        if report_produccion_nacional_global:
            total_produccion = 0
            total_sugerido = 0
            total_productos = 0
            for area, data_area in group_by_area.items():
                total_produccion += data_area['produccion']
                total_sugerido += data_area['sugerido']
                total_productos += data_area['count_productos']
            rows_materiales.append({
                # "area": "TOTAL",
                "total_produccion": total_produccion,
                "total_sugerido": round(total_sugerido, 2),
                "total_materiales": total_productos
            })
            return rows_materiales, folios_aplicados_fibra, folios_aplicados_cobre, folios_no_aplicados_fibra, folios_no_aplicados_cobre, msgs_no_aplica

        if report_produccion_nacional_completo:
            # Reporte completo: incluye el desglose por area (report_produccion_nacional),
            # los totales globales (report_produccion_nacional_global) y el reporte normal
            # de materiales (por_material, igual al reporte por defecto sin type_report).
            total_produccion, total_sugerido, total_productos = 0, 0, 0
            rows_by_area = []
            for area, data_area in group_by_area.items():
                rows_by_area.append({
                    "area": area,
                    "produccion": data_area['produccion'],
                    "sugerido": self.round_qty(data_area['sugerido']),
                })
                total_produccion += data_area['produccion']
                total_sugerido += data_area['sugerido']
                total_productos += data_area['count_productos']

            rows_by_material = [{
                "nombre_contratista": nombre_conexion,
                "area": self.list_to_str([a.upper().replace('_', ' ') for a in areas]),
                "tecnologia": self.list_to_str(list(tecnologias)),
                "id_producto": prod_id,
                "sku": data_prod['sku'],
                "name": data_prod['nombre'],
                "unit": data_prod['unidad_medida'],
                "suggestedQuantity": round(data_prod['cantidad_estimada'], 2),
            } for prod_id, data_prod in materiales_to_record.items()]

            # Misma info que rows_by_material pero en formato lista de celdas
            # (igual al reporte normal cuando self.front_request es False), para
            # poder generar el excel de "Material estimado" sin recorrer de nuevo
            # las ordenes de servicio.
            rows_materiales_xls = [[
                nombre_conexion,
                self.list_to_str([a.upper().replace('_', ' ') for a in areas]),
                self.list_to_str(list(tecnologias)),
                prod_id,
                data_prod['sku'],
                data_prod['nombre'],
                data_prod['unidad_medida'],
                round(data_prod['cantidad_estimada'], 2),
            ] for prod_id, data_prod in materiales_to_record.items()]

            rows_materiales.append({
                "by_area": rows_by_area,
                "by_material": rows_by_material,
                "by_material_xls": rows_materiales_xls,
                "total_produccion": total_produccion,
                "total_sugerido": round(total_sugerido, 2),
                "total_materiales": total_productos,
            })
            return rows_materiales, folios_aplicados_fibra, folios_aplicados_cobre, folios_no_aplicados_fibra, folios_no_aplicados_cobre, msgs_no_aplica

        if report_vale_por_contratista:
            # Un row por batch (area/tecnologia/location) de este contratista;
            # se consolidan por nombre_contratista en build_vale_por_contratista().
            rows_materiales.append({
                "nombre_contratista": nombre_conexion,
                "copes": copes,
                "areas": [a for a in areas if a],
                "tecnologias": list(tecnologias),
                "ordenesCount": len(ordenes_de_servicio),
                # Igual que "No. Instalaciones" de PCI: solo los folios que si aplicaron material
                "instalacionesCount": len(folios_aplicados_fibra) + len(folios_aplicados_cobre),
                "items": [{
                    "sku": data_prod['sku'],
                    "name": data_prod['nombre'],
                    "unit": data_prod['unidad_medida'],
                    "nsNeed": data_prod.get('capture_num_serie') == 'Si',
                    "suggestedQuantity": round(data_prod['cantidad_estimada'], 2),
                } for prod_id, data_prod in materiales_to_record.items()],
            })
            return rows_materiales, folios_aplicados_fibra, folios_aplicados_cobre, folios_no_aplicados_fibra, folios_no_aplicados_cobre, msgs_no_aplica

        for prod_id, data_prod in materiales_to_record.items():

            if self.front_request:
                rows_materiales.append({
                    "nombre_contratista": nombre_conexion,
                    "area": self.list_to_str([a.upper().replace('_', ' ') for a in areas]),
                    "tecnologia": self.list_to_str(list(tecnologias)),
                    "id_producto": prod_id,
                    "sku": data_prod['sku'],
                    "name": data_prod['nombre'],
                    "unit": data_prod['unidad_medida'],
                    "suggestedQuantity": round(data_prod['cantidad_estimada'], 2),
                    # nsNeed: true,
                })
                continue

            rows_materiales.append([
                nombre_conexion,
                self.list_to_str([a.upper().replace('_', ' ') for a in areas]),
                self.list_to_str(list(tecnologias)),
                prod_id,
                data_prod['sku'],
                data_prod['nombre'],
                data_prod['unidad_medida'],
                round(data_prod['cantidad_estimada'], 2),
            ])

        return rows_materiales, folios_aplicados_fibra, folios_aplicados_cobre, folios_no_aplicados_fibra, folios_no_aplicados_cobre, msgs_no_aplica

    def make_xls(self, header_xls, rows_xls, field_xls, name_to_file=None, rows_fols_no_considerados=None):
        if not rows_xls:
            return

        if rows_fols_no_considerados:
            sheets_to_xls = {}
            for sheet_rows, sheet_name in [ (rows_xls, "Folios considerados"), (rows_fols_no_considerados, "NO Considerados") ]:
                if not sheet_rows:
                    continue

                sheets_to_xls[sheet_name] = [header_xls, *sheet_rows]

            response_xls_create = self.create_xls_file( self.form_id, field_xls, content_sheets=sheets_to_xls, name_to_file=name_to_file )
        else:
            response_xls_create = self.create_xls_file( self.form_id, field_xls, header=header_xls, rows_records=rows_xls, name_to_file=name_to_file )
        
        print('\n+++ +++ response_xls_create =',response_xls_create)
        self.current_record['answers'].update(response_xls_create)

    def build_xls_file(self, header_xls, rows_xls, field_xls, name_to_file=None, rows_fols_no_considerados=None):
        """
        Misma logica que make_xls(), pero en vez de actualizar
        self.current_record['answers'] (que no existe en front request) regresa
        directamente la respuesta de create_xls_file(), para poder usarla en la
        respuesta de la consulta (ver get_file_url_from_xls_response).
        """
        if not rows_xls:
            return None

        if rows_fols_no_considerados:
            sheets_to_xls = {}
            for sheet_rows, sheet_name in [ (rows_xls, "Folios considerados"), (rows_fols_no_considerados, "NO Considerados") ]:
                if not sheet_rows:
                    continue

                sheets_to_xls[sheet_name] = [header_xls, *sheet_rows]

            return self.create_xls_file( self.FORM_BITACORA_TRANSPORTISTA_ID, self.bitacora_transportista_fields['documento'], content_sheets=sheets_to_xls, name_to_file=name_to_file )

        return self.create_xls_file( self.FORM_BITACORA_TRANSPORTISTA_ID, self.bitacora_transportista_fields['documento'], header=header_xls, rows_records=rows_xls, name_to_file=name_to_file )

    def get_file_url_from_xls_response(self, response_xls_create):
        """
        Extrae el file_url de la respuesta de create_xls_file()/build_xls_file()
        (que puede ser None, un str de error, o {field_xls: [{file_url, ...}]}).
        """
        if not isinstance(response_xls_create, dict):
            return None
        archivos = response_xls_create.get(self.bitacora_transportista_fields['documento']) or []
        return archivos[0].get('file_url') if archivos else None

    def set_source_warehouse_name(self, wh_origen):
        """
        Determina el nombre del almacén origen según el valor recibido en el formulario.
        """
        if not wh_origen:
            return "PCI Puebla"
        
        wh_origen_lower = wh_origen.lower()
        if "puebla" in wh_origen_lower:
            return "PCI Puebla"
        elif "camarones" in wh_origen_lower:
            return "Camarones"
        
        return wh_origen

    def consultar_material_estimado(self):
        """
        Punto de entrada: calcula el material estimado para el periodo indicado y adjunta
        el resultado como Excel al registro actual. No crea Vales ni cierra Ordenes de Servicio.
        """
        f = self.material_estimado_fields

        if self.front_request:
            desde = self.data.get('desde')
            hasta = self.data.get('hasta')
            # Opcional: "fibra", "cobre", "all" o vacio (= all)
            tecnologia, error_tecnologia = self.get_tecnologia_filtro()
            if error_tecnologia:
                return self.set_status('error', error_tecnologia)
            wh_origen = self.set_source_warehouse_name( self.data.get('almacen_origen') )
            type_report = self.data.get('tipo_reporte')
            # Opcional: calcular solo para algunos contratistas (por nombre) y/o
            # algunos de sus tecnicos (ver get_filtro_recipients())
            filtro = self.get_filtro_recipients()
            if filtro['error']:
                return self.set_status('error', filtro['error'])
            # Opcional: calcular solo las OS de algunas areas
            areas_filtro = self.get_areas_filtro()
        else:
            filtro = {
                'grupos': [{'contratistas': [], 'tecnicos': [], 'todas_areas': False}],
                'contratistas': [], 'tecnicos': [], 'tecnicos_por_contratista': None,
                'contratistas_todas_areas': [], 'tecnicos_todas_areas': {}, 'error': None,
            }
            areas_filtro = []
            self.current_record['answers'].pop('6a032714b2194f0f517accc2', None)
            self.current_record['answers'].pop('6a83a116e0a44de46b0e9f08', None)
            self.set_status('procesando')
            desde = self.answers.get(f['desde'])
            hasta = self.answers.get(f['hasta'])
            tecnologia = self.answers.get(f['tecnologia'])
            wh_origen = None
            type_report = None

        periodo_valido, response_periodo = self.validar_periodo(desde, hasta)
        if not periodo_valido:
            return self.set_status('error', response_periodo)

        desde = response_periodo.get('inicio')
        hasta = response_periodo.get('fin')

        t_inicio = time.time() # TODO: quitar los [TIEMPO] antes de subir a produccion
        dict_productos = self.get_all_products()
        tipos_tarea_para_material = self.get_tipos_tarea_aplica_material()
        kits_products = self.get_kits()

        # print('+++ +++ kits_products =',kits_products)
        # stop

        is_report_produccion_nacional = type_report in ('produccion_nacional_by_area', 'produccion_nacional_global', 'produccion_nacional')

        copes, data_copes = None, {}
        # Los reportes de produccion nacional incluyen todos los COPES (Puebla y Camarones)
        if self.front_request and not is_report_produccion_nacional:
            # El vale por contratista genera Salidas: el filtro de almacenes se invierte
            es_salida = type_report == 'vale_por_contratista'
            data_copes = self.get_copes_to_filter(wh_origen, es_salida=es_salida)
            copes = list( data_copes.keys() )
            if not copes:
                val_wh_origen, val_wh_destino = self.get_source_and_destination_warehouse_names(wh_origen)
                if es_salida:
                    val_wh_origen, val_wh_destino = val_wh_destino, val_wh_origen
                return self.set_status('error', f'No hay COPES configurados en el catálogo para la pareja de almacenes "{val_wh_origen} → {val_wh_destino}"')

        contratistas_filtro = filtro['contratistas']
        tecnicos_filtro = filtro['tecnicos']

        # Las areas del Front son Areas Almacen del catalogo de COPES; en la OS
        # se filtra por el campo AREA de esos COPES
        areas_os, areas_sin_copes = self.get_areas_os_by_areas_almacen(areas_filtro)
        if areas_sin_copes:
            lista = ', '.join(f'"{a}"' for a in areas_sin_copes)
            txt_area = 'el Área Almacén' if len(areas_sin_copes) == 1 else 'las Áreas Almacén'
            return self.set_status('error', f'No hay COPES en el catálogo con {txt_area} {lista}')

        dict_contratistas = self.get_all_contratistas_catalog()

        # Una consulta de OS por grupo (ver build_filtro_por_recipients()): los
        # contratistas filtrados por tecnico y los completos. Los grupos no
        # comparten contratistas, asi que una OS no puede salir en dos consultas.
        copes_areas = self.get_copes_by_areas_almacen(data_copes, areas_filtro) if copes and areas_filtro else copes
        params_grupos = []
        for grupo in filtro['grupos']:
            conexiones_contratista, expedientes_contratista = None, None
            if grupo['contratistas']:
                conexiones_contratista, expedientes_contratista, no_encontrados = self.get_filtro_contratista(grupo['contratistas'], dict_contratistas)
                if no_encontrados:
                    verbo = 'no existe' if len(no_encontrados) == 1 else 'no existen'
                    msg = f'{self.format_nombres_contratistas(no_encontrados)} {verbo} en el catálogo de Contratistas'
                    return self.set_status('error', msg[0].upper() + msg[1:])
            # allAreas: el grupo no se filtra por area
            areas_grupo = None if grupo.get('todas_areas') else areas_os
            copes_grupo = copes if grupo.get('todas_areas') else copes_areas
            if copes and not copes_grupo:
                # Las areas pedidas no tienen COPES para este almacen: no puede haber
                # OS. No se consulta, porque sin COPES el query quedaria sin ese filtro
                print(f'... sin COPES de las areas {areas_filtro} para el almacen {wh_origen}, no se consultan OS de {grupo["contratistas"]}')
                continue
            print(f'... COPES a consultar: {len(copes_grupo or [])} de {len(copes or [])}')
            params_grupos.append((conexiones_contratista, expedientes_contratista, grupo['tecnicos'], areas_grupo, copes_grupo))

        print(f'[TIEMPO] catalogos y filtros: {time.time() - t_inicio:.1f}s', flush=True)
        t_inicio = time.time()
        records_orden_servicio = itertools.chain.from_iterable(
            self.get_records_orden_de_servicio(
                desde, hasta, tecnologia, conexiones=conexiones, copes=copes_grupo, expedientes=expedientes,
                areas=areas_grupo, tecnicos=tecnicos
            )
            for conexiones, expedientes, tecnicos, areas_grupo, copes_grupo in params_grupos
        )
        # print('records_orden_servicio =',list(records_orden_servicio))
        # stop

        group_conexiones, dict_email_id_conexion, dict_folios_reclamados = self.get_conexiones_orden_servicio(records_orden_servicio)
        print(f'[TIEMPO] consulta de OS y expedientes: {time.time() - t_inicio:.1f}s', flush=True)

        hay_filtro = bool(contratistas_filtro or areas_filtro or tecnicos_filtro)
        msg_sin_os_filtro = f'No se encontraron órdenes de servicio para {self.describir_filtro(contratistas_filtro, areas_filtro, tecnicos_filtro, self.get_contratistas_todas_areas_txt(filtro))} en el periodo indicado'

        # Salidas: las areas que ya van en una Salida pendiente del periodo no se repiten
        salidas_pendientes = []
        if type_report == 'vale_por_contratista' and self.excluir_salidas_pendientes:
            salidas_pendientes = self.get_salidas_pendientes(f'{desde} - {hasta}', contratistas_filtro)

        if not group_conexiones:
            if hay_filtro:
                return self.set_status('error', msg_sin_os_filtro)
            return self.set_status('error', 'No se encontraron registros de orden de servicio con el periodo indicado')

        total_rows_materiales, total_no_aplican = [], []
        total_folios_considerados_fibra, total_folios_considerados_cobre = [], []
        total_folios_no_considerados_fibra, total_folios_no_considerados_cobre = [], []

        for email_conexion, data_area in group_conexiones.items():
            id_conexion = dict_email_id_conexion.get(email_conexion)
            data_contratista = dict_contratistas.get(id_conexion, {})

            # Red de seguridad: el query ya viene filtrado, pero el vale solo debe
            # llevar a los contratistas solicitados (misma llave que build_vale_por_contratista)
            if contratistas_filtro and data_contratista.get('nombre') not in contratistas_filtro:
                continue

            # Tecnicos propios: una Salida por tecnico (su Location), no una por conexion
            nombre_contratista = data_contratista.get('nombre', '')
            salida_por_tecnico = (
                type_report == 'vale_por_contratista'
                and self.classify_recipient_type(nombre_contratista) == 'tecnico_propio'
            )
            # allAreas (el contratista o alguno de sus tecnicos): no se descartan
            # areas aqui; en la salida por tecnico se filtra por Location en filtrar_os_salida()
            todas_areas = self.tiene_todas_areas(filtro, nombre_contratista)

            for area_to, data_tecnologia in data_area.items():
                # Red de seguridad: solo las areas solicitadas (el query ya viene filtrado)
                if areas_os and not todas_areas and self.normalizar_area(area_to) not in areas_os:
                    continue
                for tecnologia_to, data_location in data_tecnologia.items():
                    for location_to, folios_os in data_location.items():
                        if salida_por_tecnico:
                            lotes = self.split_folios_by_tecnico(
                                folios_os, nombre_contratista, self.get_tecnicos_de_contratista(filtro, nombre_contratista)
                            )
                        else:
                            # location None = la Salida va a "Almacen Fibra" (default de salida_de_materiales.py)
                            lotes = {None: folios_os}

                        for location_salida, folios_lote in lotes.items():
                            if type_report == 'vale_por_contratista':
                                folios_lote = self.filtrar_os_salida(
                                    folios_lote, nombre_contratista, location_salida, tecnologia_to, data_copes,
                                    [] if self.es_todas_areas(filtro, nombre_contratista, location_salida) else areas_filtro,
                                    salidas_pendientes
                                )
                                if not folios_lote:
                                    continue
                            # Una Salida por Generacion de vales (sin separar en los demas reportes)
                            folios_by_generacion = self.split_folios_by_generacion(folios_lote, nombre_contratista, data_copes)
                            for generaciones, folios_generacion in folios_by_generacion.items():
                                rows_materiales, folios_considerados_fibra, folios_considerados_cobre, no_aplican_fibra, no_aplican_cobre, msgs_no_aplica = self.calcular_material_estimado(
                                    folios_generacion, dict_productos, tipos_tarea_para_material, kits_products, nombre_contratista, type_report
                                )
                                if type_report == 'vale_por_contratista':
                                    for row in rows_materiales:
                                        row['generaciones'] = generaciones
                                        if salida_por_tecnico:
                                            row['location'] = location_salida
                                total_rows_materiales.extend(rows_materiales)

                                total_folios_considerados_fibra.extend(folios_considerados_fibra)
                                total_folios_considerados_cobre.extend(folios_considerados_cobre)

                                total_folios_no_considerados_fibra.extend(no_aplican_fibra)
                                total_folios_no_considerados_cobre.extend(no_aplican_cobre)

                                total_no_aplican.extend(msgs_no_aplica)

        if hay_filtro and not total_rows_materiales:
            if self.areas_omitidas:
                # Todo lo encontrado ya va en Salidas pendientes: no es error de
                # "sin OS", generar_salidas_por_contratista.py responde 409
                return []
            return self.set_status('error', msg_sin_os_filtro)

        if not self.front_request:
            self.make_xls(self.header_material, total_rows_materiales, self.field_id_file_estimacion)
            self.make_xls(
                self.header_xls_fibra, total_folios_considerados_fibra, 
                '6a032714b2194f0f517accc2', 'Órdenes de Servicio FTTH', total_folios_no_considerados_fibra
            )
            self.make_xls(
                self.header_xls_cobre, total_folios_considerados_cobre, 
                '6a83a116e0a44de46b0e9f08', 'Órdenes de Servicio COBRE', total_folios_no_considerados_cobre
            )

            self.current_record['answers']['6a062ac1fd516b4a6fd754a1'] = str( dict_folios_reclamados['reclamados'] + dict_folios_reclamados['por_expediente'] )
            self.current_record['answers']['6a062ac1fd516b4a6fd754a2'] = str( dict_folios_reclamados['reclamados'] )
            self.current_record['answers']['6a062ac1fd516b4a6fd754a3'] = str( dict_folios_reclamados['por_expediente'] )

            return self.set_status('terminado', self.list_to_str(total_no_aplican, separator='\n'))

        if is_report_produccion_nacional:

            if type_report == 'produccion_nacional_global':
                totales = {
                    "total_produccion": 0,
                    "total_sugerido": 0,
                    "total_materiales": 0
                }

                for row in total_rows_materiales:
                    totales["total_produccion"] += row.get("total_produccion", 0)
                    totales["total_sugerido"] = self.round_qty(totales["total_sugerido"] + row.get("total_sugerido", 0))
                    totales["total_materiales"] += row.get("total_materiales", 0)

                return [totales]

            if type_report == 'produccion_nacional':
                # Reporte completo: junta el desglose por area, el desglose por material
                # (con su actualQuantity, igual al reporte normal) y los totales globales,
                # de todos los batches (conexion/area/tecnologia/location) procesados.
                rows_by_area, rows_by_material, rows_materiales_xls = [], [], []
                totales = {
                    "total_produccion": 0,
                    "total_sugerido": 0,
                    "total_materiales": 0
                }

                for row in total_rows_materiales:
                    rows_by_area.extend(row.get("by_area", []))
                    rows_by_material.extend(row.get("by_material", []))
                    rows_materiales_xls.extend(row.get("by_material_xls", []))
                    totales["total_produccion"] += row.get("total_produccion", 0)
                    totales["total_sugerido"] = self.round_qty(totales["total_sugerido"] + row.get("total_sugerido", 0))
                    totales["total_materiales"] += row.get("total_materiales", 0)

                resp_material_xls = self.build_xls_file(
                    self.header_material, rows_materiales_xls, self.field_id_file_estimacion, 'Material estimado'
                )
                resp_ftth_xls = self.build_xls_file(
                    self.header_xls_fibra, total_folios_considerados_fibra, '6a032714b2194f0f517accc2',
                    'Órdenes de Servicio FTTH', total_folios_no_considerados_fibra
                )
                resp_cobre_xls = self.build_xls_file(
                    self.header_xls_cobre, total_folios_considerados_cobre, '6a83a116e0a44de46b0e9f08',
                    'Órdenes de Servicio COBRE', total_folios_no_considerados_cobre
                )

                return {
                    "by_area": self.consolidar_by_area(rows_by_area),
                    "by_material": self.add_actual_quantity(rows_by_material, wh_origen),
                    "global": totales,
                    "files": {
                        "material_estimado": self.get_file_url_from_xls_response(resp_material_xls),
                        "ordenes_ftth": self.get_file_url_from_xls_response(resp_ftth_xls),
                        "ordenes_cobre": self.get_file_url_from_xls_response(resp_cobre_xls),
                    },
                }

            return self.consolidar_by_area(total_rows_materiales)

        if type_report == 'vale_por_contratista':
            return self.build_vale_por_contratista(total_rows_materiales, wh_origen, data_copes, f'{desde} - {hasta}')

        return self.add_actual_quantity(total_rows_materiales, wh_origen)

    def build_vale_por_contratista(self, rows_materiales, wh_origen, data_copes, periodo):
        """
        Consolida lo que regresa calcular_material_estimado() para
        type_report == 'vale_por_contratista' (un row por batch de area/
        tecnologia/location) en un "vale" por nombre_contratista y location
        (los tecnicos propios llevan un vale por tecnico, ver
        split_folios_by_tecnico(); el resto, location None) y, si se pidio
        separar, por Generacion de vales (split_folios_by_generacion()): suma
        suggestedQuantity de un mismo sku entre batches y el total de
        ordenes de servicio del contratista (recipientProduction).

        En `calculation` van los datos que despues se necesitan para crear el
        Vale de Materiales (periodo, areas, tecnologias, No. Instalaciones),
        ya con el formato de la forma (ver build_answers_calculation() en
        salida_de_materiales.py).

        Returns:
            list[dict]: un vale (misma estructura que recibe
            salida_de_materiales.py) por cada nombre_contratista / location /
            generacion encontrado.
        """
        vales_by_contratista = {}
        for row in rows_materiales:
            nombre_contratista = row['nombre_contratista']
            vale = vales_by_contratista.setdefault((nombre_contratista, row.get('location'), row.get('generaciones')), {
                'items_by_sku': {}, 'ordenesCount': 0, 'instalacionesCount': 0, 'copes': [], 'areas': [], 'tecnologias': []
            })
            vale['ordenesCount'] += row['ordenesCount']
            vale['instalacionesCount'] += row.get('instalacionesCount', 0)
            for key in ('copes', 'areas', 'tecnologias'):
                vale[key].extend(v for v in row.get(key, []) if v not in vale[key])
            for item in row['items']:
                acumulado = vale['items_by_sku'].setdefault(item['sku'], {**item, 'suggestedQuantity': 0})
                acumulado['suggestedQuantity'] = self.round_qty(acumulado['suggestedQuantity'] + item['suggestedQuantity'])

        fecha_evento = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.000Z')

        vales = []
        for (nombre_contratista, location, _), vale in vales_by_contratista.items():
            items_vale = list(vale['items_by_sku'].values())
            if not items_vale:
                # Ninguna de sus OS aplico material: no se genera una Salida vacia
                continue
            for item in items_vale:
                item['recipientProduction'] = vale['ordenesCount']

            supervisor = self.get_supervisor_from_copes(vale['copes'], data_copes)
            recipient_type = self.classify_recipient_type(nombre_contratista, supervisor)

            recipient = {
                "type": recipient_type,
                "name": supervisor if recipient_type == 'supervisor' else '',
                "finalContratista": nombre_contratista,
            }
            if location:
                # Tecnico propio: la Salida va a la Location del tecnico
                recipient["finalLocation"] = location

            vales.append({
                "originWarehouse": wh_origen,
                "recipient": recipient,
                "items": items_vale,
                "calculation": {
                    "periodo": periodo,
                    "areas": self.list_to_str([a.upper().replace('_', ' ') for a in vale['areas']]),
                    # Area(s) de la Salida: las Areas Almacen (por COPE) donde hubo OS con material
                    "areasAlmacen": self.get_areas_almacen(vale['copes'], data_copes),
                    "tecnologias": self.list_to_str(vale['tecnologias']),
                    "instalacionesCount": vale['instalacionesCount'],
                },
                "stage": "pending_authorization",
                "events": [{
                    "at": fecha_evento,
                    "type": "calculation_generated",
                    "detail": "Vale generado con material calculado",
                }],
            })

        return vales

    def add_actual_quantity(self, rows_materiales, wh_origen):
        """
        Agrega `actualQuantity` (existencia actual en `wh_origen`) a cada fila
        de un reporte de materiales (misma forma que produce el reporte normal
        de `calcular_material_estimado`, con `id_producto` y `sku`).
        """
        if not wh_origen:
            return rows_materiales

        actual_quantity = {}
        for material in rows_materiales:
            clave_producto = material.get('id_producto')
            sku = material.get('sku')

            if actual_quantity.get(clave_producto, {}).get(sku) is None:
                stock_inventory = self.stk.get_product_stock(
                    clave_producto,
                    sku=sku,
                    warehouse='Almacen Distribuidor',
                    location=wh_origen
                )
                actual_quantity.setdefault(clave_producto, {})[sku] = stock_inventory.get('actuals') or 0

            material["actualQuantity"] = actual_quantity[clave_producto][sku]

        return rows_materiales

if __name__ == '__main__':
    script_obj = Stock(settings, sys_argv=sys.argv, use_api=True)
    script_obj.console_run()

    response = script_obj.consultar_material_estimado()
    if not script_obj.current_record:
        script_obj.HttpResponse({"data": response})