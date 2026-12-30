# -*- coding: utf-8 -*-
import sys, simplejson
from stock_ont_utils import Stock
from account_settings import *

class Stock(Stock):
    """docstring for Stock"""
    # Tipo de vale de las Salidas nuevas; generar_salidas_por_contratista.py lo
    # cambia a "automático"
    TIPO_VALE = 'extraordinario'

    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)
        self.data = self.data.get('data')
        self.load_txt_payload()

        # Fases que se guardan como filas genericas en field_grp_stages
        # (mismo mecanismo que map_stages en transferencia_de_materiales.py).
        self.map_salida_phases = {
            'calculation': 'cálculo',
            'authorization': 'autorización',
            'preparation': 'preparación',
        }

        self.map_salida_stages = {
            'pending_authorization': 'pendiente_de_autorización',
            'voucher_generated': 'vale_generado',
            'in_preparation': 'en_preparación',
            'ready_to_deliver': 'listo_para_entrega',
            'awaiting_local_delivery': 'por_entregar_(local)',
            'awaiting_transit': 'alistando_despacho',
            'awaiting_supervisor_review': 'en_tránsito',
            'awaiting_final_delivery': 'por_entregar',
            'delivered': 'entregado',
        }

    def build_metadata_salida(self, answers):
        """
        Arma el registro a crear en la forma de Salida de Material
        (form_id FORM_ID_SALIDAS) con las respuestas ya armadas.

        Args:
            answers (dict): respuestas {field_id: valor} a guardar.

        Returns:
            dict: metadata lista para enviarse a la API.
        """
        metadata = self.lkf_api.get_metadata(self.FORM_ID_SALIDAS, user_id=self.record_user_id)
        metadata.update({
            'properties': {
                "device_properties": {
                    "system": "Script",
                    "process": "Salida de Material",
                    "action": "Crear Salida de Material",
                    "script": "salida_de_materiales.py",
                    "module": "stock_ont",
                    "function": "post_salida_materiales",
                }
            },
            'answers': answers,
        })
        # El `id` del vale lo genera el front (formato SAL-...) y se usa como
        # folio para poder localizar el registro despues (actualizar/consultar),
        # igual que TRASPASO-<n> en post_stock_one_many_one.
        metadata['folio'] = self.data.get('id')
        return metadata

    def post_salida_materiales(self, answers):
        """
        Crea el registro en la forma de Salida de Material.

        Args:
            answers (dict): respuestas {field_id: valor} a guardar.

        Returns:
            dict: respuesta de `lkf_api.post_forms_answers`.
        """
        return self.lkf_api.post_forms_answers(self.build_metadata_salida(answers))

    def format_delivery_type(self, is_foranea):
        """
        Traduce `delivery.isForanea` (bool | None) al valor de texto que
        distingue local vs foranea en el campo `delivery_type`.
        """
        if is_foranea is None:
            return None
        return 'foranea' if is_foranea else 'local'

    def _build_stage_row(self, stage, name_stage, data_stage):
        """
        Arma una fila de field_grp_stages para calculation/authorization/
        preparation. A diferencia de transferencia (siempre confirmedAt/
        confirmedBy), aqui 'calculation' usa generatedAt/generatedBy, y
        'preparation' trae ademas un segundo evento (startedAt/startedBy)
        en la misma fila.
        """
        if stage == 'calculation':
            stage_at, stage_by = data_stage.get('generatedAt'), data_stage.get('generatedBy')
        else:
            stage_at, stage_by = data_stage.get('confirmedAt'), data_stage.get('confirmedBy')

        started_at, started_by = data_stage.get('startedAt'), data_stage.get('startedBy')

        if not any([stage_at, stage_by, started_at, started_by]):
            return None

        return {
            self.f['field_stage_name']: name_stage,
            self.f['field_stage_at']: self.format_fecha_evento(stage_at),
            self.f['field_stage_by']: stage_by,
            self.f['field_started_at']: self.format_fecha_evento(started_at),
            self.f['field_started_by']: started_by,
        }

    def build_grp_stages(self):
        data_grp_stages = []
        for stage, name_stage in self.map_salida_phases.items():
            data_stage = self.data.get(stage, {})
            if not data_stage:
                continue

            row_stage = self._build_stage_row(stage, name_stage, data_stage)
            if row_stage:
                data_grp_stages.append(row_stage)
        return data_grp_stages

    def build_grp_materiales_salida(self, materiales_data):
        """
        Igual al desglose de Transferencia (build_grp_materiales con
        is_transfer=True: adjustment, distribution, boxScans/looseUnitScan),
        agregando ademas recipientStock/recipientProduction, propios de la
        Salida, a cada fila del desglose.

        Returns:
            tuple: (grp_materiales, grp_boxes, grp_pallets, grp_series)
        """
        grp_materiales, grp_boxes, grp_pallets, grp_series, _grp_missing = self.build_grp_materiales(materiales_data, is_transfer=True)

        for row_material, item in zip(grp_materiales, materiales_data):
            row_material[self.f['recipient_stock']] = self.round_qty(item.get('recipientStock', 0))
            row_material[self.f['recipient_production']] = item.get('recipientProduction', 0)

        return grp_materiales, grp_boxes, grp_pallets, grp_series

    def build_answers_recipient(self, recipient_data, saved_answers=None):
        """
        `saved_answers` (answers del registro ya guardado, al editar): si el
        finalContratista es el mismo que el guardado, se reusa su objeto de
        catalogo en lugar de volver a consultarlo.
        """
        answers_recipient = {
            self.f['recipient_type']: recipient_data.get('type'),
            self.f['field_supervisor']: recipient_data.get('name') or '',
        }

        final_contratista = recipient_data.get('finalContratista')
        if final_contratista:
            # Almacen destino: ya viene validado desde generar_salidas, asi que no se
            # consulta el catalogo. Location = finalLocation o "Almacen Fibra" por default.
            answers_recipient[self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID] = {
                self.stk.WH.f['warehouse_dest']: final_contratista,
                self.stk.WH.f['warehouse_location_dest']: recipient_data.get('finalLocation') or 'Almacen Fibra',
            }

            saved_contratista = (saved_answers or {}).get(self.f['obj_catalog_contratistas']) or {}
            if self.unlist(saved_contratista.get(self.f['field_nombre_contratista'])) == final_contratista:
                info_contratistas_1_0 = saved_contratista
            else:
                info_contratistas_1_0 = self.find_contratista_catalog(final_contratista)
            # print(f"+++ info_contratistas_1_0 = {info_contratistas_1_0}")
            if info_contratistas_1_0:
                answers_recipient[self.f['obj_catalog_contratistas']] = info_contratistas_1_0

        return answers_recipient

    def get_signature_file(self, signature):
        """
        Imagen de una firma del payload: el front la manda en
        `signatureDataUrl`; se acepta tambien `file_url`, que es como la
        regresa consultar_salida_de_materiales.py.
        """
        return signature.get('signatureDataUrl') or signature.get('file_url') or []

    def build_answers_delivery(self, delivery_data):
        """
        Arma las respuestas de la seccion `delivery`. `local.signature` y
        `transit.driverSignature` comparten los mismos campos de firma
        (field_delivery_signature / field_delivery_signature_at /
        captured_via / confirmed_by); cual de los dos aplico se distingue
        despues con `delivery_type` (isForanea), y con el mismo isForanea se
        elige cual leer: el front manda los dos nodos aunque uno venga vacio.
        La imagen de la firma viene en `signatureDataUrl` (se acepta tambien
        `file_url`), ver get_signature_file().
        """
        local_data = delivery_data.get('local') or {}
        transit_data = delivery_data.get('transit') or {}
        supervisor_data = delivery_data.get('supervisorReview') or {}
        final_data = delivery_data.get('finalDelivery') or {}

        if delivery_data.get('isForanea'):
            signature_data = transit_data.get('driverSignature') or {}
        else:
            signature_data = local_data.get('signature') or {}
        signature_file = self.get_signature_file(signature_data)
        confirmed_at = local_data.get('confirmedAt') or transit_data.get('confirmedAt')
        confirmed_by = local_data.get('confirmedBy') or transit_data.get('confirmedBy')

        transit_evidence = transit_data.get('evidence') or {}
        supervisor_evidence = supervisor_data.get('evidence') or {}
        final_signature = final_data.get('signature') or {}

        return {
            self.f['field_delivery_estimated_date']: delivery_data.get('estimatedDeliveryDate'),
            self.f['dispatch_info_at']: self.format_fecha_evento(delivery_data.get('dispatchInfoSetAt')),
            self.f['dispatch_info_by']: delivery_data.get('dispatchInfoSetBy'),
            self.f['delivery_type']: self.format_delivery_type(delivery_data.get('isForanea')),

            self.f['field_delivery_signature']: signature_file,
            self.f['field_delivery_signature_at']: self.format_fecha_evento(signature_data.get('capturedAt')),
            self.f['captured_via']: signature_data.get('capturedVia'),
            self.f['confirmed_by']: confirmed_by,
            # No hay un campo propio para el confirmedAt de local/transit: se
            # asume el mismo momento que field_delivery_signature_at.

            self.f['field_delivery_ev_transport']: transit_evidence.get('vehicle', []),
            self.f['field_delivery_ev_plates']: transit_evidence.get('plates', []),
            self.f['field_delivery_ev_material']: transit_evidence.get('material', []),
            self.f['field_delivery_ev_ine']: transit_evidence.get('ine', []),
            self.f['field_delivery_ev_license']: transit_evidence.get('license', []),

            self.f['field_supervisor_at']: self.format_fecha_evento(supervisor_data.get('confirmedAt')),
            self.f['field_supervisor_by']: supervisor_data.get('confirmedBy'),
            self.f['field_supervisor_ev_security_seal']: supervisor_evidence.get('securitySeal', []),
            self.f['field_supervisor_ev_wrap']: supervisor_evidence.get('wrap', []),
            self.f['field_supervisor_ev_printed_voucher']: supervisor_evidence.get('printedVoucher', []),

            self.f['field_final_delivery_at']: self.format_fecha_evento(final_data.get('confirmedAt')),
            self.f['field_final_delivery_by']: final_data.get('confirmedBy'),
            self.f['field_final_delivery_signature']: self.get_signature_file(final_signature),
            self.f['field_final_delivery_captured_at']: self.format_fecha_evento(final_signature.get('capturedAt')),
            self.f['field_final_delivery_captured_via']: final_signature.get('capturedVia'),
        }

    def build_answers_calculation(self, calculation_data):
        """
        Arma las respuestas con los datos del calculo de material
        (`calculation`, ver build_vale_por_contratista() en
        consultar_material_estimado.py) que despues se usan para crear el
        Vale de Materiales. Los campos tienen el mismo id en la Salida y en
        el Vale. Si no viene `calculation` no se agrega nada, para no
        sobreescribir lo ya guardado.
        """
        if not calculation_data:
            return {}

        answers = {
            self.f['field_vale_periodo']: calculation_data.get('periodo'),
            self.f['field_vale_area']: calculation_data.get('areas'),
            self.f['field_vale_tecnologia']: calculation_data.get('tecnologias'),
            self.f['field_vale_num_instalaciones']: calculation_data.get('instalacionesCount'),
        }
        # Area(s) y Generacion de vales (ambos checkbox: se guardan en lista),
        # en valor interno, ver generar_salidas_por_contratista.py; solo si
        # vienen. generacionVales llega en texto: es una por Salida
        if calculation_data.get('areasAlmacen'):
            answers[self.f['field_vale_auto_area']] = calculation_data['areasAlmacen']
        if calculation_data.get('generacionVales'):
            generacion = calculation_data['generacionVales']
            answers[self.f['field_generacion_vales']] = generacion if isinstance(generacion, list) else [generacion]
        return answers

    def get_origin_warehouse(self, saved_answers=None):
        """
        Objeto de catalogo del almacen origen (originWarehouse). Al editar, si
        es el mismo location ya guardado en `saved_answers`, se reusa sin
        consultar el catalogo.
        """
        origin_warehouse = self.data.get('originWarehouse')
        saved_wh = (saved_answers or {}).get(self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID) or {}
        if origin_warehouse and self.unlist(saved_wh.get(self.stk.WH.f['warehouse_location'])) == origin_warehouse:
            return saved_wh
        return self.find_warehouse_location_catalog(origin_warehouse)

    def build_answers_transportista(self, delivery_data, saved_answers=None):
        """
        Guarda el nombre de quien firma en transito (`transit.driverSignature.name`)
        en el catalogo de Transportistas (obj_ubi_transportista). Si es el
        mismo nombre ya guardado se reusa sin consultar el catalogo; si no,
        se busca y, si no existe, se crea en el catalogo (igual que en
        recibo_de_materiales.py). Si no viene nombre se conserva el ya
        guardado, porque patch_record reemplaza todos los answers.
        """
        saved_transportista = (saved_answers or {}).get(self.f['obj_ubi_transportista']) or {}
        transit_data = delivery_data.get('transit') or {}
        driver_signature = transit_data.get('driverSignature') or {}
        nombre = (driver_signature.get('name') or '').strip()

        if not delivery_data.get('isForanea') or not nombre:
            return {self.f['obj_ubi_transportista']: saved_transportista} if saved_transportista else {}

        if self.unlist(saved_transportista.get(self.f['field_nombre_transportista'])) == nombre:
            return {self.f['obj_ubi_transportista']: saved_transportista}

        info_transportista = self.find_transportista_catalog(nombre)
        if not info_transportista:
            print(f"ADVERTENCIA: no se encontro el transportista '{nombre}', se crea en catalogo")
            info_transportista = self.create_transportista_catalog(nombre)
        if not info_transportista:
            return {self.f['obj_ubi_transportista']: saved_transportista} if saved_transportista else {}

        return {self.f['obj_ubi_transportista']: info_transportista}

    def build_answers_salida(self, saved_answers=None):
        """
        Args:
            saved_answers (dict | None): answers del registro guardado, solo al
                editar (actualizar_salida_de_materiales.py), para reusar los
                objetos de catalogo que no cambiaron.
        """
        materiales_data = self.data.get('items', [])
        # Un solo search_catalog para todos los skus (desglose, traspaso y Vale).
        self.prefetch_material_catalog([item.get('sku') for item in materiales_data])
        grp_materiales, grp_boxes, grp_pallets, grp_series = self.build_grp_materiales_salida(materiales_data)

        answers_salida = {
            self.f['field_status_transferencia']: self.map_salida_stages.get(self.data.get('stage')),
            self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID: self.get_origin_warehouse(saved_answers),
            self.bitacora_transportista_fields['grupo_desglose_empaque']: grp_materiales,
            self.f['field_grp_tarimas']: self.build_grp_tarimas(grp_pallets),
            self.f['field_grp_boxes']: grp_boxes,
            self.f['field_grp_onts']: grp_series,
            self.f['field_grp_bitacora']: self.build_grp_bitacora(self.data.get('events', [])),
            self.f['field_grp_stages']: self.build_grp_stages(),
        }
        answers_salida.update(self.build_answers_recipient(self.data.get('recipient', {}) or {}, saved_answers))
        answers_salida.update(self.build_answers_delivery(self.data.get('delivery', {}) or {}))
        answers_salida.update(self.build_answers_transportista(self.data.get('delivery', {}) or {}, saved_answers))
        answers_salida.update(self.build_answers_calculation(self.data.get('calculation')))
        if saved_answers is None:
            # Solo al crear: al editar se conserva el guardado, ver
            # keep_saved_fields() en actualizar_salida_de_materiales.py
            answers_salida[self.f['field_tipo_vale']] = self.TIPO_VALE

        # print('answers_salida =', simplejson.dumps(answers_salida, indent=4))

        return answers_salida

    def salida_de_materiales(self):
        answers_salida = self.build_answers_salida()
        resp_salida = self.post_salida_materiales(answers_salida)
        # La firma externa ahora se crea en actualizar_salida_de_materiales.py con la bandera requestExternalSignature
        # self.create_record_firma_externa((resp_salida.get('json') or {}).get('folio'), 'salida', 'salida_de_materiales.py')
        return resp_salida

    def build_individual_and_grouped_response(self, registros, product_code_by_sku=None):
        """
        Arma el formato {individual, grouped_by_sku} que espera el Front, a
        partir de una lista de registros ya armados: {folio, originWarehouse,
        recipient: {type, name, finalContratista, finalLocation}, items: [{sku, name,
        suggestedQuantity}], stage}. Usado por generar_salidas_por_
        contratista.py (recien creados) y listar_salida_de_materiales.py (ya
        existentes en la BD). `product_code_by_sku` ({sku: product_code})
        evita buscar el product_code en el catalogo; los que falten se
        consultan en una sola peticion.

        El disponible se calcula en lote por almacen de origen con
        get_stock_by_skus() (stock_ont_utils.py). Cada elemento de
        grouped_by_sku lleva disponibleByWarehouse: {originWarehouse:
        disponible}, uno por cada almacen desde el que sale el sku, y
        disponibleQuantity es la suma de esos almacenes. Cada recipient lleva su originWarehouse.

        Si el registro trae areasAlmacen, generacionVales y tipoVale, se incluyen en su
        elemento de individual y en sus recipients de grouped_by_sku.

        Returns:
            dict: {individual: [...], grouped_by_sku: [...]}.
        """
        resultados_individual = []
        grupos_by_sku = {}
        wh_origen_cache = {}
        product_code_by_sku = dict(product_code_by_sku or {})

        # Primera pasada: resolver el almacen/ubicacion de origen de cada
        # registro (una consulta al catalogo por originWarehouse distinto) y
        # juntar los skus que salen de cada almacen/ubicacion. Un mismo sku
        # puede salir de varios almacenes: el disponible se calcula por cada
        # par (sku, almacen) y no con el almacen del primer registro.
        skus_by_wh = {}
        for registro in registros:
            origin_warehouse = registro.get('originWarehouse')
            if origin_warehouse not in wh_origen_cache:
                info_wh_origen = self.find_warehouse_location_catalog(origin_warehouse) or {}
                wh_origen_cache[origin_warehouse] = (
                    self.unlist(info_wh_origen.get(self.stk.WH.f['warehouse'])),
                    self.unlist(info_wh_origen.get(self.stk.WH.f['warehouse_location'])),
                )
            skus_wh = skus_by_wh.setdefault(wh_origen_cache[origin_warehouse], set())
            for item in registro.get('items', []):
                if item.get('sku'):
                    skus_wh.add(item.get('sku'))

        all_skus = set().union(*skus_by_wh.values()) if skus_by_wh else set()
        skus_sin_codigo = [sku for sku in all_skus if not product_code_by_sku.get(sku)]
        if skus_sin_codigo:
            product_code_by_sku.update(self.get_product_code_by_skus(skus_sin_codigo))

        # Un calculo de stock por almacen/ubicacion: {(warehouse, location):
        # {sku: actuals}}. Sin almacen o ubicacion get_stock_by_skus()
        # regresa {} y el sku queda en 0: sin esos filtros se sumaria la
        # existencia de todos los almacenes.
        stock_by_wh = {}
        for (warehouse, location), skus_wh in skus_by_wh.items():
            stock_by_wh[(warehouse, location)] = self.get_stock_by_skus(
                {sku: product_code_by_sku.get(sku) for sku in skus_wh}, warehouse, location
            )

        for registro in registros:
            folio = registro.get('folio')
            recipient_data = registro.get('recipient') or {}
            recipient_type = recipient_data.get('type')
            recipient_name = recipient_data.get('name') or ''
            final_contratista = recipient_data.get('finalContratista')
            final_location = recipient_data.get('finalLocation')
            datos_vale = {k: registro[k] for k in ('areasAlmacen', 'generacionVales', 'tipoVale') if k in registro}

            resultados_individual.append({
                'folio': folio,
                'createdAt': registro.get('createdAt'),
                'originWarehouse': registro.get('originWarehouse'),
                'recipient': {
                    'recipientType': recipient_type,
                    'name': recipient_name,
                    'finalContratista': final_contratista,
                    'finalLocation': final_location,
                },
                **datos_vale,
                'totalItems': len(registro.get('items', [])),
                'stage': registro.get('stage'),
            })

            origin_warehouse = registro.get('originWarehouse')
            wh_loc = wh_origen_cache[origin_warehouse]
            stock_wh = stock_by_wh.get(wh_loc) or {}

            for item in registro.get('items', []):
                sku = item.get('sku')
                quantity = self.round_qty(item.get('suggestedQuantity', 0))

                grupo_sku = grupos_by_sku.setdefault(sku, {
                    'sku': sku,
                    'name': item.get('name'),
                    'totalQuantity': 0,
                    'disponibleQuantity': 0,
                    'disponibleByWarehouse': {},
                    'recipients': [],
                })
                grupo_sku['totalQuantity'] = self.round_qty(grupo_sku['totalQuantity'] + quantity)

                if origin_warehouse not in grupo_sku['disponibleByWarehouse']:
                    disponible_wh = stock_wh.get(sku, 0)
                    grupo_sku['disponibleByWarehouse'][origin_warehouse] = disponible_wh
                    # disponibleQuantity es la suma de los almacenes de origen
                    # del sku; un almacen/ubicacion se cuenta una sola vez
                    # aunque dos originWarehouse apunten a el.
                    whs_contados = grupo_sku.setdefault('_whs_contados', set())
                    if wh_loc not in whs_contados:
                        whs_contados.add(wh_loc)
                        grupo_sku['disponibleQuantity'] = self.round_qty(grupo_sku['disponibleQuantity'] + disponible_wh)

                grupo_sku['recipients'].append({
                    'folio': folio,
                    'quantity': quantity,
                    'originWarehouse': origin_warehouse,
                    'recipientType': recipient_type,
                    'name': recipient_name,
                    'finalContratista': final_contratista,
                    'finalLocation': final_location,
                    **datos_vale,
                })

        for grupo_sku in grupos_by_sku.values():
            grupo_sku.pop('_whs_contados', None)

        return {
            'individual': resultados_individual,
            'grouped_by_sku': list(grupos_by_sku.values()),
        }

if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv)
    stock_obj.console_run()
    resp_salida = stock_obj.salida_de_materiales()
    stock_obj.HttpResponse({"data": resp_salida})
