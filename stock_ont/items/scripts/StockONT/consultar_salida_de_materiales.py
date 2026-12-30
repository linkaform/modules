# -*- coding: utf-8 -*-
import sys
from pymongo.errors import OperationFailure
from salida_de_materiales import Stock
from account_settings import *

class Stock(Stock):
    """docstring for Stock"""
    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)
        self.inv_map_salida_phases = {v: k for k, v in self.map_salida_phases.items()}
        self.inv_map_salida_stages = {v: k for k, v in self.map_salida_stages.items()}

    def get_salida_by_folio(self, folio):
        """
        Busca en la forma de Salida de Material (FORM_ID_SALIDAS) el
        registro cuyo folio coincida con `folio`.

        Args:
            folio (int|str): folio (id del vale) del registro a consultar.

        Returns:
            dict | None: registro encontrado (folio, created_at, answers, ...), o None si no existe.
        """
        folio_query = int(folio) if str(folio).isdigit() else folio
        return self.get_record_by_folio(folio_query, self.FORM_ID_SALIDAS) or None

    def unformat_fecha_evento(self, val):
        """Inversa de format_fecha_evento(): "YYYY-MM-DD HH:MM:SS" -> "YYYY-MM-DDTHH:MM:SS" """
        val = self.unlist(val)
        if not val or 'T' in val or ' ' not in val:
            return val
        fecha, hora = val.split(' ', 1)
        return f"{fecha}T{hora}"

    def _unformat_delivery_type(self, val):
        """Inversa de format_delivery_type()."""
        val = self.unlist(val)
        if val in ('foranea', 'foránea'):
            return True
        if val == 'local':
            return False
        return None

    def _unbuild_adjustment(self, row_material):
        """Inversa de get_adjustment_data()."""
        keys_ajuste = (
            self.f['adjust_prev_quantity'], self.f['adjust_note'],
            self.f['adjust_at'], self.f['adjust_by'], self.f['adjust_reason'],
        )
        if not any(key in row_material for key in keys_ajuste):
            return None
        return {
            'previousQuantity': row_material.get(self.f['adjust_prev_quantity']),
            'note': row_material.get(self.f['adjust_note']),
            'adjustedAt': self.unformat_fecha_evento(row_material.get(self.f['adjust_at'])),
            'adjustedBy': row_material.get(self.f['adjust_by']),
            'reason': self.unlist(row_material.get(self.f['adjust_reason'])),
        }

    def _unbuild_boxes_series(self, row):
        """
        Inversa de get_materials_scan(): arma boxScans/looseUnitScan a partir
        de field_grp_boxes y field_grp_onts. Igual a consultar_transferencia_
        de_materiales.py, pues comparten los mismos field_id.
        """
        box_rows = row.get(self.f['field_grp_boxes']) or []
        serie_rows = row.get(self.f['field_grp_onts']) or []

        series_by_box = {}
        for row_serie in serie_rows:
            serial_entry = {
                'value': self.unlist(row_serie.get(self.f['field_serie_num_serie'])),
                'reacondicionado': self.unlist(row_serie.get(self.f['field_serie_reacondicionado'])) == 'sí',
                'source': self.unlist(row_serie.get(self.f['field_serie_source'])),
                'correctedManually': self.unlist(row_serie.get(self.f['field_serie_corrected_manually'])) == 'sí',
            }
            box_id = self.unlist(row_serie.get(self.f['field_serie_box_id']))
            series_by_box.setdefault(box_id, []).append(serial_entry)

        box_scans_by_sku, loose_unit_by_sku = {}, {}
        for row_box in box_rows:
            box_id = self.unlist(row_box.get(self.f['field_box_id']))
            es_suelta = self.unlist(row_box.get(self.f['field_box_bool_loose_unit'])) == 'sí'
            sku_box = self.unlist(row_box.get(self.f['field_box_sku']))
            box_entry = {
                'id': None if es_suelta else box_id,
                'groupId': self.unlist(row_box.get(self.f['field_box_id_pallet'])),
                'labelPhotos': row_box.get(self.f['field_box_evidence'], []),
                'position': self.unlist(row_box.get(self.f['field_box_position'])),
                'scannedAt': self.unformat_fecha_evento(row_box.get(self.f['field_box_at'])),
                'scannedBy': self.unlist(row_box.get(self.f['field_box_by'])),
                'serials': series_by_box.get(box_id, []),
            }
            if es_suelta:
                loose_unit_by_sku[sku_box] = box_entry
            else:
                box_scans_by_sku.setdefault(sku_box, []).append(box_entry)

        return box_scans_by_sku, loose_unit_by_sku

    def _unbuild_pallets(self, row):
        """
        Inversa de build_grp_tarimas() (stock_ont_utils.py): agrupa las
        tarimas de field_grp_tarimas por el sku con el que se guardaron.
        """
        pallets_by_sku = {}
        for row_pallet in row.get(self.f['field_grp_tarimas']) or []:
            pallet_id = self.unlist(row_pallet.get(self.f['field_pallet_id']))
            if not pallet_id:
                continue
            sku_pallet = self.unlist(row_pallet.get(self.f['field_sku_pallet_association']))
            pallets_by_sku.setdefault(sku_pallet, []).append({
                'id': pallet_id,
                'palletCount': row_pallet.get(self.f['field_pallet_count']),
                'boxesPerPallet': row_pallet.get(self.f['field_boxes_by_pallet']),
                'unitsPerBox': row_pallet.get(self.f['field_units_by_box']),
            })
        return pallets_by_sku

    def _unbuild_distribution(self, sku, row_material, pallets_by_sku, is_last):
        """Inversa de la seccion `distribution` de cada item."""
        pallet_groups = list(pallets_by_sku.get(sku, []))
        if is_last:
            pallet_groups += pallets_by_sku.get(None, [])
        return {
            'palletGroups': pallet_groups,
            'looseUnits': row_material.get(self.bitacora_transportista_fields['cantidad_unidades_sueltas'], 0),
        }

    def _get_ns_need_by_sku(self, skus):
        """
        Consulta de una sola vez el catalogo de productos y regresa
        {sku: bool} indicando si el sku requiere captura de numero de serie.
        El objeto de producto guardado en la Salida no incluye
        capture_num_serie, por eso se consulta el catalogo.
        """
        skus = list({sku for sku in skus if sku})
        if not skus:
            return {}

        mango_query = {
            "selector": {
                "answers": {
                    self.f['field_sku']: {"$in": skus},
                },
            },
            "limit": len(skus),
            "skip": 0,
        }
        records = self.lkf_api.search_catalog(self.CATALOG_ID_SKU, mango_query, jwt_settings_key='APIKEY_JWT_KEY') or []

        return {
            self.unlist(r.get(self.f['field_sku'])): str(self.unlist(r.get(self.f['capture_num_serie'])) or '').strip().lower() in ('si', 'sí')
            for r in records
        }

    def _unbuild_items(self, row, ns_need_by_sku=None):
        """
        Inversa de build_grp_materiales_salida(). `ns_need_by_sku` permite
        pasar ya consultado el {sku: nsNeed} (p.ej. listar_salida_de_materiales.py
        lo consulta una sola vez para todos los registros); si no llega, se
        consulta el catalogo para los skus de este registro.
        """
        materiales_rows = row.get(self.bitacora_transportista_fields['grupo_desglose_empaque']) or []
        box_scans_by_sku, loose_unit_by_sku = self._unbuild_boxes_series(row)
        pallets_by_sku = self._unbuild_pallets(row)

        if ns_need_by_sku is None:
            ns_need_by_sku = self._get_ns_need_by_sku(
                self.unlist((row_material.get(self.f['obj_products']) or {}).get(self.f['field_sku']))
                for row_material in materiales_rows
            )

        items = []
        for idx, row_material in enumerate(materiales_rows):
            producto = row_material.get(self.f['obj_products']) or {}
            sku = self.unlist(producto.get(self.f['field_sku']))

            item = {
                'sku': sku,
                'name': self.unlist(producto.get(self.f['field_product_name'])),
                'unit': self.unlist(producto.get(self.f['field_unidad_medida'])),
                'nsNeed': ns_need_by_sku.get(sku, False),
                'expectedQuantity': row_material.get(self.bitacora_transportista_fields['cantidad_desglose']),
                'suggestedQuantity': self.round_qty(row_material.get(self.bitacora_transportista_fields['cantidad_sugerida_desglose'])),
                'receivedQuantity': row_material.get(self.bitacora_transportista_fields['cantidad_acumulada_desglose']),
                'recipientStock': row_material.get(self.f['recipient_stock']),
                'recipientProduction': row_material.get(self.f['recipient_production']),
            }

            item['adjustment'] = self._unbuild_adjustment(row_material)

            is_last = idx == len(materiales_rows) - 1

            box_scans = list(box_scans_by_sku.get(sku, []))
            loose_unit_scan = loose_unit_by_sku.get(sku)
            if is_last:
                box_scans += box_scans_by_sku.get(None, [])
                loose_unit_scan = loose_unit_scan or loose_unit_by_sku.get(None)
            if box_scans:
                item['boxScans'] = box_scans
            if loose_unit_scan:
                item['looseUnitScan'] = loose_unit_scan

            item['distribution'] = self._unbuild_distribution(sku, row_material, pallets_by_sku, is_last)

            items.append(item)

        return items

    def _unbuild_bitacora(self, rows):
        """Inversa de build_grp_bitacora()."""
        return [{
            'at': self.unformat_fecha_evento(row_evento.get(self.f['field_fecha_evento'])),
            'type': self.unlist(row_evento.get(self.f['field_tipo_evento'], '')).lower().replace(' ', '_'),
            'detail': row_evento.get(self.f['field_detalle_evento']),
        } for row_evento in rows]

    def _unbuild_stages(self, rows):
        """Inversa de build_grp_stages()."""
        stages_data = {}
        for row_stage in rows:
            stage_key = self.inv_map_salida_phases.get(self.unlist(row_stage.get(self.f['field_stage_name'])))
            if not stage_key:
                continue

            stage_at = self.unformat_fecha_evento(row_stage.get(self.f['field_stage_at']))
            stage_by = row_stage.get(self.f['field_stage_by'])

            if stage_key == 'calculation':
                stages_data[stage_key] = {'generatedAt': stage_at, 'generatedBy': stage_by}
            else:
                stages_data[stage_key] = {'confirmedAt': stage_at, 'confirmedBy': stage_by}

            if stage_key == 'preparation':
                stages_data[stage_key]['startedAt'] = self.unformat_fecha_evento(row_stage.get(self.f['field_started_at']))
                stages_data[stage_key]['startedBy'] = row_stage.get(self.f['field_started_by'])

        return stages_data

    def _unbuild_recipient(self, row):
        """
        Inversa de build_answers_recipient(). finalContratista se guarda en
        dos catalogos independientes (obj_catalog_contratistas y el
        warehouse-dest via find_by_wh=True), cada uno solo si su busqueda
        encontro coincidencia, asi que se lee con fallback entre ambos.
        finalLocation es el location del warehouse-dest.
        """
        contratista_1_0 = row.get(self.f['obj_catalog_contratistas']) or {}
        contratista_wh_dest = row.get(self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID) or {}

        final_contratista = self.unlist(contratista_1_0.get(self.f['field_nombre_contratista'])) \
            or self.unlist(contratista_wh_dest.get(self.stk.WH.f['warehouse_dest']))

        return {
            'type': self.unlist(row.get(self.f['recipient_type'])),
            'name': row.get(self.f['field_supervisor']) or '',
            'finalContratista': final_contratista,
            'finalLocation': self.unlist(contratista_wh_dest.get(self.stk.WH.f['warehouse_location_dest'])),
        }

    def _unbuild_areas_generacion(self, row):
        """
        Area(s) (lista) y Generacion de vales (checkbox con una sola por
        Salida, se regresa en texto), en valor interno ("san_luis_potosi") y
        con los mismos nombres que build_answers_calculation(). Las Salidas
        anteriores a esos campos regresan [] y "".
        """
        areas = row.get(self.f['field_vale_auto_area']) or []
        return {
            'areasAlmacen': areas if isinstance(areas, list) else [areas],
            'generacionVales': self.unlist(row.get(self.f['field_generacion_vales'])) or '',
        }

    def _unbuild_tipo_vale(self, row):
        """
        Tipo de vale: "extraordinario" o "automático"; "" en las Salidas
        anteriores al campo.
        """
        return self.unlist(row.get(self.f['field_tipo_vale'])) or ''

    def _get_recipient_warehouse(self, row, final_contratista):
        """
        Regresa (warehouse, location) del almacen del contratista: el que se
        guardo en el registro (WAREHOUSE_LOCATION_DEST_OBJ_ID) o, si no se
        guardo, el que se encuentre en el catalogo de Warehouse Dest por su nombre.
        """
        contratista_wh_dest = row.get(self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID) or {}
        if not contratista_wh_dest and final_contratista:
            contratista_wh_dest = self.find_warehouse_dest_catalog(final_contratista, find_by_wh=True) or {}

        return (
            self.unlist(contratista_wh_dest.get(self.stk.WH.f['warehouse_dest'])),
            self.unlist(contratista_wh_dest.get(self.stk.WH.f['warehouse_location_dest'])),
        )

    def get_production_OS(self, final_contratista, wh_origen, tipos_tarea=None, date_from='2025-12-01'):
        """
        Cuenta las Ordenes de Servicio (FTTH y COBRE, cuenta de Admin) del
        contratista con fecha de liquidacion >= `date_from`, solo de los
        COPES configurados para el almacen origen (get_copes_to_filter) y cuyo
        Tipo de Tarea aplica material (get_tipos_tarea_aplica_material), igual
        que consultar_material_estimado.py. El contratista se identifica por
        el id_user de su conexion en el catalogo de Contratistas 1.0, que es
        el connection_id de la OS; las OS sin conexion (las que
        consultar_material_estimado.py asigna por expediente) no se cuentan.
        `tipos_tarea` permite pasar ya consultado get_tipos_tarea_aplica_material().

        Returns:
            list | None: [{form_id, tipo_tarea, total}], cuantas OS hay por forma y Tipo de Tarea, o None si el
            contratista no esta en el catalogo o no hay COPES para el almacen origen.
        """
        if not final_contratista:
            return None

        copes = list(self.get_copes_to_filter(wh_origen, es_salida=True).keys())
        if not copes:
            print(f"ADVERTENCIA: no hay COPES configurados para el almacen origen '{wh_origen}'")
            return None

        field_id_user = '5f344a0476c82e1bebc991d6'
        info_contratista = self._find_catalog_record(
            self.CATALOG_ID_CONTRATISTAS, self.f['field_nombre_contratista'], final_contratista,
            {'id_user': field_id_user}, rdOnly_fields=False, jwt_settings_key='JWT_ADMIN'
        ) or {}
        id_user = str(info_contratista.get(field_id_user) or '').strip()
        if not id_user.isdigit():
            print(f"ADVERTENCIA: no se encontro el id de conexion del contratista '{final_contratista}'")
            return None

        from pci_get_connection_api import CollectionConnection
        cr_admin = CollectionConnection(
            1259, self.settings, username=self.ADMIN_USER, api_key=self.ADMIN_APIKEY
        ).get_collections_connection()

        # Solo los Tipos de Tarea que aplican material, igual que
        # calcular_material_estimado(): bajante de su tecnologia u ONT (fibra) / modem (cobre)
        if tipos_tarea is None:
            tipos_tarea = self.get_tipos_tarea_aplica_material()
        tipos_tarea_ftth = [
            tipo for tipo, aplica in tipos_tarea.items()
            if 'Sí' in (aplica['aplica_bajante_fibra'], aplica['aplica_ont'])
        ]
        tipos_tarea_cobre = [
            tipo for tipo, aplica in tipos_tarea.items()
            if 'Sí' in (aplica['aplica_bajante_cobre'], aplica['aplica_modem'])
        ]

        query_production = {
            # Redundante con el $or por tecnologia, pero en el primer nivel permite usar el indice de form_id (si falla el hint)
            'form_id': {'$in': self.FORMS_ID_FTTH + self.FORMS_ID_COBRE},
            'deleted_at': {'$exists': False},
            'connection_id': int(id_user),
            'answers.f1054000a010000000000002': {'$in': copes},
            '$and': [
                {'$or': [
                    {'answers.f1054000a02000000000fa02': {'$gte': date_from}},
                    {'answers.5a1eecfbb43fdd65914505a1': {'$gte': date_from}},
                ]},
                {'$or': [
                    {
                        'form_id': {'$in': self.FORMS_ID_FTTH},
                        'answers.f1054000a010000000000021': {'$in': tipos_tarea_ftth},
                    },
                    {
                        'form_id': {'$in': self.FORMS_ID_COBRE},
                        'answers.f1054000a0100000000000a4': {'$in': tipos_tarea_cobre},
                    },
                ]},
            ],
        }

        # Se cuentan en Mongo: un contratista puede tener decenas de miles de OS y
        # bajarlas una por una tardaba ~40 s
        pipeline = [
            {'$match': query_production},
            {'$group': {
                '_id': {
                    'form_id': '$form_id',
                    # Igual que el $ifNull de get_records_orden_de_servicio()
                    'tipo_tarea': {'$ifNull': [
                        '$answers.f1054000a010000000000021', # tipo de tarea FTTH
                        '$answers.f1054000a0100000000000a4', # tipo de tarea COBRE
                    ]},
                },
                'total': {'$sum': 1},
            }},
        ]
        try:
            # Sin el hint Mongo elige otro indice y tarda casi el doble
            rows = list(cr_admin.aggregate(pipeline, hint={'connection_id': 1}))
        except OperationFailure as e:
            if e.code != 2: # 2 = BadValue: el indice del hint no existe
                raise
            print(f"ADVERTENCIA: no se pudo usar el indice connection_id, se consulta sin el: {e}")
            rows = list(cr_admin.aggregate(pipeline))

        return [{
            'form_id': row['_id']['form_id'],
            'tipo_tarea': row['_id'].get('tipo_tarea'),
            'total': row['total'],
        } for row in rows]

    def get_consumo_os_by_code(self, ordenes_servicio, tipos_tarea, kits_products):
        """
        Material consumido en las Ordenes de Servicio segun los Kits, con la
        misma logica que calcular_material_estimado() (get_kit_products_os y
        apply_regla_metraje de stock_ont_utils.py). La regla de metraje corre
        con un solo contador para todas las OS, mientras que material estimado
        la corre por lote de conexion/area/tecnologia; por eso el consumo en
        metros puede diferir un poco de la suma de los vales.

        Args:
            ordenes_servicio (list): resultado de get_production_OS().
            tipos_tarea (dict): get_tipos_tarea_aplica_material().
            kits_products (dict): get_kits().

        Returns:
            dict: {product_code: cantidad consumida}.
        """
        consumo_by_code = {}
        count_folios_metraje = {'fibra': 0, 'cobre': 0}
        for orden_servicio in ordenes_servicio:
            tipo_os = 'cobre' if orden_servicio['form_id'] in self.FORMS_ID_COBRE else 'fibra'
            list_productos, _ = self.get_kit_products_os(
                orden_servicio['form_id'], orden_servicio['tipo_tarea'], tipos_tarea, kits_products
            )
            for data_product in list_productos or []:
                # La regla de metraje se aplica folio por folio, por eso no se multiplica por el total
                cantidad_producto = sum(
                    self.apply_regla_metraje(
                        data_product.get('cantidad') or 0, data_product.get('unidad_medida'), tipo_os, count_folios_metraje
                    ) for _ in range(orden_servicio['total'])
                )
                product_code = str(data_product['clave_producto'])
                consumo_by_code[product_code] = consumo_by_code.get(product_code, 0) + cantidad_producto

        return {code: round(cantidad, 2) for code, cantidad in consumo_by_code.items()}

    def _fill_recipient_stock(self, row, items, final_contratista):
        """
        A los items cuyo recipientStock guardado sea 0 (o no exista) les
        asigna la existencia actual del sku en el almacen del contratista
        (get_stock_by_skus) menos el material que ya consumio en sus Ordenes de
        Servicio desde 2025-12-01 (get_production_OS + get_consumo_os_by_code).
        No se recorta a 0: un resultado negativo indica un descuadre entre lo
        surtido y lo instalado. El consumo es por product_code, asi que si dos
        skus comparten codigo a cada uno se le resta completo (igual que la
        merma en get_stock_by_skus).
        """
        skus_sin_stock = [item['sku'] for item in items if item.get('sku') and not item.get('recipientStock')]
        if not skus_sin_stock:
            return items

        warehouse, location = self._get_recipient_warehouse(row, final_contratista)
        if not warehouse or not location:
            print(f"ADVERTENCIA: no se encontro el almacen del contratista '{final_contratista}' para consultar su stock")
            return items

        # Se toma el product_code guardado en el registro; los que falten se consultan al catalogo
        product_code_by_sku = {}
        for row_material in row.get(self.bitacora_transportista_fields['grupo_desglose_empaque']) or []:
            producto = row_material.get(self.f['obj_products']) or {}
            sku = self.unlist(producto.get(self.f['field_sku']))
            if sku in skus_sin_stock and not product_code_by_sku.get(sku):
                product_code_by_sku[sku] = self.unlist(producto.get(self.f['field_product_code']))

        skus_sin_codigo = [sku for sku in skus_sin_stock if not product_code_by_sku.get(sku)]
        if skus_sin_codigo:
            product_code_by_sku.update(self.get_product_code_by_skus(skus_sin_codigo))

        stock_contratista = self.get_stock_by_skus(product_code_by_sku, warehouse, location)

        # Se consultan las OS del contratista con fecha de liquidacion >= 2025-12-01
        origen = row.get(self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID) or {}
        wh_origen = self.unlist(origen.get(self.stk.WH.f['warehouse_location']))
        tipos_tarea = self.get_tipos_tarea_aplica_material()
        production_OS = self.get_production_OS(final_contratista, wh_origen, tipos_tarea, '2025-12-01')
        consumo_by_code = self.get_consumo_os_by_code(production_OS, tipos_tarea, self.get_kits()) if production_OS else {}

        for item in items:
            sku = item.get('sku')
            if sku in stock_contratista and not item.get('recipientStock'):
                item['recipientStock'] = self.round_qty(
                    stock_contratista[sku] - consumo_by_code.get(str(product_code_by_sku.get(sku)), 0)
                )

        return items

    def _unbuild_delivery(self, row):
        """Inversa de build_answers_delivery()."""
        is_foranea = self._unformat_delivery_type(row.get(self.f['delivery_type']))

        signature = {
            'file_url': row.get(self.f['field_delivery_signature'], []),
            'capturedAt': self.unformat_fecha_evento(row.get(self.f['field_delivery_signature_at'])),
            'capturedVia': self.unlist(row.get(self.f['captured_via'])),
        }
        confirmed_at = self.unformat_fecha_evento(row.get(self.f['field_delivery_signature_at']))
        confirmed_by = self.unlist(row.get(self.f['confirmed_by']))

        delivery = {
            'isForanea': is_foranea,
            'estimatedDeliveryDate': self.unlist(row.get(self.f['field_delivery_estimated_date'])),
            'dispatchInfoSetAt': self.unformat_fecha_evento(row.get(self.f['dispatch_info_at'])),
            'dispatchInfoSetBy': self.unlist(row.get(self.f['dispatch_info_by'])),
        }

        if is_foranea is False:
            delivery['local'] = {
                'signature': signature,
                'confirmedAt': confirmed_at,
                'confirmedBy': confirmed_by,
            }
        elif is_foranea is True:
            delivery['transit'] = {
                'evidence': {
                    'material': row.get(self.f['field_delivery_ev_material'], []),
                    'vehicle': row.get(self.f['field_delivery_ev_transport'], []),
                    'plates': row.get(self.f['field_delivery_ev_plates'], []),
                    'ine': row.get(self.f['field_delivery_ev_ine'], []),
                    'license': row.get(self.f['field_delivery_ev_license'], []),
                },
                'driverSignature': dict(signature, name=self.unlist(
                    (row.get(self.f['obj_ubi_transportista']) or {}).get(self.f['field_nombre_transportista'])
                ) or ''),
                'confirmedAt': confirmed_at,
                'confirmedBy': confirmed_by,
            }
            delivery['supervisorReview'] = {
                'evidence': {
                    'securitySeal': row.get(self.f['field_supervisor_ev_security_seal'], []),
                    'wrap': row.get(self.f['field_supervisor_ev_wrap'], []),
                    'printedVoucher': row.get(self.f['field_supervisor_ev_printed_voucher'], []),
                },
                'confirmedAt': self.unformat_fecha_evento(row.get(self.f['field_supervisor_at'])),
                'confirmedBy': self.unlist(row.get(self.f['field_supervisor_by'])),
            }
            delivery['finalDelivery'] = {
                'signature': {
                    'file_url': row.get(self.f['field_final_delivery_signature'], []),
                    'capturedAt': self.unformat_fecha_evento(row.get(self.f['field_final_delivery_captured_at'])),
                    'capturedVia': self.unlist(row.get(self.f['field_final_delivery_captured_via'])),
                },
                'confirmedAt': self.unformat_fecha_evento(row.get(self.f['field_final_delivery_at'])),
                'confirmedBy': self.unlist(row.get(self.f['field_final_delivery_by'])),
            }

        return delivery

    def consultar_salida_materiales(self):
        """
        Recibe el `id` (folio) en self.data, consulta la forma de Salida de
        Material y regresa la informacion respetando la misma estructura del
        payload que recibe salida_de_materiales() en salida_de_materiales.py.
        """
        folio = self.data.get('folio')
        if not folio:
            self.LKFException("No se recibio el id/folio de la Salida de Material a consultar")

        record = self.get_salida_by_folio(folio)
        if not record:
            self.LKFException(f"No se encontro ninguna Salida de Material con folio '{folio}'")
        row = record.get('answers') or {}

        origen = row.get(self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID) or {}
        recipient = self._unbuild_recipient(row)

        resultado = {
            'folio': folio,
            'createdAt': self.format_created_at(record.get('created_at')),
            'runId': '',
            'stage': self.inv_map_salida_stages.get(self.unlist(row.get(self.f['field_status_transferencia']))),
            'originWarehouse': self.unlist(origen.get(self.stk.WH.f['warehouse_location'])),
            'recipient': recipient,
            **self._unbuild_areas_generacion(row),
            'tipoVale': self._unbuild_tipo_vale(row),
            'items': self._fill_recipient_stock(row, self._unbuild_items(row), recipient.get('finalContratista')),
            'events': self._unbuild_bitacora(row.get(self.f['field_grp_bitacora']) or []),
            'delivery': self._unbuild_delivery(row),
        }
        resultado['requestExternalSignature'] = bool(self.get_record_firma_externa(record.get('folio'), 'salida'))
        resultado.update(self._unbuild_stages(row.get(self.f['field_grp_stages']) or []))

        return resultado

if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv, use_api=True)
    stock_obj.console_run()

    resultado_salida = stock_obj.consultar_salida_materiales()
    print('+++ resultado_salida =', resultado_salida)

    if not stock_obj.current_record:
        stock_obj.HttpResponse({"data": resultado_salida})
