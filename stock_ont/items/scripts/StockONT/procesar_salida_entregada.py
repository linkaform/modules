# -*- coding: utf-8 -*-
"""
Workflow de la forma de Salida de Material (FORM_ID_SALIDAS).

Se ejecuta al guardar la Salida. Cuando el registro ya esta 'entregado'
(por actualizar_salida_de_materiales.py con stage 'delivered', o por la
firma externa en actualizar_firma_externa.py) genera el traspaso de stock en
STOCK_ONE_MANY_ONE y el Vale de Materiales, a partir de las respuestas
guardadas del registro.
"""
import re, sys, simplejson
from bson import ObjectId
from consultar_salida_de_materiales import Stock
from account_settings import *

class Stock(Stock):
    """docstring for Stock"""
    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)
        # En el workflow no llega payload del front: self.data se arma desde
        # el registro en procesar_salida_entregada().
        self.data = {}

    def build_data_from_record(self):
        """
        Arma en self.data lo que usan el traspaso y el Vale (folio e items),
        con la misma estructura del payload del front, a partir de las
        respuestas del registro (inversa de build_grp_materiales_salida, ver
        consultar_salida_de_materiales.py). nsNeed no se usa aqui, por eso no
        se consulta.
        """
        items = self._unbuild_items(self.answers, ns_need_by_sku={})
        # Un solo search_catalog para todos los skus (traspaso y Vale).
        self.prefetch_material_catalog([item.get('sku') for item in items])
        self.data = {'folio': self.folio, 'items': items}

    def build_answers_stock_one_many_one(self, answers_salida):
        """
        Arma las respuestas para el nuevo registro de salida en
        STOCK_ONE_MANY_ONE. El almacen origen y el destino (el del
        finalContratista, ver build_answers_recipient) se toman de las
        respuestas de la Salida; los items salen de self.data.

        Args:
            answers_salida (dict): respuestas de la Salida.

        Returns:
            dict: respuestas {field_id: valor} para STOCK_ONE_MANY_ONE, sin
                `move_group` (lo arma post_stock_one_many_one_split).
        """
        return {
            self.f['fecha_recepcion']: self.today_str(date_format='datetime'),
            self.f['stock_status']: 'to_do',
            self.f['stock_move_comments']: f"Salida entregada - Salida de Material {self.data.get('folio')}",
            self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID: answers_salida.get(self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID),
            self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID: answers_salida.get(self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID),
        }

    def existe_traspaso_salida(self):
        """
        True si ya hay un registro en STOCK_ONE_MANY_ONE generado por la entrega
        de esta Salida (se identifica por el comentario que arma
        build_answers_stock_one_many_one). Evita duplicar el movimiento de
        stock si el workflow se reintenta despues de que fallo el Vale.
        """
        comentario = f"Salida entregada - Salida de Material {self.data.get('folio')}"
        return bool(self.cr.find_one({
            'form_id': self.STOCK_ONE_MANY_ONE,
            'deleted_at': {'$exists': False},
            f"answers.{self.f['stock_move_comments']}": {'$regex': f"^{re.escape(comentario)}( \\(ONTs .*\\))?$"},
        }, {'_id': 1}))

    def generar_traspaso_stock_one_many_one(self, answers_salida):
        answers_stock_one_many_one = self.build_answers_stock_one_many_one(answers_salida)
        return self.post_stock_one_many_one_split(answers_stock_one_many_one, {
            "process": "Salida de Material",
            "action": "Generar Salida por Entrega de Material",
            "script": "procesar_salida_entregada.py",
            "function": "procesar_salida_entregada",
        })

    def build_grp_materiales_vale(self):
        """
        Arma el grupo repetitivo de materiales del Vale de Materiales: una
        fila por sku con la cantidad entregada (misma regla que el traspaso,
        ver get_delivered_quantity). Se omiten los items sin cantidad entregada.

        Returns:
            list[dict]: filas para el campo self.f['field_vale_grp_materiales'].
        """
        materiales_by_sku = {}
        for item in self.data.get('items', []):
            sku = item.get('sku')
            cantidad = self.get_delivered_quantity(item)
            if not cantidad:
                continue

            if sku not in materiales_by_sku:
                info_catalog_sku = self.find_material_catalog_sku(sku, field_as_select=[self.f['field_product_code']])
                if not info_catalog_sku:
                    print(f"ADVERTENCIA: no se encontro el sku '{sku}' en el catalogo")
                    continue

                materiales_by_sku[sku] = {
                    self.f['obj_vale_sku']: {
                        self.f['field_product_code']: info_catalog_sku.get(self.f['field_product_code']),
                        self.f['field_sku']: info_catalog_sku.get(self.f['field_sku']),
                        self.f['field_product_name']: info_catalog_sku.get(self.f['field_product_name']),
                        self.f['tipo_material']: info_catalog_sku.get(self.f['tipo_material']),
                        self.f['field_unidad_medida']: info_catalog_sku.get(self.f['field_unidad_medida']),
                    },
                    self.f['field_vale_cantidad']: 0,
                }

            materiales_by_sku[sku][self.f['field_vale_cantidad']] = self.round_qty(
                materiales_by_sku[sku][self.f['field_vale_cantidad']] + cantidad
            )

        return list(materiales_by_sku.values())

    def build_answers_vale_materiales(self, answers_salida):
        """
        Arma las respuestas del Vale de Materiales a partir de las respuestas
        de la Salida: contratista y almacenes (se copia el contenido con los
        ids de grupo del Vale, los campos internos son los mismos) y los datos
        del calculo (periodo/areas/tecnologias/No. Instalaciones, mismo id en
        ambas formas).

        Args:
            answers_salida (dict): respuestas de la Salida.

        Returns:
            dict: respuestas {field_id: valor} para FORM_ID_VALES_MATERIALES.
        """
        answers_vale = {
            self.f['field_vale_fecha_corte']: self.today_str(),
            self.f['obj_vale_contratista']: answers_salida.get(self.f['obj_catalog_contratistas']),
            self.f['obj_vale_wh_origen']: answers_salida.get(self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID),
            self.f['obj_vale_wh_destino']: answers_salida.get(self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID),
            self.f['field_vale_grp_materiales']: self.build_grp_materiales_vale(),
        }
        for field_key in ('field_vale_periodo', 'field_vale_area', 'field_vale_tecnologia', 'field_vale_num_instalaciones'):
            answers_vale[self.f[field_key]] = answers_salida.get(self.f[field_key])

        return answers_vale

    def get_next_folio_vale(self):
        """
        Siguiente folio del Vale de Materiales: ultimo folio numerico + 1 a 8
        digitos (mismo criterio que get_last_record_vale() en
        infosync_scripts/PCI/crear_vales_de_materiales.py). Los Vales viven en
        la BD de Admin (1259), por eso se consulta con su conexion.
        """
        from pci_get_connection_api import CollectionConnection
        cr_admin = CollectionConnection(
            1259, self.settings, username=self.ADMIN_USER, api_key=self.ADMIN_APIKEY
        ).get_collections_connection()

        last_record_vale = cr_admin.find_one(
            {'form_id': self.FORM_ID_VALES_MATERIALES, 'deleted_at': {'$exists': False}},
            {'folio': 1},
            sort=[('created_at', -1)]
        )
        try:
            last_folio = int((last_record_vale or {}).get('folio', 0))
        except (TypeError, ValueError):
            last_folio = 0
        return str(last_folio + 1).zfill(8)

    def crear_vale_materiales(self, answers_salida):
        """
        Crea el registro de Vale de Materiales (FORM_ID_VALES_MATERIALES) por
        la entrega de la Salida.

        Returns:
            dict: respuesta de `lkf_api.post_forms_answers`.
        """
        metadata = self.lkf_api.get_metadata(self.FORM_ID_VALES_MATERIALES, user_id=self.record_user_id)
        metadata.update({
            'properties': {
                "device_properties": {
                    "system": "Script",
                    "process": "Salida de Material",
                    "action": "Crear Vale de Materiales por Entrega de Material",
                    "script": "procesar_salida_entregada.py",
                    "module": "stock_ont",
                    "function": "procesar_salida_entregada",
                    "folio_salida": self.data.get('folio'),
                }
            },
            'answers': self.build_answers_vale_materiales(answers_salida),
        })
        metadata['folio'] = self.get_next_folio_vale()
        return self.lkf_api.post_forms_answers(metadata, jwt_settings_key='JWT_ADMIN')

    def get_error_response(self, resp):
        """
        Mensaje de error legible de una respuesta de `post_forms_answers`.
        """
        if not resp:
            return 'Sin respuesta del servidor'
        resp_json = resp.get('json') or {}
        if isinstance(resp_json, dict):
            for key in ('error', 'message', 'msg', 'detail'):
                if resp_json.get(key):
                    return f"(status {resp.get('status_code')}) {resp_json.get(key)}"
        return f"(status {resp.get('status_code')}) {simplejson.dumps(resp_json or resp, default=str)}"

    def build_comentario_registro(self, nombre, resp):
        """
        Una linea de comentario por registro creado: el folio si se creo (201)
        o el error correspondiente.
        """
        if resp and resp.get('status_code') == 201:
            folio = (resp.get('json') or {}).get('folio')
            return f"{nombre} creado con folio {folio}"
        return f"Error al crear {nombre}: {self.get_error_response(resp)}"

    def build_comentarios_traspaso(self, resp_stock):
        """
        Comentarios de los registros de STOCK_ONE_MANY_ONE que genero
        post_stock_one_many_one_split: uno por cada producto de ONTs y uno del
        material.
        """
        comentarios = []
        for resp_ont in resp_stock.get('onts') or []:
            comentarios.append(self.build_comentario_registro('Traspaso de ONTs', resp_ont))
        if resp_stock.get('materiales'):
            comentarios.append(self.build_comentario_registro('Traspaso de material', resp_stock['materiales']))
        if not comentarios and resp_stock.get('status_code') != 201:
            comentarios.append(f"Error al generar el traspaso de stock: {self.get_error_response(resp_stock)}")
        return comentarios

    def update_salida(self, comentarios, folio_vale=None):
        """
        Guarda los comentarios del proceso (y el folio del Vale si se genero)
        directo en Mongo (por _id del registro), para no volver a guardar la
        Salida via API y disparar de nuevo este workflow.
        """
        values = {f"answers.{self.f['field_salida_comentarios_entrega']}": '\n'.join(comentarios)}
        if folio_vale:
            values[f"answers.{self.f['field_salida_folio_vale']}"] = folio_vale
        return self.cr.update_one({'_id': ObjectId(self.record_id)}, {'$set': values})

    def procesar_salida_entregada(self):
        """
        Genera el traspaso de stock y el Vale de Materiales de la Salida que
        disparo el workflow, solo si esta 'entregado' y aun no tiene folio de
        Vale. El folio del Vale es la marca de que la entrega ya se proceso:
        el workflow corre en cada guardado y asi no se duplican el traspaso ni
        el Vale al volver a editar una Salida ya entregada.

        Returns:
            dict: resultado del proceso ('skipped' con el motivo si no aplica).
        """
        answers_salida = self.answers
        status = self.unlist(answers_salida.get(self.f['field_status_transferencia']))
        if status != self.map_salida_stages['delivered']:
            return {'skipped': f"La Salida {self.folio} no esta entregada (estatus '{status}')"}
        if answers_salida.get(self.f['field_salida_folio_vale']):
            return {'skipped': f"La Salida {self.folio} ya tiene Vale de Materiales; la entrega ya se proceso"}

        if not answers_salida.get(self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID):
            self.LKFException(
                f"La Salida de Material {self.folio} no tiene almacen destino del contratista, "
                "no se puede generar el traspaso de stock"
            )

        self.build_data_from_record()

        resultado = {}
        comentarios = []
        if self.existe_traspaso_salida():
            resultado['stock_one_many_one'] = 'El traspaso de esta Salida ya se habia generado'
            comentarios.append('El traspaso de stock de esta Salida ya se habia generado previamente')
        else:
            resp_stock = self.generar_traspaso_stock_one_many_one(answers_salida)
            resultado['stock_one_many_one'] = resp_stock
            comentarios.extend(self.build_comentarios_traspaso(resp_stock))
            if resp_stock.get('status_code') != 201:
                # Sin folio de Vale, el workflow se reintenta en el siguiente guardado.
                self.update_salida(comentarios)
                self.LKFException(
                    f"Ocurrio un error al generar la salida del Stock de la Salida {self.folio}: {simplejson.dumps(resp_stock, default=str)}"
                )

        resp_vale = self.crear_vale_materiales(answers_salida)
        resultado['vale_materiales'] = resp_vale
        comentarios.append(self.build_comentario_registro('Vale de Materiales', resp_vale))
        if resp_vale.get('status_code') != 201:
            # El traspaso ya se genero y no se revierte: solo se reporta el error.
            self.update_salida(comentarios)
            self.LKFException(
                f"Se genero la salida del Stock de la Salida {self.folio} pero ocurrio un error al crear "
                f"el Vale de Materiales: {simplejson.dumps(resp_vale, default=str)}"
            )

        folio_vale = (resp_vale.get('json') or {}).get('folio')
        self.update_salida(comentarios, folio_vale=folio_vale)
        resultado['folio_vale'] = folio_vale
        resultado['comentarios'] = comentarios
        return resultado

if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv)
    stock_obj.console_run()
    resultado = stock_obj.procesar_salida_entregada()
    print('+++ procesar_salida_entregada =', simplejson.dumps(resultado, default=str))
