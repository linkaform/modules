# -*- coding: utf-8 -*-
import sys
from salida_de_materiales import Stock
from account_settings import *

class Stock(Stock):
    """docstring for Stock"""
    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)
        self.inv_map_salida_phases = {v: k for k, v in self.map_salida_phases.items()}

        # Permiso de la tabla de SIGA (seccion Salidas) que se necesita para
        # pasar la Salida a cada estatus, segun lo definido con operaciones.
        self.map_salida_stage_action = {
            'pending_authorization': 'authorize_voucher',
            'voucher_generated': 'authorize_voucher',
            'in_preparation': 'prepare_material',
            'ready_to_deliver': 'prepare_material',
            'awaiting_local_delivery': 'confirm_local_delivery',
            'awaiting_transit': 'capture_dispatch',
            'awaiting_supervisor_review': 'confirm_transit',
            'awaiting_final_delivery': 'confirm_transit',
            'delivered': 'confirm_final_delivery',
        }

        # super_admin puede pasar a cualquier estatus
        self.salida_full_access_roles = ('super_admin',)
        roles_op = ('wh_operator_puebla', 'wh_operator_camarones')
        # national_admin tiene los mismos permisos que warehouse_coordinator
        roles_aa = ('wh_admin_assistant_puebla', 'wh_admin_assistant_camarones')
        self.map_salida_action_roles = {
            'authorize_voucher': ('warehouse_coordinator', 'national_admin') + roles_aa,
            'prepare_material': roles_op,
            'confirm_local_delivery': roles_op,
            'capture_dispatch': roles_op,
            'confirm_transit': roles_op,
            'confirm_final_delivery': (),
        }

        # Almacen de cada rol de WH; los roles sin almacen no se restringen por almacen
        self.map_salida_role_location = {
            'wh_operator_puebla': 'PCI Puebla',
            'wh_operator_camarones': 'Camarones',
            'wh_admin_assistant_puebla': 'PCI Puebla',
            'wh_admin_assistant_camarones': 'Camarones',
        }

    def get_salida_role(self, allowed_roles=None):
        """
        Rol de SIGA del usuario: primero los de administracion (mismo orden
        que is_user_admin), luego national_admin y despues los grupos de WH.
        Cada grupo es un GET a la API, asi que con `allowed_roles` se deja de
        consultar en cuanto ninguno de los grupos restantes daria permiso: el
        resultado (permitido o no) es el mismo que revisando todos.

        Returns:
            str | None: rol, 'no_user_found' sin jwt valido, '' si no esta en
                ningun grupo, o None si se corto porque ya no podia tener un
                rol de `allowed_roles`.
        """
        if not self.current_user_id:
            return 'no_user_found'

        ordered_groups = self.siga_admin_groups \
            + [('national_admin', self.id_group_national_admin)] \
            + self.siga_wh_operator_groups + self.siga_wh_manager_groups + self.siga_wh_admin_assistant_groups

        for idx, (role, id_group) in enumerate(ordered_groups):
            if allowed_roles is not None and not any(r in allowed_roles for r, _ in ordered_groups[idx:]):
                return None
            if self.current_user_id in self._get_users_group(id_group):
                return role

        return ''

    def validate_salida_permission(self, answers_record):
        """
        Valida que el rol del usuario pueda pasar la Salida al estatus enviado
        (`self.data['stage']`) y que sea del almacen de origen. Se valida el
        almacen guardado en la BD y el del payload, porque
        build_answers_salida() reemplaza el almacen origen.

        Args:
            answers_record (dict): answers del registro guardado.

        Returns:
            dict | None: respuesta 403 si no tiene permiso, None si pasa.
        """
        stage = self.data.get('stage')
        action = self.map_salida_stage_action.get(stage)
        action_roles = self.map_salida_action_roles[action] if action else ()

        role = self.get_salida_role(allowed_roles=self.salida_full_access_roles + action_roles)
        if role in self.salida_full_access_roles:
            return None

        if role not in action_roles:
            # role None: se corto la busqueda de grupos, no tiene un rol con permiso.
            desc_role = f"El rol '{role}'" if role is not None else "El usuario"
            return {
                'status_code': 403,
                'msg': f"{desc_role} no puede pasar Salidas de Material a '{stage}'"
            }

        # Todos los permisos de Salidas se validan contra el almacen origen:
        # el destino es del contratista y no se controla una vez entregado.
        almacen_guardado = answers_record.get(self.stk.WH.WAREHOUSE_LOCATION_OBJ_ID) or {}
        locations = [
            self.unlist(almacen_guardado.get(self.stk.WH.f['warehouse_location'])),
            self.data.get('originWarehouse'),
        ]

        location_role = self.map_salida_role_location.get(role)
        for location in locations:
            if location_role and location != location_role:
                return {
                    'status_code': 403,
                    'msg': f"Usuario no autorizado para operar Salidas de Material del almacen '{location}'"
                }

        return None

    def patch_salida_materiales(self, record_id, answers):
        """
        Actualiza el registro existente en la forma de Salida de Material
        (form_id FORM_ID_SALIDAS) con las respuestas ya armadas.

        Args:
            record_id: _id del registro a actualizar.
            answers (dict): respuestas {field_id: valor} a guardar.

        Returns:
            dict: respuesta de `lkf_api.patch_record`.
        """
        metadata = self.lkf_api.get_metadata(self.FORM_ID_SALIDAS, user_id=self.record_user_id)
        metadata.update({
            'properties': {
                "device_properties": {
                    "system": "Script",
                    "process": "Salida de Material",
                    "action": "Actualizar Salida de Material",
                    "script": "actualizar_salida_de_materiales.py",
                    "module": "stock_ont",
                    "function": "actualizar_salida_materiales",
                }
            },
            'answers': answers,
        })
        return self.lkf_api.patch_record(metadata, record_id=record_id)

    def build_grp_stages_merge(self, existing_rows):
        """
        A diferencia de build_grp_stages() (que reconstruye calculation/
        authorization/preparation desde cero a partir de self.data), aqui se
        conservan las fases ya guardadas en la forma (existing_rows, tal cual
        se leyeron de la BD) y solo se sobreescribe o agrega la(s) fase(s)
        que vengan en self.data en esta edicion.

        Args:
            existing_rows (list[dict]): filas de field_grp_stages ya guardadas.

        Returns:
            list[dict]: filas para el campo field_grp_stages.
        """
        phases_by_key = {}
        for row_stage in existing_rows:
            phase_key = self.inv_map_salida_phases.get(self.unlist(row_stage.get(self.f['field_stage_name'])))
            if phase_key:
                phases_by_key[phase_key] = row_stage

        for stage, name_stage in self.map_salida_phases.items():
            data_stage = self.data.get(stage)
            if not data_stage:
                continue
            row_stage = self._build_stage_row(stage, name_stage, data_stage)
            if row_stage:
                phases_by_key[stage] = row_stage

        return [phases_by_key[stage] for stage in self.map_salida_phases if stage in phases_by_key]

    def keep_saved_fields(self, answers_salida, original_answers):
        """
        patch_record reemplaza todos los answers, y el front no manda los
        datos del calculo (periodo/areas/tecnologias/No. Instalaciones/Area(s)/
        Generacion de vales), el Tipo de vale ni el
        folio del Vale de Materiales generado; se toman del registro guardado
        para que no se pierdan en el patch.

        Args:
            answers_salida (dict): respuestas ya armadas de la Salida (se modifica).
            original_answers (dict): answers del registro antes del patch.
        """
        for field_key in ('field_vale_periodo', 'field_vale_area', 'field_vale_tecnologia',
                          'field_vale_num_instalaciones', 'field_salida_folio_vale',
                          'field_vale_auto_area', 'field_generacion_vales', 'field_tipo_vale'):
            field_id = self.f[field_key]
            if field_id not in answers_salida and field_id in original_answers:
                answers_salida[field_id] = original_answers[field_id]

        # Generacion de vales es checkbox; las Salidas de cuando era selector la tienen en texto
        field_generacion = self.f['field_generacion_vales']
        if isinstance(answers_salida.get(field_generacion), str):
            answers_salida[field_generacion] = [answers_salida[field_generacion]] if answers_salida[field_generacion] else []

    def actualizar_salida_materiales(self):
        """
        Recibe en self.data el `id` (folio) del registro a editar (mas el
        resto del payload con la misma estructura que salida_de_materiales()),
        y actualiza la forma via patch_record. `items`, `delivery`, `events`,
        `stage` y el almacen origen se reemplazan por completo con lo que
        venga en self.data; las fases (calculation/authorization/preparation)
        se conservan y solo se agrega/actualiza la(s) que vengan en este
        payload (ver build_grp_stages_merge). Al pasar a entregado, el
        traspaso de stock y el Vale los genera el workflow
        procesar_salida_entregada.py.
        """
        folio = self.data.get('folio')
        if not folio:
            self.LKFException("No se recibio el id/folio de la Salida de Material a actualizar")

        folio_query = str(folio) if isinstance(folio, (int, float)) else folio
        record = self.get_record_by_folio(folio_query, self.FORM_ID_SALIDAS)
        if not record:
            self.LKFException(f"No se encontro ninguna Salida de Material con folio '{folio}'")

        original_answers = record.get('answers', {})

        resp_permiso = self.validate_salida_permission(original_answers)
        if resp_permiso:
            return resp_permiso
        existing_stage_rows = original_answers.get(self.f['field_grp_stages']) or []
        existing_status = self.unlist(original_answers.get(self.f['field_status_transferencia']))

        answers_salida = self.build_answers_salida(saved_answers=original_answers)
        answers_salida[ self.f['field_grp_stages'] ] = self.build_grp_stages_merge(existing_stage_rows)
        self.keep_saved_fields(answers_salida, original_answers)

        # El traspaso de stock y el Vale de Materiales los genera el workflow
        # de la forma de Salidas (procesar_salida_entregada.py) al guardarse
        # entregada. Aqui solo se valida que tenga almacen destino para que
        # el workflow pueda generar el traspaso.
        status_entregado = self.map_salida_stages['delivered']
        pasa_a_entregado = answers_salida[ self.f['field_status_transferencia'] ] == status_entregado \
            and existing_status != status_entregado
        if pasa_a_entregado and not answers_salida.get(self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID):
            self.LKFException(
                f"No se encontro el almacen destino del contratista '{(self.data.get('recipient') or {}).get('finalContratista')}', "
                "no se puede generar el traspaso de la Salida de Material"
            )

        resp_actualizar = self.patch_salida_materiales(record['_id'], answers_salida)

        if self.data.get('requestExternalSignature'):
            resp_firma = self.create_record_firma_externa(record.get('folio'), 'salida', 'actualizar_salida_de_materiales.py')
            if resp_firma:
                resp_actualizar['firma_externa'] = resp_firma

        return resp_actualizar

if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv)
    stock_obj.console_run()
    resp_actualizar_salida = stock_obj.actualizar_salida_materiales()
    stock_obj.HttpResponse({"data": resp_actualizar_salida})
