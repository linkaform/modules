# -*- coding: utf-8 -*-
import sys, re, time, simplejson
from datetime import datetime
from salida_de_materiales import Stock
from consultar_material_estimado import Stock as MaterialEstimadoStock
from account_settings import *

class Stock(Stock):
    """docstring for Stock"""
    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)

        # Instancia aparte (mismo patron que self.accs/self.stk en
        # stock_ont_utils.py) para reusar el calculo de material estimado sin
        # heredar dos veces de stock_ont_utils.Stock.
        self.material_estimado = MaterialEstimadoStock(self.settings, sys_argv=self.sys_argv, use_api=self.use_api)
        # Este script siempre necesita el reporte agrupado por contratista,
        # sin depender de que el payload de entrada lo haya mandado.
        self.material_estimado.data['tipo_reporte'] = 'vale_por_contratista'

        self.user_authorized, self.user_in_group = self.authorized_generar_salidas()
        print(f'--- authorized = {self.user_authorized} in_group = {self.user_in_group}')

    def authorized_generar_salidas(self):
        """
        Solo la cuenta siga_materiales puede generar las salidas por
        contratista; ningun otro usuario ni grupo (admins incluidos).
        """
        if self.is_user_siga_materiales():
            return True, 'siga_materiales'
        return False, ''

    def generar_id_salida(self):
        """
        Folio unico para el vale creado (se usa despues para localizarlo via
        actualizar_salida_de_materiales.py / consultar_salida_de_materiales.py).

        TODO: confirmar si el front espera un formato de `id` especifico
        (aqui solo se genera uno unico, con el mismo prefijo "SAL-" que se
        vio en el payload de ejemplo).
        """
        return f"SAL-{datetime.now().strftime('%Y-%m-%d')}-{time.time_ns()}"

    def get_tecnologias_vale(self, vale):
        """
        Tecnologias del vale por generar, en MAYUSCULAS como se guardan en la
        Salida (calculation.tecnologias = "FIBRA, COBRE", ver
        build_vale_por_contratista()). Si no vienen, las del filtro `tecnologia`.
        """
        tecnologias = (vale.get('calculation') or {}).get('tecnologias') or ''
        if isinstance(tecnologias, str):
            tecnologias = tecnologias.split(',')
        tecnologias = {t.strip().upper() for t in tecnologias if isinstance(t, str) and t.strip()}
        if not tecnologias:
            filtro, _ = self.material_estimado.get_tecnologia_filtro()
            tecnologias = {t.upper() for t in filtro}
        return sorted(tecnologias)

    def existe_salida_pendiente(self, nombre_contratista, periodo, location=None, tecnologias=None):
        """
        Busca una Salida de Material (FORM_ID_SALIDAS) no entregada del mismo
        contratista y periodo, para no duplicarla al generar una salida
        individual. El contratista se guarda en dos catalogos
        (ver build_answers_recipient() / _unbuild_recipient()), por eso el $or.
        Con `location` (salida por tecnico) solo cuenta la Salida de esa Location,
        para que la de un tecnico no bloquee la de los demas del mismo contratista.
        Con `tecnologias` (["FIBRA", "COBRE"]) solo cuenta la Salida que comparta
        alguna, para que la de fibra no bloquee la de cobre. La Salida guarda la
        tecnologia como texto ("FIBRA, COBRE", en cualquier orden), por eso se
        compara por palabra; las Salidas sin tecnologia (anteriores a este
        campo) cuentan siempre, porque no se sabe de cual son.

        Returns:
            str | None: folio de la salida encontrada.
        """
        if not nombre_contratista or not periodo:
            return None

        query_answers = {
            f"answers.{self.f['field_status_transferencia']}": {"$ne": "entregado"},
            f"answers.{self.f['field_vale_periodo']}": periodo,
            '$or': [
                {f"answers.{self.f['obj_catalog_contratistas']}.{self.f['field_nombre_contratista']}": nombre_contratista},
                {f"answers.{self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID}.{self.stk.WH.f['warehouse_dest']}": nombre_contratista},
            ],
        }
        if location:
            query_answers[f"answers.{self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID}.{self.stk.WH.f['warehouse_location_dest']}"] = location
        if tecnologias:
            field_tecnologia = f"answers.{self.f['field_vale_tecnologia']}"
            regex_tecnologias = [re.compile(rf'\b{re.escape(t)}\b', re.IGNORECASE) for t in tecnologias]
            # Va en $and porque query_answers ya tiene un $or (contratista)
            query_answers['$and'] = [{'$or': [
                {field_tecnologia: {'$in': regex_tecnologias}},
                {field_tecnologia: {'$in': [None, '', []]}},  # no existe, null o vacio
            ]}]

        salida = next(iter(self.get_records(
            form_id=self.FORM_ID_SALIDAS, query_answers=query_answers, select_columns=['folio']
        ).limit(1)), None)

        return salida.get('folio') if salida else None

    def post_firmas_externas(self, firmas_externas):
        """
        Crea de golpe los registros de Firmas de Usuarios Externos
        (FORM_FIRMAS_EXTERNAS) de todos los vales creados, en lugar de uno a
        uno como en salida_de_materiales().

        Args:
            firmas_externas (list[dict]): metadatas armadas con
                build_metadata_firma_externa().

        Returns:
            respuesta de `lkf_api.post_forms_answers_list`, o None si no hay
            registros por crear.
        """
        if not firmas_externas:
            return None
        return self.lkf_api.post_forms_answers_list(firmas_externas, jwt_settings_key='APIKEY_JWT_KEY')

    def generar_salidas_por_contratista(self):
        """
        Calcula el material estimado agrupado por contratista (tipo_reporte
        'vale_por_contratista', ver build_vale_por_contratista() en
        consultar_material_estimado.py) y crea un registro de Salida de
        Material (FORM_ID_SALIDAS) por cada vale generado, reutilizando
        build_answers_salida()/post_salida_materiales() de
        salida_de_materiales.py.

        Solo se toman en cuenta los vales cuya creacion respondio
        status_code == 201; el resto se descarta tanto de `individual` como
        de `grouped_by_sku` (ver build_individual_and_grouped_response()).

        Con `recipients` ([{finalContratista, finalLocation}], ver
        get_filtro_recipients() en consultar_material_estimado.py) solo se generan
        las salidas de esos contratistas y, de los de tecnicos propios con
        finalLocation, solo las de esos tecnicos; sin finalLocation (o con
        "Almacen Fibra") se toman todas las OS del contratista. Por compatibilidad
        siguen aceptandose las listas sueltas `finalContratista` / `contratistas`
        / `contratista` y `finalLocation` / `tecnicos` (los tecnicos aplican a
        todos los contratistas). Con `areas` (lista, como se muestran: "SAN LUIS
        POTOSI") solo se toman en cuenta las Ordenes de Servicio de esas areas,
        y con `tecnologia` ("fibra", "cobre", "all" o vacio = all) solo las
        formas de Orden de Servicio de esa tecnologia.
        Si vienen varios se combinan:
            - los que ya tienen una Salida pendiente en el periodo se omiten
              y se reportan en `omitidas`; si son todos, se responde 409.
            - los que fallan al crearse se reportan en `errores`; si no se
              creo ninguna, se responde el error.

        Los tecnicos propios (classify_recipient_type() == 'tecnico_propio')
        llevan una Salida por tecnico, con su Location (recipient.finalLocation);
        las OS cuyo tecnico no es Location del contratista en el catalogo no
        generan Salida y se reportan en `tecnicosSinLocation`.

        Con filtro de contratistas, los pedidos que no generaron vale (sin OS en
        el periodo o sin material aplicable) se reportan en `sinProduccion`,
        ver get_sin_produccion().

        Returns:
            dict: {individual: [...], grouped_by_sku: [...]}, formato que
            espera el Front, mas `omitidas` / `errores` / `tecnicosSinLocation` /
            `sinProduccion` si hubo.
        """
        if not self.user_authorized:
            return {
                'status_code': 403,
                'msg': 'Usuario no autorizado para generar Salidas de Materiales por contratista'
            }

        # Opcional: generar solo las salidas de algunos contratistas (por nombre),
        # areas y/o tecnicos. Los filtros se aplican dentro de consultar_material_estimado().
        filtro = self.material_estimado.get_filtro_recipients()
        if filtro['error']:
            return {'status_code': 400, 'msg': filtro['error']}
        _, error_tecnologia = self.material_estimado.get_tecnologia_filtro()
        if error_tecnologia:
            return {'status_code': 400, 'msg': error_tecnologia}
        contratistas = filtro['contratistas']
        areas = self.material_estimado.get_areas_filtro()
        tecnicos = filtro['tecnicos']
        hay_filtro = bool(contratistas or areas or tecnicos)
        txt_filtro = self.material_estimado.describir_filtro(contratistas, areas, tecnicos)

        vales = self.material_estimado.consultar_material_estimado()
        # OS de tecnicos propios que no generan Salida (su tecnico no es Location en el catalogo)
        sin_location = self.material_estimado.tecnicos_sin_location
        if not isinstance(vales, list):
            if hay_filtro:
                # set_status() regresa {'error': msg} cuando la peticion viene del Front
                msg_error = vales.get('error') if isinstance(vales, dict) else vales
                return self.add_sin_location({'status_code': 400, 'msg': msg_error}, sin_location)
            self.LKFException(f"No se pudo calcular el material estimado por contratista: {vales}")

        # Antes de quitar los que ya tienen Salida pendiente: esos si tienen produccion
        sin_produccion = self.get_sin_produccion(filtro, vales, sin_location)

        omitidas, errores = [], []
        if hay_filtro:
            if not vales:
                return self.add_sin_location(
                    {'status_code': 400, 'msg': f'No se encontraron órdenes de servicio para {txt_filtro} en el periodo indicado'},
                    sin_location, sin_produccion
                )

            vales_por_generar = []
            for vale in vales:
                recipient = vale.get('recipient') or {}
                nombre_contratista = recipient.get('finalContratista')
                location = recipient.get('finalLocation')
                folio_pendiente = self.existe_salida_pendiente(
                    nombre_contratista, (vale.get('calculation') or {}).get('periodo'), location,
                    self.get_tecnologias_vale(vale)
                )
                if folio_pendiente:
                    omitidas.append(self.build_recipient_ref(nombre_contratista, location, folio=folio_pendiente))
                else:
                    vales_por_generar.append(vale)

            if not vales_por_generar:
                pendientes = ', '.join(
                    f'{o["folio"]} ("{o["finalContratista"]}"' + (f' / "{o["finalLocation"]}"' if o['finalLocation'] else '') + ')'
                    for o in omitidas
                )
                return self.add_sin_location({
                    'status_code': 409,
                    'msg': f'Ya existen Salidas pendientes para el periodo indicado: {pendientes}',
                    'omitidas': omitidas,
                }, sin_location, sin_produccion)
            vales = vales_por_generar

        # TODO: por ahora solo crea 10 vales de prueba, para no saturar la BD de Salidas de Materiales
        # quito el limite pero lo dejo comentado para pruebas locales, ya que el script puede ser llamado desde el Front y generar muchos vales de golpe.
        # vales = vales[:10]

        registros_creados = []
        firmas_externas = []
        for vale in vales:
            self.data = vale

            answers_salida = self.build_answers_salida()
            resp_salida = self.post_salida_materiales(answers_salida)

            if resp_salida.get('status_code') != 201:
                print(f"[ERROR] No se pudo crear la Salida de {(vale.get('recipient') or {}).get('finalContratista')}")
                print('[ERROR] resp_salida =', simplejson.dumps(resp_salida, indent=4, default=str))
                print('[ERROR] answers_salida =', simplejson.dumps(answers_salida, indent=4, default=str))
                if hay_filtro:
                    # Salidas filtradas: se le avisa al Front cuales fallaron
                    recipient = vale.get('recipient') or {}
                    errores.append(self.build_recipient_ref(
                        recipient.get('finalContratista'), recipient.get('finalLocation'),
                        status_code=resp_salida.get('status_code'),
                        detail=resp_salida.get('json') or resp_salida,
                    ))
                continue

            # La firma externa ahora se crea en actualizar_salida_de_materiales.py con la bandera requestExternalSignature
            # metadata_firma = self.build_metadata_firma_externa(resp_salida.get('json', {}).get('folio'), 'salida', 'generar_salidas_por_contratista.py')
            # if metadata_firma:
            #     firmas_externas.append(metadata_firma)

            # created_at viene como epoch (segundos); si no viene, se usa la hora actual
            created_at_ts = resp_salida.get('json', {}).get('created_at')
            created_at = datetime.fromtimestamp(created_at_ts).astimezone() if created_at_ts else datetime.now().astimezone()

            registros_creados.append({
                'folio': resp_salida.get('json', {}).get('folio'),
                'createdAt': self.format_created_at(created_at),
                'originWarehouse': vale.get('originWarehouse'),
                'recipient': vale.get('recipient') or {},
                'items': vale.get('items', []),
                'stage': 'created',
            })

        # self.post_firmas_externas(firmas_externas)

        if errores and not registros_creados:
            # Ninguna se pudo crear: se avisa al Front en lugar de regresar listas vacias
            status_code = errores[0].get('status_code') or 500
            return self.add_sin_location({
                'status_code': status_code if status_code >= 400 else 500,
                'msg': f'No se pudo crear la Salida de Materiales para {txt_filtro}',
                'errores': errores,
                'omitidas': omitidas,
            }, sin_location, sin_produccion)

        response = self.build_individual_and_grouped_response(registros_creados)
        if omitidas:
            response['omitidas'] = omitidas
        if errores:
            response['errores'] = errores
        return self.add_sin_location(response, sin_location, sin_produccion)

    def build_recipient_ref(self, final_contratista, final_location, **extra):
        """
        Elemento de `omitidas` / `errores` con los mismos nombres que
        recipient (finalContratista / finalLocation).

        TODO: `contratista` / `location` se mandan duplicadas solo por
        compatibilidad con el Front anterior; quitarlas cuando ya use las nuevas.
        """
        return {
            'finalContratista': final_contratista,
            'finalLocation': final_location,
            'contratista': final_contratista,
            'location': final_location,
            **extra,
        }

    def get_sin_produccion(self, filtro, vales, sin_location):
        """
        Contratistas (y tecnicos, en los de tecnicos propios filtrados por
        finalLocation) pedidos en el filtro que no generaron vale: no tuvieron
        OS en el periodo / areas / tecnologia, o a ninguna le aplico material
        (ver build_vale_por_contratista() en consultar_material_estimado.py).

        Solo aplica con filtro de contratistas: sin el no hay contra que
        comparar. Los que no generaron vale porque su tecnico no es Location
        del contratista no se repiten aqui: ya van en `tecnicosSinLocation`.

        Args:
            filtro (dict): resultado de get_filtro_recipients().
            vales (list[dict]): vales calculados, antes de quitar los que ya
                tienen Salida pendiente.
            sin_location (list[dict]): tecnicos_sin_location de material_estimado.

        Returns:
            list[dict]: elementos de build_recipient_ref() (finalContratista /
            finalLocation), vacia si no falto ninguno.
        """
        me = self.material_estimado
        locations_con_vale = {}
        for vale in vales or []:
            recipient = vale.get('recipient') or {}
            locations_con_vale.setdefault(recipient.get('finalContratista'), set()).add(
                me.normalizar_tecnico(recipient.get('finalLocation')) if recipient.get('finalLocation') else None
            )
        tecnicos_sin_location = {}
        for reporte in sin_location or []:
            tecnicos_sin_location.setdefault(reporte['contratista'], set()).add(reporte['tecnico'])

        sin_produccion = []
        for nombre in filtro['contratistas']:
            con_vale = locations_con_vale.get(nombre, set())
            sin_loc = tecnicos_sin_location.get(nombre, set())
            tecnicos = me.get_tecnicos_de_contratista(filtro, nombre)

            if tecnicos and self.classify_recipient_type(nombre) == 'tecnico_propio':
                # Filtrado por tecnico: se espera un vale por cada tecnico pedido
                locations = me.get_locations_by_warehouse().get(nombre, {})
                for tecnico in tecnicos:
                    if tecnico not in con_vale and tecnico not in sin_loc:
                        sin_produccion.append(self.build_recipient_ref(nombre, locations.get(tecnico, tecnico)))
            elif not con_vale and not sin_loc:
                sin_produccion.append(self.build_recipient_ref(nombre, None))

        return sin_produccion

    def add_sin_location(self, response, sin_location, sin_produccion=None):
        """
        Agrega `tecnicosSinLocation` (ver split_folios_by_tecnico()) y
        `sinProduccion` (ver get_sin_produccion()) a la respuesta, si hubo.
        """
        if sin_location:
            response['tecnicosSinLocation'] = sin_location
        if sin_produccion:
            response['sinProduccion'] = sin_produccion
        return response

if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv)
    stock_obj.console_run()
    # Proceso deshabilitado temporalmente: solo se registra quien lo ejecuta
    # y se responde error de autorizacion. Para habilitarlo, descomentar la
    # linea siguiente y borrar el bloque de abajo.
    # resp_generar = stock_obj.generar_salidas_por_contratista()
    user = stock_obj.current_user or {}
    print(f"--- generar_salidas_por_contratista ejecutado por: user_id={stock_obj.current_user_id} "
          f"username={user.get('username')} email={user.get('email')}")
    resp_generar = {
        'status_code': 403,
        'msg': 'Usuario no autorizado para generar Salidas de Materiales por contratista'
    }
    stock_obj.HttpResponse({"data": resp_generar})
