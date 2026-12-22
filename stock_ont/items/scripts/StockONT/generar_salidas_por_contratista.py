# -*- coding: utf-8 -*-
import sys, time, simplejson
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

    def get_indice_generaciones(self):
        """
        Indice de la forma Areas vales automaticos, consultada una sola vez:
        {(area, warehouse): [generacion, ...]}, en valor interno. Un registro
        con area "all" aplica a todas las areas de ese warehouse.
        """
        indice = {}
        for registro in self.get_registros_areas_vales_automaticos():
            area = self.material_estimado.area_interna(registro['area'])
            generaciones = indice.setdefault((area, registro['warehouse']), [])
            if registro['generacion'] not in generaciones:
                generaciones.append(registro['generacion'])
        return indice

    def get_generaciones_vale(self, vale, indice):
        """
        Generacion(es) de vales de la Salida: las de cada una de sus Areas
        Almacen (calculation.areasAlmacen) para su warehouse (finalContratista),
        sin repetidos. Si el area no esta en el indice se usa el registro con
        area "all" de ese warehouse.

        Returns:
            tuple[list[str], list[str]]: (generaciones, areas sin generacion).
            Sin Areas Almacen, la Salida no tiene contra que buscar: se regresa
            como area faltante ''.
        """
        warehouse = (vale.get('recipient') or {}).get('finalContratista')
        areas = (vale.get('calculation') or {}).get('areasAlmacen') or []
        if not areas:
            return [], ['']
        generaciones, sin_generacion = [], []
        for area in areas:
            encontradas = indice.get((area, warehouse)) or indice.get(('all', warehouse))
            if not encontradas:
                sin_generacion.append(area)
                continue
            generaciones.extend(g for g in encontradas if g not in generaciones)
        return generaciones, sin_generacion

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
        Con "allAreas": true en un recipient, las OS de ese contratista no se
        filtran por `areas` (los demas si) y sale una sola Salida con todas sus
        areas (ver build_filtro_por_recipients()).
        Si vienen varios se combinan:
            - las areas que ya van en una Salida pendiente del periodo (mismo
              contratista / location, tecnologia y Area(s)) no se vuelven a
              calcular y se reportan en `omitidas`, con el folio y las areas;
              la Salida nueva lleva solo las que faltan. Si no queda ninguna,
              se responde 409.
            - los que fallan al crearse se reportan en `errores`; si no se
              creo ninguna, se responde el error.

        Los tecnicos propios (classify_recipient_type() == 'tecnico_propio')
        llevan una Salida por tecnico, con su Location (recipient.finalLocation);
        las OS cuyo tecnico no es Location del contratista en el catalogo no
        generan Salida y se reportan en `tecnicosSinLocation`.

        Con filtro de contratistas, los pedidos que no generaron vale (sin OS en
        el periodo o sin material aplicable) se reportan en `sinProduccion`,
        ver get_sin_produccion().

        Cada Salida guarda sus Areas Almacen en Area(s) y sus generaciones en
        Generacion de vales, de la forma Areas vales automaticos (consultada
        una sola vez). Si alguna de sus areas no tiene generacion para su
        contratista, esa Salida no se crea y se reporta en `errores`.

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
        txt_filtro = self.material_estimado.describir_filtro(
            contratistas, areas, tecnicos, self.material_estimado.get_contratistas_todas_areas_txt(filtro)
        )

        # Con filtro, no se vuelven a calcular las areas que ya van en una Salida
        # pendiente del periodo (ver filtrar_os_salida() en consultar_material_estimado.py)
        self.material_estimado.excluir_salidas_pendientes = hay_filtro
        vales = self.material_estimado.consultar_material_estimado()
        # OS de tecnicos propios que no generan Salida (su tecnico no es Location en el catalogo)
        sin_location = self.material_estimado.tecnicos_sin_location
        if not isinstance(vales, list):
            if hay_filtro:
                # set_status() regresa {'error': msg} cuando la peticion viene del Front
                msg_error = vales.get('error') if isinstance(vales, dict) else vales
                return self.add_sin_location({'status_code': 400, 'msg': msg_error}, sin_location)
            self.LKFException(f"No se pudo calcular el material estimado por contratista: {vales}")

        omitidas = [
            self.build_recipient_ref(nombre_contratista, location, folio=folio, areas=areas_omitidas)
            for (nombre_contratista, location, folio), areas_omitidas in self.material_estimado.areas_omitidas.items()
        ]
        sin_produccion = self.get_sin_produccion(filtro, vales, sin_location, omitidas)

        errores = []
        if hay_filtro and not vales:
            if omitidas:
                pendientes = ', '.join(
                    f'{o["folio"]} ("{o["finalContratista"]}"' + (f' / "{o["finalLocation"]}"' if o['finalLocation'] else '')
                    + (f' {", ".join(a.upper().replace("_", " ") for a in o["areas"])}' if o['areas'] else '') + ')'
                    for o in omitidas
                )
                return self.add_sin_location({
                    'status_code': 409,
                    'msg': f'Ya existen Salidas pendientes para el periodo indicado: {pendientes}',
                    'omitidas': omitidas,
                }, sin_location, sin_produccion)
            return self.add_sin_location(
                {'status_code': 400, 'msg': f'No se encontraron órdenes de servicio para {txt_filtro} en el periodo indicado'},
                sin_location, sin_produccion
            )

        # Generacion de vales de cada Salida (forma Areas vales automaticos, una sola consulta)
        indice_generaciones = self.get_indice_generaciones()
        vales_con_generacion = []
        for vale in vales:
            generaciones, sin_generacion = self.get_generaciones_vale(vale, indice_generaciones)
            if sin_generacion:
                recipient = vale.get('recipient') or {}
                txt_areas = ', '.join(f'"{a.upper().replace("_", " ")}"' for a in sin_generacion if a)
                detalle = (
                    f'Sin Generación de vales en Areas vales automáticos para el área {txt_areas}' if txt_areas
                    else 'La Salida no tiene Área Almacén para buscar su Generación de vales'
                )
                print(f"[ERROR] {recipient.get('finalContratista')}: {detalle}")
                errores.append(self.build_recipient_ref(
                    recipient.get('finalContratista'), recipient.get('finalLocation'),
                    status_code=400, detail=detalle, areas=[a for a in sin_generacion if a],
                ))
                continue
            vale.setdefault('calculation', {})['generacionVales'] = generaciones
            vales_con_generacion.append(vale)
        vales = vales_con_generacion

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
                'msg': f'No se pudo crear la Salida de Materiales para {txt_filtro or "el periodo indicado"}',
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

    def get_sin_produccion(self, filtro, vales, sin_location, omitidas=None):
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
            omitidas (list[dict]): los que no generaron vale porque todo lo suyo
                ya va en una Salida pendiente: esos si tienen produccion.

        Returns:
            list[dict]: elementos de build_recipient_ref() (finalContratista /
            finalLocation), vacia si no falto ninguno.
        """
        me = self.material_estimado
        locations_con_vale = {}
        recipients_con_vale = [vale.get('recipient') or {} for vale in vales or []] + list(omitidas or [])
        for recipient in recipients_con_vale:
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
