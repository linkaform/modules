# -*- coding: utf-8 -*-
import sys, simplejson
from copy import deepcopy
from datetime import datetime
from bson import ObjectId

from stock_utils import Stock
from account_settings import *

from pymongo.errors import ConnectionFailure, OperationFailure
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from pymongo.read_preferences import ReadPreference

class Stock(Stock):

    def __init__(self, settings, folio_solicitud=None, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)

        self.all_sku = []
        self.mf.update({
            'error_onts': '66e0cd760cc8e3fb75f23803',
            'xls_file': '66c797955cfca4851db2c3b8',
            'product_material': '66b10b87a1d4483b5369f409',
            # 'series_group':'66c75ca499596663582eed59',
            # 'num_serie': '66c75d1e601ad1dd405593fe',
        })

    def append_onts(self, records):
        move_group = self.answers.get( self.f['move_group'], [] )
        base_row_set = deepcopy(move_group[0])
        base_row_set[self.f['move_group_qty']] = 1
        self.answers[self.f['move_group']] = []
        series_unique = []
        for num_serie in records:
            num_serie = self.strip_special_characters(self.unlist(num_serie))
            if not num_serie:
                continue
            if num_serie in series_unique:
                    self.LKFException( '', dict_error= {
                        f"{self.f['lot_number']}": {
                        "msg": ['Se encontraron series repetidas en el excel: {}'.format( num_serie )], 
                        "label": "Serie Repetida", "error": []}}
                        )
            series_unique.append(num_serie)
            row_set = deepcopy(base_row_set)
            row_set[self.CATALOG_INVENTORY_OBJ_ID][self.f['lot_number']] = num_serie
            self.answers[self.f['move_group']].append(row_set)
        return self.answers[self.f['move_group']] 

    def ejecutar_transaccion(self, new_record):
        # Inicia una sesión
        if self.get_enviroment() == 'prod':
            with self.client.start_session() as session:
                # Define el bloque de transacción
                #HACE TRANSACCIONES ACIDAS
                def write_records(sess):
                    if new_record.get('answers'):
                        # Inserta directamente los registros nuevos de invetarios
                        # Pone un cache para que sean calulados los inventarios una
                        # vez dentro del intenvario
                        self.direct_move_in(new_record)
                        # Crea los nuevo registro de salida de stock
                        self.records_cr.insert_one(new_record)
                        # Pone en 0 el stock de donde salio
                        if self.proceso_onts:
                            self.move_out_stock_ont(new_record)
                        else:
                            self.move_out_stock(new_record)
                try:
                    # Comienza la transacción
                    session.with_transaction(
                        write_records,
                        read_concern=ReadConcern("snapshot"),  
                        write_concern=WriteConcern("majority"),  
                        read_preference=ReadPreference.PRIMARY  
                    )
                    print("Transacción completada exitosamente.")
                except (ConnectionFailure, OperationFailure)  as e:
                    print(f"Error conexion: {e}")
                    self.LKFException( '', dict_error= {
                        f"Error": {
                        "msg": [f'Error en la conexion. {e}'], 
                        "label": "Serie Repetida", "error": []}}
                        )
        else:
            # try:
            if True:
                if new_record.get('answers'):
                    # Inserta directamente los registros nuevos de invetarios
                    # Pone un cache para que sean calulados los inventarios una
                    # vez dentro del intenvario
                    self.direct_move_in(new_record)
                    # Crea los nuevo registro de salida de stock
                    self.records_cr.insert_one(new_record)
                    # Pone en 0 el stock de donde salio
                    print('moving out stock.....')  
                    if self.proceso_onts:
                        self.move_out_stock_ont(new_record)
                    else:
                        self.move_out_stock(new_record)
                    print('done moving out stock')
                    #print('response = ', response)

            # except Exception as e:
            #     print('error: ', e)
            #     series = [s['ont_serie'] for s in folio_serie_record]
            #     self.LKFException( '', dict_error= {
            #             f"{self.f['lot_number']}": {
            #             "msg": [f'INTENTA NUEVAMENTE:  Se encontraron series repetidas en el excel. '], 
            #             "label": "Serie Repetida", "error": []}}
            #             )

    def carga_materiales(self, header, records):
        #ESTA FUNCION ES MUY PARECECIDA A STOCK_MOVE_IN SOLO QUE 
        #CAMBIA EL TIPO DEL DEL CATALGOO DENTRO GRUPO REPETITIVO
        #En este movimiento se requiere que venga de stock inventroy
        header_dict = self.make_header_dict(header)
        """
        # Se revisa que el excel tenga todas las columnas que se requieren para el proceso
        """
        cols_required = ['codigo_de_producto', 'sku', 'cantidad']
        cols_not_found = self.check_keys_and_missing(cols_required, header_dict)
        if cols_not_found:
            cols_not_found = [ c.replace('_', ' ').title() for c in cols_not_found ]
            self.LKFException( f'Se requieren las columnas: {self.list_to_str(cols_not_found)}' )

        """
        # Se revisan los renglones del excel para verificar que los codigos y skus existan en el catalogo
        """
        dict_products_skus = self.get_skus_records()

        # print('++ dict_products_skus =',dict_products_skus)
        pos_codigo = header_dict.get('codigo_de_producto')
        pos_sku = header_dict.get('sku')
        pos_cantidad = header_dict.get('cantidad')

        """
        Se procesan los renglones del excel para armar los sets del grupo repetitivo
        se evalua que los codigos y skus de los productos existan en el catálogo, si alguno no existe se marca error
        """
        error_rows = []
        sets_to_products = []
        for pos_row, rec in enumerate(records):
            num_row = pos_row + 2
            product_code = rec[pos_codigo]
            sku = rec[pos_sku]
            cantidad = rec[pos_cantidad]
            if not product_code and not sku and not cantidad:
                continue
            if not product_code or not sku:
                error_rows.append(f'RENGLON {num_row}: Debe indicar el código del producto y el sku')
                continue
            if not cantidad:
                error_rows.append(f'RENGLON {num_row}: Debe indicar una cantidad')
                continue
            info_product = dict_products_skus.get( f'{product_code}_{sku}' )
            if not info_product:
                error_rows.append(f'RENGLON {num_row}: No se encontro el codigo {product_code} con el sku {sku}')
                continue
            info_product.update({
                self.f['prod_qty_per_container'] : [],
                self.f['product_code'] : str(product_code),
                self.f['sku'] : str(sku),
                self.f['lot_number']: 'LotePCI001',
            })
            
            sets_to_products.append({
                self.CATALOG_INVENTORY_OBJ_ID: info_product,
                self.f['inv_adjust_grp_status'] : "done",
                self.f['move_group_qty'] : cantidad,
            })
        if error_rows:
            self.LKFException( self.list_to_str(error_rows) )
        if self.answers.get( self.f['move_group'] ):
            self.answers[ self.f['move_group'] ] += sets_to_products
        else:
            self.answers[ self.f['move_group'] ] = sets_to_products
        return header_dict, records

    def create_records(self, groups):
        move_group = self.answers.get( self.f['move_group'], [] )
        base_row_set = deepcopy(move_group[0])
        self.answers[self.f['move_group']] = []
        base_row_set[self.f['move_group_qty']] = 1
        series_unique = []
        total_groups = len(groups)
        base_record = deepcopy(self.current_record)
        if base_record.get('_id'):
            base_record.pop('_id')
        base_record.update(self.get_complete_metadata())
        base_record['answers'][self.f['move_group']] = []
        base_record["editable"] = False 
        for idx, records in enumerate(groups):
            print('----------------grupo ---------------------',idx)
            print('self.proceso_onts=', self.proceso_onts)
            folio_serie_record = []
            # self.answers[self.f['move_group']] = []
            new_record = {}
            new_folio = f"{self.folio}-{idx+1}/{total_groups}"
            if idx > 0:
                new_record = deepcopy(base_record)
                new_record['folio'] = new_folio
            for num_serie in records:
                # num_serie = row[ pos_serie ]
                num_serie = self.strip_special_characters(num_serie)
                if not num_serie:
                    continue
                if num_serie in series_unique:
                    self.LKFException( '', dict_error= {
                        f"{self.f['lot_number']}": {
                        "msg": ['Se encontraron series repetidas en el excel: {}'.format( num_serie )], 
                        "label": "Serie Repetida", "error": []}}
                        )
                series_unique.append(num_serie)
                row_set = deepcopy(base_row_set)
                row_set[self.STOCK_INVENTORY_OBJ_ID][self.f['lot_number']] = num_serie
                row_set[self.f['inv_adjust_grp_status']] = 'done'

                folio_serie_record.append({'folio':new_folio, 'ont_serie':num_serie})
                if idx == 0:
                    self.current_record['folio'] = new_folio
                    self.answers[self.f['move_group']].append(row_set)
                    # self.this_record_sets.append(num_serie)
                else:
                    new_record['answers'][self.f['move_group']].append(row_set)
                    new_record['answers'][self.f['inv_adjust_status']] = 'done'
            
            if new_record:
                print('22self.proceso_onts=', self.proceso_onts)
                self.ejecutar_transaccion(new_record)
                product_lot = [x['ont_serie'] for x in folio_serie_record]
            # else:
            #     self.move_out_stock(new_record)
            #     self.ejecutar_transaccion({} )
        return True
    


    def load_onts(self):
        self.read_xls_onts()

    def move_out_stock_ont(self, new_record):
        """
        Movimiento de salida de stock para ONTs

        args:
            new_record: registro con los datos del movimiento
        return:
            updated_ids: lista de ids de los registros actualizados
        
        """
        record_data = self.get_record_move_data(new_record)
        updated_ids = {}
        deleted_sync_ids = []
        product_lots = []
        for idx, product_data in record_data['product'].items():
            product_code = product_data['product_code']
            sku = product_data['product_sku']
            product_lot = product_data['product_lot']
            product_lots.append(product_lot)
            move_qty = product_data.get('move_qty',0)
            if move_qty != 1:
                msg = 'Este movimiento esta limitado a 1'
                self.LKFException(msg)
        product_stock = {'actuals':1,'production':0, 'stock_in':1, 'stock_out':0, 'scrapped':0, 'cuarentin':0}
        answers = {}
        answers = self.direct_move_math(answers,  move_in=0, move_out=1, product_stock=product_stock)
        set_fields = {f"answers.{key}": value for key, value in answers.items()}
        update_query = {
            'form_id':self.FORM_INVENTORY_ID,
            f'answers.{self.Product.SKU_OBJ_ID}.{self.f["product_lot"]}': {'$in': product_lots},
            f'answers.{self.WH.WAREHOUSE_LOCATION_OBJ_ID}.{self.f["warehouse"]}': self.warehouse_from,
            f'answers.{self.WH.WAREHOUSE_LOCATION_OBJ_ID}.{self.f["warehouse_location"]}': self.location_from
        }
        print('udpate_query=', update_query)
        res = self.cr.update_many(update_query, {'$set':set_fields} )
        if res.acknowledged:
            updated_ids = self.cr.find(update_query, {'_id':1})
            updated_ids = [x['_id'] for x in updated_ids]
        if self.sync_catalogs:
            sync_ids = [str(x) for x in updated_ids]
            print(f"... sincronizando catalogo Stock Inventory con {len(sync_ids)} registros")
            self.lkf_api.sync_catalogs_records({
            'catalogs_ids':[self.CATALOG_INVENTORY_ID],
            'form_answers_ids':sync_ids,
            'status':'deleted',
            })

        return updated_ids 

    def show_error_app(self, field_id, label, msg):
        raise Exception( simplejson.dumps({
            field_id: { 'msg': [msg], 'label': label, 'error': [] }
        }) )

    def get_inventory_records(self, warehouse_name, warehouse_location):
        """
        Se ontienen todos los inventarios que tiene el Almacen de donde se hará la salida
        """
        mango_query = {
            "selector":{
                "answers": {
                    "$and":[ 
                        { self.f['warehouse']: {'$eq': warehouse_name} },
                        { self.f['warehouse_location']: {'$eq': warehouse_location} },
                    ]
                }
            },
            "limit":10000,
            "skip":0
        }
        records_catalog = self.lkf_api.search_catalog( self.STOCK_INVENTORY_ID, mango_query )
        dict_skus = {}
        for r in records_catalog:
            productCode = r.get( self.f['product_code'] )
            productSku = r.get( self.f['sku'] )
            productLot = r.get( self.f['lot_number'] )
            productName = r.get( self.f['product_name'] )
            productCantidad = r.get( self.f['actuals'] )
            if not productCode or not productSku:
                continue
            dict_skus[ f'{productCode}_{productSku}' ] = {
                self.f['lot_number']: productLot,
                self.f['product_name']: [productName,],
                self.f['actuals']: [productCantidad,],
            }
        return dict_skus

    def share_filter(self, filter_name, uri_user, CATALOG_ID_SHARE):
        catalog_share = f"/api/infosync/get_catalogs/{CATALOG_ID_SHARE}/"
        res_share_catalog = self.share_item(uri_user, catalog_share, "can_read_item", filter_name=filter_name)
        return catalog_share
        # # Se crea y se comparte el filtro para el catalogo de Warehouse Locations
        # catalog_share = f"/api/infosync/get_catalogs/{self.WAREHOUSE_LOCATION_ID}/"
        # res_share_catalog = self.share_item(uri_user, catalog_share, "can_read_item", filter_name=filter_name)
        # print('== res_share_catalog=',res_share_catalog)
        # if res_share_catalog.get('status_code', 0) == 201:
        #     # Se crea y se comparte el filtro para el catalogo de Warehouse Locations Destinations
        #     catalog_share = f"/api/infosync/get_catalogs/{self.WAREHOUSE_LOCATION_DEST_ID}/"
        #     filter_name += 'Destination'
        #     print(f'==== Destination filter_name= {filter_name} catalog_share= {catalog_share}')
        #     res_share_catalog_destination = self.share_item(uri_user, catalog_share, "can_read_item", filter_name=filter_name)
        #     print('== res_share_catalog_destination=',res_share_catalog_destination)

    def share_filter_and_forms_to_connection(self):
        # Warehouse Name del Destination
        connection_name = self.answers.get(self.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID, {}).get( self.f['warehouse_dest'] )
        # Buscar la lista de contratistas para filtrar por nombre. Voy a necesitar su ID y correo
        all_connections = self.lkf_api.get_all_connections()
        connections = { c.get('first_name'): {'id': c.get('id'), 'email': c.get('username')} for c in all_connections }
        if connections.get(connection_name):
            self.answers['id_user_to_assign'] = connections[connection_name].get('id')
            # Es una conexion, se debe crear su filtro
            uri_user = f"/api/infosync/user/{connections[connection_name].get('id')}/"
            # Filtro para Warehouse Location
            query_to_filter = { "$and": [ {self.f['warehouse']: {'$eq': connection_name}} ] }
            filter_name = connection_name.replace(' ', '')
            res_filter = self.lkf_api.create_filter(self.WH.WAREHOUSE_LOCATION_ID, filter_name, query_to_filter)
            # Si el filtro se crea correctamente se lo debo compartir al contratista
            if res_filter.get('status_code', 0) == 201:
                res_share_catalog_location = self.share_filter( filter_name, uri_user, self.WH.WAREHOUSE_LOCATION_ID )

            # Filtro para Warehouse Location Destination
            query_to_filter = { "$and": [ {self.f['warehouse_dest']: {'$eq': connection_name}} ] }
            filter_name += 'Destination'
            res_filter = self.lkf_api.create_filter(self.WH.WAREHOUSE_LOCATION_DEST_ID, filter_name, query_to_filter)
            if res_filter.get('status_code', 0) == 201:
                res_share_catalog_location_dest = self.share_filter( filter_name, uri_user, self.WH.WAREHOUSE_LOCATION_DEST_ID )

            # Se comparte la carpeta de las formas de Stock
            folder_share = f"/api/infosync/item/{self.FOLDER_FORMS_ID}/"
            res_share_folder_forms = self.share_item(uri_user, folder_share, "can_share_item")

    def validate_move_qty(self, product_code, sku, lot_number, warehouse, location, move_qty, date_to=None, **kwargs):
        if not lot_number:
            msg = f"No lot number provided"
            msg_error_app = {
                    f"{self.f['product_lot_actuals']}": {
                        "msg": [msg],
                        "label": "Please check your lot inventory",
                        "error":[]
      
                    }
                }
            #TODO set inventory as done
            self.LKFException( simplejson.dumps( msg_error_app ) )               

        inv = self.get_product_stock(product_code, sku=sku,lot_number=lot_number, warehouse=warehouse, location=location,  
                date_to=date_to, **kwargs)
        acctual_containers = inv.get('actuals')
        if acctual_containers == 0:
            msg = f"This lot {lot_number} has 0 containers left, if this is NOT the case first do a inventory adjustment"
            msg_error_app = {
                    f"{self.f['product_lot_actuals']}": {
                        "msg": [msg],
                        "label": "Please check your lot inventory",
                        "error":[]
      
                    }
                }
            #TODO set inventory as done
            self.LKFException( simplejson.dumps( msg_error_app ) )   

        if move_qty > acctual_containers:
        # if False:
            #trying to move more containeres that there are...
            cont_diff = move_qty - acctual_containers
            msg = f"There actually only {acctual_containers} products and you are trying to move {move_qty} products."
            msg += f"Check this out...! Your are trying to move {cont_diff} more products than they are. "
            msg += f"If this is the case, please frist make an inventory adjustment of {cont_diff} "
            msg += f"On warehouse {warehouse} at location {location} and lot number {lot_number}"
            msg_error_app = {
                    f"{self.f['inv_move_qty']}": {
                        "msg": [msg],
                        "label": "Please check your products to move",
                        "error":[]
      
                    }
                }
            self.LKFException( simplejson.dumps( msg_error_app ) )
        return True

    def validate_onts(self, records):
        move_group = self.answers.get( self.f['move_group'], [] )
        product_lots = [r[0] for r in records]
        if len(move_group) == 0:
            self.LKFException( '', dict_error= {
                    "msg": ['No se especifico ningun producto para mover, favor de espeficar numero de producto'], 
                    "label": "No se especifico ningun producto para mover", "error": []}
                    )
        base_row_set = deepcopy(move_group[0])
        lot_size = len(records)
        warehouse_from = self.answers.get(self.WH.WAREHOUSE_LOCATION_OBJ_ID)
        warehouse = warehouse_from.get( self.WH.f['warehouse'])
        if not self.warehouse_from:
            self.warehouse_from = warehouse
        warehouse_location = warehouse_from.get( self.WH.f['warehouse_location'])
        if not self.location_from:
            self.location_from = warehouse_location
        product_code = base_row_set.get(self.CATALOG_INVENTORY_OBJ_ID, {}).get(self.Product.f['product_code'])
        product_sku = base_row_set.get(self.CATALOG_INVENTORY_OBJ_ID, {}).get(self.Product.f['product_sku']) 
        print('product_code', product_code)
        print('product_sku', product_sku)
        print('warehouse', warehouse)
        print('warehouse_location', warehouse_location)
        # print('product_lots', product_lots)
        print('lot_size', lot_size)
        stock_size = self.validate_lote_size(product_code, product_sku, warehouse, warehouse_location, product_lots, lot_size)
        print('stock_size', stock_size)
        if stock_size == 0:
            print('valid')
        elif stock_size < 0:
            print('Error hay de menos')
            self.LKFException({"msg":f"No hay stock suficiente para mover las {stock_size} unidades.", "title": "Falta de Stock"})
            # self.LKFException(f'ERROR HAY {abs(stock_size)}, de menos')
        elif stock_size > 0:
            self.LKFException({"msg":f"Se estan intentando sacar mas unidades de las que hay en stock.", "title": "ONT no Existente."})
            print('valido hay suficientes... pero en este caso no deberia...')
        return True

    def detect_proceso_onts(self):
        """
        Para registros creados sin Excel (p. ej. desde stock_ont): si el
        move_group trae solo ONTs de un mismo producto, activa proceso_onts y
        regresa header/records con el mismo formato que deja carga_onts, para
        que el registro siga el flujo ONT existente sin cambios.

        Es ONT si: todas las lineas tienen serie y cantidad 1, son del mismo
        producto, y el SKU tiene "Captura serie" = Si en el catalogo.

        return: (header, records) o (None, None) si no es salida de ONTs
        """
        move_group = self.answers.get(self.f['move_group'], [])
        if not move_group:
            return None, None

        products = set()
        records = []
        for row in move_group:
            product = row.get(self.CATALOG_INVENTORY_OBJ_ID, {})
            serie = product.get(self.f['lot_number'])
            if row.get(self.f['move_group_qty']) != 1 or not serie:
                print('detect_proceso_onts: hay lineas sin serie o con cantidad != 1, flujo normal')
                return None, None
            products.add((
                product.get(self.Product.f['product_code']),
                product.get(self.Product.f['product_sku']),
            ))
            records.append([serie])

        if len(products) != 1:
            print('detect_proceso_onts: el registro trae mas de un producto, flujo normal')
            return None, None

        product_code, _ = products.pop()
        sku_records = self.lkf_api.search_catalog(
            self.Product.SKU_ID, self.product_sku_query([product_code])) or []
        captura_serie = any(
            str(self.unlist(r.get(self.mf['capture_num_serie'])) or '').strip().lower() in ('si', 'sí')
            for r in sku_records
        )
        if not captura_serie:
            print(f'detect_proceso_onts: {product_code} no captura serie, flujo normal')
            return None, None

        self.proceso_onts = True
        return {'serie_ont': 0}, records

    def validate_lote_size(self, product_code, product_sku, warehouse, location, product_lot, lote_size):
        stock_size = self.get_direct_stock(product_code, product_sku, warehouse, location, product_lot)
        return stock_size - lote_size


if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv, use_api=True)
    stock_obj.console_run()
    # print('inv_adjust_status', simplejson.dumps(stock_obj.f, indent=3))
    status = stock_obj.answers[stock_obj.f['inv_adjust_status']]
    if hasattr(stock_obj,'folio'):
        print('obotine el folio del objeto...')
        folio = stock_obj.folio
        print('OBTUBO EL FOLOI?', folio)
    if not folio:
        print('CALCULADO EL FOLOI')
        today = stock_obj.get_today_format()
        folio = "SAL"
        next_folio = stock_obj.get_record_folio(stock_obj.STOCK_ONE_MANY_ONE, folio)
        folio = f"{folio}-{next_folio}"
    print('foliooooooooooooooooooooooo=', folio)
    if not stock_obj.record_id:
        stock_obj.record_id = stock_obj.object_id() 
    stock_obj.base_folio = folio
    stock_obj.folio = folio
    stock_obj.current_record['folio'] = folio
    stock_obj.answers[stock_obj.f['folio_recepcion']] = folio
    # if status == 'cargar_onts':
    #     stock_obj.load_onts()
    # else:
    #     stock_obj.read_xls_file()
    #try:

    stock_obj.set_mongo_connections()
    header, records = stock_obj.read_xls_file()
    if header:
        if not records:
            stock_obj.LKFException('El archivo cargado no contiene datos, favor de revisar')
    else:
        header_onts, records_onts = stock_obj.detect_proceso_onts()
        if stock_obj.proceso_onts:
            header, records = header_onts, records_onts
    groups = []
    if stock_obj.proceso_onts:
        stock_obj.sync_catalogs = False
        onts = [x[0] for x in records]
        if len(onts) > 15000:
            stock_obj.LKFException( '', dict_error= {
                    "msg": f'Limite de salida de ONTs superado. Solo se pueden dar salida a  6000 ONTs por documento y se estan cargando {len(onts)} ONTs'
                } )
        groups = stock_obj.validate_onts(records)
        
        groups = stock_obj.do_groups(header, records)

        stock_obj.create_records(groups)
    # except:
    #     print('no hay excel')
    #     header = None
    #     records = None
    # print('answ3rs', stock_obj.answers)
    #stock_obj.share_filter_and_forms_to_connection()
    #response = stock_obj.move_one_many_one(records)
    stock_obj.current_record['answers'] = stock_obj.answers

    if groups:
        stock_obj.folio = f"{folio}-1/{len(groups)}"

    stock_obj.make_direct_stock_move(move_type='out')

    sys.stdout.write(simplejson.dumps({
        'status': 101,
        'replace_ans': stock_obj.answers,
        'metadata':{"id":stock_obj.record_id, "folio":stock_obj.folio}
        }))
