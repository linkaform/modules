# -*- coding: utf-8 -*-
"""
Consulta el catalogo Warehouse Location Destination (CATALOG_ID_WH_LOCATIONS_DEST = 133013)
y regresa sus Warehouse Name con sus Locations, clasificados con classify_recipient_type():

    {
        "tecnico_propio":  {"Warehouse Name": ["Location 1", "Location 2"]},
        "socio_comercial": {"Warehouse Name": ["Location 1"]},
        "contratista":     {"Warehouse Name": ["Almacen Fibra"]},
    }

Para "contratista" no se guardan las Locations del catalogo: siempre es ["Almacen Fibra"].
"""
import sys
from stock_ont_utils import Stock
from account_settings import *


class Stock(Stock):

    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)
        self.default_location_contratista = 'Almacen Fibra'

    def get_wh_locations_by_recipient_type(self):
        field_wh_name = self.f['field_wh_name_almacen_destino']
        field_location = self.f['field_location_almacen_destino']

        records = self.lkf_api.search_catalog(self.CATALOG_ID_WH_LOCATIONS_DEST)

        result = {'tecnico_propio': {}, 'socio_comercial': {}, 'contratista': {}}
        for record in records:
            wh_name = self.unlist(record.get(field_wh_name))
            if not wh_name:
                continue

            # Sin supervisor: solo puede regresar tecnico_propio, socio_comercial o contratista
            recipient_type = self.classify_recipient_type(wh_name)
            wh_name_locations = result[recipient_type]

            if recipient_type == 'contratista':
                wh_name_locations[wh_name] = [self.default_location_contratista]
                continue

            locations = wh_name_locations.setdefault(wh_name, [])
            location = self.unlist(record.get(field_location))
            if location and location not in locations:
                locations.append(location)

        return result


if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv, use_api=True)
    stock_obj.console_run()

    response = stock_obj.get_wh_locations_by_recipient_type()

    if not stock_obj.current_record:
        stock_obj.HttpResponse({"data": response})
