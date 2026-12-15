# -*- coding: utf-8 -*-
"""
Consulta los registros de la forma Areas vales automaticos
(FORM_ID_AREAS_VALES_AUTOMATICOS = 198151) y los agrupa por Generacion de vales,
Area, Warehouse y Location del catalogo Warehouse Location Destination:

    {
        "GENERACION A": {
            "CHIHUAHUA":       {"Warehouse Name": ["Location 1", "Location 2"]},
            "SAN LUIS POTOSI": {"Warehouse Name": ["Location 1"]},
        },
    }
"""
import sys
from stock_ont_utils import Stock
from account_settings import *


class Stock(Stock):

    def __init__(self, settings, sys_argv=None, use_api=False):
        super().__init__(settings, sys_argv=sys_argv, use_api=use_api)

    def get_areas_vales_automaticos(self):
        obj_wh_dest = self.stk.WH.WAREHOUSE_LOCATION_DEST_OBJ_ID
        field_generacion = f"$answers.{self.f['field_generacion_vales']}"
        field_area = f"$answers.{self.f['field_vale_auto_area']}"
        field_wh = f"$answers.{obj_wh_dest}.{self.stk.WH.f['warehouse_dest']}"
        field_location = f"$answers.{obj_wh_dest}.{self.stk.WH.f['warehouse_location_dest']}"

        query = [
            {'$match': {
                'form_id': self.FORM_ID_AREAS_VALES_AUTOMATICOS,
                'deleted_at': {'$exists': False},
            }},
            {'$group': {
                '_id': {
                    'generacion': field_generacion,
                    'area': field_area,
                    'warehouse': field_wh,
                },
                'locations': {'$addToSet': field_location},
            }},
            {'$sort': {'_id.generacion': 1, '_id.area': 1, '_id.warehouse': 1}},
        ]

        result = {}
        for row in self.cr.aggregate(query):
            generacion = self.unlist(row['_id'].get('generacion'))
            area = self.unlist(row['_id'].get('area'))
            warehouse = self.unlist(row['_id'].get('warehouse'))
            if not generacion or not area or not warehouse:
                continue
            # Los selects guardan el valor interno: "san_luis_potosi" -> "SAN LUIS POTOSI"
            generacion = generacion.replace('_', ' ').upper()
            area = area.replace('_', ' ').upper()

            locations = (
                result.setdefault(generacion, {})
                .setdefault(area, {})
                .setdefault(warehouse, [])
            )
            for location in row.get('locations') or []:
                location = self.unlist(location)
                if location and location not in locations:
                    locations.append(location)
            locations.sort()

        return result


if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv, use_api=True)
    stock_obj.console_run()

    response = stock_obj.get_areas_vales_automaticos()

    if not stock_obj.current_record:
        stock_obj.HttpResponse({"data": response})
