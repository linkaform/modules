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
        """
        Agrupa los registros de get_registros_areas_vales_automaticos() (en
        stock_ont_utils.py, que tambien usa generar_salidas_por_contratista.py)
        por Generacion de vales / Area / Warehouse.
        """
        result = {}
        for registro in self.get_registros_areas_vales_automaticos():
            # Checkbox / select guardan el valor interno: "san_luis_potosi" -> "SAN LUIS POTOSI"
            generacion = registro['generacion'].replace('_', ' ').upper()
            area = registro['area'].replace('_', ' ').upper()

            locations = (
                result.setdefault(generacion, {})
                .setdefault(area, {})
                .setdefault(registro['warehouse'], [])
            )
            for location in registro['locations']:
                if location not in locations:
                    locations.append(location)
            locations.sort()

        return result


if __name__ == '__main__':
    stock_obj = Stock(settings, sys_argv=sys.argv, use_api=True)
    stock_obj.console_run()

    response = stock_obj.get_areas_vales_automaticos()

    if not stock_obj.current_record:
        stock_obj.HttpResponse({"data": response})
