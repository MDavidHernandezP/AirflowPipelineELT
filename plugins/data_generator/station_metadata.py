"""
Station Metadata - Información estática de estaciones de monitoreo
Este módulo puede ser usado para cargar metadatos precargados si es necesario
"""

# Cuencas hidrográficas principales de México
WATERSHEDS = [
    'Río Bravo',
    'Río Pánuco', 
    'Río Grijalva',
    'Río Usumacinta',
    'Río Lerma'
]

# Rangos geográficos aproximados por cuenca (lat_min, lat_max, lon_min, lon_max)
WATERSHED_COORDS = {
    'Río Bravo': (25.5, 32.5, -106.0, -97.0),
    'Río Pánuco': (20.0, 24.0, -100.0, -97.0),
    'Río Grijalva': (16.0, 18.5, -94.0, -91.0),
    'Río Usumacinta': (16.5, 18.0, -92.5, -90.5),
    'Río Lerma': (19.0, 21.5, -103.0, -99.0)
}

# Tipos de sensores disponibles
SENSOR_TYPES = [
    'MultiProbe-2000',
    'AquaSensor-Pro', 
    'HydroMonitor-X',
    'WaterGuard-5000',
    'EcoSensor-Plus'
]

# Parámetros de calidad del agua monitoreados
MONITORED_PARAMETERS = [
    'ph',
    'dissolved_oxygen',
    'turbidity',
    'temperature',
    'conductivity',
    'nitrate',
    'phosphate',
    'heavy_metals'
]