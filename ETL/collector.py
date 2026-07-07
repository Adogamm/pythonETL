import json
import time
from ETL.models import NetworkEvent
from ETL.transformer import Transformer

class Collector:
    def __init__(self, transformer: Transformer):
        # Se crea una instancia de transformer para ser utilizada en la extracción y transformación de datos
        # Es requerida al ser parte del constructor para asegurar que el collector siempre tenga un transformer asociado
        self.transformer = transformer

    def extractData(self, record: dict):
        try:
            # Seextraen 1) la línea cruda del evento y 2) el timestamp en formato Unix Nano del log recibido
            raw_line = record.get('body', {}).get('stringValue', 'Unknown')
            time_nano = record.get('timeUnixNano')

            # En un supuesto caso donde el log no contenga un timestamp válido, se asigna el tiempo actual 
            # en formato Unix Nano para evitar errores en la transformación
            if not time_nano or time_nano == "":
                time_nano = str(time.time_ns())

            # Se crea una instancia de NetworkEvent con los datos extraídos, dejando el resto de los campos con valores por defecto
            event = NetworkEvent(
                rawEventLine = raw_line,
                timeUnixNano = str(time_nano)
            )

            # Se llama al método de transformación pasando el evento creado, y se retorna el resultado que será enviado a Loki
            return self.transformer.transformData(event)
        except Exception as e:
            print(f">>> [COLLECTOR ERROR] {e}")
            return None