from dataclasses import asdict
from datetime import datetime
from ETL.models import NetworkEvent
from ETL.enricher import MongoEnricher

class Transformer:
    def __init__(self, mongo_uri: str):
        self.enricher = MongoEnricher(mongo_uri)

    async def transformData(self, event: NetworkEvent):
        # Se asignan los valores traidos en el evento
        rawLine = event.rawEventLine
        unixTime = event.timeUnixNano
        
        # Para traer los datos necesarios para Loki, se extraen y asignan los campos correspondientes 
        # utilizando métodos específicos para cada uno
        event.horaHumana = self.extractHoraHumana(unixTime)
        event.manager = self.extractManager(rawLine)
        event.node = self.extractNode(rawLine)
        event.event = self.extractEvent(rawLine)
        event.severity = self.extractSeverity(rawLine)
        
        # Se vacía la linea rawEventLine para evitar datos innecesarios
        event.rawEventLine = "" 
        
        # Se convierte el evento a un diccionario para ser enviado a Loki, 
        # eliminando el campo rawEventLine que ya no es necesario
        eventDict = asdict(event)
        eventDict.pop('rawEventLine', None)

        datosAdicionales = await self.enricher.getDevice(event.node)
        eventDict.update(datosAdicionales)
        return eventDict

    # Método para extraer el manager
    def extractManager(self, rawLine: str) -> str:
        try:
            if "NMIS_Event::" in rawLine:
                return rawLine.split("NMIS_Event::")[1].split("::")[0].strip()
            return "Unknown"
        except:
            return "Unknown"

    # Método para extraer el node
    def extractNode(self, rawLine: str) -> str:
        try:
            data_part = rawLine.split("::")[-1]
            return data_part.split(",")[1].strip()
        except:
            return "Unknown"

    # Método para extraer el event
    def extractEvent(self, rawLine: str) -> str:
        try:
            data_part = rawLine.split("::")[-1]
            return data_part.split(",")[2].strip()
        except:
            return "Unknown"

    # Método para extraer la severidad
    def extractSeverity(self, rawLine: str) -> str:
        try:
            data_part = rawLine.split("::")[-1]
            return data_part.split(",")[3].strip()
        except:
            return "Unknown"

    # Método para convertir el timestamp en formato Unix Nano a una hora humana legible
    def extractHoraHumana(self, timeUnixNano: str) -> str:
        try:
            timestamp_s = int(timeUnixNano) / 1e9
            return datetime.fromtimestamp(timestamp_s).strftime("%Y-%m-%d %H:%M:%S")
        except:
            return "Unknown"