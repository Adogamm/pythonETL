from dataclasses import asdict
from datetime import datetime
from ETL.models import NetworkEvent
from ETL.enricher import MongoEnricher

class Transformer:
    def __init__(self, mongo_uri: str):
        self.enricher = MongoEnricher(mongo_uri)

    async def transformData(self, event: NetworkEvent):
        rawLine = event.rawEventLine
        unixTime = event.timeUnixNano
        
        event.horaHumana = self.extractHoraHumana(unixTime)
        event.manager = self.extractManager(rawLine)
        event.node = self.extractNode(rawLine)
        event.event = self.extractEvent(rawLine)
        event.severity = self.extractSeverity(rawLine)
        
        event.rawEventLine = "" 
        
        eventDict = asdict(event)
        eventDict.pop('rawEventLine', None)

        datosAdicionales = await self.enricher.getDevice(event.node)
        eventDict.update(datosAdicionales)
        return eventDict

    def extractManager(self, rawLine: str) -> str:
        try:
            if "NMIS_Event::" in rawLine:
                return rawLine.split("NMIS_Event::")[1].split("::")[0].strip()
            return "Unknown"
        except:
            return "Unknown"

    def extractNode(self, rawLine: str) -> str:
        try:
            data_part = rawLine.split("::")[-1]
            return data_part.split(",")[1].strip()
        except:
            return "Unknown"

    def extractEvent(self, rawLine: str) -> str:
        try:
            data_part = rawLine.split("::")[-1]
            return data_part.split(",")[2].strip()
        except:
            return "Unknown"

    def extractSeverity(self, rawLine: str) -> str:
        try:
            data_part = rawLine.split("::")[-1]
            return data_part.split(",")[3].strip()
        except:
            return "Unknown"

    def extractHoraHumana(self, timeUnixNano: str) -> str:
        try:
            timestamp_s = int(timeUnixNano) / 1e9
            return datetime.fromtimestamp(timestamp_s).strftime("%Y-%m-%d %H:%M:%S")
        except:
            return "Unknown"

    # ---> NUEVO MÉTODO PARA ADAPTAR LAS ALERTAS DE SDWAN (Correctamente alineado) <---
    async def transformSDWAN(self, sdwan_json: dict) -> dict:
        try:
            event_name = sdwan_json.get("event", "SDWAN_Alert")
            message = sdwan_json.get("message", "Sin mensaje")

            eventDict = {
                "timeUnixNano": int(datetime.now().timestamp() * 1e9),
                "horaHumana": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "serviceName": "SDWAN-Webhook-ETL",
                "node": str(sdwan_json.get("source", "Unknown")),
                "severity": str(sdwan_json.get("severity", "CRITICAL")),
                "event": f"{event_name}: {message}",
                "manager": "Cisco_SDWAN",
            }

            datosAdicionales = await self.enricher.getDevice(eventDict["node"])
            eventDict.update(datosAdicionales)

            return eventDict
        except Exception as e:
            print(f"⚠️ [TRANSFORMER SDWAN] Error al procesar JSON: {e}")
            return None

    async def transformSplunk(self, node_name: str) -> dict:
        """Invoca el enriquecedorgetDeviceSplunk para obtener la información de los 31 atributos y circuitos del nodo."""
        try:
            return await self.enricher.getDeviceSplunk(node_name)
        except Exception as e:
            print(f"⚠️ [TRANSFORMER SPLUNK] Error al enriquecer nodo {node_name}: {e}")
            return {
                "HOST": node_name,
                "ERROR": str(e)
            }

