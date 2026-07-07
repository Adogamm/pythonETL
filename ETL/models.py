from dataclasses import dataclass

# Modelo de la clase NetworkEvent que representa la estructura de los eventos de red que se van a procesar
@dataclass
class NetworkEvent:
    rawEventLine: str
    timeUnixNano: str
    horaHumana: str = ""
    serviceName: str = "NMIS-Python-ETL"
    node: str = "Unknown"
    severity: str = "Unknown"
    event: str = "Unknown"
    manager: str = "Unknown"