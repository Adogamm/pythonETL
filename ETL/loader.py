import clickhouse_connect
import numpy as np
import json
import ipaddress
from datetime import datetime

def _sanitize_ip(ip_str) -> str:
    """Convierte valores de IP no válidos (ej. 'IP DINAMICA', 'N/A', None) a '0.0.0.0' para columnas IPv4 de ClickHouse."""
    if not ip_str or not isinstance(ip_str, str):
        return "0.0.0.0"
    clean_val = ip_str.strip()
    try:
        ipaddress.IPv4Address(clean_val)
        return clean_val
    except ValueError:
        return "0.0.0.0"

class ClickHouseLoader:
    def __init__(self, host: str, user: str, password: str, database: str, port: int):
        self.client = clickhouse_connect.get_client(
            host=host,
            user=user,
            password=password,
            database=database,
            port=port
        )
        self.table_name = "network_events"
        self.devices_table_name = "network_devices"

    def load_batch(self, data_list: list[dict]):
        if not data_list:
            return

        formatted_batch = []
        ahora = datetime.now()

        for record in data_list:
            try:
                # Mapeo idéntico a las llaves que te entrega el Transformer
                clean_record = {
                    "timeUnixNano": np.uint64(record.get("timeUnixNano", 0)),
                    "horaHumana": record.get("horaHumana") or ahora.strftime("%Y-%m-%d %H:%M:%S"),
                    "serviceName": str(record.get("serviceName", "NMIS-Python-ETL")),
                    "node": str(record.get("node", "Unknown")),
                    "severity": str(record.get("severity", "INFO")),
                    "event": str(record.get("event", "")),
                    "manager": str(record.get("manager", "Unknown")),
                    "sector": str(record.get("sector", "No inventariado")),
                    "company": str(record.get("company", "No inventariado")),
                    
                    # Usamos los nombres nativos en inglés que vienen en tu JSON
                    "manufacturer": str(record.get("manufacturer", "No inventariado")),
                    "model": str(record.get("model", "No inventariado")),
                    
                    # Inyectamos la fecha de ingesta que exige la tabla de ClickHouse
                    "fecha_ingesta": ahora.date()
                }
                formatted_batch.append(clean_record)
            except Exception as parse_ex:
                print(f"⚠️ [LOADER] Error al formatear registro: {parse_ex}")

        if not formatted_batch:
            return

        try:
            # ---> EL ORDEN EXACTO EN INGLÉS SEGÚN TU TABLA <---
            column_names = [
                "timeUnixNano", "horaHumana", "serviceName", "node", "severity", 
                "event", "manager", "sector", "company", "manufacturer", "model", "fecha_ingesta"
            ]
            
            # Construimos la matriz posicional respetando el orden de las columnas
            data_to_insert = [
                [row[col] for col in column_names] 
                for row in formatted_batch
            ]

            # Inyección masiva limpia
            self.client.insert(
                table=self.table_name,
                data=data_to_insert,
                column_names=column_names
            )
            print(f"✅ [LOADER] Se inyectaron {len(data_to_insert)} eventos con éxito en ClickHouse.")
            
        except Exception as e:
            print(f">>> [LOADER ERROR] Error al inyectar lote en ClickHouse: {e}")

    def load_network_devices(self, data_list: list[dict]):
        """Carga dispositivos enriquecidos en la tabla 'network_devices' de ClickHouse."""
        if not data_list:
            print("⚠️ [LOADER NETWORK_DEVICES] Se recibió un lote vacío. No hay registros para procesar.")
            return

        print(f"📦 [LOADER NETWORK_DEVICES] Formateando e inyectando lote de {len(data_list)} dispositivos...")
        formatted_batch = []
        for record in data_list:
            try:
                # Soportamos llaves nuevas y anteriores por compatibilidad
                circuitos_raw = record.get("datos_circuitos") or record.get("Datos de CIRCUITOS", [])
                circuitos_str = json.dumps(circuitos_raw, ensure_ascii=False, default=str)

                clean_record = {
                    "NETCODE": str(record.get("NETCODE", "N/A")),
                    "LOCATION": str(record.get("LOCATION", "N/A")),
                    "DEVICE_TYPE": str(record.get("DEVICE_TYPE", "N/A")),
                    "IPADMIN": _sanitize_ip(record.get("IPADMIN")),
                    "IP_LOOPBACK": _sanitize_ip(record.get("IP_LOOPBACK") or record.get("IP_LOOBBACK")),
                    "LAN_IP": _sanitize_ip(record.get("LAN_IP")),
                    "REGION": str(record.get("REGION", "N/A")),
                    "SITE_CATEGORY": str(record.get("SITE_CATEGORY", "N/A")),
                    "SITENAME": str(record.get("SITENAME", "N/A")),
                    "MANUFACTURER": str(record.get("MANUFACTURER", "N/A")),
                    "REFERENCE": str(record.get("REFERENCE", "N/A")),
                    "DEFAULT_IMPACT": str(record.get("DEFAULT_IMPACT", "N/A")),
                    "STATE": str(record.get("STATE", "N/A")),
                    "TORRE": str(record.get("TORRE", "N/A")),
                    "MODEL": str(record.get("MODEL", "N/A")),
                    "ALERT_NAME": str(record.get("ALERT_NAME", "N/A")),
                    "TELMEX_PRODUCT": str(record.get("TELMEX_PRODUCT", "N/A")),
                    "SERIAL_NO": str(record.get("SERIAL_NO", "N/A")),
                    "POSTAL_CODE": str(record.get("POSTAL_CODE", "N/A")),
                    "CITY": str(record.get("CITY", "N/A")),
                    "BOROUGH_DISTRICT": str(record.get("BOROUGH_DISTRICT") or record.get("BOROUGH_DISTRIT", "N/A")),
                    "DASH_CLASSIFICATION_": str(record.get("DASH_CLASSIFICATION_") or record.get("DASH_CLASSIFICATION_2", "N/A")),
                    "COUNTRY": str(record.get("COUNTRY", "N/A")),
                    "PE": str(record.get("PE", "N/A")),
                    "IP": _sanitize_ip(record.get("IP")),
                    "IP_PE": _sanitize_ip(record.get("IP_PE") or record.get("IP PE")),
                    "datos_circuitos": circuitos_str
                }
                formatted_batch.append(clean_record)
            except Exception as parse_ex:
                print(f"❌ [LOADER NETWORK_DEVICES PARSE ERROR] Error al formatear registro para ClickHouse: {parse_ex}")

        if not formatted_batch:
            print("⚠️ [LOADER NETWORK_DEVICES] Ningún registro pudo ser formateado. Se aborta la inserción.")
            return

        column_names = [
            "NETCODE", "LOCATION", "DEVICE_TYPE", "IPADMIN", "IP_LOOPBACK", "LAN_IP",
            "REGION", "SITE_CATEGORY", "SITENAME", "MANUFACTURER", "REFERENCE",
            "DEFAULT_IMPACT", "STATE", "TORRE", "MODEL", "ALERT_NAME", "TELMEX_PRODUCT",
            "SERIAL_NO", "POSTAL_CODE", "CITY", "BOROUGH_DISTRICT", "DASH_CLASSIFICATION_",
            "COUNTRY", "PE", "IP", "IP_PE", "datos_circuitos"
        ]

        try:
            data_to_insert = [
                [row[col] for col in column_names]
                for row in formatted_batch
            ]

            self.client.insert(
                table=self.devices_table_name,
                data=data_to_insert,
                column_names=column_names
            )
            print(f"✅ [LOADER NETWORK_DEVICES] Se inyectaron exitosamente {len(data_to_insert)} registros en '{self.devices_table_name}'.")
        except Exception as e:
            print(f"❌ [LOADER NETWORK_DEVICES CLICKHOUSE ERROR] Error de inserción masiva en '{self.devices_table_name}': {e}")