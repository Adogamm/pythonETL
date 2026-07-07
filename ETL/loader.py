import clickhouse_connect
import numpy as np
from datetime import datetime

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