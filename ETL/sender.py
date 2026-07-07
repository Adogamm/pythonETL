import httpx
import json
import time

class Sender:
    def __init__(self, loki_url: str):
        # Aunque la variable se llame loki_url en el main, apunta al retorno de OTel
        self.otelUrl = loki_url
        self.headers = {
            "Content-Type": "application/json"
        }

    async def sendData(self, transformedData: dict):
        try:
            timestamp_ns = str(time.time_ns())

            # Estructura oficial OTLP JSON
            payload = {
                "resourceLogs": [{
                    "resource": {
                       "attributes": [
                            # CLAVE: Esto le dice a Loki cómo indexar el stream principal
                            {"key": "service.name", "value": {"stringValue": "NMIS-Python-ETL"}},
                            
                            {"key": "company", "value": {"stringValue": transformedData.get("company", "N/A")}},
                            {"key": "manufacturer", "value": {"stringValue": transformedData.get("manufacturer", "N/A")}},
                            {"key": "sector", "value": {"stringValue": transformedData.get("sector", "N/A")}},
                            {"key": "event", "value": {"stringValue": transformedData.get("event", "N/A")}}
                        ]
                    },
                    "scopeLogs": [{
                        "logRecords": [{
                            "timeUnixNano": timestamp_ns,
                            "body": {"stringValue": transformedData.get("raw_line", str(transformedData))},
                            "attributes": [
                                {"key": k, "value": {"stringValue": str(v)}} 
                                for k, v in transformedData.items()
                            ]
                        }]
                    }]
                }]
            }

            async with httpx.AsyncClient() as client:
                response = await client.post(
                    self.otelUrl,
                    content=json.dumps(payload),
                    headers=self.headers,
                    timeout=2
                )

            if response.status_code == 200:
                # Log de éxito en tu consola para saber que el viaje terminó bien
                # print(f">>> [SENDER] Log de {transformedData.get('node')} enviado a OTel exitosamente.")
                return True
            else:
                print(f">>> [OTEL] ERROR {response.status_code}: {response.text}")
                return False

        except httpx.RequestError as e:
            print(f">>> [SENDER ERROR DE RED] OTel no responde: {e}")
            return False
        except Exception as e:
            print(f">>> [SENDER ERROR GENERAL] {e}")
            return False