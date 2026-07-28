import uvicorn
import json
import gzip
import os
from dotenv import load_dotenv
from fastapi import FastAPI, Request, HTTPException
from ETL.collector import Collector
from ETL.transformer import Transformer
from ETL.sender import Sender
from ETL.loader import ClickHouseLoader

load_dotenv()

# Mongo configuration
MONGO_URI = os.getenv("MONGO_URI")

# Loki configuration
LOKI_URL = os.getenv("LOKI_URL")

# ClickHouse Configuration
IP_CLICKHOUSE = os.getenv("IP_CLICKHOUSE")
USER_CLICKHOUSE = os.getenv("USER_CLICKHOUSE")
PASSWORD_CLICKHOUSE = os.getenv("PASSWORD_CLICKHOUSE")
DATABASE_CLICKHOUSE = os.getenv("DATABASE_CLICKHOUSE")
PORT_CLICKHOUSE = os.getenv("PORT_CLICKHOUSE")

app = FastAPI()

# Se crean las instancias de transforme y collector para ser inyectadas en el endpoint
networkTransformer = Transformer(mongo_uri=MONGO_URI)
collector = Collector(networkTransformer)
sender = Sender(loki_url=LOKI_URL)

try:
    ch_port_int = int(PORT_CLICKHOUSE) if PORT_CLICKHOUSE else 8123
except ValueError:
    ch_port_int = 8123

loader = ClickHouseLoader(
    host=IP_CLICKHOUSE,
    user=USER_CLICKHOUSE,
    password=PASSWORD_CLICKHOUSE,
    database=DATABASE_CLICKHOUSE,
    port=PORT_CLICKHOUSE
)

# === ENDPOINT 1: FLUJO NMIS ORIGINAL ===
@app.post("/log-sink/v1/logs")
async def log_sink(request: Request):
    clickHouse_batch = []
    
    try:
        body = await request.body()

        if body.startswith(b'\x1f\x8b'):
            body = gzip.decompress(body)

        payload = json.loads(body)
        resourceLogs = payload.get('resourceLogs', [])
        
        for r_log in resourceLogs:
            scopeLogs = r_log.get('scopeLogs', [])
            for s_log in scopeLogs:
                logRecords = s_log.get('logRecords', [])
                for record in logRecords:
                    try:
                        transformedData = await collector.extractData(record)
                        if transformedData and transformedData.get('node') != "Unknown":
                            await sender.sendData(transformedData)
                            clickHouse_batch.append(transformedData)
                    except Exception as log_err:
                        print(f"⚠️ [LOG ERROR] Saltando registro dañado: {log_err}")
                        continue

        return {"status": "accepted"}
        
    except Exception as e:
        print(f"❌ [REQUEST ERROR] Ocurrió un fallo en el request general: {e}")
        raise HTTPException(status_code=400, detail=str(e))
        
    finally:
        if clickHouse_batch:
            print(f"📦 [BATCH] Forzando inserción de {len(clickHouse_batch)} registros en ClickHouse (network_events).")
            loader.load_batch(clickHouse_batch)
            
            # Enriquecemos automáticamente los nodos del lote y los guardamos en 'network_devices'
            try:
                unique_nodes = list(set(item.get("node") for item in clickHouse_batch if item.get("node") and item.get("node") != "Unknown"))
                if unique_nodes:
                    print(f"🔍 [AUTO-ENRICH] Enriqueciendo y guardando {len(unique_nodes)} nodos únicos en 'network_devices'...")
                    devices_batch = [await networkTransformer.transformSplunk(node_name) for node_name in unique_nodes]
                    loader.load_network_devices(devices_batch)
            except Exception as auto_enrich_err:
                print(f"⚠️ [AUTO-ENRICH ERROR] No se pudo actualizar 'network_devices': {auto_enrich_err}")


# === ENDPOINT 2: NUEVO WEBHOOK SDWAN ===
@app.post("/aci/sdwan/posts")
async def sdwan_sink(request: Request):
    clickHouse_batch = []
    try:
        body = await request.body()
        payload = json.loads(body)

        if isinstance(payload, list):
            for alert in payload:
                transformed = await networkTransformer.transformSDWAN(alert)
                if transformed:
                    clickHouse_batch.append(transformed)
        else:
            transformed = await networkTransformer.transformSDWAN(payload)
            if transformed:
                clickHouse_batch.append(transformed)

        return {"status": "accepted", "processed": len(clickHouse_batch)}

    except Exception as e:
        print(f"❌ [SDWAN WEBHOOK ERROR] Falló la petición: {e}")
        raise HTTPException(status_code=400, detail=str(e))

    finally:
        if clickHouse_batch:
            print(f"📦 [BATCH SDWAN] Forzando inserción de {len(clickHouse_batch)} registros de SDWAN en ClickHouse (network_events).")
            loader.load_batch(clickHouse_batch)

            # Enriquecemos automáticamente los nodos de SDWAN y los guardamos en 'network_devices'
            try:
                unique_nodes = list(set(item.get("node") for item in clickHouse_batch if item.get("node") and item.get("node") != "Unknown"))
                if unique_nodes:
                    print(f"🔍 [AUTO-ENRICH SDWAN] Enriqueciendo y guardando {len(unique_nodes)} nodos únicos en 'network_devices'...")
                    devices_batch = [await networkTransformer.transformSplunk(node_name) for node_name in unique_nodes]
                    loader.load_network_devices(devices_batch)
            except Exception as auto_enrich_err:
                print(f"⚠️ [AUTO-ENRICH SDWAN ERROR] No se pudo actualizar 'network_devices': {auto_enrich_err}")


# === ENDPOINT 3: ENRICHER SPLUNK & CLICKHOUSE LOAD ===
@app.post("/enricher-splunk")
async def enricher_splunk(request: Request):
    try:
        body = await request.body()
        if not body:
            print("⚠️ [ENRICHER SPLUNK] Petición vacía recibida.")
            raise HTTPException(status_code=400, detail="El cuerpo de la petición no puede estar vacío.")

        payload = json.loads(body)
        
        # Permite recibir 'node', 'host', 'name' o una lista de peticiones
        if isinstance(payload, list):
            print(f"📥 [ENRICHER SPLUNK] Procesando lote de {len(payload)} nodos...")
            results = []
            for item in payload:
                node_name = item.get("node") or item.get("host") or item.get("name") or "Unknown"
                enriched = await networkTransformer.transformSplunk(node_name)
                results.append(enriched)
            print(f"🔍 [ENRICHER SPLUNK] Procesados {len(results)} nodos desde Mongo.")
            loader.load_network_devices(results)
            return results
        else:
            node_name = payload.get("node") or payload.get("host") or payload.get("name")
            if not node_name:
                print("⚠️ [ENRICHER SPLUNK] Petición rechazada: Falta el parámetro 'node', 'host' o 'name'.")
                raise HTTPException(status_code=400, detail="Se requiere el campo 'node', 'host' o 'name' en el JSON body.")

            enriched = await networkTransformer.transformSplunk(node_name)
            print(f"🔍 [ENRICHER SPLUNK] Resultado para {node_name}:\n{json.dumps(enriched, indent=2, default=str)}")
            loader.load_network_devices([enriched])
            return enriched

    except json.JSONDecodeError as json_err:
        print(f"❌ [ENRICHER SPLUNK ERROR] JSON con formato malformado: {json_err}")
        raise HTTPException(status_code=400, detail="Formato JSON inválido.")
    except Exception as e:
        print(f"❌ [ENRICHER SPLUNK ERROR] Error inesperado en el endpoint: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/load-network-devices")
async def load_network_devices(request: Request):
    """Endpoint directo para recibir objetos enriquecidos o procesarlos y guardarlos masivamente en ClickHouse."""
    try:
        body = await request.body()
        if not body:
            print("⚠️ [LOAD NETWORK DEVICES] Petición vacía recibida.")
            raise HTTPException(status_code=400, detail="El cuerpo de la petición no puede estar vacío.")

        payload = json.loads(body)
        records = payload if isinstance(payload, list) else [payload]

        loader.load_network_devices(records)
        return {"status": "success", "count": len(records)}
    except json.JSONDecodeError as json_err:
        print(f"❌ [LOAD NETWORK DEVICES ERROR] JSON malformado: {json_err}")
        raise HTTPException(status_code=400, detail="Formato JSON inválido.")
    except Exception as e:
        print(f"❌ [LOAD NETWORK DEVICES ERROR] Falló el procesamiento del lote: {e}")
        raise HTTPException(status_code=400, detail=str(e))


# El bloque de arranque siempre va al final de todo el archivo
if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8080, reload=True)

