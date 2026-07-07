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
            print(f"📦 [BATCH] Forzando inserción de emergencia de {len(clickHouse_batch)} registros en ClickHouse.")
            loader.load_batch(clickHouse_batch)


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
            print(f"📦 [BATCH SDWAN] Forzando inserción de {len(clickHouse_batch)} registros de SDWAN en ClickHouse.")
            loader.load_batch(clickHouse_batch)


# El bloque de arranque siempre va al final de todo el archivo
if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8080, reload=True)
