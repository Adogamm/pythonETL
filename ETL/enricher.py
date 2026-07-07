import urllib.parse
from motor.motor_asyncio import AsyncIOMotorClient  # Importamos motor
from cachetools import TTLCache

class MongoEnricher:
    def __init__(self, uri: str, max_cache=20000):
        # Codificamos la URI de forma segura antes de establecer la conexión
        safe_uri = self._get_safe_uri(uri)
        
        # Cliente Asíncrono de Motor
        self.client = AsyncIOMotorClient(
            safe_uri,
            maxPoolSize=25,
            minPoolSize=5,
            maxIdleTimeMS=10000
            )
        self.collection = self.client['BigNodes']['devices']
        self.cache = TTLCache(maxsize=max_cache, ttl=3600)

    def _get_safe_uri(self, uri: str) -> str:
        """Codifica los caracteres especiales de la contraseña en la URI."""
        try:
            auth_part = uri.split('@')[0].replace('mongodb://', '')
            user, password = auth_part.split(':')
            password_codificada = urllib.parse.quote(password)
            return uri.replace(f":{password}", f":{password_codificada}")
        except Exception:
            return uri

    # Definimos el método como asíncrono
    async def getDevice(self, nodeName: str):
        # 1. Intentamos sacar de la RAM (Velocidad máxima)
        if nodeName in self.cache:
            return self.cache[nodeName]
        
        # 2. Si no está en caché, consultamos en MongoDB de forma asíncrona
        try:
            # Agregamos el 'await' para la consulta
            doc = await self.collection.find_one({"name": nodeName})
            
            if doc:
                info = {
                    "sector": doc.get("sector", "Sector desconocido"),
                    "company": doc.get("company", "Compañía desconocida"),
                    "manufacturer": doc.get("manufacturer", "Fabricante desconocido"),
                    "model": doc.get("model", "Modelo desconocido")
                }
            else:
                info = {
                    "sector": "No inventariado",
                    "company": "No inventariado",
                    "manufacturer": "No inventariado",
                    "model": "No inventariado"
                }
            
            # Guardamos en la caché antes de entregar el resultado
            self.cache[nodeName] = info
            return info
            
        except Exception as e:
            # Ajustamos el retorno de error para que coincida con tu estructura de llaves
            print(f">>> [ENRICHER ERROR] Mongo no responde: {e}")
            return {
                "sector": "Error DB", 
                "company": "Error DB", 
                "manufacturer": "Error DB", 
                "model": "Error DB"
            }