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
        self.cache_splunk = TTLCache(maxsize=max_cache, ttl=3600)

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

    def _sanitize_bson(self, obj):
        """Convierte tipos de BSON como ObjectId o datetime a tipos primitivos de Python para permitir la serialización JSON."""
        if isinstance(obj, dict):
            return {k: self._sanitize_bson(v) for k, v in obj.items()}
        elif isinstance(obj, list):
            return [self._sanitize_bson(item) for item in obj]
        elif type(obj).__name__ in ('ObjectId', 'Decimal128'):
            return str(obj)
        elif hasattr(obj, 'isoformat'):
            return obj.isoformat()
        return obj

    async def getDeviceSplunk(self, nodeName: str) -> dict:
        """Realiza la agregación $lookup entre 'devices', 'cims_LOCM1' y 'cmdb_circuits' para devolver el objeto enriquecido con 31 atributos para Splunk."""
        if nodeName in self.cache_splunk:
            return self.cache_splunk[nodeName]

        pipeline = [
            {"$match": {"name": nodeName}},
            {
                "$lookup": {
                    "from": "cims_LOCM1",
                    "let": {
                        "id_localidad": "$location_code",
                        "id_red": "$netcode"
                    },
                    "pipeline": [
                        {
                            "$match": {
                                "$expr": {
                                    "$and": [
                                        {"$eq": ["$location_code", "$$id_localidad"]},
                                        {"$eq": ["$network_code", "$$id_red"]}
                                    ]
                                }
                            }
                        }
                    ],
                    "as": "datos_sitio"
                }
            },
            {
                "$lookup": {
                    "from": "cmdb_circuits",
                    "let": {
                        "id_localidad": "$location_code",
                        "id_red": "$netcode"
                    },
                    "pipeline": [
                        {
                            "$match": {
                                "$expr": {
                                    "$and": [
                                        {"$eq": ["$location_code", "$$id_localidad"]},
                                        {"$eq": ["$network_code", "$$id_red"]}
                                    ]
                                }
                            }
                        }
                    ],
                    "as": "circuitos_en_sitio"
                }
            }
        ]

        try:
            print(f"⚙️ [ENRICHER MONGO] Ejecutando agregación $lookup para nodo '{nodeName}'...")
            cursor = self.collection.aggregate(pipeline)
            docs = await cursor.to_list(length=1)

            if docs:
                doc = docs[0]
                datos_sitio = doc.get("datos_sitio", [])
                sitio = datos_sitio[0] if datos_sitio and isinstance(datos_sitio, list) else {}

                circuitos = doc.get("circuitos_en_sitio", [])
                circuito = circuitos[0] if circuitos and isinstance(circuitos, list) else {}

                # Buscar valores no nulos en la lista de circuitos si el primero no los trae
                pe_val = next((c.get("equipo_pe") for c in circuitos if c.get("equipo_pe")), "N/A")
                ip_pe_val = next((c.get("ip_wan_pe") for c in circuitos if c.get("ip_wan_pe")), "N/A")

                circuitos_sanitizados = self._sanitize_bson(circuitos)

                info = {
                    "HOST": doc.get("name", "N/A"),
                    "CI": doc.get("logical_name", "N/A"),
                    "SECTOR": doc.get("sector", "N/A"),
                    "CUSTOMER": doc.get("company", "N/A"),
                    "NETCODE": doc.get("netcode", "N/A"),
                    "LOCATION": doc.get("location_code", "N/A"),
                    "DEVICE_TYPE": doc.get("subtype") or doc.get("type", "N/A"),
                    "IPADMIN": doc.get("monitoring_ip", "N/A"),
                    "IP_LOOPBACK": doc.get("ip_loopback", "N/A"),
                    "LAN_IP": doc.get("ip_lan", "N/A"),
                    "REGION": sitio.get("region") or doc.get("region", "N/A"),
                    "SITE_CATEGORY": sitio.get("site_category", "N/A"),
                    "SITENAME": doc.get("location_name") or sitio.get("location", "N/A"),
                    "MANUFACTURER": doc.get("manufacturer", "N/A"),
                    "REFERENCE": doc.get("unique_identifier", "N/A"),
                    "DEFAULT_IMPACT": doc.get("wifi_priority", "N/A"),
                    "STATE": sitio.get("state", "N/A"),
                    "TORRE": doc.get("torre", "N/A"),
                    "MODEL": doc.get("model", "N/A"),
                    "ALERT_NAME": doc.get("alert_name", "N/A"),
                    "TELMEX_PRODUCT": doc.get("telmex_product", "N/A"),
                    "SERIAL_NO": doc.get("serial_no_", "N/A"),
                    "POSTAL_CODE": sitio.get("zip", "N/A"),
                    "CITY": sitio.get("city", "N/A"),
                    "BOROUGH_DISTRICT": sitio.get("borough_distrit", "N/A"),
                    "DASH_CLASSIFICATION_": doc.get("dash_classification_2", "N/A"),
                    "COUNTRY": sitio.get("country", "N/A"),
                    "PE": pe_val,
                    "IP": doc.get("ip_wan") or circuito.get("ip_wan", "N/A"),
                    "IP_PE": ip_pe_val,
                    "datos_circuitos": circuitos_sanitizados
                }
            else:
                print(f"⚠️ [ENRICHER MONGO] Nodo '{nodeName}' no encontrado en MongoDB. Retornando valores 'No inventariado'.")
                info = {
                    "HOST": nodeName,
                    "CI": "No inventariado",
                    "SECTOR": "No inventariado",
                    "CUSTOMER": "No inventariado",
                    "NETCODE": "No inventariado",
                    "LOCATION": "No inventariado",
                    "DEVICE_TYPE": "No inventariado",
                    "IPADMIN": "No inventariado",
                    "IP_LOOPBACK": "No inventariado",
                    "LAN_IP": "No inventariado",
                    "REGION": "No inventariado",
                    "SITE_CATEGORY": "No inventariado",
                    "SITENAME": "No inventariado",
                    "MANUFACTURER": "No inventariado",
                    "REFERENCE": "No inventariado",
                    "DEFAULT_IMPACT": "No inventariado",
                    "STATE": "No inventariado",
                    "TORRE": "No inventariado",
                    "MODEL": "No inventariado",
                    "ALERT_NAME": "No inventariado",
                    "TELMEX_PRODUCT": "No inventariado",
                    "SERIAL_NO": "No inventariado",
                    "POSTAL_CODE": "No inventariado",
                    "CITY": "No inventariado",
                    "BOROUGH_DISTRICT": "No inventariado",
                    "DASH_CLASSIFICATION_": "No inventariado",
                    "COUNTRY": "No inventariado",
                    "PE": "No inventariado",
                    "IP": "No inventariado",
                    "IP_PE": "No inventariado",
                    "datos_circuitos": []
                }

            self.cache_splunk[nodeName] = info
            return info

        except Exception as e:
            print(f"❌ [ENRICHER MONGO ERROR] Falló la agregación de Mongo para nodo '{nodeName}': {e}")
            return {
                "HOST": nodeName,
                "CI": "Error DB",
                "SECTOR": "Error DB",
                "CUSTOMER": "Error DB",
                "NETCODE": "Error DB",
                "LOCATION": "Error DB",
                "DEVICE_TYPE": "Error DB",
                "IPADMIN": "Error DB",
                "IP_LOOPBACK": "Error DB",
                "LAN_IP": "Error DB",
                "REGION": "Error DB",
                "SITE_CATEGORY": "Error DB",
                "SITENAME": "Error DB",
                "MANUFACTURER": "Error DB",
                "REFERENCE": "Error DB",
                "DEFAULT_IMPACT": "Error DB",
                "STATE": "Error DB",
                "TORRE": "Error DB",
                "MODEL": "Error DB",
                "ALERT_NAME": "Error DB",
                "TELMEX_PRODUCT": "Error DB",
                "SERIAL_NO": "Error DB",
                "POSTAL_CODE": "Error DB",
                "CITY": "Error DB",
                "BOROUGH_DISTRICT": "Error DB",
                "DASH_CLASSIFICATION_": "Error DB",
                "COUNTRY": "Error DB",
                "PE": "Error DB",
                "IP": "Error DB",
                "IP_PE": "Error DB",
                "datos_circuitos": []
            }
