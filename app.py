import os
import json
import logging
import time
import uuid
import re
import hashlib
import pandas as pd
from flask import Flask, request, jsonify
from google.cloud import dataproc_v1 as dataproc
from google.cloud import storage
import google.generativeai as genai

# ==========================================
# 1. CONFIGURACIÓN
# ==========================================
logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)s | %(message)s')
logger = logging.getLogger(__name__)

CONFIG_FILE = "config.json"
config = {}
try:
    with open(CONFIG_FILE, "r") as f:
        config = json.load(f)
except:
    exit(1)

API_KEY = config.get("gemini_api_key")
PROJECT_ID = config.get("gcp_project_id")
REGION = config.get("gcp_region")
CLUSTER_NAME = config.get("dataproc_cluster_name")
BUCKET_NAME = config.get("gcs_bucket_name")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = config.get("gcp_credentials_file", "credentials.json")

genai.configure(api_key=API_KEY)

LISTA_MODELOS_DINAMICA = ["models/gemini-1.5-flash"]
try:
    candidatos = [m.name for m in genai.list_models() if 'generateContent' in m.supported_generation_methods]
    if candidatos:
        candidatos.sort(key=lambda x: 'flash' not in x)
        LISTA_MODELOS_DINAMICA = candidatos
except:
    pass

app = Flask(__name__)


# ==========================================
# 2. UTILIDADES
# ==========================================

def calcular_hash_md5(file_obj):
    file_obj.seek(0)
    hash_md5 = hashlib.md5()
    for chunk in iter(lambda: file_obj.read(4096), b""):
        hash_md5.update(chunk)
    file_obj.seek(0)
    return hash_md5.hexdigest()


def es_sql_seguro(sql):
    if ";" in sql: return False
    if "--" in sql or "/*" in sql: return False
    patron = r"\b(DROP|DELETE|INSERT|UPDATE|ALTER|TRUNCATE|GRANT|REVOKE|CREATE|REPLACE)\b"
    if re.search(patron, sql, re.IGNORECASE): return False
    return True


def limpiar_nombre_seguro(texto):
    """
    Limpia strings para que sean seguros tanto para nombres de archivos como para variables.
    Ej: '2022-2023 Stats.csv' -> '2022_2023_stats'
    """
    # 1. Quitar extensión si la tiene
    if texto.endswith(".csv"):
        texto = texto[:-4]

    # 2. Reemplazar caracteres no alfanuméricos por guion bajo
    limpio = re.sub(r'[^a-zA-Z0-9]', '_', texto.lower())

    # 3. Eliminar guiones bajos repetidos
    limpio = re.sub(r'_+', '_', limpio).strip('_')

    # 4. Asegurar que no empiece con número
    if limpio and limpio[0].isdigit():
        limpio = "t_" + limpio

    return limpio


def subir_y_analizar(file_obj, filename_original):
    # 1. Limpieza del nombre físico del archivo para GCS (SIN ESPACIOS)
    # Esto evita errores en rutas de Hadoop/Spark
    nombre_base_limpio = limpiar_nombre_seguro(filename_original)

    archivo_hash = calcular_hash_md5(file_obj)
    # El archivo en la nube se llamará: uploads/HASH_nombre_limpio.csv
    blob_name = f"uploads/{archivo_hash}_{nombre_base_limpio}.csv"
    uri = f"gs://{BUCKET_NAME}/{blob_name}"

    file_obj.seek(0)
    encoding_detectado = "utf-8"
    sep_detectado = ","  # Por defecto

    # 2. Detección de Encoding y Separador
    try:
        # Leemos la primera línea cruda para adivinar el separador
        first_line = file_obj.readline()
        file_obj.seek(0)

        try:
            line_str = first_line.decode('utf-8')
        except:
            line_str = first_line.decode('latin-1')
            encoding_detectado = "iso-8859-1"

        # Heurística simple: Si hay más ; que , es probable que sea punto y coma
        if line_str.count(';') > line_str.count(','):
            sep_detectado = ";"

        # Leemos el dataframe con los parámetros detectados
        df_preview = pd.read_csv(file_obj, nrows=3, encoding=encoding_detectado, sep=sep_detectado)

    except Exception as e:
        logger.warning(f"⚠️ Fallo lectura automática ({e}). Reintentando con valores por defecto...")
        file_obj.seek(0)
        try:
            # Fallback a Latin-1 y coma
            encoding_detectado = "iso-8859-1"
            df_preview = pd.read_csv(file_obj, nrows=3, encoding='latin-1')
        except:
            df_preview = pd.DataFrame()

    if not df_preview.empty:
        cols = list(df_preview.columns)
        ejemplo_datos = str(df_preview.iloc[0].tolist())
    else:
        cols = []
        ejemplo_datos = "Sin datos"

    file_obj.seek(0)

    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(blob_name)

    if blob.exists():
        logger.info(f"⚡ Caché: {blob_name}")
    else:
        logger.info(f"Subiendo: {blob_name}...")
        blob.upload_from_file(file_obj)

    # Retornamos todo lo necesario para Spark
    return cols, uri, ejemplo_datos, encoding_detectado, sep_detectado, nombre_base_limpio


def consultar_gemini_join(esquemas, pregunta):
    texto_tablas = ""
    for nombre_tabla_logico, info in esquemas.items():
        cols = info['cols']
        ejemplo = info['ejemplo']

        texto_tablas += f"""
        - Tabla '{nombre_tabla_logico}':
          Columnas: {cols}
          EJEMPLO DE DATOS REALES (MIRA AQUÍ EL VOCABULARIO): {ejemplo}
        """

    prompt = f"""
    Eres un experto en PySpark SQL. 
    Tablas y sus MUESTRAS DE DATOS:
    {texto_tablas}

    Usuario: "{pregunta}"

    Instrucciones CRÍTICAS:
    1. Genera SOLO el SQL.
    2. Usa el nombre EXACTO de la tabla.
    3. NO uses Markdown.
    4. Tipos de dato: Si haces CAST, usa DOUBLE.
    5. FLEXIBILIDAD: Usa SIEMPRE `lower(col) LIKE lower('%valor%')`.
    6. ADAPTACIÓN AL VOCABULARIO (CLAVE):
       - Analiza los 'EJEMPLOS DE DATOS REALES' para entender qué palabras usa la base de datos.
       - Si el usuario usa un término coloquial (ej: "Alcohol", "Goles", "Plata") y la base de datos usa otro técnico en inglés (ej: "LIQUOR", "Goals", "Sales"), USA EL TÉRMINO DE LA BASE DE DATOS.
       - NO busques literalmente lo que dice el usuario si ves que en el ejemplo se llama diferente. ADÁPTALO.
    """

    for modelo in LISTA_MODELOS_DINAMICA:
        try:
            model = genai.GenerativeModel(modelo, generation_config=genai.GenerationConfig(temperature=0.0))
            resp = model.generate_content(prompt)
            return resp.text.replace("```sql", "").replace("```", "").strip().replace("\n", " ").replace(";", "")
        except:
            continue
    return None


def leer_resultado(job_uuid):
    try:
        client = storage.Client()
        blobs = client.bucket(BUCKET_NAME).list_blobs(prefix=f"salidas/{job_uuid}/")
        res = []
        for blob in blobs:
            if blob.name.endswith(".json") and blob.size > 0:
                txt = blob.download_as_text()
                for line in txt.strip().split('\n'):
                    if line: res.append(json.loads(line))
        return res
    except:
        return [{"error": "Error resultados"}]


# ==========================================
# 3. ENDPOINT
# ==========================================

@app.route('/upload-and-ask', methods=['POST'])
def procesar():
    archivos = request.files.getlist('files')
    pregunta = request.form.get('pregunta')

    if not archivos and 'file' in request.files: archivos = [request.files['file']]
    if not archivos or not pregunta: return jsonify({"error": "Faltan datos"}), 400

    esquemas_detectados = {}
    bloque_cargas_spark = ""

    for archivo in archivos:
        filename = archivo.filename

        # Obtenemos TODOS los metadatos necesarios (incluyendo el separador ; o ,)
        cols, uri, ejemplo, encoding_spark, sep_spark, nombre_tabla_limpio = subir_y_analizar(archivo, filename)

        esquemas_detectados[nombre_tabla_limpio] = {"cols": cols, "ejemplo": ejemplo}

        # Construimos la carga de Spark INYECTANDO el separador y encoding detectados
        bloque_cargas_spark += f"""
    # Carga optimizada para {filename}
    df_{nombre_tabla_limpio} = spark.read.option("header","true").option("inferSchema","true").option("encoding", "{encoding_spark}").option("sep", "{sep_spark}").csv("{uri}")
    df_{nombre_tabla_limpio}.createOrReplaceTempView("{nombre_tabla_limpio}")
        """

    sql = consultar_gemini_join(esquemas_detectados, pregunta)
    if not sql: return jsonify({"error": "Error IA"}), 500

    if not es_sql_seguro(sql): return jsonify({"error": "SQL Inseguro"}), 403

    job_uuid = str(uuid.uuid4())

    pyspark_code = f"""
from pyspark.sql import SparkSession
def main():
    spark = SparkSession.builder.appName("NLQuery").getOrCreate()
    {bloque_cargas_spark}

    query = \"\"\"{sql}\"\"\"
    try:
        print(f"--- EJECUTANDO: {{query}} ---")
        res = spark.sql(query)
        res.write.mode("overwrite").json("gs://{BUCKET_NAME}/salidas/{job_uuid}")
    except Exception as e:
        print(f"Error Spark: {{e}}")
        raise e
    spark.stop()

if __name__ == "__main__":
    main()
    """

    # Debug visual
    logger.info("--- CÓDIGO PYSPARK GENERADO ---")
    logger.info(pyspark_code)
    logger.info("-------------------------------")

    try:
        storage.Client().bucket(BUCKET_NAME).blob(f"scripts/job_{job_uuid}.py").upload_from_string(pyspark_code)

        job_client = dataproc.JobControllerClient(
            client_options={"api_endpoint": f"{REGION}-dataproc.googleapis.com:443"})
        job = {"placement": {"cluster_name": CLUSTER_NAME},
               "pyspark_job": {"main_python_file_uri": f"gs://{BUCKET_NAME}/scripts/job_{job_uuid}.py"}}

        job_client.submit_job_as_operation(request={"project_id": PROJECT_ID, "region": REGION, "job": job}).result()

        return jsonify({
            "status": "Exito",
            "sql_ejecutado": sql,
            "resultado": leer_resultado(job_uuid)
        })
    except Exception as e:
        logger.error(f"Error Job: {e}")
        return jsonify({"error": str(e)}), 500


if __name__ == '__main__':
    app.run(debug=True, port=5000)