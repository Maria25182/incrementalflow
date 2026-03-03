import os
import sys

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, current_timestamp, when, lit
from incrementalflow.validators import DataQualityRule, DataQualityValidator
from incrementalflow.watermark import WatermarkManager, FileWatermarkStore
from datetime import datetime

print("=" * 70)
print("🏢 ENTENDIENDO IncrementalFlow - Demo Interactiva")
print("=" * 70)

spark = SparkSession.builder.appName("Demo").master("local[1]").getOrCreate()

# ============================================================
# PARTE 1: WATERMARK MANAGER
# ============================================================

print("\n" + "=" * 70)
print("PARTE 1️⃣: WATERMARK MANAGER - ¿Hasta dónde procesé?")
print("=" * 70)

wm = WatermarkManager(store=FileWatermarkStore("demo_watermarks.json"))

print("\n📝 Escenario: Procesamos datos día por día")
print("\n🗓️  Día 1 - Procesamos hasta 2024-01-01")
wm.save_watermark("polizas_example", datetime(2024, 1, 1))
print(f"   ✅ Watermark guardado: {wm.get_watermark('polizas_example')}")

print("\n🗓️  Día 2 - ¿Hasta dónde procesé?")
ultimo = wm.get_watermark("polizas_example")
print(f"   📖 Último watermark: {ultimo}")
print(f"   👉 Solo proceso datos DESPUÉS de {ultimo}")

print("\n🗓️  Día 2 - Procesamos hasta 2024-01-02")
wm.save_watermark("polizas_example", datetime(2024, 1, 2))
print(f"   ✅ Nuevo watermark: {wm.get_watermark('polizas_example')}")

print("\n💡 CONCLUSIÓN: El watermark guarda automáticamente 'hasta dónde procesé'")
print("   para no reprocesar datos viejos cada vez.")

# ============================================================
# PARTE 2: DATA QUALITY VALIDATORS
# ============================================================

print("\n\n" + "=" * 70)
print("PARTE 2️⃣: VALIDADORES DE CALIDAD - ¿Los datos son buenos?")
print("=" * 70)

# Datos de prueba con problemas
datos_con_problemas = [
    (1, "POL-001", "Juan Pérez", "ACTIVA", 1200.0),
    (2, "POL-002", None, "ACTIVA", 1500.0),          # ❌ Nombre nulo
    (3, "POL-003", "Carlos López", "ACTIVA", -800.0), # ❌ Monto negativo
    (1, "POL-001", "Juan Pérez", "ACTIVA", 1200.0),  # ❌ Duplicado
    (5, "POL-005", "Luis Rodríguez", "ACTIVA", 1100.0),
]

df_problemas = spark.createDataFrame(
    datos_con_problemas,
    ["poliza_id", "numero_poliza", "nombre_asegurado", "estado", "prima"]
)

print("\n📊 Datos con problemas:")
df_problemas.show()

# Definir reglas
reglas = [
    DataQualityRule.no_nulls(["poliza_id", "nombre_asegurado"]),
    DataQualityRule.no_duplicates(["poliza_id"]),
    DataQualityRule.value_range("prima", min_val=0, max_val=100000),
]

print("\n🔍 Aplicando validaciones...")
validator = DataQualityValidator(reglas)

try:
    validator.validate(df_problemas)
    print("✅ Validación pasó")
except ValueError as e:
    print(f"❌ Validación FALLÓ: {e}")

print("\n💡 CONCLUSIÓN: Los validadores detectan problemas ANTES de cargar")
print("   datos malos a Silver/Gold.")

# Ahora datos buenos
print("\n\n" + "=" * 70)
print("Probando con DATOS BUENOS...")
print("=" * 70)

datos_buenos = [
    (1, "POL-001", "Juan Pérez", "ACTIVA", 1200.0),
    (2, "POL-002", "María García", "ACTIVA", 1500.0),
    (3, "POL-003", "Carlos López", "ACTIVA", 800.0),
]

df_buenos = spark.createDataFrame(
    datos_buenos,
    ["poliza_id", "numero_poliza", "nombre_asegurado", "estado", "prima"]
)

print("\n📊 Datos buenos:")
df_buenos.show()

print("\n🔍 Aplicando validaciones...")
resultados = validator.validate(df_buenos)

print("\n✅ Validación PASÓ - Todas las reglas OK:")
for r in resultados:
    print(f"   ✅ {r.rule_name}: {r.message}")

# ============================================================
# PARTE 3: TRANSFORMACIONES
# ============================================================

print("\n\n" + "=" * 70)
print("PARTE 3️⃣: TRANSFORMACIONES - Limpieza y Enriquecimiento")
print("=" * 70)

datos_sucios = [
    (1, " pol-001 ", "juan pérez  ", "activa", 1200.0),
    (2, "POL-002", "  maría garcía", "ACTIVA", 1500.0),
    (3, "pol-003  ", "Carlos López", "pendiente", 800.0),
]

df_sucio = spark.createDataFrame(
    datos_sucios,
    ["poliza_id", "numero_poliza", "nombre_asegurado", "estado", "prima"]
)

print("\n📊 Datos ANTES de limpiar:")
df_sucio.show(truncate=False)

# Aplicar transformaciones
df_limpio = (df_sucio
    .withColumn("numero_poliza", trim(col("numero_poliza")))
    .withColumn("numero_poliza", upper(col("numero_poliza")))
    .withColumn("nombre_asegurado", upper(trim(col("nombre_asegurado"))))
    .withColumn("estado", upper(trim(col("estado"))))
    .withColumn("categoria",
        when(col("prima") >= 1500, "PREMIUM")
        .when(col("prima") >= 1000, "STANDARD")
        .otherwise("BASICA")
    )
    .withColumn("cargado_en", current_timestamp())
)

print("\n📊 Datos DESPUÉS de limpiar:")
df_limpio.show(truncate=False)

print("\n💡 CONCLUSIÓN: Las transformaciones estandarizan y enriquecen datos")

# ============================================================
# PARTE 4: MERGE/UPSERT (conceptual)
# ============================================================

print("\n\n" + "=" * 70)
print("PARTE 4️⃣: MERGE/UPSERT - Actualizar sin duplicar")
print("=" * 70)

print("\n📊 Silver actual (3 pólizas):")
silver_inicial = [
    (1, "POL-001", "JUAN PÉREZ", "ACTIVA", 1200.0, "2024-01-01"),
    (2, "POL-002", "MARÍA GARCÍA", "ACTIVA", 1500.0, "2024-01-01"),
    (3, "POL-003", "CARLOS LÓPEZ", "ACTIVA", 800.0, "2024-01-01"),
]
df_silver = spark.createDataFrame(
    silver_inicial,
    ["poliza_id", "numero_poliza", "nombre_asegurado", "estado", "prima", "fecha_carga"]
)
df_silver.show(truncate=False)

print("\n📥 Datos nuevos que llegan (4 registros):")
datos_nuevos = [
    (4, "POL-004", "ANA MARTÍNEZ", "ACTIVA", 2000.0, "2024-01-02"),  # NUEVO
    (5, "POL-005", "LUIS RODRÍGUEZ", "ACTIVA", 1100.0, "2024-01-02"), # NUEVO  
    (2, "POL-002", "MARÍA GARCÍA", "ANULADA", 1500.0, "2024-01-02"),  # ACTUALIZACIÓN
    (3, "POL-003", "CARLOS LÓPEZ", "PENDIENTE", 800.0, "2024-01-02"), # ACTUALIZACIÓN
]
df_nuevos = spark.createDataFrame(
    datos_nuevos,
    ["poliza_id", "numero_poliza", "nombre_asegurado", "estado", "prima", "fecha_carga"]
)
df_nuevos.show(truncate=False)

print("\n🔄 OPCIÓN MALA - APPEND (duplica):")
df_append = df_silver.union(df_nuevos)
print(f"   Total registros: {df_append.count()} (¡hay duplicados!)")
print("   Póliza 2 y 3 aparecen 2 veces ❌")

print("\n🔄 OPCIÓN BUENA - MERGE/UPSERT (IncrementalLoader lo hace automático):")
print("   1. Si poliza_id existe → ACTUALIZA")
print("   2. Si poliza_id NO existe → INSERTA")
print("   Resultado: 5 registros SIN duplicados ✅")

# Simular merge manualmente para demostrar
from pyspark.sql.functions import coalesce
df_merge = (df_nuevos
    .alias("nuevo")
    .join(df_silver.alias("viejo"), "poliza_id", "full_outer")
    .select(
        coalesce(col("nuevo.poliza_id"), col("viejo.poliza_id")).alias("poliza_id"),
        coalesce(col("nuevo.numero_poliza"), col("viejo.numero_poliza")).alias("numero_poliza"),
        coalesce(col("nuevo.nombre_asegurado"), col("viejo.nombre_asegurado")).alias("nombre_asegurado"),
        coalesce(col("nuevo.estado"), col("viejo.estado")).alias("estado"),
        coalesce(col("nuevo.prima"), col("viejo.prima")).alias("prima"),
        coalesce(col("nuevo.fecha_carga"), col("viejo.fecha_carga")).alias("fecha_carga"),
    )
)

print("\n📊 Silver DESPUÉS del merge:")
df_merge.orderBy("poliza_id").show(truncate=False)
print(f"   Total: {df_merge.count()} registros (sin duplicados) ✅")

# ============================================================
# RESUMEN FINAL
# ============================================================

print("\n\n" + "=" * 70)
print("✨ RESUMEN: Así funciona IncrementalFlow")
print("=" * 70)

print("""
┌─────────────────────────────────────────────────────────────┐
│  1️⃣  WATERMARK: Guarda "hasta dónde procesé"                │
│      → Solo lee datos nuevos, no reprocesa todo             │
│                                                              │
│  2️⃣  VALIDADORES: Revisa calidad ANTES de cargar            │
│      → Detecta nulls, duplicados, rangos inválidos          │
│                                                              │
│  3️⃣  TRANSFORMACIONES: Limpia y enriquece datos             │
│      → Estandariza formato, agrega columnas calculadas      │
│                                                              │
│  4️⃣  MERGE/UPSERT: Actualiza sin duplicar                   │
│      → Si existe: actualiza | Si no existe: inserta         │
│                                                              │
│  TODO ESTO LO HACE IncrementalLoader AUTOMÁTICAMENTE 🚀     │
└─────────────────────────────────────────────────────────────┘

💡 EN TU TRABAJO DIARIO:

Bronze (raw data) ──→ IncrementalLoader ──→ Silver (clean data)
                           │
                           ├─ Lee solo datos nuevos (watermark)
                           ├─ Valida calidad (validators)
                           ├─ Limpia datos (transformations)
                           └─ Hace merge sin duplicar (upsert)
""")

print("=" * 70)
print("🎓 ¿Entiendes cómo funciona? Responde:")
print("   1. ¿Qué hace el watermark?")
print("   2. ¿Qué pasa si un dato tiene un null en campo crítico?")
print("   3. ¿Diferencia entre append y upsert?")
print("=" * 70)

spark.stop()