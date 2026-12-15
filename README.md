# Sistema End-to-End de Analítica de Emergencias Línea 123 Bogotá (24 Meses)

**Proyecto Final Integrador — Unidad 5 | Herramientas de Big Data**  
**Autor:** Jose Antonio Leao Ferrer  
**Repositorio GitHub:** https://github.com/jose9410/proyecto-final-bigdata-linea123  
**Stack principal:** Apache Spark (PySpark 4.0.5 / 4.2.0) · Parquet (Snappy) · Delta Lake (Databricks) · Plotly · ipywidgets · Polars · SQLite

---

## 1. Descripción General y Arquitectura

Este proyecto implementa un sistema analítico **end-to-end** bajo una **Arquitectura Medallón (Bronze → Silver → Gold)** y un **esquema estrella ligero** sobre **24 meses completos** de registros históricos de llamadas de emergencias a la **Línea 123 de Bogotá** (fuente oficial: [Datos Abiertos Bogotá](https://datosabiertos.bogota.gov.co/dataset/llamadas-de-urgencias-y-emergencias-que-ingresan-a-traves-de-la-linea-123)).

```text
Datos Abiertos Bogotá (CKAN API / 24 meses completos: 2024-08 a 2026-10)
        │
        ▼
[CAPA BRONZE - Raw Inmutable]
  └─ emergencias_24m_raw.csv (260,663 filas brutas | 31.83 MB | reintento automático por archivo)
        │
        ▼  PySpark: Proyección temprana · try_to_timestamp multi-formato · Limpieza UTF-8
        │  Deduplicación exacta (idempotencia) · Localidades 1..20 · Edad normalizada según Unidad
        │  Broadcast Joins (dim_localidad + dim_prioridad) · persist(MEMORY_AND_DISK)
[CAPA SILVER - Processed Optimizado]
  └─ emergencias_24m_silver.parquet (229,888 válidos | 4.39 MB | Snappy | particionado anio/mes)
        │
        ├──▶ [CAPA GOLD - Curated Analítico] (5 tablas agregadas + Window Functions, integridad 100 %)
        ├──▶ [EVALUACIÓN Y BENCHMARKS] (Optimizaciones Spark, Formatos, Motores y Escalabilidad 6–24M)
        ├──▶ [PORTABILIDAD DATABRICKS] (Unity Catalog Volume + Photon Serverless + Delta Lake)
        └──▶ [DASHBOARD INTERACTIVO PLOTLY 3×2] (Consultas y filtros en vivo ejecutados en PySpark)
```

---

## 2. Guía de Carpetas y Entregables del Repositorio

El repositorio (y su archivo `.zip` espejo en la plataforma virtual) está organizado en **3 carpetas principales** para facilitar su revisión:

| Ruta | Contenido | Qué validar aquí |
|---|---|---|
| [`README.md`](README.md) | Documentación técnica general | Arquitectura, instrucciones de despliegue, justificación de optimizaciones, resumen de métricas y captura de Databricks. |
| [`requirements.txt`](requirements.txt) | Dependencias de Python | Librerías necesarias para replicar el proyecto en Colab o entorno local. |
| **`notebooks/`** | **Código ejecutable (con salidas guardadas)** | |
| ├─ [`01_Proyecto_Final_Linea123_Colab.ipynb`](notebooks/01_Proyecto_Final_Linea123_Colab.ipynb) | Notebook principal en Google Colab | Pipeline end-to-end 24M, auditoría de calidad, optimizaciones Spark, benchmarks rigurosos, escalabilidad, **Dashboard interactivo Plotly 3×2 conectado a PySpark** y cierre limpio (`unpersist()` + `spark.stop()`). |
| └─ [`02_Validacion_Portabilidad_Databricks.ipynb`](notebooks/02_Validacion_Portabilidad_Databricks.ipynb) | Notebook PoC en Databricks Free Edition | Lectura desde Unity Catalog Volume (`/Volumes/workspace/default/linea123/`), `BroadcastHashJoin`, integridad 100 % Silver–Gold y escritura nativa en **Delta Lake**. |
| **`docs/`** | **Documentación final, Slides, Video y Evidencia** | |
| ├─ [`Reporte_Final_Proyecto_U5.pdf`](docs/Reporte_Final_Proyecto_U5.pdf) | Reporte Final del Proyecto (PDF) | Diseño arquitectónico, auditoría de calidad 24M, optimizaciones, validación Databricks, benchmark detallado, escalabilidad, hallazgos de negocio y referencias técnicas. |
| ├─ [`Presentacion_Ejecutiva_U5.pdf`](docs/Presentacion_Ejecutiva_U5.pdf) | Slides de Sustentación (12 diapositivas) | Presentación ejecutiva alineada a los 3 bloques de evaluación (Demo, Arquitectura/Rendimiento y Negocio). |
| ├─ [`Sustentacion_Ejecutiva_U5.mp4`](docs/Sustentacion_Ejecutiva_U5.mp4) | Video de Sustentación Ejecutiva (≤ 12 min) | Demostración en vivo del dashboard en Colab, explicación técnica y conclusiones de negocio. |
| └─ [`evidencias/databricks_ejecucion_exitosa.png`](docs/evidencias/databricks_ejecucion_exitosa.png) | Captura oficial de Databricks | Evidencia visual de ejecución exitosa (`Spark 4.2.0 + Photon`, 24 meses, tabla Delta escrita en 12.74 s). |
| **`outputs/`** | **Evidencias numéricas y gráficas de trazabilidad** | |
| ├─ [`metricas_finales_24m.xlsx`](outputs/metricas_finales_24m.xlsx) | Reporte cuantitativo en Excel | 6 hojas con resultados consolidados y **fórmulas dinámicas** (`=SUM`, `=SUMPRODUCT`) en la matriz multicriterio y análisis de sensibilidad. |
| ├─ [`resumen_ejecutivo_24m.json`](outputs/resumen_ejecutivo_24m.json) | Fuente única de métricas (JSON) | Todas las cifras exactas de calidad, benchmarks, escalabilidad e insights de negocio. |
| ├─ [`pipeline_24m.log`](outputs/pipeline_24m.log) | Bitácora estructurada del pipeline | Traza de ejecución con niveles INFO/WARNING y prueba controlada de recuperación por reintento. |
| └─ `graficos/` (5 PNG a 300 DPI) | Gráficas técnicas y de negocio | `01_benchmark_motores_24m.png`, `02_optimizaciones_spark_24m.png`, `03_comparacion_formatos_24m.png`, `04_escalabilidad_24m.png`, `05_resumen_negocio_24m.png`. |

---

## 3. Instrucciones de Despliegue y Ejecución

### Opción A: Google Colab (Entorno Principal End-to-End)
1. Abrir `notebooks/01_Proyecto_Final_Linea123_Colab.ipynb` en [Google Colab](https://colab.research.google.com/).
2. Seleccionar **Entorno de ejecución → Reiniciar sesión y ejecutar todo (`Restart & Run All`)**.
3. Autorizar el montaje de Google Drive (se crea automáticamente `/content/drive/MyDrive/BigData_Emergencias_123_U5/`).
4. La celda 0 instala las librerías (`requirements.txt`), la Sección 2 descarga automáticamente los **24 meses completos** desde la API CKAN de Datos Abiertos Bogotá (con reintento automático de hasta 3 intentos solo para archivos faltantes) y las secciones 3 a 7 ejecutan el pipeline PySpark, los benchmarks, la exportación de artefactos y el **Dashboard Interactivo 3×2 en Plotly**.
5. Al concluir el uso del dashboard, cambiar `CERRAR_SPARK_AHORA = True` en la Sección 8 para liberar caché (`unpersist()`) y cerrar la sesión (`spark.stop()`).

### Opción B: Databricks Community / Free Edition (Validación de Portabilidad)
1. Subir el archivo consolidado `emergencias_24m_raw.csv` a un volumen administrado en **Unity Catalog** (`workspace.default.linea123`), evitando timeouts salientes del portal gubernamental desde IPs de nube.
2. Importar `notebooks/02_Validacion_Portabilidad_Databricks.ipynb` en `Workspace → Import`, conectar a cómputo **Serverless** (o clúster Classic) y ejecutar **Run All**.

### Opción C: Entorno Local (Python 3.10+ y Java 11/17)
```bash
git clone https://github.com/jose9410/proyecto-final-bigdata-linea123.git
cd proyecto-final-bigdata-linea123
pip install -r requirements.txt
jupyter notebook notebooks/01_Proyecto_Final_Linea123_Colab.ipynb
```

---

## 4. Justificación Técnica de Optimizaciones Aplicadas

1. **Refactorización Modular y Resiliencia (`try-except` + Reintentos + `logging`):**
   - Se migró el prototipo monolítico en Pandas (Unidad 4) a funciones modulares de responsabilidad única (`ConfigPipeline`, `crear_sesion_spark`, `ejecutar_ingesta_bronze_24m`, `procesar_capa_silver`, `construir_capa_gold`, `consultar_backend_pyspark`), envueltas en el decorador `@ejecutar_con_reintento` con bitácora estructurada (`pipeline_24m.log`) y validadas mediante una prueba controlada de fallo transitorio simulado (recuperación exitosa en intento 2).
2. **Particionamiento Óptimo (Cómputo y Almacenamiento):**
   - **Shuffle Partitions (`2–3× núcleos`):** En Google Colab (2 núcleos de CPU), se ajustó `spark.sql.shuffle.partitions` dinámicamente de `200` (valor por defecto) a **`6`** (`3× cores`) junto con **Adaptive Query Execution (AQE)**, reduciendo el tiempo de ejecución en **75.9 %** (de `2.59 s` a `0.62 s`).
   - **Particionamiento Físico:** La capa Silver en Parquet (Snappy) se particiona exclusivamente por `anio` y `mes` (24 particiones equilibradas), evitando el problema de archivos pequeños (*small files*) al no particionar por `LOCALIDAD` y habilitando *partition pruning* en los filtros temporales del dashboard.
3. **Broadcast Joins (`F.broadcast()`):**
   - Los cruces contra tablas de referencia pequeñas (`dim_localidad` con las 20 localidades oficiales y zonas de Bogotá; `dim_prioridad` con orden de severidad y SLA, ambas `< 1 MB`) usan `F.broadcast()`, verificado como `BroadcastHashJoin` en `.explain()`, eliminando *shuffles* de red en entornos distribuidos.
4. **Proyección de Columnas y Gestión Controlada de Caché:**
   - Se seleccionan únicamente las columnas analíticas requeridas desde la lectura Silver y se aplica `.persist(StorageLevel.MEMORY_AND_DISK)` **solo** sobre el DataFrame Silver reutilizado en Gold, benchmarks y dashboard (**-49.1 %** de tiempo en 3 consultas repetidas), liberándolo con `.unpersist()` y cerrando con `spark.stop()`.
5. **Calidad de Datos e Idempotencia:**
   - Parser tolerante al modo ANSI de PySpark 4.0 (`try_to_timestamp` multi-formato con y sin segundos, logrando 0 meses perdidos), limpieza UTF-8/mojibake nativa en Spark, deduplicación exacta por `NUMERO_INCIDENTE` (**21,506 duplicados eliminados**), validación de códigos oficiales `1..20`, normalización de `EDAD` según `UNIDAD`, escritura `overwrite` idempotente y verificación física post-escritura.

---

## 5. Resumen de Métricas Clave (Corrida Base de 24 Meses)

Resultados consolidados en `outputs/resumen_ejecutivo_24m.json`, `outputs/metricas_finales_24m.xlsx`, `docs/Reporte_Final_Proyecto_U5.pdf` y `docs/Presentacion_Ejecutiva_U5.pdf` *(nota: el notebook `01_Proyecto_Final_Linea123_Colab.ipynb` conserva además la re-ejecución final limpia realizada durante la grabación de la demo en vivo, con cifras determinísticas de calidad y negocio 100 % idénticas y variaciones menores esperadas de latencia propias de la VM de Google Colab)*:

| Indicador | Resultado (24 Meses — PySpark 4.0.5) |
|---|---|
| Ventana temporal completa | **24 meses** (`2024-08` a `2026-10`) |
| Registros brutos Bronze / Duplicados eliminados | **260,663** brutos / **21,506** duplicados exactos |
| Registros válidos en capa Silver (integridad 100 % post-escritura) | **229,888** (tasa de éxito: **96.12 %**) |
| Compresión CSV Bronze → Parquet Silver (Snappy, `anio`/`mes`) | **31.83 MB → 4.39 MB** (**7.24×** compresión / **-86.19 %**) |
| Mejora `shuffle.partitions` (`200` default vs. `6` = 3× cores + AQE) | **2.5885 s → 0.6245 s** (**-75.9 %**) |
| Mejora `BroadcastHashJoin` vs. Shuffle Join (`dim_localidad`) | **1.0971 s → 1.0614 s** (**-3.3 %** en nodo único, 0 shuffle de red) |
| Mejora caché `persist(MEMORY_AND_DISK)` (3 consultas reutilizadas) | **1.6059 s → 0.8177 s** (**-49.1 %**) |
| Benchmark 3 consultas (paridad exacta 100 %) | Polars **0.242 s** · SQLite **0.646 s** · Pandas **1.031 s** · PySpark **2.315 s** |
| Escalabilidad (6 → 12 → 18 → 24 meses) | **2.02 s → 5.67 s** ($R^2 = 0.8876$, RAM pico **3.38 / 12.67 GB**, **40,537 reg/s**) |
| Validación en Databricks Free Edition (Spark 4.2.0 + Photon) | **24 meses**, **230,003** registros, tabla Delta escrita en **12.74 s** |

---

## 6. Evidencia Visual de Validación en Databricks (PoC)

![Validación exitosa del pipeline PySpark en Databricks](docs/evidencias/databricks_ejecucion_exitosa.png)

*(Ejecución verificada en Databricks Free Edition Serverless con Apache Spark 4.2.0 + Photon: lectura desde Unity Catalog Volume `/Volumes/workspace/default/linea123/`, `BroadcastHashJoin`, 24 meses completos, 100 % integridad Silver–Gold y escritura de la tabla Delta `workspace.default.gold_localidades_linea123_u5` en 12.74 s).*
