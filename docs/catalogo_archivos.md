# Catálogo de archivos generados

Qué contiene cada archivo que produce la cadena, de qué notebook sale, qué representa cada fila y para qué sirve. Los tamaños son los de la corrida final (período mayo 2025 a abril 2026).

- Las columnas de cada archivo, con sus unidades, están en [`diccionario_datos.md`](diccionario_datos.md).
- Cómo usarlos para hacer gráficos está en [`guia_graficos.md`](guia_graficos.md).

Todas las rutas son relativas a `E:\ProyectoAnalisisElectrico\`. El prefijo `2505_2604` es el período.

**Para analizar o graficar, casi siempre basta con la carpeta `PotencialesClientes\`** (secciones 1 a 4). Los archivos de la sección 5 son intermedios: sirven para revisar un cliente mes a mes o para volver a correr la cadena.

---

## 1. Perfiles y agrupación

Carpeta `PotencialesClientes\`

| Archivo | Genera | Una fila es | Tamaño | Qué contiene | Úsalo para | Lo leen |
|---|---|---|---|---|---|---|
| `CalorVentasRegionales.csv` | CrossCalorVentas (paso 4) | clave × mes | 9.245 × 21 | Claves de ventas de las empresas con demanda de calor en la misma región: cliente, tipo, sector, energía del mes (`ENERGIA2`, MWh), calor y establecimientos de la empresa en la región, macrozona | Ver qué claves y qué energía quedaron ligadas a cada empresa con calor; cobertura del cruce | CrossProfilesMarket, AnalyzeFuels |
| `PerfilesMercado.parquet` | CrossProfilesMarket (paso 5) | perfil × hora del día | 21.168 × 63 (882 perfiles) | Día promedio anual de **todos** los perfiles, activos y no activos: consumo por hora (media, desviación, mayor retiro de 15 min), forma horaria, costo marginal, calor de la empresa, historial de atributos y meses con datos | Análisis que incluyan los perfiles no activos (menos de 10 meses) | ClusterProfiles |
| `2505_2604_clustered_porcentual_actives.parquet` | ClusterProfiles (paso 6) | perfil × hora del día | 17.016 × 68 (709 perfiles × 24 horas) | Lo mismo que `PerfilesMercado`, pero solo los 709 perfiles **activos**, más su grupo de forma (`id_cluster`) | **Archivo base para cualquier gráfico horario**: día promedio de un cliente, formas por grupo, costo marginal por hora | AnalyzeClusters, AnalyzeBatteryMarket, MarketPlotsV2, PlotClusters, app |
| `2505_2604_centroids_porcentual_actives.parquet` | ClusterProfiles (paso 6) | grupo × hora del día | 480 (20 grupos × 24) | Forma horaria del medoide de cada grupo (el perfil real que lo representa) y su `clave_unica` | Dibujar el perfil representativo de cada grupo | AnalyzeClusters, PlotClusters, app |
| `2505_2604_inercias_codo_actives.parquet` | ClusterProfiles (paso 6) | macrozona × K | 36 (4 macrozonas × K de 2 a 10) | Inercia DTW para cada número de grupos, K del codo y K usado (Norte fijado a mano) | Justificar la elección del número de grupos | Informe |
| `2505_2604_inercias_codo_actives.png` | ClusterProfiles (paso 6) | — | — | 📊 Gráfico de la curva de inercia por macrozona con el K usado marcado | Figura del informe | — |

Grupos por macrozona: Norte 5, Centro 5, Centro Sur 6 y Sur 4. Un grupo se identifica con `MACROZONA` + `id_cluster`.

---

## 2. Caracterización de los grupos

Carpeta `PotencialesClientes\2505_2604_perfiles\`. La genera AnalyzeClusters (paso 7, sección 7.7).

| Archivo | Una fila es | Tamaño | Qué contiene | Úsalo para | Lo leen |
|---|---|---|---|---|---|
| `2505_2604_caracterizacion_perfiles.parquet` | perfil activo | 709 × 24 | Identificación, grupo, sector de análisis (con el industrial abierto en subsectores), energía del período, potencia del empalme, factor de forma, capacidad de carga y calor de la empresa | **Tabla por cliente**: buscar un cliente por nombre, comparar indicadores, filtrar por sector | AnalyzeBatteryMarket, AnalyzeMining |
| `2505_2604_caracterizacion_grupos.parquet` | grupo, macrozona o total (columna `nivel`) | 25 × 18 | Perfiles, clientes, electricidad y % de la macrozona, potencia mediana, media y desviación del factor de forma y de la capacidad de carga, calor, medoide | Tabla de grupos del informe; totales por macrozona sin repetir el calor | Informe |
| `2505_2604_caracterizacion_sectores.parquet` | unidad (grupo, macrozona o total) × sector | 102 × 12 | Clientes, perfiles, electricidad y calor de cada sector, con su % dentro de la unidad | Gráficos de mezcla de sectores | Informe |
| `2505_2604_caracterizacion_parametros.json` | — | — | Parámetros, referencias del paso 6 y lista de supuestos (incluida la reclasificación manual a Alimentos) | Citar los supuestos usados | Informe |

---

## 3. Mercado de módulos térmicos

Carpeta `PotencialesClientes\2505_2604_baterias\`. La genera AnalyzeBatteryMarket (paso 7, secciones 7.8 y 7.9). Cada cifra viene en dos escenarios: `_mincosto`, la ventana de menor costo (escenario central), y `_maxcap`, la ventana con más módulos (sensibilidad).

| Archivo | Una fila es | Tamaño | Qué contiene | Úsalo para | Lo leen |
|---|---|---|---|---|---|
| `2505_2604_baterias_perfiles.parquet` | perfil activo | 709 × 32 | Potencia del empalme, holgura diaria y, para cada escenario: ventana elegida, bloque del día, módulos cargables y costo de carga | Módulos y ventana de cada cliente; costo de carga por perfil, macrozona o región | MarketPlotsV2, AnalyzeMining, app |
| `2505_2604_baterias_ventanas.parquet` | perfil × hora de inicio de la ventana | 17.016 × 7 | Las 24 ventanas posibles de 8 horas de cada perfil: holgura, costo marginal ponderado, módulos y bloque del día | Ver cómo cambian los módulos y el costo según la hora de carga | Informe |
| `2505_2604_baterias_grupos.parquet` | grupo, macrozona o total (`nivel`) | 25 × 15 | Perfiles con capacidad, módulos cargables, MWh térmicos por día, ventana más frecuente y costo de carga ponderado | Tabla de módulos cargables por grupo del informe | Informe |
| `2505_2604_baterias_rut_region.parquet` | empresa × región | 354 × 30 | Calor, módulos requeridos, cargables y factibles, qué limita, calor cubierto, costo del combustible actual y de la carga, margen, si es competitiva, ahorro y ahorro adoptable | **Tabla por empresa**: todo lo de demanda, calor y economía (aquí el calor está contado una sola vez) | AnalyzeFuels, MarketPlotsV2, AnalyzeMining, app |
| `2505_2604_baterias_establecimientos.parquet` | establecimiento | 374 × 13 | Establecimientos de las empresas con demanda factible: combustible, costo del combustible, peso en el calor de la empresa y margen | Detalle por planta dentro de una empresa | app |
| `2505_2604_baterias_parametros.json` | — | — | Tamaño y eficiencia del módulo, horas de la ventana, tipo de cambio, precios de combustibles, referencias y supuestos | Leer los precios y parámetros sin escribirlos a mano | MarketPlotsV2, AnalyzeMining, app |

---

## 4. Sector minero

Carpeta `PotencialesClientes\2505_2604_mineria\`. La genera AnalyzeMining. Toma las cifras de las secciones 2 y 3 sin cambios, filtradas al sector "Minero".

| Archivo | Una fila es | Tamaño | Qué contiene | Úsalo para |
|---|---|---|---|---|
| `2505_2604_mineria_rut_region.parquet` y `.xlsx` | empresa minera × región | 28 × 34 | Mineral, clasificación metálica o no metálica, electricidad, calor, módulos, calor cubierto y economía | Tabla minera por empresa (el Excel es la misma tabla, para compartir) |
| `2505_2604_mineria_perfiles.parquet` | perfil minero | 91 × 38 | Perfiles mineros con su mineral y clasificación, y las columnas de `baterias_perfiles` | Detalle por perfil minero |
| `2505_2604_mineria_macrozona.parquet` | macrozona × universo (minero o mercado completo) | 14 × 35 | Peso de la minería en cada macrozona: clientes, perfiles, electricidad, calor, módulos y ahorro | Comparar la minería con el resto |
| `2505_2604_mineria_mineral.parquet` | mineral o clasificación | 11 × 36 | Las mismas cifras por mineral (cobre, oro, molibdeno, etc.) y por metálica o no metálica | Resultados por mineral |
| `2505_2604_mineria_combustibles.parquet` | combustible | 5 × 5 | Mezcla de combustibles del calor minero por macrozona | Qué combustible reemplazarían los módulos en minería |
| `2505_2604_mineria_parametros.json` | — | — | Corrección manual de subsector por RUT, palabras clave de la clasificación y supuestos | Citar los supuestos |
| `2505_2604_mineria_mineral.png`, `_participacion.png`, `_macrozona.png` | — | — | 📊 Módulos por mineral; participación de la minería; módulos por macrozona | Figuras del informe |

---

## 5. Archivos intermedios

Se generan en los primeros pasos. No hacen falta para graficar los resultados, salvo para revisar un cliente mes a mes u hora a hora.

| Archivo | Genera | Una fila es | Qué contiene | Úsalo para |
|---|---|---|---|---|
| `MedidasValorizadas\<AAMM>\<AAMM>_medidas_horarias.parquet` | ToParquetValorization (paso 1) | clave × hora del mes | Energía horaria de **todas** las claves de clientes libres (no solo las con calor), mayor retiro de 15 min, costo marginal y monto valorizado | Ver el consumo hora a hora de un mes completo |
| `MedidasValorizadas\<AAMM>\<AAMM>_auditoria_errores_15min.csv` | ToParquetValorization (paso 1) | registro de 15 min | Horas con un número anómalo de registros, que quedaron fuera | Revisar datos descartados |
| `DiaPromedio\Mensuales\<AAMM>\<AAMM>_mean_month.parquet` | MeanDayMonth (paso 2) | clave-mes × hora del día | Día promedio de cada mes para todas las claves: media, desviación, mayor retiro, forma horaria y costo marginal | Estacionalidad: comparar el día promedio de distintos meses |
| `TransferenciasEconomicas\Ventas_SEN_2505_2604.csv` | CompactSells (paso 3) | clave × mes | Registro de ventas filtrado al período y a clientes libres, con RUT y región normalizados | Revisar cliente, sector o energía mensual de cualquier clave |
| `TransferenciasEconomicas\Ventas_SEN_2505_2604_log_filtros.csv` | CompactSells (paso 3) | filtro aplicado | Filas, claves, RUT y energía que quedan tras cada filtro | Tabla de filtros del informe (sección 2.2) |

Al usar los archivos de los pasos 1 y 2, recuerda que COEXCA_TALCA (2508) y GNLQ (2604) siguen ahí: se excluyen recién en el paso 5. También hay que tener presente que `RUT` y `Razon_Social` en esos archivos son del **suministrador**, no del cliente.

### Archivos de respaldo (no forman parte de la cadena)

| Archivo | Genera | Qué contiene |
|---|---|---|
| `CupraThermV2\Resumen_Establecimientos_PrecioPond.csv` | AnalyzeFuels | Precio alternativo del combustible "Varios" ponderado por CO₂. No se usó: se mantuvo el precio del carbón |
| Salidas de `DetectOutliers15min` (`resumen_clave_mes.csv`, `marcados_regla_defecto.csv`, etc.) | DetectOutliers15min | Diagnóstico de valores aberrantes con que se decidieron las dos exclusiones del paso 5 |
