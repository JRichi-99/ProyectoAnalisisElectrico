# Diccionario de datos

Columnas y unidades de los archivos de resultados que sirven para hacer gráficos. Los archivos intermedios de preparación (pasos 0 a 3) se describen en el encabezado de su notebook.

Convenciones que valen para todas las tablas:

- **Signo:** los retiros de energía vienen con **signo negativo** en las columnas `medida_*` y `energia_MWh`. Las columnas terminadas en `_abs_` o calculadas en los notebooks del paso 7 (potencia, módulos, costos) son positivas.
- **Sufijos de escenario:** `_mincosto` es la ventana de carga de mínimo costo (escenario central). `_maxcap` es la ventana de máxima capacidad (sensibilidad).
- **Llaves:**
    - perfil = `clave_unica` (clave × RUT del cliente × región × zona);
    - grupo de forma = `MACROZONA` + `id_cluster`;
    - empresa con calor = `RUT_CLIENTE` + `REGION_CLIENTE`.
- **Listas en texto:** las columnas con varios valores separados por `::` guardan una lista. Para usarlas: `.str.split("::")`.

Todas las rutas son relativas a `E:\ProyectoAnalisisElectrico\`.

---

## Paso 2 · Día promedio mensual

**`DiaPromedio\Mensuales\<AAMM>\<AAMM>_mean_month.parquet`** — MeanDayMonth. Una fila por clave-mes × hora del día (24 por clave-mes). Incluye todas las claves de clientes libres, no solo las que tienen calor.

| Columna | Unidad | Descripción |
|---|---|---|
| `clave`, `nombre_barra`, `tension`, `Zona`, `tipo` | — | Clave del retiro, barra, tensión, zona PLABACOM y tipo de cliente (L o L_D) |
| `Razon_Social`, `RUT`, `Nombre_Corto` | — | **Suministrador** (quien vende la energía), no el cliente |
| `Hora` | 0–23 | Hora del día |
| `Año_Mes` | fecha | Primer día del mes |
| `medida_mean`, `medida_std`, `medida_count` | kWh, kWh, días | Energía de esa hora: media, desviación entre días y días con dato |
| `medida_min` | kWh en 15 min | Mayor retiro de 15 minutos del mes en esa hora |
| `medida_total` | kWh/día | Energía del día promedio (suma de las 24 medias) |
| `medida_mean_porcentual` | fracción | Forma horaria: `medida_mean` / `medida_total` |
| `medida_std_porcentual` | — | Coeficiente de variación de la hora: `medida_std` / \|`medida_mean`\| |
| `CMg[CLP/KWh]_mean`, `_std`, `_count` | CLP/kWh | Costo marginal de esa hora entre días |
| `valorizado_CLP_mean`, `_std`, `_count` | CLP | Monto valorizado de esa hora entre días |

---

## Paso 5 · Perfiles

**`PotencialesClientes\PerfilesMercado.parquet`** — CrossProfilesMarket. Una fila por perfil × hora (24 por perfil), los 882 perfiles. Las mismas columnas, más las de la agrupación, están en el archivo del paso 6 para los 709 activos.

| Columna | Unidad | Descripción |
|---|---|---|
| `clave_unica` | — | Identificador del perfil |
| `clave`, `Zona`, `Hora` | — | Clave, zona PLABACOM y hora del día |
| `RUT_CLIENTE`, `REGION_CLIENTE`, `MACROZONA` | — | Empresa con calor, su región y macrozona |
| `CLIENTE`, `TIPO`, `SECTOR`, `SUBSECTOR` | — | Cliente, tipo (L o L_D) y sector según el registro de ventas. `TIPO` es el del último mes; `SECTOR` y `SUBSECTOR` son listas `::` |
| `RUT_PROVEEDOR`, `PROVEEDOR`, `nombre_barra`, `tension`, `Nombre_Corto` | — | Suministrador y conexión del último mes con dato |
| `*_log`, `n_*` | — | Historial de atributos que cambian entre meses (lista `::` y cantidad de valores distintos): cliente, tipo, proveedor, barra, tensión, nombre corto |
| `periodos_log`, `periodo_last` | AAMM | Meses con dato y último mes |
| `meses_operados`, `n_meses_con_consumo`, `n_meses_cero`, `todo_cero` | — | Meses en el período |
| `dias_operados` | días | Días de los meses con dato |
| `energia_MWh` | MWh (negativo) | Energía del período |
| `medida_mean`, `medida_std`, `medida_count` | kWh, kWh, días | Energía de esa hora en el día promedio anual: media, desviación entre todos los días del período y días con dato |
| `medida_min` | kWh en 15 min | Mayor retiro de 15 minutos del período en esa hora |
| `medida_total` | kWh/día | Energía del día promedio anual |
| `medida_mean_porcentual` | fracción | Forma horaria (suma 1 en las 24 horas). Es lo que se agrupa en el paso 6 |
| `medida_std_porcentual` | — | Coeficiente de variación de la hora |
| `cv_pond_anual` | — | Coeficiente de variación del perfil, ponderado por energía |
| `CMg[CLP/KWh]_mean`, `_std`, `_count` | CLP/kWh | Costo marginal de esa hora en el período |
| `valorizado_CLP_mean`, `_std`, `_count` | CLP | Monto valorizado de esa hora |
| `DEMANDA_CALOR_MWH_sum`, `_mean`, `_std`, `_max`, `_min` | MWh térmicos/año | Calor del grupo RUT × región (repetido en cada perfil del grupo: **no sumar por perfil**) |
| `N_ESTABLECIMIENTOS`, `CODIGO_VU`, `NOMBRE_ESTABLECIMIENTO`, `DEMANDA_CALOR_MWH_lista` | — | Establecimientos del grupo. Las tres listas `::` están alineadas por posición |
| `COMBUSTIBLE_PRIMARIO`, `RUBRO` | — | Valores distintos en el grupo (lista `::`) |

---

## Paso 6 · Agrupación

**`PotencialesClientes\2505_2604_clustered_porcentual_actives.parquet`** — ClusterProfiles. Una fila por perfil activo × hora (709 × 24). Trae todas las columnas del paso 5 más:

| Columna | Descripción |
|---|---|
| `activo` | Siempre verdadero en este archivo (10 meses o más) |
| `id_cluster` | Grupo de forma dentro de la macrozona (empieza en 0) |
| `metodo_cluster`, `dtw_window`, `dtw_normalize` | Método y parámetros de la agrupación |

**`PotencialesClientes\2505_2604_centroids_porcentual_actives.parquet`** — Medoides. Una fila por grupo × hora.

| Columna | Descripción |
|---|---|
| `MACROZONA`, `id_cluster` | Grupo |
| `clave_medoid` | `clave_unica` del perfil que representa al grupo |
| `Hora`, `medida_mean_porcentual` | Forma horaria del medoide |
| `dtw_inertia` | Inercia DTW de la macrozona (la misma en todas sus filas) |

**`PotencialesClientes\2505_2604_inercias_codo_actives.parquet`** — Curva del método del codo. Una fila por macrozona × K.

| Columna | Descripción |
|---|---|
| `MACROZONA`, `K`, `inercia_dtw` | Inercia DTW con K grupos |
| `codo_detectado`, `k_codo` | Si se detectó codo y en qué K |
| `k_elegido`, `k_fijado`, `es_k_elegido` | K usado, si se fijó a mano (Norte) y la fila del K usado |

---

## Paso 7 · Caracterización

Carpeta `PotencialesClientes\2505_2604_perfiles\` — AnalyzeClusters.

**`2505_2604_caracterizacion_perfiles.parquet`** — Una fila por perfil activo (709).

| Columna | Unidad | Descripción |
|---|---|---|
| `clave_unica`, `clave`, `CLIENTE`, `RUT_CLIENTE`, `REGION_CLIENTE`, `MACROZONA`, `id_cluster`, `TIPO` | — | Identificación y grupo |
| `SECTOR`, `SUBSECTOR` | — | Como vienen del registro de ventas |
| `sector_analisis` | — | Sector usado en el análisis (el industrial se abre en subsectores) |
| `sector_reclasificado`, `n_sectores` | — | Si se reclasificó a mano a Alimentos; sectores distintos en el período |
| `dias_operados`, `horas_periodo` | días, h | Duración del período con datos |
| `energia_abs_MWh` | MWh | Energía del período (positiva) |
| `e_diaria_kwh`, `e_hora_media_kwh`, `e_hora_max_kwh` | kWh | Energía diaria, horaria media y de la hora de mayor retiro |
| `e_15min_max_kwh` | kWh | Mayor retiro de 15 minutos del período |
| `potencia_max_kw` | kW | Potencia del empalme: `e_15min_max_kwh` / 0,25 h |
| `factor_forma` | 0–1 | 1 − media horaria / hora de mayor retiro (0 = plano) |
| `capacidad_carga` | 0–1 | Energía / (potencia máxima × horas del período) |
| `DEMANDA_CALOR_MWH_sum` | MWh térmicos/año | Calor del grupo RUT × región (**no sumar por perfil**) |

**`2505_2604_caracterizacion_grupos.parquet`** — Una fila por grupo, macrozona y total (columna `nivel`: `grupo`, `macrozona`, `total`; en macrozona `id_cluster` va vacío y en total `MACROZONA` = "Total").

| Columna | Descripción |
|---|---|
| `perfiles`, `claves`, `clientes` | Conteos (clientes = RUT distintos) |
| `GWh`, `pct_GWh_mz` | Electricidad y % de la macrozona |
| `potencia_max_mediana_kW` | Mediana de la potencia del empalme |
| `factor_forma_media`, `_desv`; `capacidad_carga_media`, `_desv` | Media y desviación simples entre perfiles |
| `perfiles_baja_carga` | Perfiles con capacidad de carga < 0,05 |
| `grupos_calor`, `calor_GWh` | Empresas × región y su calor. En los grupos de forma, el calor no se suma entre grupos |
| `clave_unica_medoide`, `cliente_medoide` | Medoide del grupo |

**`2505_2604_caracterizacion_sectores.parquet`** — Mezcla de sectores, formato largo: una fila por unidad (`nivel`, `MACROZONA`, `id_cluster`) × `sector_analisis`. Columnas `clientes`, `perfiles`, `GWh`, `calor_GWh` y sus participaciones `pct_*` dentro de la unidad (suman 100).

**`2505_2604_caracterizacion_parametros.json`** — Parámetros y supuestos de la corrida.

---

## Paso 7 · Mercado de módulos térmicos

Carpeta `PotencialesClientes\2505_2604_baterias\` — AnalyzeBatteryMarket. Un módulo = 2 MWh térmicos = 2.222 kWh eléctricos por carga (eficiencia 0,90), una carga diaria en 8 horas seguidas.

**`2505_2604_baterias_perfiles.parquet`** — Una fila por perfil activo (709).

| Columna | Unidad | Descripción |
|---|---|---|
| `clave_unica`, `clave`, `CLIENTE`, `RUT_CLIENTE`, `REGION_CLIENTE`, `MACROZONA`, `id_cluster`, `sector_analisis` | — | Identificación |
| `energia_abs_MWh`, `potencia_max_kw`, `capacidad_carga` | MWh, kW, 0–1 | De la caracterización |
| `holgura_diaria_kwh` | kWh/día | Suma de las 24 holguras horarias (potencia del empalme × 1 h − consumo medio) |
| `hora_inicio_<s>`, `ventana_<s>` | h, texto | Hora de inicio y rango de la ventana elegida ("Sin capacidad" si no carga ningún módulo) |
| `bloque_<s>` | — | Madrugada (2–10 h), Diurno solar (10–18 h), Tarde y noche (18–2 h) o "Mixto: A / B" |
| `holgura_kwh_<s>` | kWh | Holgura de la ventana |
| `cmg_pond_clp_kwh_<s>` | CLP/kWh | Costo marginal de la ventana, ponderado por holgura |
| `modulos_<s>` | módulos/día | Módulos cargables en la ventana |
| `costo_carga_clp_<s>`, `costo_usd_mwht_<s>` | CLP por carga, USD/MWh térmico | Costo de cargar un módulo |
| `con_capacidad` | — | Carga al menos un módulo |
| `brecha_modulos`, `sobrecosto_maxcap_usd_mwht`, `ventanas_coinciden` | — | Diferencia entre las dos ventanas |

(`<s>` = `mincosto` o `maxcap`.)

**`2505_2604_baterias_ventanas.parquet`** — Las 24 ventanas posibles de cada perfil (709 × 24): `clave_unica`, `hora_inicio`, `ventana`, `bloque`, `holgura_kwh`, `cmg_pond_clp_kwh`, `modulos`.

**`2505_2604_baterias_grupos.parquet`** — Una fila por grupo, macrozona y total (`nivel`). Columnas:

- `perfiles`, `perfiles_con_capacidad`, `coinciden`;
- `modulos_<s>`, `MWht_dia_<s>`, `pct_modulos_mz_<s>`;
- `ventana_frecuente_mincosto`;
- `costo_usd_mwht_<s>` (promedio ponderado por módulos).

**`2505_2604_baterias_rut_region.parquet`** — Una fila por empresa × región (354). Es la tabla para cualquier gráfico de calor, demanda o economía.

| Columna | Unidad | Descripción |
|---|---|---|
| `RUT_CLIENTE`, `REGION_CLIENTE`, `MACROZONA` | — | Empresa y región |
| `calor_MWh` | MWh térmicos/año | Demanda de calor (una vez) |
| `perfiles`, `perfiles_con_capacidad` | — | Perfiles activos de la empresa en la región |
| `modulos_requeridos` | módulos/día | techo(calor / 365 / 2 MWh) |
| `modulos_cargables_<s>` | módulos/día | Suma de los cargables de sus perfiles |
| `demanda_factible_<s>` | módulos/día | mín(cargables, requeridos) |
| `limitante_<s>` | — | Qué limita: Calor, Capacidad eléctrica, Sin capacidad o Sin calor |
| `calor_cubierto_MWh_<s>` | MWh térmicos/año | mín(factibles × 2 MWh × 365, calor) |
| `establecimientos`, `calor_base_MWh` | —, MWh | De la base de calor |
| `costo_combustible_usd_mwht` | USD/MWh térmico | Costo del calor actual, ponderado por el calor de cada establecimiento |
| `cobertura_precio_pct`, `mezcla_combustibles` | %, texto | Calor con precio conocido y mezcla `combustible_fracción` separada por `::` |
| `costo_carga_usd_mwht_<s>` | USD/MWh térmico | Costo de carga, ponderado por módulos de sus perfiles |
| `margen_usd_mwht_<s>` | USD/MWh térmico | Combustible − carga |
| `competitiva_<s>` | — | Demanda factible > 0 y margen > 0 |
| `ahorro_usd_anio_<s>`, `ahorro_adoptable_usd_anio_<s>` | USD/año | Margen × calor cubierto; el adoptable cuenta como 0 los márgenes negativos |

**`2505_2604_baterias_establecimientos.parquet`** — Establecimientos de las empresas con demanda factible. Columnas:

- `CODIGO_VU`, `NOMBRE_ESTABLECIMIENTO`, `RUT_CLIENTE`, `REGION_CLIENTE`, `MACROZONA`;
- `COMBUSTIBLE_PRIMARIO`, `DEMANDA_CALOR_MWH`, `costo_combustible_usd_mwht`;
- `participacion_calor_rut_region`;
- `costo_carga_usd_mwht_<s>`, `margen_usd_mwht_<s>`.

**`2505_2604_baterias_parametros.json`** — Contenido:

- parámetros del módulo;
- precio del dólar (`precio_dolar_clp`);
- precios de combustibles (`precios_combustibles_usd_mwht`);
- referencias del paso 6;
- lista de supuestos.

Conviene leer los precios desde aquí y no escribirlos de nuevo a mano.

---

## Complemento · Minería

Carpeta `PotencialesClientes\2505_2604_mineria\` — AnalyzeMining. Contiene:

- `_rut_region` (parquet y xlsx): empresas mineras con su mineral y clasificación metálica o no metálica;
- `_perfiles`;
- `_macrozona` y `_mineral`: tablas resumen;
- `_combustibles`: mezcla de combustibles del calor minero;
- `_parametros.json`;
- tres gráficos PNG.

Toma sus cifras sin cambios de la caracterización y del mercado de módulos; solo las filtra al sector "Minero".
