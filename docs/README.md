# Proyecto Análisis Eléctrico (CupraTherm): guía de ejecución

Este repositorio estima el mercado de **módulos térmicos** (almacenamiento que se carga con electricidad y entrega calor) en la industria chilena. Para eso cruza tres fuentes de datos:

- las medidas de consumo eléctrico de 15 minutos del Coordinador Eléctrico Nacional (PLABACOM);
- el registro de ventas del sistema eléctrico (quién compra la energía de cada clave);
- la demanda de calor por establecimiento (base CupraTherm).

Con eso arma un día promedio de consumo por cliente, agrupa a los clientes por forma de consumo y calcula cuántos módulos podrían cargar, cuántos necesitan y cuánto ahorrarían.

Esta guía explica qué notebooks correr, en qué orden, qué genera cada uno y dónde se producen los gráficos. Cada notebook tiene además, en su primera celda, un encabezado con el detalle de entradas, salidas, parámetros, supuestos y advertencias.

Documentos relacionados:

- [`guia_graficos.md`](guia_graficos.md): cómo sacar gráficos nuevos a partir de los resultados, sin volver a correr la cadena.
- [`diccionario_datos.md`](diccionario_datos.md): columnas y unidades de los archivos de resultados.

---

## 1. Antes de empezar

### Entorno de Python

El proyecto se corrió con Python 3.13. Instala los paquetes desde la raíz del repositorio:

```bash
pip install -r requirements.txt
pip install -e .
```

El primer comando instala los paquetes listados en `requirements.txt`, con el comentario de para qué sirve cada uno. El segundo instala la carpeta `src/` como paquete. Sin él falla ClusterProfiles, que importa `src.data_process`.

### Carpeta de datos

Los datos **no** están en el repositorio. Viven en un disco aparte, y cada notebook define sus rutas en la primera celda de código:

- datos crudos de PLABACOM: `E:\BDDPlabacomCoordinador\`;
- todo lo demás: `E:\ProyectoAnalisisElectrico\`.

Si los datos están en otro disco o carpeta, cambia esas rutas al inicio de cada notebook. La app de Streamlit lee la carpeta raíz desde la variable de entorno `CUPRATHERM_RAIZ`.

> UnzipFiles usa `D:\BDDPablacomCoordinador` (otra letra y otro nombre). Hay que alinearla con la ruta real antes de correrla.

### Fuentes externas

La cadena no las genera; tienen que estar en la carpeta de datos:

| Fuente | Ubicación | La usa |
|---|---|---|
| Medidas valorizadas de 15 minutos (PLABACOM), una carpeta por mes `<origen>_<AAMM>_<versión>` | `E:\BDDPlabacomCoordinador\` | UnzipFiles, ToParquetValorization |
| Registro de ventas del SEN, hoja `DATA` | `E:\ProyectoAnalisisElectrico\TransferenciasEconomicas\Ventas_SEN_2025-5.xlsx` y `Ventas_SEN_2026_v2.xlsx` | CompactSells |
| Demanda de calor por establecimiento | `E:\ProyectoAnalisisElectrico\CupraThermV2\Resumen_Establecimientos.csv` | CrossCalorVentas, AnalyzeBatteryMarket |
| Registro de emisiones RETC 2024 (solo respaldo) | `E:\ProyectoAnalisisElectrico\CupraThermV2\ruea-ckan-2024.csv` | AnalyzeFuels |

---

## 2. Mapa de ejecución

### Vista rápida

Los números son el orden de ejecución. Los notebooks en amarillo (📊) generan gráficos.

```mermaid
flowchart LR
    A["1 UnzipFiles"] --> B["2 ToParquetValorization"] --> C["3 MeanDayMonth"]
    D["4 CompactSells"] --> E["5 CrossCalorVentas"]
    C --> F["6 CrossProfilesMarket"]
    E --> F
    F --> G["7 ClusterProfiles 📊"] --> H["8 AnalyzeClusters"] --> I["9 AnalyzeBatteryMarket"]
    I --> J["AnalyzeMining 📊"]
    I --> K["MarketPlotsV2 📊"]
    G --> L["PlotClusters 📊"]
    I --> M["app.py 📊"]

    classDef nb fill:#DCEBFA,stroke:#2980B9,color:#111;
    classDef viz fill:#FCF3CF,stroke:#B7950B,stroke-width:2px,color:#111;
    class A,B,C,D,E,F,H,I nb;
    class G,J,K,L,M viz;
```

### Detalle: archivos que lee y genera cada notebook

```mermaid
flowchart TD
    X1[/"PLABACOM: zips de medidas<br/>de 15 min, uno por mes"/]:::ext
    X2[/"Ventas SEN 2025 y 2026<br/>xlsx del Coordinador"/]:::ext
    X3[/"Resumen_Establecimientos.csv<br/>demanda de calor (CupraTherm)"/]:::ext

    subgraph S1["Preparación de datos · pasos 0 a 3"]
        N1["1 · UnzipFiles<br/><i>paso 0</i>"]:::nb
        F1[("CSV de 15 min por zona<br/>(carpetas descomprimidas)")]:::file
        N2["2 · ToParquetValorization<br/><i>paso 1</i>"]:::nb
        F2[("MedidasValorizadas/AAMM/<br/>AAMM_medidas_horarias.parquet<br/>AAMM_auditoria_errores_15min.csv")]:::file
        N3["3 · MeanDayMonth<br/><i>paso 2</i>"]:::nb
        F3[("DiaPromedio/Mensuales/AAMM/<br/>AAMM_mean_month.parquet")]:::file
        N4["4 · CompactSells<br/><i>paso 3</i>"]:::nb
        F4[("TransferenciasEconomicas/<br/>Ventas_SEN_2505_2604.csv<br/>Ventas_SEN_2505_2604_log_filtros.csv")]:::file
    end

    subgraph S2["Cruce y perfiles · pasos 4 y 5"]
        N5["5 · CrossCalorVentas<br/><i>paso 4</i>"]:::nb
        F5[("PotencialesClientes/<br/>CalorVentasRegionales.csv")]:::file
        N6["6 · CrossProfilesMarket<br/><i>paso 5</i>"]:::nb
        F6[("PotencialesClientes/<br/>PerfilesMercado.parquet")]:::file
    end

    subgraph S3["Agrupación · paso 6"]
        N7["7 · ClusterProfiles<br/><i>paso 6</i> 📊"]:::nbviz
        F7[("2505_2604_clustered_porcentual_actives.parquet<br/>2505_2604_centroids_porcentual_actives.parquet<br/>2505_2604_inercias_codo_actives.parquet")]:::file
        V7{{"📊 Curva de inercia por macrozona<br/>2505_2604_inercias_codo_actives.png"}}:::viz
    end

    subgraph S4["Análisis · paso 7"]
        N8["8 · AnalyzeClusters<br/><i>caracterización, 7.7</i>"]:::nb
        F8[("2505_2604_perfiles/<br/>caracterizacion_perfiles · _grupos<br/>_sectores · _parametros.json")]:::file
        N9["9 · AnalyzeBatteryMarket<br/><i>módulos y economía, 7.8 y 7.9</i>"]:::nb
        F9[("2505_2604_baterias/<br/>baterias_perfiles · _ventanas · _grupos<br/>_rut_region · _establecimientos<br/>_parametros.json")]:::file
    end

    subgraph S5["Gráficos y complementos · después del 9, en cualquier orden"]
        N10["AnalyzeMining<br/><i>sector minero</i> 📊"]:::nbviz
        F10[("2505_2604_mineria/<br/>parquet, xlsx y json")]:::file
        V10{{"📊 3 PNG: por mineral,<br/>participación minera, por macrozona"}}:::viz
        N11["MarketPlotsV2 📊"]:::nbviz
        V11{{"📊 5 gráficos en pantalla:<br/>ahorro, ventanas, costo vs combustibles,<br/>horario y sector, costo marginal"}}:::viz
        N12["PlotClusters 📊"]:::nbviz
        V12{{"📊 Perfiles por grupo y medoide,<br/>una figura por macrozona (pantalla)"}}:::viz
        N13["src/data_plot/app.py<br/><i>Streamlit</i> 📊"]:::nbviz
        V13{{"📊 App interactiva:<br/>matriz comercial y ficha de cada perfil"}}:::viz
    end

    X1 --> N1 --> F1 --> N2 --> F2 --> N3 --> F3
    X2 --> N4 --> F4 --> N5
    X3 --> N5
    N5 --> F5
    F3 --> N6
    F5 --> N6
    N6 --> F6 --> N7
    N7 --> F7
    N7 --> V7
    F7 --> N8 --> F8
    F7 --> N9
    F8 --> N9
    X3 --> N9
    N9 --> F9
    F8 --> N10
    F9 --> N10
    N10 --> F10
    N10 --> V10
    F9 --> N11
    F7 --> N11
    N11 --> V11
    F7 --> N12 --> V12
    F9 --> N13
    F7 --> N13
    F3 -. historial .-> N13
    F2 -. historial .-> N13
    N13 --> V13

    classDef ext fill:#FDEBD0,stroke:#CA6F1E,color:#111;
    classDef nb fill:#DCEBFA,stroke:#2980B9,color:#111;
    classDef nbviz fill:#DCEBFA,stroke:#B7950B,stroke-width:3px,color:#111;
    classDef file fill:#F4F6F7,stroke:#7F8C8D,color:#111;
    classDef viz fill:#FCF3CF,stroke:#B7950B,stroke-width:2px,color:#111;
```

Leyenda:

- **Naranjo:** fuente externa.
- **Azul:** notebook. Si tiene borde dorado y 📊, genera gráficos.
- **Gris:** archivos que genera.
- **Amarillo (hexágono):** visualizaciones.

Salvo indicación, todas las rutas cuelgan de `E:\ProyectoAnalisisElectrico\`.

---

## 3. Orden de ejecución

| # | Notebook | Ruta en el repo | Paso | Qué hace | Gráficos |
|---|---|---|---|---|---|
| 1 | UnzipFiles | `notebook/DataBasePreparation/UnzipFiles/` | 0 | Descomprime los zips mensuales de PLABACOM (borra el zip después) | No |
| 2 | ToParquetValorization | `notebook/DataBasePreparation/ToParquetValorization/` | 1 | Pasa las medidas de 15 minutos a energía horaria por clave, un parquet por mes; corrige los cambios de horario | No |
| 3 | MeanDayMonth | `notebook/DataBasePreprocess/MeanDayMonth/` | 2 | Día promedio de 24 horas por clave y mes | No |
| 4 | CompactSells | `notebook/DataBasePreparation/CompactSells/` | 3 | Registro de ventas del SEN del período, con RUT y región normalizados | No |
| 5 | CrossCalorVentas | `notebook/DataBasePreprocess/CrossCupraThermVentas/` | 4 | Cruza las empresas con demanda de calor con sus claves de ventas (mismo RUT y región) | No |
| 6 | CrossProfilesMarket | `notebook/DataBasePreprocess/CrossProfilesMarket/` | 5 | Une consumo y calor, y arma el perfil anual de 24 horas de cada clave | No |
| 7 | ClusterProfiles | `notebook/DataProcess/ClusterProfiles/` | 6 | Agrupa los perfiles activos por forma de consumo (K-medoides con DTW), por macrozona | Sí (guarda PNG) |
| 8 | AnalyzeClusters | `notebook/DataProcess/AnalyzeData/` | 7 | Caracteriza los grupos: sector, factor de forma, potencia máxima y capacidad de carga | No (solo tablas) |
| 9 | AnalyzeBatteryMarket | `notebook/DataProcess/AnalyzeData/` | 7 | Módulos cargables, requeridos y factibles; comparación con el combustible actual | No (solo tablas) |
| — | AnalyzeMining | `notebook/DataProcess/AnalyzeMining/` | 7 (complemento) | Filtra los resultados al sector minero | Sí (guarda PNG) |
| — | MarketPlotsV2 | `notebook/DataPlot/GeneratePlots/` | Gráficos | Gráficos del mercado de módulos térmicos | Sí (en pantalla) |
| — | PlotClusters | `notebook/DataProcess/ClusterProfiles/` | Gráficos | Perfiles de cada grupo con su medoide | Sí (en pantalla) |
| — | app.py | `src/data_plot/` | Gráficos | App interactiva para explorar clientes y perfiles | Sí (interactiva) |

Los cuatro últimos solo leen resultados. Se pueden correr en cualquier orden una vez terminado el 9; PlotClusters basta con que haya terminado el 7.

---

## 4. Dónde se generan las visualizaciones

| Dónde | Gráficos | ¿Se guardan? | Lee |
|---|---|---|---|
| ClusterProfiles (celda de la curva de inercia) | Inercia DTW frente a K por macrozona, con el K elegido marcado | Sí: `PotencialesClientes/2505_2604_inercias_codo_actives.png` | Su propia agrupación |
| PlotClusters | Perfiles de cada grupo en gris, banda P10–P90 y medoide en negro; una figura por macrozona | No, solo en pantalla | `clustered_...` y `centroids_...` |
| MarketPlotsV2 | 1. Ahorro anual por macrozona (neto y adoptable). 2. Bloque horario de la ventana de carga. 3. Costo de carga frente a los combustibles, por macrozona y región. 4. Perfiles por horario de carga y sector. 5. Costo marginal promedio por hora del día. Cada gráfico imprime además su tabla de apoyo | No, solo en pantalla | `2505_2604_baterias/` y `clustered_...` |
| AnalyzeMining (sección 9) | Módulos por mineral; participación de la minería; módulos por macrozona | Sí: `PotencialesClientes/2505_2604_mineria/2505_2604_mineria_*.png` | Caracterización y baterías |
| app.py (Streamlit) | Matriz de burbujas por RUT × región (margen frente a % de calor cubierto); día promedio del perfil con empalme, ventana de carga y costo marginal; grupo de forma; historial mensual y mapa de calor horario | Interactiva (se puede descargar cada gráfico) | Baterías, paso 6 y, para el historial, pasos 1 y 2 |

Para guardar los gráficos que hoy solo se muestran en pantalla, ver la sección 5 de [`guia_graficos.md`](guia_graficos.md).

Para abrir la app, desde la raíz del repositorio:

```bash
set CUPRATHERM_RAIZ=E:\ProyectoAnalisisElectrico          (Windows, cmd)
streamlit run src/data_plot/app.py
```

> El texto de ayuda dentro de `app.py` dice `src/DataPlot/app.py`; la ruta correcta es `src/data_plot/app.py`.

---

## 5. Notebooks que no forman parte de la cadena

| Notebook | Estado | Para qué sirve |
|---|---|---|
| `notebook/DataBasePreparation/Outliers/DetectOutliers15min.ipynb` | No hace falta correrlo | Es la revisión con que se detectaron los dos errores de medición (COEXCA_TALCA 2508 y GNLQ 2604). El resultado quedó fijo en la lista de exclusiones de CrossProfilesMarket |
| `notebook/DataBasePreprocess/AnalyzeFuels/AnalyzeFuels.ipynb` | Respaldo | Evalúa otros precios para el combustible "Varios". Se decidió mantener el precio del carbón; su salida (`Resumen_Establecimientos_PrecioPond.csv`) no alimenta a ningún notebook |
| `notebook/DataPlot/GeneratePlots/GenerateClustersPlots.ipynb` | **Obsoleto, no correr** | Lee archivos de una agrupación anterior (`..._resultados.parquet`, `..._processed.parquet`) que ya no se generan, y usa las macrozonas viejas (Norte Grande, Norte Chico). Sus gráficos de composición sectorial se rehacen con la receta 4 de la guía de gráficos |
| `legacy/` | Histórico | Versiones anteriores del proyecto. No usar |
| `output/` | Histórico | Imágenes de versiones anteriores del análisis. No corresponden a los resultados actuales |

---

## 6. Estructura de la carpeta de datos

Así queda la carpeta de datos después de correr toda la cadena:

```
E:\BDDPlabacomCoordinador\                   datos crudos de PLABACOM (una carpeta por mes)

E:\ProyectoAnalisisElectrico\
├── MedidasValorizadas\<AAMM>\               paso 1: energía horaria por clave
├── DiaPromedio\Mensuales\<AAMM>\            paso 2: día promedio por clave y mes
├── TransferenciasEconomicas\                ventas del SEN (xlsx de entrada y csv del paso 3)
├── CupraThermV2\                            demanda de calor (entrada) y RETC
└── PotencialesClientes\
    ├── CalorVentasRegionales.csv            paso 4
    ├── PerfilesMercado.parquet              paso 5: todos los perfiles (882)
    ├── 2505_2604_clustered_porcentual_actives.parquet    paso 6: perfiles activos (709) con su grupo
    ├── 2505_2604_centroids_porcentual_actives.parquet    paso 6: medoides
    ├── 2505_2604_inercias_codo_actives.parquet / .png    paso 6: curva de inercia
    ├── 2505_2604_perfiles\                  paso 7: caracterización
    ├── 2505_2604_baterias\                  paso 7: mercado de módulos y economía
    └── 2505_2604_mineria\                   complemento minero (tablas y PNG)
```

`2505_2604` es el período (mayo 2025 a abril 2026). Para hacer gráficos, casi todo lo necesario está en `PotencialesClientes\`.

---

## 7. Si hay que volver a correr algo

Cada notebook controla su entrada contra cifras de referencia escritas a mano (variables `REF` o `REF_*` al inicio) y se detiene si no coinciden. Si cambian los datos o el período:

| Si cambia… | Correr desde | Actualizar antes |
|---|---|---|
| Los datos de PLABACOM o el período | 1 (UnzipFiles) | Cambios de horario `dst_changes` (ToParquetValorization), período en CrossProfilesMarket, prefijo `2505_2604` en los nombres de archivo |
| El registro de ventas | 4 (CompactSells) | — |
| La base de calor | 5 (CrossCalorVentas) | — |
| La lista de exclusiones por error de medición | 6 (CrossProfilesMarket) | — |
| La agrupación (K, parámetros DTW) | 7 (ClusterProfiles) | `k_fijo` si se revisa el K de Norte |
| Precios de combustibles o tipo de cambio | 9 (AnalyzeBatteryMarket) | `PRECIOS`, `DOLAR` |

En todos los casos hay que actualizar las referencias `REF` de los notebooks siguientes con las cifras nuevas que imprime el notebook anterior. Las salidas guardadas (archivos y figuras) se sobrescriben, salvo en los tres primeros notebooks, que se saltan los meses ya procesados. Para rehacer un mes hay que borrar su carpeta descomprimida (UnzipFiles), su parquet (ToParquetValorization) o su carpeta de día promedio (MeanDayMonth).

**Ojo:** los números de grupo (`id_cluster`) pueden cambiar entre corridas del paso 7. Un gráfico o texto que nombre "el grupo 3 de Centro" debe revisarse si se vuelve a agrupar.
