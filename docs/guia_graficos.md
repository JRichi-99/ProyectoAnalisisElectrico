# Guía para hacer gráficos con los resultados

Esta guía es para quien necesite sacar gráficos del proyecto sin haberlo hecho. **No hace falta volver a correr la cadena:** todos los resultados quedaron guardados en `E:\ProyectoAnalisisElectrico\PotencialesClientes\`. Basta con abrir un notebook nuevo, cargar el archivo adecuado y graficar.

Antes de empezar conviene leer el [README](README.md) (qué hace cada notebook) y tener a mano el [diccionario de datos](diccionario_datos.md) (qué significa cada columna).

---

## 1. Qué archivo abrir según la pregunta

| Pregunta | Archivo | Una fila es |
|---|---|---|
| ¿Cómo consume un cliente a lo largo del día? | `2505_2604_clustered_porcentual_actives.parquet` | perfil × hora |
| ¿Qué forma tiene cada grupo de consumo? | `2505_2604_clustered_...` + `2505_2604_centroids_porcentual_actives.parquet` | perfil × hora / grupo × hora |
| Potencia, factor de forma, capacidad de carga o sector de un perfil | `2505_2604_perfiles\2505_2604_caracterizacion_perfiles.parquet` | perfil |
| Totales por grupo o macrozona (perfiles, energía, calor, indicadores) | `2505_2604_perfiles\2505_2604_caracterizacion_grupos.parquet` | grupo, macrozona o total (`nivel`) |
| Mezcla de sectores por grupo o macrozona | `2505_2604_perfiles\2505_2604_caracterizacion_sectores.parquet` | unidad × sector |
| Módulos cargables y ventana de carga de cada perfil | `2505_2604_baterias\2505_2604_baterias_perfiles.parquet` | perfil |
| Las 24 ventanas posibles de cada perfil | `2505_2604_baterias\2505_2604_baterias_ventanas.parquet` | perfil × hora de inicio |
| Módulos requeridos y factibles, calor cubierto, costos, margen y ahorro por empresa | `2505_2604_baterias\2505_2604_baterias_rut_region.parquet` | RUT × región |
| Combustible y costo de cada establecimiento | `2505_2604_baterias\2505_2604_baterias_establecimientos.parquet` | establecimiento |
| Precios, parámetros y supuestos usados | `2505_2604_baterias\2505_2604_baterias_parametros.json` | — |
| Sector minero | `2505_2604_mineria\` | ver AnalyzeMining |
| Consumo mes a mes de una clave | `DiaPromedio\Mensuales\<AAMM>\<AAMM>_mean_month.parquet` | clave-mes × hora |
| Consumo hora a hora de un mes | `MedidasValorizadas\<AAMM>\<AAMM>_medidas_horarias.parquet` | clave × hora del mes |
| Todos los perfiles, también los no activos (882) | `PerfilesMercado.parquet` | perfil × hora |

---

## 2. Reglas para no equivocarse


1. **Los retiros vienen con signo negativo.** `medida_mean`, `medida_min`, `medida_total` y `energia_MWh` son negativos cuando el cliente consume. Para graficar consumo usa el valor absoluto o cambia el signo. Las tablas de caracterización y baterías ya traen columnas positivas (`energia_abs_MWh`, `potencia_max_kw`).
2. **Unidades.**
    - `medida_*` está en kWh: por hora (`medida_mean`), por 15 minutos (`medida_min`) o por día (`medida_total`).
    - `energia_MWh` y `DEMANDA_CALOR_MWH_*` están en MWh. Divide por 1.000 para GWh.
    - Costos de carga y combustibles en USD por MWh térmico; costo marginal en CLP/kWh.
3. **El calor se cuenta una vez por empresa y región (`RUT_CLIENTE` × `REGION_CLIENTE`).** La demanda de calor se repite en todos los perfiles de esa empresa en esa región. Si la sumas por perfil, la multiplicas (en el paso 5 daba 24.640 GWh en vez de 6.174). Siempre:

    ```python
    calor_GWh = tabla.drop_duplicates(["RUT_CLIENTE", "REGION_CLIENTE"])["DEMANDA_CALOR_MWH_sum"].sum() / 1000
    ```

    Por la misma razón, **el calor de los grupos de forma no se suma entre sí**: una empresa puede tener perfiles en varios grupos. Los totales de calor salen de las filas de macrozona o total, o de `baterias_rut_region`.
4. **Un grupo de forma se identifica con `MACROZONA` + `id_cluster`.** "Grupo 2" existe en las cuatro macrozonas y son grupos distintos. Además, los números de grupo pueden cambiar si se vuelve a correr el paso 6.
5. **Perfiles activos e inactivos.** Desde el paso 6 se trabaja con los 709 perfiles activos (10 meses o más de datos). `PerfilesMercado.parquet` tiene los 882; úsalo solo si el gráfico debe incluir a los no activos, y dilo en el título.
6. **Escenarios de módulos.** Las columnas terminadas en `_mincosto` son el escenario central (ventana de menor costo). Las terminadas en `_maxcap` son la sensibilidad (ventana con más módulos).
7. **Los módulos cargables sí se suman** (son por perfil). Los requeridos y los factibles se calculan por RUT × región: súmalos desde `baterias_rut_region`, no desde los perfiles.
8. **El costo eléctrico es solo el costo marginal**, sin cargos de transmisión ni distribución. Los márgenes y ahorros son una cota superior; conviene decirlo en la nota del gráfico.
9. **Exclusiones por error de medición.** COEXCA_TALCA (agosto 2025, `2508`) y GNLQ (abril 2026, `2604`) se excluyeron desde el paso 5. Si lees directamente los archivos de los pasos 1 o 2 (`MedidasValorizadas`, `DiaPromedio`), esos meses siguen ahí y tienes que sacarlos tú.
10. **Macrozonas.** El orden es Norte, Centro, Centro Sur y Sur. Austral no tiene perfiles: Aysén y Magallanes no están en el sistema eléctrico nacional.

---

## 3. Configuración común

Copia esta celda al inicio de cualquier notebook de gráficos. Si los datos están en otro disco, cambia solo `RAIZ`.

```python
import json
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

RAIZ = Path(r"E:\ProyectoAnalisisElectrico")
CARPETA = RAIZ / "PotencialesClientes"
PER = "2505_2604"                                    # período: mayo 2025 a abril 2026

RUTA_ETIQ = CARPETA / f"{PER}_clustered_porcentual_actives.parquet"     # paso 6: perfil × hora
RUTA_MEDOIDES = CARPETA / f"{PER}_centroids_porcentual_actives.parquet" # paso 6: medoides
RUTA_CAR = CARPETA / f"{PER}_perfiles" / f"{PER}_caracterizacion_perfiles.parquet"
RUTA_CAR_GRUPOS = CARPETA / f"{PER}_perfiles" / f"{PER}_caracterizacion_grupos.parquet"
RUTA_CAR_SECTORES = CARPETA / f"{PER}_perfiles" / f"{PER}_caracterizacion_sectores.parquet"
RUTA_BAT_PERFILES = CARPETA / f"{PER}_baterias" / f"{PER}_baterias_perfiles.parquet"
RUTA_BAT_RR = CARPETA / f"{PER}_baterias" / f"{PER}_baterias_rut_region.parquet"
RUTA_BAT_PARAM = CARPETA / f"{PER}_baterias" / f"{PER}_baterias_parametros.json"
RUTA_MENSUALES = RAIZ / "DiaPromedio" / "Mensuales"

CARPETA_GRAFICOS = CARPETA / "graficos"              # carpeta nueva para las figuras
CARPETA_GRAFICOS.mkdir(exist_ok=True)

ORDEN_MZ = ["Norte", "Centro", "Centro Sur", "Sur"]
# Paleta por macrozona del proyecto (apta para daltonismo; úsala con marcadores distintos)
COLOR_MZ = {"Norte": "#C0392B", "Centro": "#2980B9", "Centro Sur": "#1E8449", "Sur": "#8E44AD"}
MARCADOR_MZ = {"Norte": "o", "Centro": "s", "Centro Sur": "^", "Sur": "D"}
EXCLUIDAS = {("COEXCA_TALCA", "2508"), ("GNLQ", "2604")}  # clave, mes (ver regla 9)

plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": 0.25})


def coma(x, dec=1):
    """Número con punto de miles y coma decimal: 19761.2 -> '19.761,2'."""
    return f"{x:,.{dec}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def guardar(fig, nombre):
    """Guarda la figura en PNG (para informes) y SVG (para editar)."""
    for ext in ("png", "svg"):
        fig.savefig(CARPETA_GRAFICOS / f"{nombre}.{ext}", dpi=200, bbox_inches="tight")
    print("Guardado:", CARPETA_GRAFICOS / f"{nombre}.png")
```

### Buscar un cliente

Casi todos los gráficos de detalle parten de un `clave_unica` (un perfil). Para encontrarlo por nombre:

```python
car = pd.read_parquet(RUTA_CAR)
car[car["CLIENTE"].str.contains("escondida", case=False, na=False)][
    ["clave_unica", "clave", "CLIENTE", "MACROZONA", "id_cluster", "sector_analisis", "energia_abs_MWh"]
].sort_values("energia_abs_MWh", ascending=False)
```

---

## 4. Recetas

Cada receta supone que ya corriste la celda de configuración. Todas terminan con `guardar(...)`; bórralo si solo quieres ver el gráfico.

### Receta 1 · Día promedio de un perfil, con su potencia y su ventana de carga

```python
CLAVE_UNICA = "SULF_ENEL_79587210-8_Antofagasta_Norte"   # cámbialo (ver "Buscar un cliente")

p = pd.read_parquet(RUTA_ETIQ, filters=[("clave_unica", "==", CLAVE_UNICA)]).sort_values("Hora")
car = pd.read_parquet(RUTA_CAR).set_index("clave_unica").loc[CLAVE_UNICA]
bat = pd.read_parquet(RUTA_BAT_PERFILES).set_index("clave_unica").loc[CLAVE_UNICA]

consumo = -p["medida_mean"].to_numpy()          # kWh en la hora = kW medios
desv = p["medida_std"].to_numpy()
horas = p["Hora"].to_numpy()

fig, ax = plt.subplots(figsize=(11, 5))
ax.fill_between(horas, consumo - desv, consumo + desv, color="#2E86C1", alpha=0.15, label="± 1 desviación entre días")
ax.plot(horas, consumo, color="#2E86C1", lw=2.5, marker="o", label="Consumo medio")
ax.axhline(car["potencia_max_kw"], color="#566573", ls="--", label="Potencia del empalme")
if bat["modulos_mincosto"] > 0:                  # ventana de mínimo costo (8 horas)
    h0 = int(bat["hora_inicio_mincosto"])
    for h in [(h0 + i) % 24 for i in range(8)]:
        ax.axvspan(h - 0.5, h + 0.5, color="#F1C40F", alpha=0.25, lw=0)
    ax.plot([], [], color="#F1C40F", lw=8, alpha=0.4,
            label=f"Ventana de mínimo costo ({bat['ventana_mincosto']}, {int(bat['modulos_mincosto'])} módulos)")
ax.set_xticks(range(24))
ax.set_xlim(-0.5, 23.5)
ax.set_ylim(bottom=0)
ax.set_xlabel("Hora del día")
ax.set_ylabel("kW (kWh por hora)")
ax.set_title(f"{car['CLIENTE']} · {car['clave']} · {car['MACROZONA']}, grupo {car['id_cluster']}", loc="left")
ax.legend(frameon=False, loc="lower left")
guardar(fig, f"perfil_{car['clave']}")
```

### Receta 2 · Forma de los perfiles de un grupo y su medoide

Muestra la forma del consumo (fracción de la energía diaria en cada hora), que es lo que usa la agrupación. Para todas las macrozonas de una vez, la función `plot_all_clusters` de PlotClusters hace lo mismo.

```python
MACROZONA, GRUPO = "Centro", 3                   # cámbialos

df = pd.read_parquet(RUTA_ETIQ, columns=["clave_unica", "MACROZONA", "id_cluster", "Hora", "medida_mean_porcentual"])
med = pd.read_parquet(RUTA_MEDOIDES)

g = df[(df["MACROZONA"] == MACROZONA) & (df["id_cluster"] == GRUPO)]
wide = g.pivot(index="clave_unica", columns="Hora", values="medida_mean_porcentual")
m = med[(med["MACROZONA"] == MACROZONA) & (med["id_cluster"] == GRUPO)].sort_values("Hora")

fig, ax = plt.subplots(figsize=(11, 5))
ax.plot(wide.columns, wide.T.to_numpy(), color="gray", alpha=0.25, lw=0.8)
ax.fill_between(wide.columns, wide.quantile(0.1), wide.quantile(0.9), color="#2980B9", alpha=0.12, label="P10–P90")
ax.plot(m["Hora"], m["medida_mean_porcentual"], color="black", lw=2.5, label=f"Medoide ({m['clave_medoid'].iloc[0]})")
ax.axhline(1 / 24, color="#C0392B", ls=":", label="Consumo constante (1/24)")
ax.set_xticks(range(24))
ax.set_xlabel("Hora del día")
ax.set_ylabel("Fracción de la energía diaria")
ax.set_title(f"{MACROZONA}, grupo {GRUPO}: {len(wide)} perfiles", loc="left")
ax.legend(frameon=False)
guardar(fig, f"grupo_{MACROZONA.replace(' ', '')}_{GRUPO}")
```

### Receta 3 · Electricidad y calor por macrozona

```python
gr = pd.read_parquet(RUTA_CAR_GRUPOS)
mz = gr[gr["nivel"] == "macrozona"].set_index("MACROZONA").reindex(ORDEN_MZ)   # calor contado una vez

x = np.arange(len(mz))
fig, ax = plt.subplots(figsize=(10, 5))
b1 = ax.bar(x - 0.2, mz["GWh"], 0.4, color="#2980B9", label="Electricidad retirada [GWh]")
b2 = ax.bar(x + 0.2, mz["calor_GWh"], 0.4, color="#E67E22", label="Demanda de calor [GWh térmicos]")
for barras in (b1, b2):
    ax.bar_label(barras, labels=[coma(v, 0) for v in barras.datavalues], padding=3, fontsize=9)
ax.set_xticks(x)
ax.set_xticklabels([f"{m}\n({int(n)} perfiles)" for m, n in zip(mz.index, mz["perfiles"])])
ax.set_ylabel("GWh en el período")
ax.set_title("Electricidad y calor de los perfiles activos, por macrozona", loc="left")
ax.legend(frameon=False)
guardar(fig, "electricidad_calor_macrozona")
```

### Receta 4 · Mezcla de sectores por macrozona

Reemplaza los gráficos de composición sectorial del notebook obsoleto GenerateClustersPlots. Cambia `MEDIDA` por `pct_perfiles`, `pct_clientes` o `pct_calor_GWh` para las otras vistas, o filtra `nivel == "grupo"` para verlo por grupo de forma.

```python
MEDIDA = "pct_GWh"                               # % de la electricidad

s = pd.read_parquet(RUTA_CAR_SECTORES)
s = s[s["nivel"].isin(["macrozona", "total"])].copy()
s["unidad"] = s["MACROZONA"].astype(str)
tab = s.pivot_table(index="unidad", columns="sector_analisis", values=MEDIDA, aggfunc="sum", fill_value=0)
tab = tab.reindex(ORDEN_MZ + ["Total"])
tab = tab[tab.sum().sort_values(ascending=False).index]          # sectores de mayor a menor

fig, ax = plt.subplots(figsize=(12, 5))
izq = np.zeros(len(tab))
colores = plt.cm.tab10(np.arange(tab.shape[1]) % 10)
for col, c in zip(tab.columns, colores):
    ax.barh(tab.index, tab[col], left=izq, color=c, edgecolor="white", label=col)
    for i, v in enumerate(tab[col]):
        if v >= 6:
            ax.text(izq[i] + v / 2, i, f"{coma(v, 0)} %", ha="center", va="center", fontsize=8, color="white")
    izq += tab[col].to_numpy()
ax.invert_yaxis()
ax.set_xlim(0, 100)
ax.set_xlabel("%")
ax.set_title("Mezcla de sectores por macrozona (% de la electricidad)", loc="left")
ax.legend(frameon=False, ncol=4, bbox_to_anchor=(0, -0.15), loc="upper left", fontsize=8)
guardar(fig, f"sectores_macrozona_{MEDIDA}")
```

### Receta 5 · Módulos requeridos, cargables y factibles por macrozona

```python
S = "mincosto"                                   # o "maxcap" para la sensibilidad

rr = pd.read_parquet(RUTA_BAT_RR)
t = rr.groupby("MACROZONA").agg(
    requeridos=("modulos_requeridos", "sum"),
    cargables=(f"modulos_cargables_{S}", "sum"),
    factibles=(f"demanda_factible_{S}", "sum"),
).reindex(ORDEN_MZ)

x = np.arange(len(t))
fig, ax = plt.subplots(figsize=(10, 5))
for i, (col, color, nombre) in enumerate([("requeridos", "#E67E22", "Requeridos (calor)"),
                                          ("cargables", "#2980B9", "Cargables (holgura eléctrica)"),
                                          ("factibles", "#27AE60", "Demanda factible")]):
    b = ax.bar(x + (i - 1) * 0.27, t[col], 0.27, color=color, label=nombre)
    ax.bar_label(b, labels=[coma(v, 0) for v in t[col]], padding=2, fontsize=8)
ax.set_xticks(x)
ax.set_xticklabels(t.index)
ax.set_ylabel("Módulos de 2 MWh térmicos")
ax.set_title(f"Módulos por macrozona (ventana de {'mínimo costo' if S == 'mincosto' else 'máxima capacidad'})",
             loc="left")
ax.legend(frameon=False)
guardar(fig, f"modulos_macrozona_{S}")
```

### Receta 6 · Costo de carga frente al costo del combustible, por empresa

Cada punto es una empresa en una región con demanda factible. Bajo la diagonal, cargar módulos es más barato que el combustible actual.

```python
S = "mincosto"

rr = pd.read_parquet(RUTA_BAT_RR)
d = rr[rr[f"demanda_factible_{S}"] > 0]

fig, ax = plt.subplots(figsize=(8, 7))
for mz in ORDEN_MZ:
    x = d[d["MACROZONA"] == mz]
    ax.scatter(x["costo_combustible_usd_mwht"], x[f"costo_carga_usd_mwht_{S}"],
               s=20 + x[f"calor_cubierto_MWh_{S}"] / x[f"calor_cubierto_MWh_{S}"].max() * 400,
               color=COLOR_MZ[mz], marker=MARCADOR_MZ[mz], alpha=0.6, edgecolor="white",
               label=f"{mz} ({len(x)})")
lim = max(d["costo_combustible_usd_mwht"].max(), d[f"costo_carga_usd_mwht_{S}"].max()) * 1.05
ax.plot([0, lim], [0, lim], color="black", ls="--", lw=1)
ax.text(lim * 0.97, lim * 0.9, "carga = combustible", ha="right", fontsize=9)
ax.set_xlim(0, lim)
ax.set_ylim(0, lim)
ax.set_xlabel("Costo del combustible actual [USD/MWh térmico]")
ax.set_ylabel("Costo de carga del módulo [USD/MWh térmico]")
ax.set_title("Competitividad por RUT × región (tamaño = calor cubierto)", loc="left")
ax.legend(frameon=False, title="Macrozona (n)")
fig.text(0.01, -0.02, "Costo de carga = solo costo marginal, sin cargos de transmisión ni distribución.",
         fontsize=8, color="#777777")
guardar(fig, f"competitividad_rut_region_{S}")
```

### Receta 7 · Día promedio de cada mes para un perfil (estacionalidad)

Usa los archivos del paso 2. Se filtra por clave **y** zona, y se respetan las exclusiones (regla 9).

```python
CLAVE_UNICA = "SULF_ENEL_79587210-8_Antofagasta_Norte"

perfil = pd.read_parquet(RUTA_ETIQ, columns=["clave_unica", "clave", "Zona", "periodos_log"],
                         filters=[("clave_unica", "==", CLAVE_UNICA)]).iloc[0]
meses = perfil["periodos_log"].split("::")      # meses en que el perfil tuvo datos

fig, ax = plt.subplots(figsize=(11, 5))
colores = plt.cm.viridis(np.linspace(0, 1, len(meses)))
for mes, c in zip(meses, colores):
    if (perfil["clave"], mes) in EXCLUIDAS:
        continue
    m = pd.read_parquet(RUTA_MENSUALES / mes / f"{mes}_mean_month.parquet",
                        filters=[("clave", "==", perfil["clave"]), ("Zona", "==", perfil["Zona"])])
    m = m.sort_values("Hora")
    ax.plot(m["Hora"], -m["medida_mean"], color=c, lw=1.5, label=f"20{mes[:2]}-{mes[2:]}")
ax.set_xticks(range(24))
ax.set_xlabel("Hora del día")
ax.set_ylabel("kWh por hora")
ax.set_title(f"Día promedio de cada mes · {perfil['clave']} ({perfil['Zona']})", loc="left")
ax.legend(frameon=False, ncol=2, fontsize=8, bbox_to_anchor=(1, 1), loc="upper left")
guardar(fig, f"meses_{perfil['clave']}")
```

### Receta 8 · Energía mes a mes de los perfiles activos, por macrozona

Une el día promedio de cada mes (paso 2) con la macrozona de los perfiles activos (paso 6). La energía del mes es la del día promedio × días del mes.

```python
act = pd.read_parquet(RUTA_ETIQ, columns=["clave", "Zona", "MACROZONA"]).drop_duplicates()

filas = []
for archivo in sorted(RUTA_MENSUALES.glob("*/*_mean_month.parquet")):
    mes = archivo.parent.name
    m = pd.read_parquet(archivo, columns=["clave", "Zona", "medida_mean"])
    m = m[~m["clave"].isin([c for c, ms in EXCLUIDAS if ms == mes])]
    m = m.merge(act, on=["clave", "Zona"], how="inner")      # solo perfiles activos
    dias = pd.Period(f"20{mes[:2]}-{mes[2:]}").days_in_month
    e = (-m.groupby("MACROZONA")["medida_mean"].sum() * dias / 1e6).rename(mes)   # kWh -> GWh
    filas.append(e)
mensual = pd.DataFrame(filas).reindex(columns=ORDEN_MZ)

fig, ax = plt.subplots(figsize=(11, 5))
for mz in ORDEN_MZ:
    ax.plot(mensual.index, mensual[mz], color=COLOR_MZ[mz], marker=MARCADOR_MZ[mz], lw=2, label=mz)
ax.set_xlabel("Mes (AAMM)")
ax.set_ylabel("GWh")
ax.set_title("Electricidad mensual de los perfiles activos, por macrozona", loc="left")
ax.legend(frameon=False)
guardar(fig, "energia_mensual_macrozona")
```

Para comprobarla: la suma de `mensual` debe dar 19.761,2 GWh, la energía de los perfiles activos.

---

## 5. Guardar los gráficos de los notebooks existentes

MarketPlotsV2 y PlotClusters muestran sus gráficos en pantalla, pero no los guardan. Para guardarlos, busca la línea `plt.show()` dentro de cada función de gráfico y agrega antes una línea `fig.savefig(...)`:

```python
# MarketPlotsV2, dentro de cada función graficar_...
    fig.savefig(carpeta / "graficos" / "ahorro_macrozona.png", dpi=200, bbox_inches="tight")
    plt.show()

# PlotClusters, dentro de plot_all_clusters
    fig.savefig(carpeta_datos / "graficos" / f"grupos_{macrozona.replace(' ', '')}.png", dpi=200, bbox_inches="tight")
    plt.show()
```

Las funciones de MarketPlotsV2 aceptan opciones que cambian el gráfico sin tocar el código:

| Función | Opciones |
|---|---|
| `graficar_ahorro_macrozona(rr)` | — |
| `graficar_ventanas_macrozona(pv, peso=...)` | `peso="modulos"` (cada perfil pesa por sus módulos) o `"perfiles"` (cada perfil pesa 1) |
| `graficar_costo_vs_combustibles(pv, parametros, ventana=..., ponderar=...)` | `ventana="mincosto"` o `"maxcap"`; `ponderar=False` para promedio simple |
| `graficar_perfiles_horario_industria(pv, col_industria=..., top_n=...)` | Columna de sector y cuántos sectores mostrar antes de agrupar en "Otros" |
| `graficar_cmg_horario(cmg_barra)` | Necesita correr antes la celda que arma `cmg_barra` |

Las funciones devuelven además la tabla con que se hizo el gráfico. Sirve para citar cifras o exportarla con `.to_excel(...)`.

## 6. La app interactiva

Para explorar clientes uno por uno, la app de Streamlit es más rápida que un notebook. Muestra:

- la matriz de empresas (margen frente a % de calor cubierto);
- el día promedio de cada perfil con su empalme, su ventana de carga y el costo marginal;
- su grupo de forma;
- el historial mensual del perfil.

Cada gráfico se puede descargar en PNG con el ícono de cámara.

```bash
set CUPRATHERM_RAIZ=E:\ProyectoAnalisisElectrico
streamlit run src/data_plot/app.py
```

---

## 7. Cifras de control

Si un gráfico nuevo suma algo de lo siguiente, debería coincidir con estas cifras de la corrida final. Si no coincide, lo más probable es que el calor se haya contado más de una vez, que se haya mezclado activos con no activos o que falte el valor absoluto.

| Concepto | Valor |
|---|---|
| Perfiles, todos (paso 5) | 882 (881 claves, 22.715,0 GWh) |
| Perfiles activos (paso 6 en adelante) | 709 |
| Empresas × región con perfiles activos | 354 |
| Electricidad de los activos | 19.761,2 GWh |
| Calor de los activos (una vez por RUT × región) | 6.070,9 GWh |
| Grupos por macrozona | Norte 5, Centro 5, Centro Sur 6, Sur 4 |
| Perfiles activos por macrozona | Norte 102, Centro 304, Centro Sur 212, Sur 91 |
| Módulos requeridos | 8.506 |
| Módulos cargables (mínimo costo / máxima capacidad) | 7.292 / 7.788 |
| Demanda factible (mínimo costo / máxima capacidad) | 2.469 / 2.609 módulos |
| Calor cubierto (mínimo costo) | 1.743,2 GWh (28,7 %) |
| RUT × región competitivos (mínimo costo) | 240 de 324 con demanda factible |
| Ahorro adoptable (mínimo costo) | 49,5 millones de USD por año |
