"""Matriz comercial de módulos térmicos (ventana de mínimo costo).

Dos escenarios de temperatura del proceso: intermedia (INT) y máxima (MAX). El tamaño del módulo depende de la temperatura
de cada cliente, así que para comparar clientes se usan MWh y MW y no el número de módulos.

Cada burbuja es un RUT × región: ahí se cuentan el calor, la demanda factible y la comparación económica.
Al seleccionar uno se elige uno de sus perfiles (clave × RUT × región × zona) para ver su día promedio,
la holgura, la ventana de carga, el costo marginal por hora y el grupo de forma al que pertenece.

Entradas (salidas de los pasos 6 y 7):
- PotencialesClientes/<inicio>_<fin>_baterias_INT/ y ..._MAX/: _rut_region, _perfiles, _establecimientos, _parametros.json
- PotencialesClientes/<inicio>_<fin>_clustered_porcentual_actives.parquet (paso 6, una fila por perfil y hora)
- PotencialesClientes/<inicio>_<fin>_centroids_porcentual_actives.parquet (medoides del paso 6)
- DiaPromedio/Mensuales y MedidasValorizadas (historial del perfil, se lee solo para el perfil elegido)

Uso: streamlit run src/data_plot/app.py
El período se cambia en INICIO y FIN. La carpeta raíz se cambia en RAIZ o con la variable de entorno CUPRATHERM_RAIZ (por ejemplo D:\\ProyectoAnalisisElectrico).
"""
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pyarrow.parquet as pq
import streamlit as st
from plotly.subplots import make_subplots

# ==========================================
# 0. CONFIGURACIÓN
# ==========================================
INICIO, FIN = "2501", "2512"      # primer y último mes del período (AAMM)
PERIODO = f"{INICIO}_{FIN}"
RAIZ = Path(os.environ.get("CUPRATHERM_RAIZ", r"E:\ProyectoAnalisisElectrico"))
CARPETA = RAIZ / "PotencialesClientes"
ESCENARIOS = {"INT": "Temperatura intermedia", "MAX": "Temperatura máxima"}
RUTA_ETIQUETADO = CARPETA / f"{PERIODO}_clustered_porcentual_actives.parquet"
RUTA_MEDOIDES = CARPETA / f"{PERIODO}_centroids_porcentual_actives.parquet"
RUTA_MENSUALES = RAIZ / "DiaPromedio" / "Mensuales"
RUTA_HORARIAS = RAIZ / "MedidasValorizadas"
MESES_PERIODO = [m.strftime("%y%m") for m in pd.period_range(f"20{INICIO[:2]}-{INICIO[2:]}", f"20{FIN[:2]}-{FIN[2:]}", freq="M")]

S = "mincosto"   # solo la ventana de mínimo costo
LLAVE = ["RUT_CLIENTE", "REGION_CLIENTE"]
CMG = "CMg[CLP/KWh]_mean"
ORDEN_MZ = ["Norte", "Centro", "Centro Sur", "Sur"]
COLOR_MZ = {"Norte": "#C0392B", "Centro": "#2980B9", "Centro Sur": "#1E8449", "Sur": "#8E44AD"}
SIMBOLO_MZ = {"Norte": "circle", "Centro": "square", "Centro Sur": "diamond", "Sur": "triangle-up"}
COLOR_CONSUMO = "#2E86C1"
COLOR_CMG = "#D35400"
COLOR_EMPALME = "#566573"
COLOR_VENTANA = "rgba(241, 196, 15, 0.35)"

st.set_page_config(page_title="Matriz comercial de módulos térmicos", layout="wide")

# Ancho completo: Streamlit 1.46+ usa width="stretch"; las versiones anteriores, use_container_width
_v = tuple(int(x) for x in st.__version__.split(".")[:2])
ANCHO = {"width": "stretch"} if _v >= (1, 46) else {"use_container_width": True}


def num(x, dec=1):
    """Número con coma decimal y punto de miles."""
    if x is None or (isinstance(x, float) and np.isnan(x)) or pd.isna(x):
        return "–"
    return f"{x:,.{dec}f}".replace(",", "§").replace(".", ",").replace("§", ".")


def leer_parquet(ruta, columnas=None, filtros=None):
    """Lee solo las columnas pedidas que existen en el archivo."""
    if columnas is not None:
        existentes = set(pq.read_schema(ruta).names)
        columnas = [c for c in columnas if c in existentes]
    return pd.read_parquet(ruta, columns=columnas, filters=filtros, engine="pyarrow")


def barras_ventana(hora_inicio, horas, alto, leyenda=True):
    """Ventana de carga como barras de ancho 1 hora detrás de las curvas.
    Se dibuja como traza y no como forma (add_vrect) porque el tema de Streamlit puede ocultar las formas de fondo."""
    hs = [(int(hora_inicio) + i) % 24 for i in range(horas)]
    return go.Bar(x=hs, y=[alto] * len(hs), width=1, marker=dict(color=COLOR_VENTANA, line=dict(width=0)),
                  name="Ventana de mínimo costo", showlegend=leyenda, hoverinfo="skip")


def segmentos_ventana(hora_inicio, horas):
    """Tramos contiguos [desde, hasta] de la ventana en el eje 0–23 (se parte en dos si cruza la medianoche)."""
    hs = [(int(hora_inicio) + i) % 24 for i in range(horas)]
    tramos, ini = [], hs[0]
    for a, b in zip(hs, hs[1:] + [None]):
        if b is None or b != a + 1:
            tramos.append((ini, a))
            ini = b
    return tramos


# ==========================================
# 1. CARGA DE DATOS
# ==========================================
def ruta_bat(esc, tabla):
    prefijo = f"{PERIODO}_baterias_{esc}"
    return CARPETA / prefijo / f"{prefijo}_{tabla}"


@st.cache_data
def cargar_horas():
    """Día promedio de cada perfil y medoides del paso 6. No dependen del escenario."""
    horas = leer_parquet(RUTA_ETIQUETADO, ["clave_unica", "clave", "Zona", "Hora", "medida_mean", "medida_std", CMG,
                                          "medida_mean_porcentual", "nombre_barra", "tension", "periodos_log",
                                          "MACROZONA", "id_cluster"])
    horas["Hora"] = pd.to_numeric(horas["Hora"]).astype(int)
    med = pd.read_parquet(RUTA_MEDOIDES)
    med["Hora"] = pd.to_numeric(med["Hora"]).astype(int)
    return horas, med


@st.cache_data
def cargar_base(esc):
    """Salidas de AnalyzeBatteryMarket del escenario."""
    rr = pd.read_parquet(ruta_bat(esc, "rut_region.parquet"))
    pv = pd.read_parquet(ruta_bat(esc, "perfiles.parquet"))
    est = pd.read_parquet(ruta_bat(esc, "establecimientos.parquet"))
    par = json.loads(ruta_bat(esc, "parametros.json").read_text(encoding="utf-8"))

    # --- RUT × región ---
    rr["rr_id"] = rr["RUT_CLIENTE"].astype(str) + " | " + rr["REGION_CLIENTE"].astype(str)
    pv["rr_id"] = pv["RUT_CLIENTE"].astype(str) + " | " + pv["REGION_CLIENTE"].astype(str)
    pv["grupo"] = pv["MACROZONA"].astype(str) + " " + pv["id_cluster"].astype("Int64").astype(str)
    por_rr = pv.groupby("rr_id").agg(
        cliente=("CLIENTE", lambda s: " / ".join(dict.fromkeys(s.dropna().astype(str)))),
        grupos=("grupo", lambda s: ", ".join(sorted(set(s)))),
        sectores=("sector_analisis", lambda s: ", ".join(dict.fromkeys(s.dropna().astype(str)))),
        n_sectores=("sector_analisis", "nunique"),
    )
    rr = rr.drop(columns=["sector_analisis"]).merge(por_rr, left_on="rr_id", right_index=True, how="left")
    rr["calor_GWh"] = rr["calor_MWh"] / 1000
    rr["calor_cubierto_GWh"] = rr[f"calor_cubierto_MWh_{S}"] / 1000
    rr["pct_calor_cubierto"] = 100 * rr[f"calor_cubierto_MWh_{S}"] / rr["calor_MWh"].where(rr["calor_MWh"] > 0)
    rr["calor_cubrible_GWh"] = rr["calor_cubrible_MWh"] / 1000
    rr["pct_cubrible_cubierto"] = 100 * rr[f"calor_cubierto_MWh_{S}"] / rr["calor_cubrible_MWh"].where(rr["calor_cubrible_MWh"] > 0)
    rr["ahorro_adoptable_MUSD"] = rr[f"ahorro_adoptable_usd_anio_{S}"] / 1e6
    rr["ahorro_MUSD"] = rr[f"ahorro_usd_anio_{S}"] / 1e6
    rr["competitivo"] = np.where(rr[f"competitiva_{S}"], "Competitivo", "No competitivo")
    rr["etiqueta"] = rr["cliente"].fillna("(sin nombre)") + " — " + rr["RUT_CLIENTE"].astype(str) + " — " + rr["REGION_CLIENTE"].astype(str)
    return rr, pv, est, par


st.title("Matriz comercial de módulos térmicos")
faltan = [p for p in [RUTA_ETIQUETADO, RUTA_MEDOIDES] + [ruta_bat(e, t) for e in ESCENARIOS for t in (
    "rut_region.parquet", "perfiles.parquet", "establecimientos.parquet", "parametros.json")] if not p.exists()]
if faltan:
    st.error("No se encontraron estos archivos:\n\n" + "\n".join(f"- `{p}`" for p in faltan)
             + "\n\nRevisa `RAIZ`, `INICIO` y `FIN` al inicio de app.py, o la variable de entorno `CUPRATHERM_RAIZ`.")
    st.stop()

ESC = st.radio("Escenario: temperatura del proceso de cada cliente", list(ESCENARIOS), format_func=lambda e: f"{ESCENARIOS[e]} ({e})",
               horizontal=True, key="escenario")
horas, med = cargar_horas()
rr, pv, est, par = cargar_base(ESC)

HORAS_VENTANA = int(par["horas_ventana"])
MODULO = par["modulo"]
T_MIN = MODULO["T_min_proceso_C"]
st.caption(f"Período {INICIO}–{FIN}. Carga a potencia constante en la ventana de **mínimo costo** ({HORAS_VENTANA} horas seguidas). "
           f"La capacidad del módulo depende de la temperatura de cada cliente (carga hasta {num(MODULO['T_max_carga_C'], 0)} °C): "
           "para comparar clientes, usa MWh y no el número de módulos. "
           "Costo de carga = solo costo marginal (sin cargos de transmisión, distribución ni potencia) y el ahorro no descuenta la "
           "inversión en módulos: léelos como un máximo.")

# ==========================================
# 2. FILTROS
# ==========================================
EJES_Y = {"% del calor total cubierto": "pct_calor_cubierto", "% del calor cubrible cubierto": "pct_cubrible_cubierto",
          "Capacidad factible [MWh]": f"MWh_factibles_{S}"}
c1, c2, c5 = st.columns(3)
with c1:
    mz_sel = st.multiselect("Macrozonas", [m for m in ORDEN_MZ if m in set(rr["MACROZONA"])],
                            default=[m for m in ORDEN_MZ if m in set(rr["MACROZONA"])])
with c2:
    # Industria = sector de análisis (la caracterización abre el sector industrial en subsectores).
    # En la corrida real cada RUT × región tiene un solo sector; si apareciera uno con más, se avisa abajo.
    ind_sel = st.multiselect("Industrias (vacío = todas)", sorted(pv["sector_analisis"].dropna().astype(str).unique()),
                             default=[], placeholder="Todas las industrias")
with c5:
    # Grupo de forma del paso 6. Un RUT × región puede tener perfiles en varios grupos (82 de 388 en 2501–2512):
    # entra si alguno de sus perfiles está en uno de los grupos elegidos.
    grupos_disp = (pv[pv["MACROZONA"].isin(mz_sel)].drop_duplicates("grupo")
                   .assign(_mz=lambda x: x["MACROZONA"].map({m: i for i, m in enumerate(ORDEN_MZ)}))
                   .sort_values(["_mz", "id_cluster"])["grupo"].tolist())
    grp_sel = st.multiselect("Grupos de forma (vacío = todos)", grupos_disp, default=[], placeholder="Todos los grupos")
c3, c4 = st.columns(2)
with c3:
    eje_y = st.radio("Eje vertical", list(EJES_Y), horizontal=True)
with c4:
    solo_comp = st.checkbox("Solo competitivos (margen > 0)", value=False)

base = rr[rr["MACROZONA"].isin(mz_sel)]
varios = rr[rr["n_sectores"] > 1]
if len(varios):
    st.warning(f"{len(varios)} RUT × región tienen perfiles de más de un sector; con el filtro de industria aparecen "
               f"si alguno de sus perfiles es de la industria elegida: {', '.join(varios['cliente'].astype(str))}")
if ind_sel:
    base = base[base["rr_id"].isin(pv.loc[pv["sector_analisis"].isin(ind_sel), "rr_id"])]
grp_sel = [g_ for g_ in grp_sel if g_ in grupos_disp]
if grp_sel:
    base = base[base["rr_id"].isin(pv.loc[pv["grupo"].isin(grp_sel), "rr_id"])]
graf = base[base[f"demanda_factible_{S}"] > 0].copy()   # sin demanda factible no hay costo de carga ni margen
if solo_comp:
    graf = graf[graf[f"competitiva_{S}"]]
sin_demanda = base[base[f"demanda_factible_{S}"] <= 0]

k1, k2, k3, k4, k5, k6 = st.columns(6)
k1.metric("RUT × región en el gráfico", f"{len(graf)}", help=f"{len(sin_demanda)} RUT × región de estas macrozonas no tienen demanda factible y no se grafican.")
k2.metric("Competitivos", f"{int(graf[f'competitiva_{S}'].sum())}")
k3.metric("Capacidad factible", f"{num(graf[f'MWh_factibles_{S}'].sum())} MWh",
          help=f"{num(graf[f'demanda_factible_{S}'].sum(), 0)} módulos de distinto tamaño.")
k4.metric("Potencia de carga", f"{num(graf[f'MW_factibles_{S}'].sum())} MW")
k5.metric("Calor cubierto", f"{num(graf['calor_cubierto_GWh'].sum())} GWh")
k6.metric("Ahorro adoptable [MUSD/año]", num(graf["ahorro_adoptable_MUSD"].sum(), 2))

# ==========================================
# 3. GRÁFICO PRINCIPAL: UNA BURBUJA POR RUT × REGIÓN
# ==========================================
if graf.empty:
    st.warning("No hay RUT × región con demanda factible en la selección.")
    evento = None
else:
    col_y = EJES_Y[eje_y]
    # Tamaño = ahorro adoptable; los no competitivos (ahorro 0) se dibujan con un tamaño mínimo para que se vean
    tope = graf["ahorro_adoptable_MUSD"].max()
    graf["tamano"] = graf["ahorro_adoptable_MUSD"].clip(lower=max(tope, 1e-9) * 0.015)
    fig = px.scatter(
        graf, x=f"margen_usd_mwht_{S}", y=col_y, size="tamano", size_max=55,
        color="MACROZONA", symbol="MACROZONA",
        color_discrete_map=COLOR_MZ, symbol_map=SIMBOLO_MZ, category_orders={"MACROZONA": ORDEN_MZ},
        custom_data=["rr_id"], hover_name="cliente",
        hover_data={
            "RUT_CLIENTE": True, "REGION_CLIENTE": True, "MACROZONA": False, "tamano": False,
            "perfiles": True, "grupos": True, "sectores": True,
            f"margen_usd_mwht_{S}": ":.1f", "costo_combustible_usd_mwht": ":.1f", f"costo_carga_usd_mwht_{S}": ":.1f",
            "pct_calor_cubierto": ":.1f", "pct_cubrible_cubierto": ":.1f", "MWh_requeridos": ":.1f", f"MWh_cargables_{S}": ":.1f",
            f"MWh_factibles_{S}": ":.1f", f"demanda_factible_{S}": True, "mwht_modulo": ":.2f", "T_carga_C": ":.0f",
            f"limitante_{S}": True, "calor_GWh": ":.1f", "calor_cubrible_GWh": ":.1f", "ahorro_adoptable_MUSD": ":.2f",
        },
        labels={
            f"margen_usd_mwht_{S}": "Margen [USD/MWh térmico]", "pct_calor_cubierto": "% del calor total cubierto",
            "pct_cubrible_cubierto": "% del calor cubrible cubierto", "MWh_requeridos": "Requeridos [MWh]",
            f"MWh_cargables_{S}": "Cargables [MWh]", f"MWh_factibles_{S}": "Factibles [MWh]", "mwht_modulo": "Módulo [MWh]",
            "T_carga_C": "Temperatura de carga [°C]", "calor_cubrible_GWh": "Calor cubrible [GWh/año]",
            f"demanda_factible_{S}": "Módulos factibles", "costo_combustible_usd_mwht": "Costo combustible [USD/MWh t]",
            f"costo_carga_usd_mwht_{S}": "Costo carga [USD/MWh t]", f"limitante_{S}": "Limita", "calor_GWh": "Calor [GWh/año]",
            "ahorro_adoptable_MUSD": "Ahorro adoptable [MUSD/año]", "RUT_CLIENTE": "RUT", "REGION_CLIENTE": "Región",
            "perfiles": "Perfiles", "grupos": "Grupos", "sectores": "Sector", "MACROZONA": "Macrozona",
        },
        log_y=(col_y == f"MWh_factibles_{S}"),
    )
    fig.update_traces(marker=dict(line=dict(width=0.6, color="white"), opacity=0.8))
    fig.add_vline(x=0, line_dash="dot", line_color="#7F8C8D",
                  annotation_text="Margen = 0 (a la derecha, la carga es más barata que el combustible)",
                  annotation_position="top right")
    fig.update_layout(
        plot_bgcolor="white", height=600, margin=dict(t=30, b=30), separators=",.",
        xaxis=dict(showgrid=True, gridcolor="lightgrey", zeroline=False,
                   title="Margen = costo del combustible − costo de carga [USD/MWh térmico]"),
        yaxis=dict(showgrid=True, gridcolor="lightgrey", title=eje_y),
        legend_title_text="Macrozona",
    )
    st.caption("Tamaño de la burbuja = ahorro adoptable [USD/año]. Haz clic en una burbuja para ver su detalle.")
    evento = st.plotly_chart(fig, **ANCHO, on_select="rerun", selection_mode="points", key=f"matriz_{ESC}")

# El clic queda guardado en el gráfico entre recargas: solo se aplica cuando cambia,
# para no pisar lo que se elija después en el buscador
if evento is not None and evento.selection and len(evento.selection.points) > 0:
    clic = evento.selection.points[0]["customdata"][0]
    if (ESC, clic) != st.session_state.get("ultimo_clic"):
        st.session_state["ultimo_clic"] = (ESC, clic)
        st.session_state["rr_sel"] = clic

# ==========================================
# 4. DETALLE DEL RUT × REGIÓN
# ==========================================
st.markdown("---")
opciones = rr.sort_values(["MACROZONA", "cliente"])["rr_id"].tolist()
etiquetas = dict(zip(rr["rr_id"], rr["etiqueta"]))
if st.session_state.get("rr_sel") not in etiquetas:
    st.session_state["rr_sel"] = None
rr_id = st.selectbox("RUT × región (también puedes escribir el nombre o el RUT)", opciones, index=None, key="rr_sel",
                     format_func=etiquetas.get, placeholder="Elige un cliente o haz clic en una burbuja")
if rr_id is None:
    st.info("👆 Haz clic en una burbuja o busca un cliente en la lista.")
    st.stop()

g = rr.set_index("rr_id").loc[rr_id]
st.markdown(f"## {g['cliente']}")
st.caption(f"RUT `{g['RUT_CLIENTE']}` · Región {g['REGION_CLIENTE']} · Macrozona {g['MACROZONA']} · "
           f"{int(g['perfiles'])} perfiles · grupos {g['grupos']} · {g['sectores']}")

limita = str(g[f"limitante_{S}"])
con_modulo = pd.notna(g["mwht_modulo"])
m = st.columns(5)
m[0].metric("Calor anual", f"{num(g['calor_GWh'])} GWh")
m[1].metric("Calor cubrible", f"{num(g['calor_cubrible_GWh'])} GWh",
            help=f"Calor entre {num(T_MIN, 0)} °C y la temperatura servida: lo único que el módulo puede reemplazar.")
m[2].metric("Calor cubierto", f"{num(g['calor_cubierto_GWh'])} GWh",
            help=f"{num(g['pct_calor_cubierto'])} % del calor total y {num(g['pct_cubrible_cubierto'])} % del cubrible.")
m[3].metric("Temperatura de carga", f"{num(g['T_carga_C'], 0)} °C" if con_modulo else "–",
            help=f"Proceso {num(g['T_proceso_C'], 0)} °C; sirve calor hasta {num(g['T_servida_C'], 0)} °C.")
m[4].metric("Módulo del cliente", f"{num(g['mwht_modulo'], 2)} MWh" if con_modulo else "–",
            help=f"Potencia de carga {num(g['kw_modulo'], 0)} kW.")
m = st.columns(5)
for col, nombre, n_mod, mwh in [(m[0], "Requeridos", "modulos_requeridos", "MWh_requeridos"),
                                (m[1], "Cargables", f"modulos_cargables_{S}", f"MWh_cargables_{S}"),
                                (m[2], "Factibles", f"demanda_factible_{S}", f"MWh_factibles_{S}")]:
    col.metric(nombre, f"{num(g[mwh])} MWh", help=f"{num(g[n_mod], 0)} módulos")
m[3].metric("Potencia de carga factible", f"{num(g[f'MW_factibles_{S}'], 2)} MW")
m[4].metric("Qué limita", limita)
m = st.columns(4)
m[0].metric("Costo combustible", f"{num(g['costo_combustible_usd_mwht'])} USD/MWh t")
m[1].metric("Costo de carga", f"{num(g[f'costo_carga_usd_mwht_{S}'])} USD/MWh t")
m[2].metric("Margen", f"{num(g[f'margen_usd_mwht_{S}'])} USD/MWh t")
m[3].metric("Ahorro adoptable", f"{num(g['ahorro_adoptable_MUSD'], 2)} MUSD/año")
st.caption(f"Calor del cliente [GWh/año]: {num(g['calor_bajo_minimo_MWh'] / 1000)} bajo {num(T_MIN, 0)} °C, "
           f"{num(g['calor_cubrible_GWh'])} cubrible, {num(g['calor_sobre_T_servida_MWh'] / 1000)} sobre la temperatura servida"
           + (f" y {num(g['calor_sin_temperatura_MWh'] / 1000)} sin temperatura conocida" if g["calor_sin_temperatura_MWh"] > 0 else "") + ".")

if not est.empty:
    e = est[(est["RUT_CLIENTE"] == g["RUT_CLIENTE"]) & (est["REGION_CLIENTE"] == g["REGION_CLIENTE"])]
    with st.expander(f"Establecimientos y combustibles ({len(e)})", expanded=False):
        if e.empty:
            st.write("Sin establecimientos en la tabla económica (el RUT × región no tiene demanda factible).")
        else:
            st.dataframe(
                e[["NOMBRE_ESTABLECIMIENTO", "COMBUSTIBLE_PRIMARIO", "DEMANDA_CALOR_MWH", "participacion_calor_rut_region",
                   "costo_combustible_usd_mwht", f"margen_usd_mwht_{S}"]]
                .sort_values("DEMANDA_CALOR_MWH", ascending=False)
                .rename(columns={"NOMBRE_ESTABLECIMIENTO": "Establecimiento", "COMBUSTIBLE_PRIMARIO": "Combustible",
                                 "DEMANDA_CALOR_MWH": "Calor [MWh/año]", "participacion_calor_rut_region": "Parte del calor",
                                 "costo_combustible_usd_mwht": "Costo combustible [USD/MWh t]",
                                 f"margen_usd_mwht_{S}": "Margen [USD/MWh t]"}),
                hide_index=True, **ANCHO,
                column_config={"Parte del calor": st.column_config.NumberColumn(format="percent")},
            )

# ==========================================
# 5. PERFILES DEL RUT × REGIÓN (ordenados por costo de carga)
# ==========================================
st.markdown("### Perfiles")
p = pv[pv["rr_id"] == rr_id].copy()
p["sin_cap"] = p[f"modulos_{S}"] <= 0
p = p.sort_values(["sin_cap", f"costo_usd_mwht_{S}", f"modulos_{S}"], ascending=[True, True, False])
st.caption("Ordenados por costo de carga (USD/MWh térmico), de menor a mayor; los perfiles sin capacidad van al final.")
st.dataframe(
    p[["clave", "grupo", "sector_analisis", "energia_abs_MWh", "potencia_max_kw", "capacidad_carga",
       f"modulos_{S}", f"MWh_{S}", f"MW_{S}", f"ventana_{S}", f"costo_usd_mwht_{S}"]]
    .assign(energia_abs_MWh=lambda x: x["energia_abs_MWh"] / 1000)
    .rename(columns={"clave": "Clave", "grupo": "Grupo", "sector_analisis": "Sector", "energia_abs_MWh": "Energía [GWh]",
                     "potencia_max_kw": "Empalme [kW]", "capacidad_carga": "Capacidad de carga",
                     f"modulos_{S}": "Módulos", f"MWh_{S}": "Cargables [MWh]", f"MW_{S}": "Cargables [MW]",
                     f"ventana_{S}": "Ventana", f"costo_usd_mwht_{S}": "Costo carga [USD/MWh t]"}),
    hide_index=True, **ANCHO,
    column_config={"Energía [GWh]": st.column_config.NumberColumn(format="%.1f"),
                   "Empalme [kW]": st.column_config.NumberColumn(format="%.0f"),
                   "Capacidad de carga": st.column_config.NumberColumn(format="%.2f"),
                   "Cargables [MWh]": st.column_config.NumberColumn(format="%.1f"),
                   "Cargables [MW]": st.column_config.NumberColumn(format="%.2f"),
                   "Costo carga [USD/MWh t]": st.column_config.NumberColumn(format="%.1f")},
)


def etiqueta_perfil(r):
    if r[f"modulos_{S}"] <= 0:
        return f"{r['clave']} · {r['grupo']} · {str(r[f'ventana_{S}']).lower()}"      # sin capacidad o sin calor cubrible
    return (f"{r['clave']} · {r['grupo']} · {int(r[f'modulos_{S}'])} módulo{'s' if r[f'modulos_{S}'] > 1 else ''} · "
            f"{num(r[f'costo_usd_mwht_{S}'])} USD/MWh t · {r[f'ventana_{S}']}")


etq_p = {r["clave_unica"]: ("★ " if r["grupo"] in grp_sel else "") + etiqueta_perfil(r) for _, r in p.iterrows()}
en_grupo = [i for i, (_, r) in enumerate(p.iterrows()) if r["grupo"] in grp_sel]
cu = st.selectbox("Perfil a observar" + (" (★ = en los grupos filtrados)" if grp_sel else ""), list(etq_p),
                  index=en_grupo[0] if en_grupo else 0, format_func=etq_p.get,
                  key=f"perfil_{rr_id}_{'|'.join(grp_sel)}")
fp = p.set_index("clave_unica").loc[cu]
h = horas[horas["clave_unica"] == cu].sort_values("Hora").copy()
h["consumo_kwh"] = -h["medida_mean"]
h["std_kwh"] = h["medida_std"].fillna(0) if "medida_std" in h else 0.0
pot = float(fp["potencia_max_kw"])
h["holgura_kwh"] = (pot - h["consumo_kwh"]).clip(lower=0)
tiene_ventana = fp[f"modulos_{S}"] > 0 and pd.notna(fp[f"hora_inicio_{S}"])

col_a, col_b = st.columns([7, 4])

# --- 5.1 Consumo, empalme, ventana y costo marginal ---
with col_a:
    st.markdown(f"#### Día promedio y costo marginal · `{fp['clave']}`")
    fig_p = make_subplots(specs=[[{"secondary_y": True}]])
    if tiene_ventana:
        alto = max(pot, float((h["consumo_kwh"] + h["std_kwh"]).max())) * 1.05
        fig_p.add_trace(barras_ventana(fp[f"hora_inicio_{S}"], HORAS_VENTANA, alto), secondary_y=False)
    fig_p.add_trace(go.Scatter(x=h["Hora"], y=h["consumo_kwh"] + h["std_kwh"], mode="lines", line=dict(width=0),
                               showlegend=False, hoverinfo="skip"), secondary_y=False)
    fig_p.add_trace(go.Scatter(x=h["Hora"], y=(h["consumo_kwh"] - h["std_kwh"]).clip(lower=0), mode="lines",
                               line=dict(width=0), fill="tonexty", fillcolor="rgba(46, 134, 193, 0.15)",
                               name="± 1 desviación estándar", hoverinfo="skip"), secondary_y=False)
    fig_p.add_trace(go.Scatter(x=h["Hora"], y=h["consumo_kwh"], mode="lines+markers", name="Consumo medio [kWh/h]",
                               line=dict(color=COLOR_CONSUMO, width=3),
                               customdata=h[["holgura_kwh"]],
                               hovertemplate="%{y:,.0f} kWh · holgura %{customdata[0]:,.0f} kWh<extra>Consumo</extra>"),
                    secondary_y=False)
    fig_p.add_trace(go.Scatter(x=[-0.5, 23.5], y=[pot, pot], mode="lines", name="Potencia del empalme [kW]",
                               line=dict(color=COLOR_EMPALME, dash="dash", width=1.5), hoverinfo="skip"),
                    secondary_y=False)
    fig_p.add_trace(go.Scatter(x=h["Hora"], y=h[CMG], mode="lines+markers", name="Costo marginal [CLP/kWh]",
                               line=dict(color=COLOR_CMG, width=2, dash="dot"), marker=dict(symbol="diamond", size=6),
                               hovertemplate="%{y:,.1f} CLP/kWh<extra>Costo marginal</extra>"),
                    secondary_y=True)
    fig_p.update_layout(plot_bgcolor="white", hovermode="x unified", height=440, separators=",.",
                        margin=dict(t=10, b=50, r=10),
                        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0))
    fig_p.update_xaxes(title="Hora del día", tickmode="linear", dtick=1, range=[-0.5, 23.5], showgrid=False)
    fig_p.update_yaxes(title="Energía horaria [kWh] y potencia [kW]", rangemode="tozero", showgrid=True,
                       gridcolor="lightgrey", secondary_y=False)
    fig_p.update_yaxes(title="Costo marginal [CLP/kWh]", rangemode="tozero", showgrid=False, secondary_y=True,
                       title_font=dict(color=COLOR_CMG), tickfont=dict(color=COLOR_CMG))
    st.plotly_chart(fig_p, **ANCHO)
    if tiene_ventana:
        st.caption(f"Franja amarilla: ventana de mínimo costo {fp[f'ventana_{S}']} ({fp[f'bloque_{S}']}). "
                   f"Holgura de la hora más ajustada: {num(fp[f'holgura_min_kw_{S}'], 0)} kW ÷ {num(fp['kw_modulo'], 0)} kW por módulo "
                   f"→ {int(fp[f'modulos_{S}'])} módulo{'s' if fp[f'modulos_{S}'] > 1 else ''} ({num(fp[f'MWh_{S}'])} MWh). "
                   f"Costo marginal promedio de la ventana {num(fp[f'cmg_clp_kwh_{S}'])} CLP/kWh = "
                   f"{num(fp[f'costo_usd_mwht_{S}'])} USD/MWh térmico. "
                   f"Barra {h['nombre_barra'].iloc[0] if 'nombre_barra' in h and len(h) else '–'}.")
    elif pd.isna(fp["kw_modulo"]):
        st.caption(f"Este cliente no tiene calor sobre {num(T_MIN, 0)} °C que el módulo pueda cubrir: no se calcula ventana.")
    else:
        st.caption("Este perfil no tiene holgura suficiente para cargar un módulo en ninguna ventana.")

# --- 5.2 Grupo de forma: medoide, perfiles del grupo y el perfil elegido ---
with col_b:
    mz, idc = fp["MACROZONA"], int(fp["id_cluster"])
    st.markdown(f"#### Grupo de forma · {mz} {idc}")
    miembros = horas[(horas["MACROZONA"] == mz) & (horas["id_cluster"] == idc)]
    mat = miembros.pivot(index="clave_unica", columns="Hora", values="medida_mean_porcentual").reindex(columns=range(24))
    vcol = "medida_mean_porcentual"
    md = med[(med["MACROZONA"] == mz) & (med["id_cluster"] == idc)].sort_values("Hora")
    fig_g = go.Figure()
    xs, ys = [], []
    for _, fila in mat.iterrows():
        xs += list(range(24)) + [None]
        ys += list(fila.values) + [None]
    fig_g.add_trace(go.Scatter(x=xs, y=ys, mode="lines", line=dict(color="rgba(128,128,128,0.18)", width=1),
                               name=f"Perfiles del grupo ({len(mat)})", hoverinfo="skip"))
    if not md.empty:
        fig_g.add_trace(go.Scatter(x=md["Hora"], y=md[vcol], mode="lines", line=dict(color="black", width=3, dash="dash"),
                                   name="Medoide", hovertemplate="%{y:.2%}<extra>Medoide</extra>"))
    fig_g.add_trace(go.Scatter(x=h["Hora"], y=h["medida_mean_porcentual"], mode="lines",
                               line=dict(color=COLOR_MZ.get(mz, COLOR_CONSUMO), width=2.5),
                               name="Perfil elegido", hovertemplate="%{y:.2%}<extra>Perfil</extra>"))
    fig_g.update_layout(plot_bgcolor="white", height=440, margin=dict(t=10, b=50, l=60, r=10), separators=",.",
                        hovermode="x unified",
                        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
                        xaxis=dict(title="Hora del día", dtick=3, range=[-0.5, 23.5], showgrid=False),
                        yaxis=dict(title="Parte de la energía diaria", tickformat=".0%", showgrid=True,
                                   gridcolor="lightgrey", rangemode="tozero"))
    st.plotly_chart(fig_g, **ANCHO)
    if not md.empty and "clave_medoid" in md:
        cm = md["clave_medoid"].iloc[0]
        nombre_med = pv.loc[pv["clave_unica"] == cm, "CLIENTE"]
        st.caption(f"Medoide: `{pv.loc[pv['clave_unica'] == cm, 'clave'].iloc[0] if (pv['clave_unica'] == cm).any() else cm}`"
                   f"{' · ' + str(nombre_med.iloc[0]) if len(nombre_med) else ''}. "
                   "Perfil normalizado del paso 6 (cada hora como parte de la energía del día).")

# ==========================================
# 6. HISTORIAL DEL PERFIL: DÍA PROMEDIO POR MES Y MAPA DE CALOR
# ==========================================
st.markdown("---")
st.markdown(f"### Historial del perfil `{fp['clave']}`")
clave_val = str(h["clave"].iloc[0]) if "clave" in h and len(h) else str(fp["clave"])
zona_val = str(h["Zona"].iloc[0]) if "Zona" in h and len(h) else None

# Meses del perfil (periodos_log del paso 5); si no se puede leer, se usan todos los meses con datos
periodos = set()
if "periodos_log" in h and len(h) and pd.notna(h["periodos_log"].iloc[0]):
    periodos = {t.strip() for t in str(h["periodos_log"].iloc[0]).split("::") if t.strip()}


def meses_disponibles(ruta):
    meses = [m for m in MESES_PERIODO if (ruta / m).is_dir()]
    del_perfil = [mm for mm in meses if mm in periodos]
    return del_perfil if del_perfil else meses


def filtros_clave(clave, zona):
    f = [("clave", "==", clave)]
    if zona is not None:
        f.append(("Zona", "==", zona))
    return f


@st.cache_data
def cargar_mes(mes, clave, zona):
    ruta = RUTA_MENSUALES / mes / f"{mes}_mean_month.parquet"
    if not ruta.exists():
        return pd.DataFrame()
    try:
        return leer_parquet(ruta, ["clave", "Zona", "Hora", "medida_mean", "medida_total", "medida_mean_porcentual",
                                   "medida_std_porcentual", CMG], filtros_clave(clave, zona))
    except Exception:
        return pd.DataFrame()


@st.cache_data
def cargar_horarias(mes, clave, zona):
    ruta = RUTA_HORARIAS / mes / f"{mes}_medidas_horarias.parquet"
    if not ruta.exists():
        return pd.DataFrame()
    try:
        return leer_parquet(ruta, ["clave", "Zona", "Fecha_Medicion_last", "medida_3_sum"], filtros_clave(clave, zona))
    except Exception:
        return pd.DataFrame()


# --- 6.1 Día promedio de cada clave-mes ---
st.markdown("#### Día promedio de cada mes")
datos = []
for mm in meses_disponibles(RUTA_MENSUALES):
    dm = cargar_mes(mm, clave_val, zona_val)
    if dm.empty:
        continue
    if len(dm) > 24 or dm["Hora"].duplicated().any():
        st.toast(f"Mes {mm}: horas repetidas para esta clave y zona; se dejó la primera.", icon="⚠️")
        dm = dm.drop_duplicates(subset=["Hora"])
    datos.append((mm, dm.sort_values("Hora")))

if datos:
    ncol = min(4, len(datos))
    nfil = (len(datos) + ncol - 1) // ncol
    titulos = [f"{mm} ({num(abs(pd.to_numeric(dm['medida_total'].iloc[0], errors='coerce')) / 1000)} MWh/día)" for mm, dm in datos]
    fig_m = make_subplots(rows=nfil, cols=ncol, subplot_titles=titulos, shared_xaxes=True, shared_yaxes=True,
                          vertical_spacing=0.12 if nfil > 1 else 0, horizontal_spacing=0.03)
    def serie_mes(dm):
        y = pd.to_numeric(dm["medida_mean_porcentual"], errors="coerce")
        # medida_std_porcentual es el coeficiente de variación de la hora (desviación / media): se lleva a la escala de y
        cv = pd.to_numeric(dm["medida_std_porcentual"], errors="coerce").fillna(0).abs() if "medida_std_porcentual" in dm else 0
        sd = y * cv
        return y, sd

    # Tope común del eje: con ejes compartidos Plotly no siempre lo ajusta solo
    tope_y = max(float((y + sd).max()) for y, sd in (serie_mes(dm) for _, dm in datos))
    tope_y = 1.05 * tope_y if tope_y > 0 else 0.1          # todo en cero (o sin dato): rango fijo

    for i, (mm, dm) in enumerate(datos):
        r, c = i // ncol + 1, i % ncol + 1
        y, sd = serie_mes(dm)
        fig_m.add_trace(go.Scatter(x=dm["Hora"], y=y + sd, mode="lines", line=dict(width=0), showlegend=False,
                                   hoverinfo="skip"), row=r, col=c)
        fig_m.add_trace(go.Scatter(x=dm["Hora"], y=(y - sd).clip(lower=0), mode="lines", line=dict(width=0),
                                   fill="tonexty", fillcolor="rgba(46, 134, 193, 0.2)", showlegend=False,
                                   hoverinfo="skip"), row=r, col=c)
        fig_m.add_trace(go.Scatter(x=dm["Hora"], y=y, mode="lines", line=dict(color=COLOR_CONSUMO, width=2),
                                   showlegend=False, hovertemplate="Hora %{x}: %{y:.1%}<extra>" + mm + "</extra>"),
                        row=r, col=c)
    fig_m.update_layout(height=max(300, nfil * 220), plot_bgcolor="white", margin=dict(t=40, b=20, l=20, r=20),
                        separators=",.")
    fig_m.update_xaxes(showgrid=False, tickmode="linear", dtick=6, range=[-0.5, 23.5])
    fig_m.update_yaxes(showgrid=False, tickformat=".0%", range=[0, tope_y])
    st.plotly_chart(fig_m, **ANCHO)
    st.caption("Cada hora como parte de la energía del día; banda: ± 1 desviación estándar entre días. "
               + (f"Meses del perfil: {len(datos)}." if periodos else "No se encontró la lista de meses del perfil; se muestran todos los meses de la clave."))
else:
    st.info("No se encontró el día promedio mensual de esta clave en la carpeta DiaPromedio/Mensuales.")

# --- 6.2 Mapa de calor de todas las horas del período ---
st.markdown("#### Consumo de cada hora del período")
partes = []
with st.spinner("Leyendo las medidas horarias…"):
    for mm in meses_disponibles(RUTA_HORARIAS):
        dh = cargar_horarias(mm, clave_val, zona_val)
        if not dh.empty:
            partes.append(dh)

if partes:
    da = pd.concat(partes, ignore_index=True)
    da["Fecha_Medicion_last"] = pd.to_datetime(da["Fecha_Medicion_last"], errors="coerce")
    da = da.dropna(subset=["Fecha_Medicion_last"])
    da["fecha"] = da["Fecha_Medicion_last"].dt.normalize()
    da["hora"] = da["Fecha_Medicion_last"].dt.hour
    da["consumo_kwh"] = -pd.to_numeric(da["medida_3_sum"], errors="coerce")
    mat_hm = da.pivot_table(index="hora", columns="fecha", values="consumo_kwh", aggfunc="sum").reindex(index=range(24))
    # Días sin dato quedan en blanco (columna vacía) para que se vean los huecos
    todos = pd.date_range(mat_hm.columns.min(), mat_hm.columns.max(), freq="D")
    mat_hm = mat_hm.reindex(columns=todos)
    inicios = [d for d in todos if d.day == 1] or [todos[0]]
    fig_hm = go.Figure(go.Heatmap(z=mat_hm.values, x=mat_hm.columns, y=mat_hm.index, colorscale="Viridis",
                                  colorbar=dict(title="kWh"),
                                  hovertemplate="%{x|%d-%m-%Y} · %{y}:00 h<br>%{z:,.0f} kWh<extra></extra>"))
    for d in inicios:
        fig_hm.add_vline(x=d - pd.Timedelta(hours=12), line_width=1, line_dash="dot", line_color="white", opacity=0.6)
    if tiene_ventana:
        for a, b in segmentos_ventana(fp[f"hora_inicio_{S}"], HORAS_VENTANA):
            for yv in (a - 0.5, b + 0.5):
                fig_hm.add_hline(y=yv, line_width=1.5, line_dash="dash", line_color="#F1C40F")
    fig_hm.update_layout(plot_bgcolor="white", height=450, margin=dict(t=20, b=30, l=40, r=20), separators=",.",
                         xaxis=dict(title="", tickmode="array", tickvals=inicios,
                                    ticktext=[d.strftime("%y%m") for d in inicios], showgrid=False),
                         yaxis=dict(title="Hora del día", dtick=2, showgrid=False, range=[-0.5, 23.5]))
    st.plotly_chart(fig_hm, **ANCHO)
    st.caption(f"{num(len(da), 0)} horas con dato en {da['fecha'].nunique()} días. "
               "Columnas en blanco: días sin medida. Líneas amarillas: límites de la ventana de mínimo costo.")
else:
    st.info("No se encontraron medidas horarias de esta clave en la carpeta MedidasValorizadas.")