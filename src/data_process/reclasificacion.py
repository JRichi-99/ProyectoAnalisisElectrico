"""Sector de análisis de cada cliente según la actividad que declara en el RETC.

Regla (la misma para todos los clientes; el sector del registro de ventas no se usa):
1. El sector sale del CIIU4 del establecimiento, con la lista ACTIVIDADES_POR_SECTOR.
2. Si el CIIU4 deja duda (CIIU4_CON_DUDA), se mira el CIIU6.
3. Un cliente es un RUT × región. Si sus establecimientos fueran de sectores distintos, se avisa y se usa el
   del establecimiento con más calor. En 2501-2512 no hay ningún caso.

Para cambiar un sector, mover la actividad de una lista a otra en ACTIVIDADES_POR_SECTOR.
Si aparece una actividad que no está en la lista, el código se detiene y la muestra.
"""
from __future__ import annotations

import pandas as pd

LLAVE = ["RUT_CLIENTE", "REGION_CLIENTE"]   # un cliente = empresa en una región

ACTIVIDADES_POR_SECTOR = {
    "Alimentos, bebidas y pesca": [
        "Actividades de apoyo a la agricultura",
        "Actividades de apoyo a la ganadería",
        "Actividades poscosecha",
        "Acuicultura de agua dulce",
        "Acuicultura marina",
        "Cría de aves de corral",
        "Cría de cerdos",
        "Cría de ganado bovino y búfalos",
        "Cultivo de frutas de pepita y de hueso",
        "Cultivo de hortalizas y melones, raíces y tubérculos",
        "Cultivo de otras plantas perennes",
        "Cultivo de productos agrícolas en combinación con la cría de animales (explotación mixta)",
        "Cultivo de uva",
        "Destilación, rectificación y mezcla de bebidas alcohólicas",
        "Elaboración de aceites y grasas de origen vegetal y animal",
        "Elaboración de azúcar",
        "Elaboración de bebidas malteadas y de malta",
        "Elaboración de bebidas no alcohólicas; producción de aguas minerales y otras aguas embotelladas",
        "Elaboración de cacao, chocolate y de productos de confitería",
        "Elaboración de macarrones, fideos, alcuzcuz y productos farináceos similares",
        "Elaboración de otros productos alimenticios n.c.p.",
        "Elaboración de piensos preparados para animales",
        "Elaboración de productos de molinería",
        "Elaboración de productos de panadería",
        "Elaboración de productos lácteos",
        "Elaboración de vinos",
        "Elaboración y conservación de carne",
        "Elaboración y conservación de frutas, legumbres y hortalizas",
        "Elaboración y conservación de pescado, crustáceos y moluscos",
        "Pesca marítima",
    ],
    "Cemento y materiales de construcción": [
        "Fabricación de artículos de hormigón, cemento y yeso",
        "Fabricación de cemento, cal y yeso",
        "Fabricación de materiales de construcción de arcilla",
        "Fabricación de otros productos minerales no metálicos n.c.p.",
    ],
    "Minero": [
        "Actividades de apoyo para la explotación de otras minas y canteras",
        "Explotación de otras minas y canteras n.c.p.",
        "Extracción de minerales para la fabricación de abonos y productos químicos",
        "Extracción de otros minerales metalíferos no ferrosos, excepto cobre",
        "Extracción y procesamiento de cobre",
    ],
    "Vidrio": [
        "Fabricación de vidrio y productos de vidrio",
    ],
    "Química, plástico y farmacéutica": [
        "Fabricación de cubiertas y cámaras de caucho; recauchutado y renovación de cubiertas de caucho",
        "Fabricación de jabones y detergentes, preparados para limpiar y pulir, perfumes y preparados de tocador",
        "Fabricación de otros productos de caucho",
        "Fabricación de otros productos químicos n.c.p.",
        "Fabricación de pinturas, barnices y productos de revestimiento similares, tintas de imprenta y masillas",
        "Fabricación de plaguicidas y otros productos químicos de uso agropecuario",
        "Fabricación de productos de plástico",
        "Fabricación de productos farmacéuticos, sustancias químicas medicinales y productos botánicos de uso farmacéutico",
        "Fabricación de sustancias químicas básicas",
    ],
    "Metales": [
        "Fabricación de otros productos elaborados de metal n.c.p.",
        "Fabricación de productos metálicos para uso estructural",
        "Fabricación de productos primarios de metales preciosos y otros metales no ferrosos",
        "Forja, prensado, estampado y laminado de metales; pulvimetalurgia",
        "Fundición de hierro y acero",
        "Fundición de metales no ferrosos",
        "Industrias básicas de hierro y acero",
    ],
    "Otros": [
        "Acabado de productos textiles",
        "Actividades de servicios relacionadas con la impresión",
        "Aserrado y acepilladura de madera",
        "Curtido y adobo de cueros; adobo y teñido de pieles",
        "Elaboración de productos de tabaco",
        "Fabricación de hojas de madera para enchapado y tableros a base de madera",
        "Fabricación de motores, generadores y transformadores eléctricos y aparatos de distribución y control de la energía eléctrica",
        "Fabricación de muebles",
        "Fabricación de partes, piezas y accesorios para vehículos automotores",
        "Fabricación de prendas de vestir, excepto prendas de piel",
        "Fabricación de recipientes de madera",
        "Fabricación de tejidos de punto y ganchillo",
        "Impresión",
        "Lavado y limpieza, incluida la limpieza en seco, de productos textiles y de piel",
        "Otras actividades de apoyo al transporte",
        "Otras industrias manufactureras n.c.p.",
        "Preparación e hilatura de fibras textiles",
        "Reparación de maquinaria",
        "Suministro de vapor y de aire acondicionado",
        "Tejedura de productos textiles",
    ],
}

# CIIU4 que no basta para saber el sector: se decide con el CIIU6 (lo que no esté en la lista va a "Otros")
CIIU4_CON_DUDA = {
    "Recuperación de materiales": {
        "Recuperación y reciclamiento de vidrio": "Vidrio",
    },
}

SECTORES = list(ACTIVIDADES_POR_SECTOR)
_SECTOR_DE = {a: s for s, actividades in ACTIVIDADES_POR_SECTOR.items() for a in actividades}
assert len(_SECTOR_DE) == sum(map(len, ACTIVIDADES_POR_SECTOR.values())), "hay una actividad repetida en dos sectores"


def normalizar_rut(serie: pd.Series) -> pd.Series:
    """RUT como 'cuerpo-DV', sin puntos ni ceros a la izquierda. La misma función de CrossCalorVentas."""
    s = serie.astype("string").str.upper().str.replace(r"[^0-9K]", "", regex=True)
    rut = s.str[:-1].str.lstrip("0") + "-" + s.str[-1]
    return rut.where(rut.str.match(r"^\d{7,8}-[\dK]$", na=False)).astype(object)


def sector_actividad(ciiu4: str, ciiu6: str) -> str | None:
    """Sector de un establecimiento. None si la actividad no está en la lista."""
    if ciiu4 in CIIU4_CON_DUDA:
        return CIIU4_CON_DUDA[ciiu4].get(ciiu6, "Otros")
    return _SECTOR_DE.get(ciiu4)


def _limpiar(serie: pd.Series) -> pd.Series:
    return serie.astype("string").str.split().str.join(" ").fillna("(vacío)").astype(object)


def leer_establecimientos(ruta) -> pd.DataFrame:
    """Base de calor con los filtros de CrossCalorVentas: sin calor 0 y sin RUT inválido."""
    e = pd.read_csv(ruta, sep=None, engine="python", encoding="utf-8-sig")
    e = e[e["DEMANDA_CALOR_MWH"] > 0].copy()
    e["RUT_CLIENTE"] = normalizar_rut(e["RUT_RAZON_SOCIAL"])
    e["REGION_CLIENTE"] = e["REGION"]
    e["CIIU4"], e["CIIU6"] = _limpiar(e["CIIU4"]), _limpiar(e["CIIU6"])
    return e.loc[e["RUT_CLIENTE"].notna(),
                 LLAVE + ["CODIGO_VU", "NOMBRE_ESTABLECIMIENTO", "CIIU4", "CIIU6", "DEMANDA_CALOR_MWH"]]


def sector_por_cliente(establecimientos: pd.DataFrame, clientes: pd.DataFrame) -> pd.DataFrame:
    """Una fila por RUT × región de `clientes`: sector_analisis, CIIU4, CIIU6, establecimientos y calor_base_MWh.

    CIIU4 y CIIU6 traen las actividades distintas del cliente, separadas por '::', de más a menos calor.
    """
    clientes = clientes[LLAVE].drop_duplicates()
    e = clientes.merge(establecimientos, on=LLAVE, how="left", validate="one_to_many")
    sin_base = e[e["CODIGO_VU"].isna()]
    if len(sin_base):
        raise ValueError(f"Clientes sin establecimiento en la base de calor:\n{sin_base[LLAVE].to_string(index=False)}")

    e["sector_analisis"] = [sector_actividad(a, b) for a, b in zip(e["CIIU4"], e["CIIU6"])]
    nuevas = e.loc[e["sector_analisis"].isna(), "CIIU4"].unique()
    if len(nuevas):
        raise ValueError("Actividades CIIU4 sin sector. Agregarlas a ACTIVIDADES_POR_SECTOR en reclasificacion.py:\n- "
                         + "\n- ".join(map(str, nuevas)))

    e = e.sort_values(LLAVE + ["DEMANDA_CALOR_MWH"], ascending=[True, True, False], kind="stable")
    mezcla = e[e.groupby(LLAVE)["sector_analisis"].transform("nunique") > 1]
    if len(mezcla):
        print(f"AVISO: {mezcla[LLAVE].drop_duplicates().shape[0]} clientes tienen establecimientos de distinto sector. "
              "Se usa el del establecimiento con más calor:")
        print(mezcla[LLAVE + ["NOMBRE_ESTABLECIMIENTO", "sector_analisis", "DEMANDA_CALOR_MWH"]].to_string(index=False))
    else:
        print("OK: ningún cliente tiene establecimientos de distinto sector")

    def unir(x):
        return "::".join(dict.fromkeys(x))

    return e.groupby(LLAVE, sort=False).agg(
        sector_analisis=("sector_analisis", "first"), CIIU4=("CIIU4", unir), CIIU6=("CIIU6", unir),
        establecimientos=("CODIGO_VU", "nunique"), calor_base_MWh=("DEMANDA_CALOR_MWH", "sum")).reset_index()