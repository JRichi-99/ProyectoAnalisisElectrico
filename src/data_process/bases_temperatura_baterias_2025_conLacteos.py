#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
CupraTherm — temperaturas de proceso y baterías térmicas potenciales (base RETC 2025)
===================================================================================

Script autocontenido (solo requiere pandas y numpy). Recibe la base de
establecimientos 2025 filtrada (Resumen_Establecimientos_2025_filtrado.csv) y
entrega:

1. <base>_temperaturas.csv
   La misma base, sin modificar sus columnas, con columnas nuevas AL FINAL:
   sector industrial, macrozona, cliente (RUT x región), perfil y temperaturas de
   proceso, fracciones ACUMULADAS (FRAC_ACUM_HASTA_xC: calor a x °C o menos) y
   fracciones POR TRAMO (FRAC_TRAMO_a_bC: calor entre a y b °C).
2. <base>_clientes_baterias.csv
   Una fila por cliente (RUT x región) con sus temperaturas y las baterías
   potenciales para dos escenarios de temperatura de proceso: intermedia y máxima.
3. <base>_resumen_baterias.csv
   Agregado por macrozona y sector industrial.
4. <base>_registro.txt
   Parámetros usados, validaciones y avisos.

Fuentes integradas en este archivo
----------------------------------
* SECTOR INDUSTRIAL: regla de J. Alvarado (ProyectoAnalisisElectrico,
  src/data_process/reclasificacion.py, ACTIVIDADES_POR_SECTOR). Se decide por la
  actividad CIIU4 (clase de 4 dígitos de la nomenclatura CIIU4.CL 2012 del SII que
  trae el RETC); si el CIIU4 deja duda se usa el CIIU6. Las actividades CIIU4 de
  la base 2025 que no están en esa lista se asignan con SECTOR_PROPUESTO y quedan
  marcadas "propuesta (por confirmar)".
* TEMPERATURA DE PROCESO: base de distribuciones de A. Riebel Brummer
  (Temperatures_DataBase.py, 2026-04-02): fracción de la demanda de calor por
  intervalo de temperatura, por actividad CIIU6, con herencia de categorías
  genéricas. Fuentes etiquetadas: AppSol, Rehfeldt_2016, Pardo_2013,
  Naegler_2015, Pehnt_2010, Kumar_2019, EPA, Own. La distribución de cada
  actividad se construye como en el script original (Temps_Distribution_Database.py
  + PDF_Function.py): promedio simple de fuentes normalizadas, densidad uniforme
  dentro de cada intervalo, intervalos abiertos cerrados en 30 °C y 1500 °C, y,
  si la actividad no tiene datos propios, promedio de sus categorías padre.
* MÓDULO TES: prediseño CupraTherm (Costos.xlsx): 6 estanques axiales de 1,3 m3
  (V = 7,8 m3), fracción de vacío 0,5, escoria 3700 kg/m3 y 952 J/(kg K),
  T_L = 25 °C; T_H variable con tope 800 °C; potencia del calefactor escalada
  para cargar en una ventana fija L (manuscrito, Sec. 2.6, Ecs. capacity/heater).

Método de baterías (por cliente y escenario)
--------------------------------------------
  T_p      = T_INTERMEDIA_C o T_MAX_C del cliente
  T_H      = min(T_p + dT_ap, T_max_modulo)            temperatura de carga
  T_cub    = T_H - dT_ap                                 mayor temperatura de proceso servida
  Q_cub    = sum_e Q_e * max(F_e(T_cub) - F_e(T_int_min), 0)
             (calor entre la temperatura mínima de integración y T_cub)
  C        = (1 - eps) rho c V (T_H - T_L) / 3.6e9       MWh_th por módulo
  R        = ceil(Q_cub / (N C))                         módulos por balance diario
  P_EH     = C / (eta_ch L)                              MW_e por módulo
  Potencia eléctrica de carga del cliente = R P_EH.
R es la cota por demanda (Ec. sizing del manuscrito, R_j). Los módulos
desplegables requieren además el margen de conexión de cada cliente (D_j =
min(R_j, M_j)), que se calcula con los perfiles eléctricos y no forma parte de
este script.

Temperatura mínima de integración (T_int_min, por defecto 100 °C): el calor de
proceso bajo este umbral no se asigna a la batería (en esa banda compiten bombas
de calor y solar térmica, y almacenar a 800 °C para servir calor a 40 °C carece
de sentido). Se aplica a la fracción de calor y no al límite inferior de la
banda, porque en la mayoría de las actividades ese límite es el valor supuesto
de 30 °C. 100 °C coincide con el límite de los intervalos "<100" de Rehfeldt,
Pardo y Naegler, de modo que el resultado no depende de ese supuesto.

Uso
---
  python bases_temperatura_baterias_2025.py Resumen_Establecimientos_2025_filtrado.csv \
      [--perfiles clustered.parquet|clientes.csv] [--outdir salida] \
      [--dt-ap 20] [--t-max-modulo 800] [--t-int-min 100] [--dias 365] \
      [--eta-ch 0.90] [--ventana 8]

--perfiles (opcional): archivo con columnas RUT_CLIENTE y REGION_CLIENTE de los
clientes libres con perfil de retiro; si se entrega, se añade CON_PERFIL_2025.

Mejoras sobre el método original (--metodo cupratherm, por defecto)
------------------------------------------------------------------
El método de A. Riebel Brummer es la base; v2 corrige cuatro debilidades:
 (1) techos de temperatura por sector (TECHO_PROCESO_C) en lugar de 1500 °C para
     cerrar los intervalos abiertos superiores;
 (2) perfil por establecimiento (PERFIL_POR_ESTABLECIMIENTO) cuando el CIIU6
     agrupa procesos térmicos distintos (fundiciones dentro de "cobre", litio y
     yodo dentro de "otras minas");
 (3) herencia revisada para la extracción de minerales para abonos (nitratos,
     yodo, potasio, litio): perfil de procesamiento de sales de la propia base;
 (4) las fuentes de tipo rango (Kumar 2019, EPA, Ergul 2024, estimaciones propias
     de un solo intervalo) no se promedian con fuentes de reparto por tramos; solo
     acotan sus límites.
 (6) además: nombres con espacios sobrantes corregidos, distribuciones que no
     suman 1 normalizadas con aviso y marca T_SIN_FUENTE_PUBLICADA para las
     estimaciones propias sin referencia.
El peso igual entre fuentes y entre categorías padre (punto 5) se mantiene y se
trata como fuente de incertidumbre. --metodo adrian reproduce el original.

Versión: 2026-12-18 v2 (CT02/CT05, manuscrito CupraTherm).
"""
from __future__ import annotations

import argparse
import math
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

VERSION = "2026-12-18 (v2.1 + lácteos)"

# =============================================================================
# 1. Parámetros del módulo (prediseño CupraTherm)
# =============================================================================
MODULO = dict(
    n_unidades=6, volumen_unidad_m3=1.3, fraccion_vacio=0.5,
    densidad_escoria_kg_m3=3700.0, calor_especifico_J_kgK=952.0, T_L_C=25.0,
)
T_LOW, T_HIGH = 30.0, 1500.0          # límites supuestos de intervalos abiertos (original)
UMBRALES_REPORTE = [100, 200, 400, 550, 800]

# =============================================================================
# 2. Macrozonas (manuscrito, Sec. 2)
# =============================================================================
MACROZONA_DE_REGION = {
    "Arica y Parinacota": "North", "Tarapacá": "North", "Antofagasta": "North", "Atacama": "North",
    "Coquimbo": "Central", "Valparaíso": "Central", "Metropolitana de Santiago": "Central",
    "Libertador Gral. Bernardo O'Higgins": "South-Central", "Maule": "South-Central",
    "Ñuble": "South-Central", "Biobío": "South-Central",
    "Araucanía": "South", "Los Ríos": "South", "Los Lagos": "South",
    "Aysén del Gral. Carlos Ibañez del Campo": "Aysén-Magallanes (outside SEN)",
    "Magallanes y de la Antártica Chilena": "Aysén-Magallanes (outside SEN)",
}
ORDEN_MACROZONAS = ["North", "Central", "South-Central", "South", "Aysén-Magallanes (outside SEN)"]

# =============================================================================
# 3. Sector industrial (J. Alvarado, reclasificacion.py) — por actividad CIIU4
# =============================================================================
ACTIVIDADES_POR_SECTOR = {
    'Alimentos, bebidas y pesca': ['Actividades de apoyo a la agricultura',
     'Actividades de apoyo a la ganadería',
     'Actividades poscosecha',
     'Acuicultura de agua dulce',
     'Acuicultura marina',
     'Cría de aves de corral',
     'Cría de cerdos',
     'Cría de ganado bovino y búfalos',
     'Cultivo de frutas de pepita y de hueso',
     'Cultivo de hortalizas y melones, raíces y tubérculos',
     'Cultivo de otras plantas perennes',
     'Cultivo de productos agrícolas en combinación con la cría de animales (explotación mixta)',
     'Cultivo de uva',
     'Destilación, rectificación y mezcla de bebidas alcohólicas',
     'Elaboración de aceites y grasas de origen vegetal y animal',
     'Elaboración de azúcar',
     'Elaboración de bebidas malteadas y de malta',
     'Elaboración de bebidas no alcohólicas; producción de aguas minerales y otras aguas embotelladas',
     'Elaboración de cacao, chocolate y de productos de confitería',
     'Elaboración de macarrones, fideos, alcuzcuz y productos farináceos similares',
     'Elaboración de otros productos alimenticios n.c.p.',
     'Elaboración de piensos preparados para animales',
     'Elaboración de productos de molinería',
     'Elaboración de productos de panadería',
     'Elaboración de productos lácteos',
     'Elaboración de vinos',
     'Elaboración y conservación de carne',
     'Elaboración y conservación de frutas, legumbres y hortalizas',
     'Elaboración y conservación de pescado, crustáceos y moluscos',
     'Pesca marítima'],
    'Cemento y materiales de construcción': ['Fabricación de artículos de hormigón, cemento y yeso',
     'Fabricación de cemento, cal y yeso',
     'Fabricación de materiales de construcción de arcilla',
     'Fabricación de otros productos minerales no metálicos n.c.p.'],
    'Minero': ['Actividades de apoyo para la explotación de otras minas y canteras',
     'Explotación de otras minas y canteras n.c.p.',
     'Extracción de minerales para la fabricación de abonos y productos químicos',
     'Extracción de otros minerales metalíferos no ferrosos, excepto cobre',
     'Extracción y procesamiento de cobre'],
    'Vidrio': ['Fabricación de vidrio y productos de vidrio'],
    'Química, plástico y farmacéutica': ['Fabricación de cubiertas y cámaras de caucho; recauchutado y renovación de cubiertas de caucho',
     'Fabricación de jabones y detergentes, preparados para limpiar y pulir, perfumes y preparados de '
     'tocador',
     'Fabricación de otros productos de caucho',
     'Fabricación de otros productos químicos n.c.p.',
     'Fabricación de pinturas, barnices y productos de revestimiento similares, tintas de imprenta y '
     'masillas',
     'Fabricación de plaguicidas y otros productos químicos de uso agropecuario',
     'Fabricación de productos de plástico',
     'Fabricación de productos farmacéuticos, sustancias químicas medicinales y productos botánicos de '
     'uso farmacéutico',
     'Fabricación de sustancias químicas básicas'],
    'Metales': ['Fabricación de otros productos elaborados de metal n.c.p.',
     'Fabricación de productos metálicos para uso estructural',
     'Fabricación de productos primarios de metales preciosos y otros metales no ferrosos',
     'Forja, prensado, estampado y laminado de metales; pulvimetalurgia',
     'Industrias básicas de hierro y acero'],
    'Otros': ['Acabado de productos textiles',
     'Actividades de servicios relacionadas con la impresión',
     'Aserrado y acepilladura de madera',
     'Curtido y adobo de cueros; adobo y teñido de pieles',
     'Elaboración de productos de tabaco',
     'Fabricación de hojas de madera para enchapado y tableros a base de madera',
     'Fabricación de motores, generadores y transformadores eléctricos y aparatos de distribución y '
     'control de la energía eléctrica',
     'Fabricación de muebles',
     'Fabricación de partes, piezas y accesorios para vehículos automotores',
     'Fabricación de prendas de vestir, excepto prendas de piel',
     'Fabricación de recipientes de madera',
     'Fabricación de tejidos de punto y ganchillo',
     'Impresión',
     'Lavado y limpieza, incluida la limpieza en seco, de productos textiles y de piel',
     'Otras actividades de apoyo al transporte',
     'Otras industrias manufactureras n.c.p.',
     'Preparación e hilatura de fibras textiles',
     'Reparación de maquinaria',
     'Suministro de vapor y de aire acondicionado',
     'Tejedura de productos textiles'],
}

# CIIU4 que no basta para decidir: se usa el CIIU6 (lo que no esté va a "Otros")
CIIU4_CON_DUDA = {
    "Recuperación de materiales": {"Recuperación y reciclamiento de vidrio": "Vidrio"},
}

# CIIU4 de la base 2025 ausentes de ACTIVIDADES_POR_SECTOR: propuesta por división
# CIIU y por la agrupación de actividades vecinas. POR CONFIRMAR con J. Alvarado.
SECTOR_PROPUESTO = {
    "Fabricación de abonos y compuestos de nitrógeno": "Química, plástico y farmacéutica",
    "Fabricación de productos de hornos de coque": "Otros",
    "Tratamiento y revestimiento de metales; maquinado": "Metales",
    "Extracción de piedra, arena y arcilla": "Minero",
    "Cultivo de otras plantas no perennes": "Alimentos, bebidas y pesca",
    "Propagación de plantas": "Alimentos, bebidas y pesca",
    "Elaboración de comidas y platos preparados": "Alimentos, bebidas y pesca",
    "Silvicultura y otras actividades forestales": "Otros",
    "Fabricación de otros productos textiles n.c.p.": "Otros",
    "Fabricación de partes y piezas de carpintería para edificios y construcciones": "Otros",
    "Fabricación de otros tipos de maquinaria de uso especial": "Otros",
    "Tratamiento y eliminación de desechos peligrosos": "Otros",
    "Actividades de descontaminación y otros servicios de gestión de desechos": "Otros",
}

# CIIU4 asignados y APROBADOS por el autor del manuscrito (no están en la lista
# de J. Alvarado). Fundiciones incluidas en la base y aprobadas el 2026-12-18.
SECTOR_APROBADO_AUTOR = {
    "Fundición de hierro y acero": "Metales",
    "Fundición de metales no ferrosos": "Metales",
}

# =============================================================================
# 3b. Mejoras metodológicas CupraTherm sobre la base de A. Riebel Brummer (v2)
#     Activas con --metodo cupratherm (por defecto). --metodo adrian reproduce
#     exactamente el método original.
# =============================================================================
# (1) Techo de temperatura de proceso, °C: reemplaza el valor genérico de 1500 °C
#     con que el método original cierra los intervalos abiertos superiores
#     (">500", ">400", ">1000", ">250"). Se aplica al sector indicado y, por
#     herencia, a las actividades que derivan de él; una actividad con techo propio
#     lo impone también a las distribuciones de sus categorías padre.
#     Valores de referencia de ingeniería de procesos: CITA PENDIENTE para cada uno.
TECHO_PROCESO_C = {
    "Metales ferrosos": (1600, "fusión y afino de acero"),
    "Metales no ferrosos": (1300, "fusión y conversión de cobre"),
    "Minerales no metálicos": (1450, "clinkerización del cemento"),
    "Químicos": (1100, "reformado/craqueo con vapor; debe superar el tramo '>1000' de Pehnt"),
    "Alimentos, bebidas y tabaco": (600, "hornos de cocción y tostado; debe superar el tramo '>500' de Rehfeldt"),
    "Papel e impresión": (600, "secado y procesos térmicos de papel; debe superar '>500'"),
    "Maquinaria y equipamiento": (1300, "forja y tratamientos térmicos"),
    "Productos metálicos": (1300, "forja y tratamientos térmicos"),
    "Productos plásticos": (400, "extrusión, inyección y aceite térmico"),
    "Pinturas": (400, "cocción de resinas y curado"),
    "Farmacéutica": (400, "síntesis y secado"),
    "Detergentes": (450, "secado por atomización"),
    "Cerámica": (1300, "cocción de cerámica"),
    "Papel": (400, "secado de papel"),
    "Cartón": (400, "secado de cartón"),
    "Fabricación de cemento, cal y yeso": (1450, "clinkerización del cemento"),
    "Fabricación de vidrio hueco": (1550, "fusión de vidrio"),
    "Fabricación de vidrio plano": (1550, "fusión de vidrio"),
    "Fabricación de materiales de construcción de arcilla": (1100, "cocción de ladrillos y tejas"),
}

# (2) Perfil por establecimiento: cuando el CIIU6 agrupa procesos térmicos muy
#     distintos (p. ej., mina e hidrometalurgia frente a fundición), se asigna al
#     establecimiento el perfil que corresponde a su proceso. Clave: CODIGO_VU del RETC.
PERFIL_POR_ESTABLECIMIENTO = {
    3582: ("Fundición de metales no ferrosos", "fundición y refinería a fuego de cobre"),
    4585440: ("Fundición de metales no ferrosos", "fundición de cobre"),
    4803700: ("Cobre integrado con fundición (CT02)", "división integrada: mina, concentradora, fundición y refinería"),
    65154: ("Sales no metálicas (CT02)", "planta de carbonato de litio"),
    65152: ("Sales no metálicas (CT02)", "faena de litio"),
    5458274: ("Sales no metálicas (CT02)", "faena de yodo"),
    50798: ("Sales no metálicas (CT02)", "faena de yodo y nitratos"),
    322291: ("Sales no metálicas (CT02)", "faena de yodo y nitratos"),
    2167: ("Sales no metálicas (CT02)", "derivados de yodo"),
}

# (3) Categorías nuevas y herencias revisadas. La extracción de minerales para
#     abonos y químicos en Chile corresponde a nitratos, yodo, potasio y litio; en
#     el método original hereda además de "Minerales no metálicos" (perfil tipo
#     cemento, hasta 1500 °C) y de "Químicos" (petroquímica). Se reemplaza por el
#     perfil de procesamiento de sales de la propia base (abonos, 70-500 °C).
EXTENSIONES_DB = {
    "Sales no metálicas (CT02)": {"parent_categories": ["Fabricación de abonos y compuestos de nitrógeno"]},
    "Cobre integrado con fundición (CT02)": {
        "parent_categories": ["Extracción y procesamiento de cobre", "Fundición de metales no ferrosos"]},
}
PADRES_REVISADOS = {
    "Extracción de minerales para la fabricación de abonos y productos químicos n.c.p.": ["Sales no metálicas (CT02)"],
}

# (4) Fuentes de tipo "rango" (un único intervalo cerrado con fracción 1, p. ej.
#     Kumar_2019 '60-80': 1) describen temperaturas típicas de proceso, no reparto
#     de la demanda. Si la actividad tiene fuentes de reparto por tramos, los rangos
#     no se promedian con ellas: solo acotan los límites de los intervalos abiertos.
#     Si la actividad solo tiene rangos, se usan como en el original (densidad
#     uniforme). La detección es automática (función es_rango).
#     Excepción: en estas actividades el rango sí se promedia. En lácteos, AppSol deja todo
#     el calor bajo 90 °C y no refleja la evaporación ni el secado de leche (Kumar_2019, 60-180 °C).
RANGO_SE_PROMEDIA = {"Lácteos"}


# =============================================================================
# 4. Distribuciones de temperatura de proceso (A. Riebel Brummer, 2026-04-02)
#    Claves sin espacios sobrantes; contenido sin cambios.
#    Notas del archivo original: 'Aserrado' (Own): "Limitar temperatura a 500°C";
#    'Agricultura y ganadería' y 'Suministro de vapor y de aire acondicionado'
#    (Own): "Revisar"; 'Otras industrias manufactureras n.c.p.' (Own): "Se asigna
#    un rango genérico"; refinación (EPA): epa.gov 5.1_petroleum_refining.pdf;
#    abonos y compuestos de nitrógeno (Own): fertilizerproductionline.org y
#    sensotech.com (producción de urea).
# =============================================================================
PROCESS_TEMPERATURE_DB = {
    'Metales ferrosos': {'parent_categories': [],
     'Rehfeldt_2016': {'<100': 0.015, '100-500': 0.035, '>500': 0.95},
     'Pardo_2013': {'<100': 0.03, '100-400': 0.05, '>400': 0.92},
     'Naegler_2015': {'<100': 0.02, '100-400': 0.05, '>400': 0.93},
     'Pehnt_2010': {'<100': 0.006, '100-500': 0.015, '500-1000': 0.197, '>1000': 0.782}},
    'Metales no ferrosos': {'parent_categories': [],
     'Rehfeldt_2016': {'<100': 0.13, '100-500': 0.32, '>500': 0.55},
     'Pardo_2013': {'<100': 0.03, '100-400': 0.05, '>400': 0.92},
     'Naegler_2015': {'<100': 0.18, '100-400': 0.12, '>400': 0.7}},
    'Minerales no metálicos': {'parent_categories': [],
     'Rehfeldt_2016': {'<100': 0.09, '100-500': 0.22, '>500': 0.69},
     'Pardo_2013': {'<100': 0.06, '100-400': 0.06, '>400': 0.88},
     'Naegler_2015': {'<100': 0.07, '100-400': 0.06, '>400': 0.87},
     'Pehnt_2010': {'<100': 0.016, '100-500': 0.02, '500-1000': 0.314, '>1000': 0.65}},
    'Químicos': {'parent_categories': [],
     'Rehfeldt_2016': {'<100': 0.06, '100-500': 0.2, '>500': 0.74},
     'Pardo_2013': {'<100': 0.22, '100-400': 0.28, '>400': 0.5},
     'Naegler_2015': {'<100': 0.21, '100-400': 0.3, '>400': 0.49},
     'Pehnt_2010': {'<100': 0.15, '100-500': 0.23, '500-1000': 0.49, '>1000': 0.13}},
    'Alimentos y bebidas': {'parent_categories': ['Alimentos, bebidas y tabaco'],
     'Pehnt_2010': {'<100': 0.453, '100-500': 0.547}},
    'Alimentos, bebidas y tabaco': {'parent_categories': [],
     'Rehfeldt_2016': {'<100': 0.65, '100-500': 0.3, '>500': 0.05},
     'Pardo_2013': {'<100': 0.56, '100-400': 0.44},
     'Naegler_2015': {'<100': 0.55, '100-400': 0.45},
     'Pehnt_2010': {'<100': 0.453, '100-500': 0.547}},
    'Alimentos': {'parent_categories': ['Alimentos y bebidas', 'Alimentos, bebidas y tabaco']},
    'Bebidas': {'parent_categories': ['Alimentos y bebidas', 'Alimentos, bebidas y tabaco'],
     'Kumar_2019': {'60-80': 1}},
    'Cobre': {'parent_categories': ['Metales no ferrosos'], 'AppSol': {'<90': 0.99, '90-250': 0.01}},
    'Carne': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 1}, 'Kumar_2019': {'60-100': 1}},
    'Pescado': {'parent_categories': ['Alimentos'], 'AppSol': {'90-250': 1}},
    'Vegetales procesados': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.74, '90-250': 0.26}},
    'Aceite': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.87, '90-250': 0.13}},
    'Lácteos': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 1}, 'Kumar_2019': {'60-180': 1}},
    'Alimento animales': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.4, '90-250': 0.6}},
    'Panadería': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.02, '90-250': 0.98}},
    'Azúcar': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.385, '90-250': 0.61, '>250': 0.005}},
    'Confites': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.05, '90-250': 0.95}},
    'Fideos': {'parent_categories': ['Alimentos'], 'AppSol': {'<90': 0.77, '90-250': 0.33}},
    'Destilados': {'parent_categories': ['Bebidas', 'Alimentos'], 'AppSol': {'<90': 0.04, '90-250': 0.96}},
    'Vino': {'parent_categories': ['Bebidas', 'Alimentos'], 'AppSol': {'<90': 1}},
    'Cerveza': {'parent_categories': ['Bebidas', 'Alimentos'], 'AppSol': {'<90': 0.54, '90-250': 0.46}},
    'Bebidas no alcohólicas': {'parent_categories': ['Bebidas', 'Alimentos'], 'AppSol': {'<90': 1}},
    'Tabaco': {'parent_categories': ['Alimentos, bebidas y tabaco'],
     'AppSol': {'<90': 0.5, '90-250': 0.5},
     'Pehnt_2010': {'<100': 0.453, '100-500': 0.547}},
    'Textiles': {'parent_categories': [],
     'AppSol': {'<90': 0.81, '90-250': 0.19},
     'Kumar_2019': {'60-180': 1},
     'Pehnt_2010': {'<100': 1}},
    'Ropa': {'parent_categories': ['Textiles'],
     'AppSol': {'<90': 0.79, '90-250': 0.21},
     'Pehnt_2010': {'<100': 1}},
    'Curtido': {'parent_categories': ['Cuero'], 'AppSol': {'<90': 1}},
    'Cuero': {'parent_categories': ['Textiles'], 'Pehnt_2010': {'<100': 1}},
    'Aserrado': {'parent_categories': [],
     'AppSol': {'<90': 0.59, '90-250': 0.3, '>250': 0.11},
     'Own': {'<250': 0.89, '250-500': 0.11}},
    'Papel': {'parent_categories': ['Papel e impresión', 'Pulpa y papel'],
     'AppSol': {'<90': 0.33, '90-250': 0.46, '>250': 0.21},
     'Kumar_2019': {'60-150': 1}},
    'Cartón': {'parent_categories': ['Pulpa y papel', 'Papel'],
     'AppSol': {'<90': 0.13, '90-250': 0.77, '>250': 0.1}},
    'Plásticos primarios': {'parent_categories': ['Plástico y caucho', 'Químicos'], 'AppSol': {'<90': 0.81, '90-250': 0.19}},
    'Plaguicidas': {'parent_categories': ['Químicos'], 'AppSol': {'<90': 0.25, '90-250': 0.75}},
    'Pinturas': {'parent_categories': ['Químicos'], 'AppSol': {'<90': 0.08, '90-250': 0.1, '>250': 0.82}},
    'Farmacéutica': {'parent_categories': ['Químicos'], 'AppSol': {'<90': 0.44, '90-250': 0.44, '>250': 0.12}},
    'Detergentes': {'parent_categories': ['Químicos'], 'AppSol': {'<90': 0.16, '90-250': 0.66, '>250': 0.18}},
    'Caucho': {'parent_categories': ['Plástico y caucho', 'Químicos'], 'AppSol': {'<90': 0.13, '90-250': 0.87}},
    'Productos plásticos': {'parent_categories': ['Plásticos primarios', 'Plástico y caucho'],
     'AppSol': {'<90': 0.15, '90-250': 0.18, '>250': 0.67}},
    'Cerámica': {'parent_categories': ['Minerales no metálicos'], 'AppSol': {'90-250': 0.08, '>250': 0.92}},
    'Hormigón': {'parent_categories': [], 'AppSol': {'<90': 0.21, '90-250': 0.79}},
    'Alimentos enlatados': {'parent_categories': ['Alimentos'], 'Kumar_2019': {'60-120': 1}},
    'Jabón': {'parent_categories': ['Detergentes'], 'Kumar_2019': {'200-260': 1}},
    'Harina': {'parent_categories': ['Alimentos'], 'Kumar_2019': {'60-80': 1}},
    'Tablas': {'parent_categories': ['Aserrado'], 'Kumar_2019': {'60-170': 1}},
    'Ladrillos y bloques': {'parent_categories': ['Hormigón'], 'Kumar_2019': {'60-140': 1}},
    'Ladrillos': {'parent_categories': ['Ladrillos y bloques']},
    'Plásticos de refinería': {'parent_categories': ['Plásticos primarios'], 'Kumar_2019': {'50-220': 1}},
    'Cemento': {'parent_categories': ['Minerales no metálicos']},
    'Papel e impresión': {'parent_categories': [],
     'Rehfeldt_2016': {'<100': 0.08, '100-500': 0.88, '>500': 0.04},
     'Pardo_2013': {'<100': 0.28, '100-400': 0.54, '>400': 0.18},
     'Naegler_2015': {'<100': 0.25, '100-400': 0.58, '>400': 0.17}},
    'Maquinaria y equipamiento': {'parent_categories': [],
     'Pehnt_2010': {'<100': 0.4, '100-500': 0.21, '500-1000': 0.1, '>1000': 0.29}},
    'Productos metálicos': {'parent_categories': [],
     'Pehnt_2010': {'<100': 0.38, '100-500': 0.21, '500-1000': 0.12, '>1000': 0.29}},
    'Plástico y caucho': {'parent_categories': [], 'Pehnt_2010': {'<100': 0.216, '100-500': 0.784}},
    'Imprenta': {'parent_categories': ['Papel e impresión'], 'Pehnt_2010': {'<100': 0.071, '100-500': 0.929}},
    'Pulpa de madera': {'parent_categories': ['Pulpa y papel']},
    'Pulpa y papel': {'parent_categories': [], 'Pehnt_2010': {'<100': 0.219, '100-500': 0.781}},
    'Productos de madera': {'parent_categories': ['Tablas']},
    'Cultivos biológicos': {'parent_categories': [], 'Own': {'<60': 1}},
    'Agricultura y ganadería': {'parent_categories': [], 'Own': {'<100': 0.9, '100-180': 0.1}},
    'Elaboración y conservación de frutas, legumbres y hortalizas': {'parent_categories': ['Vegetales procesados']},
    'Elaboración de otros productos alimenticios n.c.p.': {'parent_categories': ['Alimentos']},
    'Fabricación de celulosa y otras pastas de madera': {'parent_categories': ['Pulpa de madera']},
    'Elaboración de bebidas no alcohólicas': {'parent_categories': ['Bebidas no alcohólicas']},
    'Elaboración de aceites y grasas de origen vegetal y animal (excepto elaboración de mantequilla)': {'parent_categories': ['Aceite']},
    'Fabricación de explosivos y productos pirotécnicos': {'parent_categories': ['Químicos', 'Minerales no metálicos']},
    'Suministro de vapor y de aire acondicionado': {'parent_categories': [], 'Own': {'<300': 1}},
    'Fabricación de productos de la refinación del petróleo': {'parent_categories': [], 'EPA': {'350-700': 1}},
    'Fabricación de hojas de madera para enchapado y tableros a base de madera': {'parent_categories': ['Productos de madera']},
    'Fabricación de otros productos químicos n.c.p.': {'parent_categories': ['Químicos']},
    'Aserrado y acepilladura de madera': {'parent_categories': ['Aserrado']},
    'Elaboración de productos lácteos': {'parent_categories': ['Lácteos']},
    'Extracción y procesamiento de cobre': {'parent_categories': ['Cobre']},
    'Fabricación de otros artículos de papel y cartón': {'parent_categories': ['Papel', 'Cartón']},
    'Elaboración de productos de panadería y pastelería': {'parent_categories': ['Panadería']},
    'Recolección y extracción de productos marinos': {'parent_categories': ['Pescado', 'Alimentos']},
    'Fabricación de papel y cartón para su posterior uso industrial n.c.p.': {'parent_categories': ['Papel', 'Cartón']},
    'Producción de harina de pescado': {'parent_categories': ['Pescado']},
    'Fabricación de vidrio hueco': {'parent_categories': ['Minerales no metálicos']},
    'Elaboración de piensos preparados para animales': {'parent_categories': ['Alimento animales']},
    'Elaboración de azúcar': {'parent_categories': ['Azúcar']},
    'Fundición de hierro y acero': {'parent_categories': ['Metales ferrosos']},
    'Fabricación de cemento, cal y yeso': {'parent_categories': ['Minerales no metálicos']},
    'Explotación de otras minas y canteras n.c.p.': {'parent_categories': ['Metales ferrosos', 'Metales no ferrosos', 'Minerales no metálicos']},
    'Extracción de minerales de hierro': {'parent_categories': ['Metales ferrosos']},
    'Actividades de apoyo a la ganadería': {'parent_categories': ['Agricultura y ganadería']},
    'Elaboración de vinos': {'parent_categories': ['Vino']},
    'Fundición de metales no ferrosos': {'parent_categories': ['Metales no ferrosos']},
    'Actividades de apoyo a la agricultura': {'parent_categories': ['Agricultura y ganadería']},
    'Elaboración y conservación de carne y productos cárnicos': {'parent_categories': ['Carne']},
    'Fabricación de abonos y compuestos de nitrógeno': {'parent_categories': [], 'Own': {'70-500': 1}},
    'Elaboración de pisco (industrias pisqueras)': {'parent_categories': ['Destilados']},
    'Fabricación de otros productos minerales no metálicos n.c.p.': {'parent_categories': ['Minerales no metálicos']},
    'Silvicultura y otras actividades forestales (excepto explotación de viveros forestales)': {'parent_categories': ['Agricultura y ganadería']},
    'Fabricación de artículos de hormigón, cemento y yeso': {'parent_categories': ['Hormigón', 'Minerales no metálicos']},
    'Industrias básicas de hierro y acero': {'parent_categories': ['Metales ferrosos']},
    'Elaboración de bebidas malteadas y de malta': {'parent_categories': ['Cerveza']},
    'Explotación de mataderos de aves y de otros tipos de animales n.c.p.': {'parent_categories': ['Carne', 'Agricultura y ganadería']},
    'Otras industrias manufactureras n.c.p.': {'parent_categories': [], 'Own': {'40-400': 1}},
    'Fabricación de papel y cartón ondulado y de envases de papel y cartón': {'parent_categories': ['Papel', 'Cartón']},
    'Elaboración y conservación de otros pescados, en plantas en tierra (excepto barcos factoría)': {'parent_categories': ['Pescado']},
    'Fabricación de productos de plástico': {'parent_categories': ['Productos plásticos']},
    'Tratamiento y revestimiento de metales; maquinado': {'parent_categories': ['Productos metálicos']},
    'Extracción de minerales para la fabricación de abonos y productos químicos n.c.p.': {'parent_categories': ['Minerales no metálicos',
                           'Químicos',
                           'Fabricación de abonos y compuestos de nitrógeno']},
    'Elaboración y conservación de crustáceos, moluscos y otros productos acuáticos, en plantas en tierra': {'parent_categories': ['Pescado']},
    'Cultivo, reproducción y manejo de algas marinas': {'parent_categories': ['Pescado', 'Agricultura y ganadería']},
    'Fabricación de productos farmacéuticos, sustancias químicas medicinales y productos botánicos': {'parent_categories': ['Farmacéutica']},
    'Recuperación y reciclamiento de vidrio': {'parent_categories': ['Minerales no metálicos']},
    'Explotación de mataderos de bovinos, ovinos, equinos, caprinos, porcinos y camélidos': {'parent_categories': ['Agricultura y ganadería', 'Carne']},
    'Fabricación de cubiertas y cámaras de caucho; recauchutado y renovación de cubiertas de caucho': {'parent_categories': ['Caucho']},
    'Elaboración de otros productos de molinería n.c.p.': {'parent_categories': ['Harina', 'Panadería']},
    'Extracción de otros minerales metalíferos no ferrosos n.c.p. (excepto zinc, plomo y manganeso)': {'parent_categories': ['Metales no ferrosos']},
    'Fabricación de vidrio plano': {'parent_categories': ['Minerales no metálicos']},
    'Elaboración y conservación de salmónidos': {'parent_categories': ['Pescado']},
    'Recuperación y reciclamiento de desperdicios y desechos metálicos': {'parent_categories': ['Metales ferrosos', 'Metales no ferrosos']},
    'Fabricación de productos primarios de metales preciosos y de otros metales no ferrosos n.c.p.': {'parent_categories': ['Metales no ferrosos']},
    'Pesca marítima industrial, excepto de barcos factoría': {'parent_categories': ['Pescado']},
    'Fabricación de otros productos elaborados de metal n.c.p.': {'parent_categories': ['Productos metálicos']},
    'Cultivo de frutas de pepita y de hueso': {'parent_categories': ['Agricultura y ganadería', 'Vegetales procesados']},
    'Fabricación de muebles principalmente de madera': {'parent_categories': ['Productos de madera']},
    'Acuicultura de agua dulce': {'parent_categories': ['Pescado', 'Alimento animales']},
    'Cultivo de otras plantas perennes': {'parent_categories': ['Agricultura y ganadería']},
    'Fabricación de recipientes de madera': {'parent_categories': ['Productos de madera']},
    'Fabricación de otros productos de caucho': {'parent_categories': ['Caucho']},
    'Actividades poscosecha': {'parent_categories': ['Vegetales procesados']},
    'Producción de aguas minerales y otras aguas embotelladas': {'parent_categories': ['Bebidas']},
    'Elaboración de cacao, chocolate y de productos de confitería': {'parent_categories': ['Confites']},
    'Fabricación de materiales de construcción de arcilla': {'parent_categories': ['Minerales no metálicos']},
    'Lavado y limpieza, incluida la limpieza en seco, de productos textiles y de piel': {'parent_categories': ['Textiles', 'Cuero', 'Curtido']},
    'Acabado de productos textiles': {'parent_categories': ['Textiles']},
    'Reproducción y cría de moluscos, crustáceos y gusanos marinos': {'parent_categories': ['Alimentos', 'Pescado']},
    'Fabricación de partes y piezas de carpintería para edificios y construcciones': {'parent_categories': ['Productos de madera', 'Productos metálicos']},
    'Forja, prensado, estampado y laminado de metales; pulvimetalurgia': {'parent_categories': ['Productos metálicos']},
    'Elaboración de macarrones, fideos, alcuzcuz y productos farináceos similares': {'parent_categories': ['Fideos']},
    'Fabricación de productos metálicos para uso estructural': {'parent_categories': ['Productos metálicos']},
    'Fabricación de otras sustancias químicas básicas n.c.p.': {'parent_categories': ['Químicos']},
    'Elaboración de levaduras naturales o artificiales': {'parent_categories': ['Cultivos biológicos'], 'Own': {'<200': 1}},
    'Fabricación de jabones y detergentes, preparados para limpiar, perfumes y preparados de tocador': {'parent_categories': ['Detergentes', 'Jabón', 'Químicos']},
    'Curtido y adobo de cueros; adobo y teñido de pieles': {'parent_categories': ['Curtido', 'Cuero']},
    'Extracción de oro y plata': {'parent_categories': ['Metales no ferrosos']},
    'Elaboración de té, café, mate e infusiones de hierbas': {'parent_categories': ['Alimentos y bebidas']},
    'Tejedura de productos textiles': {'parent_categories': ['Textiles']},
    'Fabricación de maquinaria para la explotación de minas y canteras y para obras de construcción': {'parent_categories': ['Maquinaria y equipamiento']},
    'Extracción de madera': {'parent_categories': ['Aserrado', 'Agricultura y ganadería']},
    'Otras actividades especializadas de construcción': {'parent_categories': ['Hormigón', 'Productos metálicos', 'Productos de madera']},
    'Fabricación de prendas de vestir de materiales textiles y similares': {'parent_categories': ['Textiles', 'Curtido']},
    'Elaboración de cigarros y cigarrillos': {'parent_categories': ['Tabaco']},
    'Cría de ganado bovino para la producción lechera': {'parent_categories': ['Agricultura y ganadería']},
    'Cultivo de flores': {'parent_categories': ['Agricultura y ganadería']},
    'Elaboración de comidas y platos preparados envasados, rotulados y con información nutricional': {'parent_categories': ['Alimentos']},
    'Fabricación de otros productos textiles n.c.p.': {'parent_categories': ['Textiles']},
    'Reparación de otro tipo de maquinaria y equipos industriales n.c.p.': {'parent_categories': ['Maquinaria y equipamiento']},
    'Fabricación de plaguicidas y otros productos químicos de uso agropecuario': {'parent_categories': ['Químicos']},
    'Tratamiento y eliminación de desechos peligrosos': {'parent_categories': ['Químicos', 'Plástico y caucho', 'Cultivos biológicos']},
    'Servicios relacionados con la acuicultura marina': {'parent_categories': ['Alimento animales', 'Pescado']},
    'Cría de aves de corral para la producción de huevos': {'parent_categories': ['Agricultura y ganadería']},
    'Elaboración de vinagres, mostazas, mayonesas y condimentos en general': {'parent_categories': ['Alimentos']},
    'Destilación, rectificación y mezclas de bebidas alcohólicas; excepto pisco': {'parent_categories': ['Destilados', 'Bebidas']},
    'Molienda de trigo: producción de harina, sémola y gránulos': {'parent_categories': ['Harina']},
    'Mantenimiento y reparación de vehículos automotores': {'parent_categories': ['Maquinaria y equipamiento', 'Productos plásticos']},
    'Cultivo de hortalizas y melones': {'parent_categories': ['Agricultura y ganadería']},
    'Preparación e hilatura de fibras textiles': {'parent_categories': ['Textiles']},
    'Actividades de servicios relacionadas con la impresión': {'parent_categories': ['Papel e impresión', 'Imprenta']},
    'Cría de cerdos': {'parent_categories': ['Agricultura y ganadería']},
    'Fabricación de partes, piezas y accesorios para vehículos automotores': {'parent_categories': ['Maquinaria y equipamiento', 'Productos plásticos', 'Productos metálicos']},
    'Fabricación de productos de hornos de coque': {'parent_categories': [], 'Ergul_2024': {'1100-1300': 1}},
    'Fabricación de colchones; fabricación de otros muebles n.c.p.': {'parent_categories': ['Textiles',
                           'Productos metálicos',
                           'Productos plásticos',
                           'Productos de madera']},
    'Suministro de comidas por encargo (Servicios de banquetería)': {'parent_categories': ['Alimentos y bebidas']},
    'Cultivo de uva destinada a la producción de vino': {'parent_categories': ['Agricultura y ganadería']},
    'Cultivo y crianza de peces marinos': {'parent_categories': ['Pescado']},
    'Fabricación de artículos de cuchillería, herramientas de mano y artículos de ferretería': {'parent_categories': ['Productos metálicos', 'Maquinaria y equipamiento']},
    'Cultivo de frutos oleaginosos (incluye el cultivo de aceitunas)': {'parent_categories': ['Agricultura y ganadería']},
    'Cultivo de productos agrícolas en combinación con la cría de animales (explotación mixta)': {'parent_categories': ['Agricultura y ganadería']},
    'Cría de aves de corral para la producción de carne': {'parent_categories': ['Agricultura y ganadería']},
    'Fabricación de pinturas, barnices y productos de revestimiento, tintas de imprenta y masillas': {'parent_categories': ['Pinturas', 'Químicos']},
    'Fabricación de otros tipos de maquinaria de uso especial': {'parent_categories': ['Maquinaria y equipamiento']},
    'Fabricación de tejidos de punto y ganchillo': {'parent_categories': ['Textiles']},
    'Construcción de otras obras de ingeniería civil': {'parent_categories': ['Hormigón', 'Maquinaria y equipamiento']},
    'Actividades de descontaminación y otros servicios de gestión de desechos': {'parent_categories': ['Químicos', 'Plástico y caucho', 'Cultivos biológicos']},
    'Actividades de apoyo para la explotación de otras minas y canteras prestados por empresas': {'parent_categories': ['Químicos', 'Minerales no metálicos']},
    'Elaboración y procesamiento de algas': {'parent_categories': ['Vegetales procesados']},
    'Actividades de defensa': {'parent_categories': ['Maquinaria y equipamiento', 'Productos metálicos', 'Productos plásticos']},
    'Cultivo de plantas vivas incluida la producción en viveros (excepto viveros forestales)': {'parent_categories': ['Agricultura y ganadería']},
    'Servicios relacionados con la pesca marítima': {'parent_categories': ['Pescado', 'Maquinaria y equipamiento']},
    'Impresión de libros': {'parent_categories': ['Imprenta']},
    'Cultivos de semillas de flores; cultivo de semillas de plantas forrajeras': {'parent_categories': ['Agricultura y ganadería']},
    'Recuperación y reciclamiento de otros desperdicios y desechos n.c.p.': {'parent_categories': ['Minerales no metálicos',
                           'Metales no ferrosos',
                           'Plástico y caucho',
                           'Papel',
                           'Cartón']},
    'Explotación de viveros forestales': {'parent_categories': ['Agricultura y ganadería']},
    'Cría de ganado bovino para la producción de carne o como ganado reproductor': {'parent_categories': ['Agricultura y ganadería']},
    'Fabricación de motores, generadores y transformadores eléctricos, aparatos de distribución y control': {'parent_categories': ['Maquinaria y equipamiento', 'Productos metálicos', 'Productos plásticos']},
    'Construcción de carreteras y líneas de ferrocarril': {'parent_categories': ['Hormigón']},
    'Suministro industrial de comidas por encargo; concesión de servicios de alimentación': {'parent_categories': ['Alimentos y bebidas']},
    'Construcción de buques, embarcaciones menores y estructuras flotantes': {'parent_categories': ['Productos metálicos', 'Maquinaria y equipamiento']},
    'Fabricación de otros productos de madera, de artículos de corcho, paja y materiales trenzables': {'parent_categories': ['Productos de madera']},
    'Cultivo de uva para mesa': {'parent_categories': ['Agricultura y ganadería']},
    'Otros servicios de apoyo a la silvicultura n.c.p.': {'parent_categories': ['Agricultura y ganadería']},
    'Extracción de piedra, arena y arcilla': {'parent_categories': ['Minerales no metálicos']},
}


# =============================================================================
# 5. Funciones
# =============================================================================
def limpiar(x) -> str:
    return " ".join(str(x).split()) if pd.notna(x) else "(vacío)"


def normalizar_rut(serie: pd.Series) -> pd.Series:
    """RUT 'cuerpo-DV' sin puntos ni ceros a la izquierda (igual que reclasificacion.py)."""
    s = serie.astype("string").str.upper().str.replace(r"[^0-9K]", "", regex=True)
    rut = s.str[:-1].str.lstrip("0") + "-" + s.str[-1]
    return rut.where(rut.str.match(r"^\d{7,8}-[\dK]$", na=False)).astype(object)


_SECTOR_DE = {a: s for s, acts in ACTIVIDADES_POR_SECTOR.items() for a in acts}
assert len(_SECTOR_DE) == sum(map(len, ACTIVIDADES_POR_SECTOR.values())), "actividad repetida en dos sectores"


def sector_actividad(ciiu4: str, ciiu6: str):
    """(sector, origen) de un establecimiento."""
    if ciiu4 in CIIU4_CON_DUDA:
        return CIIU4_CON_DUDA[ciiu4].get(ciiu6, "Otros"), "reclasificacion.py"
    if ciiu4 in _SECTOR_DE:
        return _SECTOR_DE[ciiu4], "reclasificacion.py"
    if ciiu4 in SECTOR_APROBADO_AUTOR:
        return SECTOR_APROBADO_AUTOR[ciiu4], "aprobado por el autor (2026-12-18)"
    if ciiu4 in SECTOR_PROPUESTO:
        return SECTOR_PROPUESTO[ciiu4], "propuesta (por confirmar)"
    return None, "sin sector"


def _parse(k: str):
    k = k.strip()
    if k[0] == "<":
        return None, float(k[1:])
    if k[0] == ">":
        return float(k[1:]), None
    a, b = k.split("-")
    return float(a), float(b)


def _limites(sector, db, techo=T_HIGH):
    """Límites absolutos del sector y sus ancestros; 30 °C / techo (1500 °C en el original) si solo hay intervalos abiertos."""
    ld, lo_, hd, ho = [], [], [], []
    cola, vistos = [sector], set()
    while cola:
        s = cola.pop(0)
        if s in vistos or s not in db:
            continue
        vistos.add(s)
        for k, v in db[s].items():
            if k == "parent_categories":
                cola += v
                continue
            p = [_parse(x) for x in v]
            ol = [b for a, b in p if a is None]
            oh = [a for a, b in p if b is None]
            df = [x for a, b in p for x in (a, b) if x is not None]
            (lo_ if ol else ld).append(min(ol) if ol else min(df))
            (ho if oh else hd).append(max(oh) if oh else max(df))
    lo_sup = not (ld and (not lo_ or min(ld) < min(lo_)))
    hi_sup = not (hd and (not ho or max(hd) > max(ho)))
    return (T_LOW if lo_sup else min(ld)), (techo if hi_sup else max(hd)), lo_sup, hi_sup


def _bins_fuente(rangos, lo, hi, etiqueta, avisos):
    tot = sum(rangos.values())
    if abs(tot - 1) > 0.005:
        avisos.append(f"{etiqueta}: la distribución suma {tot:.3f}; se normaliza")
    out = []
    for k, f in rangos.items():
        a, b = _parse(k)
        a, b = (lo if a is None else a), (hi if b is None else b)
        if b <= a:
            raise ValueError(f"{etiqueta}: intervalo inválido {k}")
        out.append((a, b, f / tot))
    return sorted(out)


def _promediar(lista):
    edges = sorted({x for bins in lista for a, b, _ in bins for x in (a, b)})
    dens = np.zeros(len(edges) - 1)
    for bins in lista:
        for i in range(len(edges) - 1):
            m = 0.5 * (edges[i] + edges[i + 1])
            for a, b, f in bins:
                if a <= m < b:
                    dens[i] += f / (b - a)
    fr = dens * np.diff(edges)
    fr /= fr.sum()
    return [(edges[i], edges[i + 1], fr[i]) for i in range(len(fr)) if fr[i] > 0]


def es_rango(rangos: dict) -> bool:
    """Fuente con un único intervalo cerrado (p. ej. {'60-80': 1})."""
    if len(rangos) != 1:
        return False
    a, b = _parse(next(iter(rangos)))
    return a is not None and b is not None


class Distribuciones:
    """Distribución de la demanda de calor por temperatura de cada sector.

    metodo = "adrian": idéntico a Temps_Distribution_Database.py + PDF_Function.py.
    metodo = "cupratherm": añade techos por sector (1), herencias revisadas (3) y
    exclusión de fuentes de tipo rango cuando hay reparto por tramos (4).
    """

    def __init__(self, db, metodo, avisos):
        self.db, self.metodo, self.avisos, self.memo = db, metodo, avisos, {}
        self.cp = metodo == "cupratherm"

    def techo(self, s):
        if self.cp and s in TECHO_PROCESO_C:
            return float(TECHO_PROCESO_C[s][0])
        vals = [self.techo(p) for p in self.db[s].get("parent_categories", []) if p in self.db]
        vals = [v for v in vals if v is not None]
        return min(vals) if vals else None

    def get(self, s, techo_impuesto=None):
        """(bins, meta) del sector s; bins = [(T_a, T_b, fracción)]."""
        clave = (s, techo_impuesto)
        if clave in self.memo:
            return self.memo[clave]
        d = self.db[s]
        srcs = [k for k in d if k != "parent_categories"]
        if self.cp:
            reparto = [k for k in srcs if not es_rango(d[k])]
            usar = srcs if s in RANGO_SE_PROMEDIA else (reparto or srcs)
        else:
            usar = srcs
        excl = [k for k in srcs if k not in usar]
        if usar:
            t = techo_impuesto or (self.techo(s) if self.cp else None)
            lo, hi, ls, hs = _limites(s, self.db, t or T_HIGH)
            bins_f = []
            for k in usar:
                abiertos = [x for x in d[k] if x.strip()[0] == ">"]
                if hs and abiertos and max(float(x.strip()[1:]) for x in abiertos) >= hi:
                    raise ValueError(f"{s} / {k}: el techo {hi:g} °C no supera el intervalo abierto {abiertos}")
                bins_f.append(_bins_fuente(d[k], lo, hi, f"{s} / {k}", self.avisos))
            bins = _promediar(bins_f)
            tmax = max(y for _, y, _ in bins)
            if hs and tmax == hi:
                origen = f"techo CT02 {hi:g} °C" if t else f"supuesto {T_HIGH:g} °C"
            else:
                origen = "dato"
            meta = dict(fuentes=", ".join(usar), excluidas={f"{s} / {k}" for k in excl},
                        techo=origen, lo_sup=bool(ls and min(x for x, _, _ in bins) == T_LOW),
                        sin_fuente=any(k == "Own" for k in usar))
        else:
            padres = d.get("parent_categories", [])
            if not padres:
                self.memo[clave] = (None, None)
                return self.memo[clave]
            t_hijo = float(TECHO_PROCESO_C[s][0]) if (self.cp and s in TECHO_PROCESO_C) else techo_impuesto
            subs = [self.get(p, t_hijo) for p in padres]
            if any(b is None for b, _ in subs):
                self.memo[clave] = (None, None)
                return self.memo[clave]
            bins = _promediar([b for b, _ in subs])
            tmax = max(y for _, y, _ in bins)
            orig = {m["techo"] for b, m in subs if max(y for _, y, _ in b) == tmax}
            meta = dict(fuentes="hereda: " + " + ".join(padres),
                        excluidas=set().union(*[m["excluidas"] for _, m in subs]),
                        techo=" / ".join(sorted(orig)),
                        lo_sup=any(m["lo_sup"] for _, m in subs) and min(x for x, _, _ in bins) == T_LOW,
                        sin_fuente=any(m["sin_fuente"] for _, m in subs))
        self.memo[clave] = (bins, meta)
        return bins, meta


def F(bins, t: float) -> float:
    """Fracción del calor a temperatura <= t (densidad uniforme por intervalo)."""
    return float(sum(f * min(max((t - a) / (b - a), 0.0), 1.0) for a, b, f in bins))


def capacidad_MWh(T_H: float) -> float:
    m = MODULO
    V = m["n_unidades"] * m["volumen_unidad_m3"]
    return ((1 - m["fraccion_vacio"]) * m["densidad_escoria_kg_m3"] * m["calor_especifico_J_kgK"]
            * V * (T_H - m["T_L_C"]) / 3.6e9)


def leer_pares_con_perfil(ruta: Path) -> set:
    if ruta.suffix.lower() == ".parquet":
        p = pd.read_parquet(ruta, columns=["RUT_CLIENTE", "REGION_CLIENTE"])
    else:
        p = pd.read_csv(ruta, sep=None, engine="python", encoding="utf-8-sig",
                        usecols=["RUT_CLIENTE", "REGION_CLIENTE"])
    p["RUT_CLIENTE"] = normalizar_rut(p["RUT_CLIENTE"])
    p["REGION_CLIENTE"] = p["REGION_CLIENTE"].map(limpiar)
    return set(zip(p["RUT_CLIENTE"], p["REGION_CLIENTE"]))


# =============================================================================
# 6. Programa principal
# =============================================================================
def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("base", type=Path, help="Resumen_Establecimientos_2025_filtrado.csv")
    ap.add_argument("--perfiles", type=Path, default=None)
    ap.add_argument("--outdir", type=Path, default=Path("salida_temperaturas"))
    ap.add_argument("--dt-ap", type=float, default=20.0, help="acercamiento del intercambiador, K (provisorio)")
    ap.add_argument("--t-max-modulo", type=float, default=800.0, help="T_H máxima del módulo, °C")
    ap.add_argument("--t-int-min", type=float, default=100.0, help="temperatura mínima de integración, °C")
    ap.add_argument("--dias", type=int, default=365, help="días de operación por año")
    ap.add_argument("--eta-ch", type=float, default=0.90, help="eficiencia de conversión electricidad-calor")
    ap.add_argument("--ventana", type=float, default=8.0, help="ventana de carga L, h")
    ap.add_argument("--metodo", choices=["cupratherm", "adrian"], default="cupratherm",
                    help="cupratherm: con mejoras (techos, herencias, rangos, perfiles por establecimiento); "
                         "adrian: método original sin cambios")
    a = ap.parse_args()

    avisos: list[str] = []
    db = {limpiar(k): {kk: ([limpiar(p) for p in v] if kk == "parent_categories" else v)
                       for kk, v in d.items()} for k, d in PROCESS_TEMPERATURE_DB.items()}
    if a.metodo == "cupratherm":
        db.update({k: dict(v) for k, v in EXTENSIONES_DB.items()})
        for k, padres in PADRES_REVISADOS.items():
            db[k] = dict(db[k], parent_categories=list(padres))
    D = Distribuciones(db, a.metodo, avisos)
    dist, meta = {}, {}
    for s in db:
        bns, m = D.get(s)
        if bns is not None:
            dist[s], meta[s] = bns, m
    resumen_dist = {s: (min(x for x, _, _ in b), max(y for _, y, _ in b), sum(f * (x + y) / 2 for x, y, f in b))
                    for s, b in dist.items()}

    # ---------------------------------------------------------------- establecimientos
    base = pd.read_csv(a.base, encoding="utf-8-sig")
    requeridas = {"CODIGO_VU", "RAZON_SOCIAL", "RUT_RAZON_SOCIAL", "REGION", "CIIU4", "CIIU6", "DEMANDA_CALOR_MWH"}
    faltan = requeridas - set(base.columns)
    if faltan:
        sys.exit(f"Faltan columnas en la base: {sorted(faltan)}")
    b = base.copy()
    c4, c6 = b["CIIU4"].map(limpiar), b["CIIU6"].map(limpiar)
    reg = b["REGION"].map(limpiar)

    sec = [sector_actividad(x, y) for x, y in zip(c4, c6)]
    b["SECTOR_INDUSTRIAL"] = [s for s, _ in sec]
    b["SECTOR_ORIGEN"] = [o for _, o in sec]
    b["MACROZONA"] = reg.map(MACROZONA_DE_REGION)
    b["RUT_CLIENTE"] = normalizar_rut(b["RUT_RAZON_SOCIAL"])
    b["CLIENTE_ID"] = b["RUT_CLIENTE"].astype(str) + " | " + reg

    clave = [x if x in dist else (y if y in dist else None) for x, y in zip(c6, c4)]
    nivel = ["CIIU6" if k == x else ("CIIU4" if k else "sin dato") for k, x in zip(clave, c6)]
    if a.metodo == "cupratherm":
        for i, cv in enumerate(b["CODIGO_VU"]):
            if int(cv) in PERFIL_POR_ESTABLECIMIENTO:
                clave[i] = PERFIL_POR_ESTABLECIMIENTO[int(cv)][0]
                nivel[i] = "establecimiento: " + PERFIL_POR_ESTABLECIMIENTO[int(cv)][1]
    b["T_NIVEL"] = nivel
    b["T_PERFIL"] = clave
    b["T_FUENTES"] = [meta[k]["fuentes"] if k else None for k in clave]
    b["T_ORIGEN_TECHO"] = [meta[k]["techo"] if k else None for k in clave]
    b["T_FUENTES_RANGO_EXCLUIDAS"] = ["; ".join(sorted(meta[k]["excluidas"])) if k else None for k in clave]
    b["T_SIN_FUENTE_PUBLICADA"] = [meta[k]["sin_fuente"] if k else np.nan for k in clave]
    b["T_MIN_C"] = [resumen_dist[k][0] if k else np.nan for k in clave]
    b["T_MAX_C"] = [resumen_dist[k][1] if k else np.nan for k in clave]
    b["T_INTERMEDIA_C"] = (b["T_MIN_C"] + b["T_MAX_C"]) / 2
    b["T_MEDIA_C"] = [resumen_dist[k][2] if k else np.nan for k in clave]
    b["T_MIN_SUPUESTO"] = [meta[k]["lo_sup"] if k else np.nan for k in clave]
    b["T_MAX_SUPUESTO"] = [meta[k]["techo"] != "dato" if k else np.nan for k in clave]
    # fracciones acumuladas (calor a T o menos) y por tramo
    for t in sorted(set(UMBRALES_REPORTE + [a.t_int_min])):
        b[f"FRAC_ACUM_HASTA_{t:g}C"] = [F(dist[k], t) if k else np.nan for k in clave]
    bordes = [0.0] + sorted(set(UMBRALES_REPORTE + [a.t_int_min])) + [np.inf]
    for t0, t1 in zip(bordes[:-1], bordes[1:]):
        nombre = f"FRAC_TRAMO_{t0:g}_{t1:g}C" if np.isfinite(t1) else f"FRAC_TRAMO_SOBRE_{t0:g}C"
        if t0 == 0:
            nombre = f"FRAC_TRAMO_HASTA_{t1:g}C"
        b[nombre] = [(F(dist[k], t1) if np.isfinite(t1) else 1.0) - F(dist[k], t0) if k else np.nan for k in clave]
    b["FRAC_CALOR_SOBRE_T_INT_MIN"] = 1 - b[f"FRAC_ACUM_HASTA_{a.t_int_min:g}C"]

    pares = leer_pares_con_perfil(a.perfiles) if a.perfiles else None
    if pares is not None:
        b["CON_PERFIL_2025"] = [(r, g) in pares for r, g in zip(b["RUT_CLIENTE"], reg)]

    # avisos de cobertura
    for c in sorted(set(c4[b["SECTOR_ORIGEN"] == "sin sector"])):
        avisos.append(f"CIIU4 sin sector: {c}")
    for c in sorted(set(c4[b["SECTOR_ORIGEN"] == "propuesta (por confirmar)"])):
        avisos.append(f"CIIU4 con sector propuesto: {c} -> {SECTOR_PROPUESTO[c]}")
    for k, v in PERFIL_POR_ESTABLECIMIENTO.items():
        if a.metodo == "cupratherm" and k not in set(b["CODIGO_VU"].astype(int)):
            avisos.append(f"PERFIL_POR_ESTABLECIMIENTO: CODIGO_VU {k} no está en la base")
    for c in sorted(set(c6[b["T_NIVEL"] == "sin dato"])):
        avisos.append(f"CIIU6 sin distribución de temperatura: {c}")
    if b["RUT_CLIENTE"].isna().any():
        avisos.append(f"{int(b['RUT_CLIENTE'].isna().sum())} establecimientos con RUT inválido (sin cliente)")
    if b["MACROZONA"].isna().any():
        avisos.append(f"Regiones sin macrozona: {sorted(set(reg[b['MACROZONA'].isna()]))}")

    # ---------------------------------------------------------------- clientes y baterías
    b["_k"] = clave
    filas = []
    for cid, g in b[b["RUT_CLIENTE"].notna()].groupby("CLIENTE_ID", sort=False):
        g = g.sort_values("DEMANDA_CALOR_MWH", ascending=False)
        Q = float(g["DEMANDA_CALOR_MWH"].sum())
        fila = dict(CLIENTE_ID=cid, RUT_CLIENTE=g["RUT_CLIENTE"].iloc[0], REGION=limpiar(g["REGION"].iloc[0]),
                    MACROZONA=g["MACROZONA"].iloc[0], RAZON_SOCIAL=g["RAZON_SOCIAL"].iloc[0],
                    SECTOR_INDUSTRIAL=g["SECTOR_INDUSTRIAL"].iloc[0],
                    SECTORES_DISTINTOS=g["SECTOR_INDUSTRIAL"].nunique() > 1,
                    CIIU6=" :: ".join(dict.fromkeys(g["CIIU6"].map(limpiar))),
                    N_ESTABLECIMIENTOS=len(g), DEMANDA_CALOR_MWH=Q)
        if pares is not None:
            fila["CON_PERFIL_2025"] = bool(g["CON_PERFIL_2025"].iloc[0])
        gt = g[g["_k"].notna()]
        if gt.empty:
            filas.append(fila)
            continue
        Qt = gt["DEMANDA_CALOR_MWH"].to_numpy()
        tmin, tmax = float(gt["T_MIN_C"].min()), float(gt["T_MAX_C"].max())
        fila.update(T_MIN_C=tmin, T_INTERMEDIA_C=(tmin + tmax) / 2,
                    T_MEDIA_C=float(np.average(gt["T_MEDIA_C"], weights=Qt)) if Qt.sum() > 0 else np.nan,
                    T_MAX_C=tmax,
                    T_MAX_SUPUESTO=bool(gt.loc[gt["T_MAX_C"] == tmax, "T_MAX_SUPUESTO"].any()))
        q_lo = sum(q * F(dist[k], a.t_int_min) for q, k in zip(Qt, gt["_k"]))
        fila["Q_SOBRE_T_INT_MIN_MWH"] = Q - q_lo - (Q - Qt.sum())
        for esc, T_p in (("INT", fila["T_INTERMEDIA_C"]), ("MAX", tmax)):
            T_H = min(T_p + a.dt_ap, a.t_max_modulo)
            T_cub = T_H - a.dt_ap
            if T_cub <= a.t_int_min:
                Qc = 0.0
            else:
                Qc = sum(q * max(F(dist[k], T_cub) - F(dist[k], a.t_int_min), 0.0) for q, k in zip(Qt, gt["_k"]))
            C = capacidad_MWh(T_H)
            R = int(math.ceil(Qc / (a.dias * C) - 1e-9)) if Qc > 0 else 0
            P = C / (a.eta_ch * a.ventana)
            fila.update({
                f"{esc}_T_PROCESO_C": T_p, f"{esc}_T_CARGA_C": T_H, f"{esc}_T_SERVIDA_C": T_cub,
                f"{esc}_TOPE_MODULO": T_p + a.dt_ap > a.t_max_modulo,
                f"{esc}_CALOR_CUBIERTO_MWH": Qc, f"{esc}_FRAC_CALOR_CUBIERTO": Qc / Q if Q > 0 else np.nan,
                f"{esc}_CAPACIDAD_MODULO_MWH": C, f"{esc}_P_CALEFACTOR_MODULO_MW": P,
                f"{esc}_N_BATERIAS": R, f"{esc}_CAPACIDAD_INSTALADA_MWH": R * C,
                f"{esc}_P_CARGA_INSTALADA_MW": R * P, f"{esc}_ELECTRICIDAD_ANUAL_MWH": Qc / a.eta_ch,
            })
        filas.append(fila)
    cli = pd.DataFrame(filas)

    # ---------------------------------------------------------------- resumen
    agg = {"CLIENTES": ("CLIENTE_ID", "size"), "CLIENTES_CON_BATERIA_MAX": ("MAX_N_BATERIAS", lambda x: int((x > 0).sum())),
           "CALOR_GWH": ("DEMANDA_CALOR_MWH", "sum"),
           **({"CLIENTES_CON_PERFIL": ("CON_PERFIL_2025", "sum")} if pares is not None else {}), "CALOR_SOBRE_T_INT_MIN_GWH": ("Q_SOBRE_T_INT_MIN_MWH", "sum")}
    for esc in ("INT", "MAX"):
        agg.update({f"{esc}_CALOR_CUBIERTO_GWH": (f"{esc}_CALOR_CUBIERTO_MWH", "sum"),
                    f"{esc}_N_BATERIAS": (f"{esc}_N_BATERIAS", "sum"),
                    f"{esc}_CAPACIDAD_INSTALADA_MWH": (f"{esc}_CAPACIDAD_INSTALADA_MWH", "sum"),
                    f"{esc}_P_CARGA_INSTALADA_MW": (f"{esc}_P_CARGA_INSTALADA_MW", "sum")})
    res = cli.groupby(["MACROZONA", "SECTOR_INDUSTRIAL"], dropna=False).agg(**agg).reset_index()
    tot = cli.groupby("MACROZONA", dropna=False).agg(**agg).reset_index().assign(SECTOR_INDUSTRIAL="TOTAL")
    res = pd.concat([res, tot], ignore_index=True)
    total = res[res["SECTOR_INDUSTRIAL"] == "TOTAL"].sum(numeric_only=True)
    total["MACROZONA"], total["SECTOR_INDUSTRIAL"] = "TOTAL", "TOTAL"
    res = pd.concat([res, total.to_frame().T], ignore_index=True)
    for c in res.columns:
        if c not in ("MACROZONA", "SECTOR_INDUSTRIAL"):
            res[c] = pd.to_numeric(res[c])
    for c in [c for c in res.columns if c.endswith("_GWH")]:
        res[c] = res[c] / 1e3
    res["_o"] = res["MACROZONA"].map({m: i for i, m in enumerate(ORDEN_MACROZONAS + ["TOTAL"])})
    res["_s"] = (res["SECTOR_INDUSTRIAL"] == "TOTAL").astype(int)
    res = res.sort_values(["_o", "_s", "CALOR_GWH"], ascending=[True, True, False]).drop(columns=["_o", "_s"])

    # ---------------------------------------------------------------- validaciones
    H = float(b["DEMANDA_CALOR_MWH"].sum())
    chk = []
    chk.append(("Calor establecimientos = calor clientes + sin RUT",
                abs(H - cli["DEMANDA_CALOR_MWH"].sum() - b.loc[b["RUT_CLIENTE"].isna(), "DEMANDA_CALOR_MWH"].sum()) < 1e-6 * H))
    fr = b[[c for c in b.columns if c.startswith("FRAC_ACUM_HASTA_")]].dropna()
    chk.append(("Fracciones en [0,1] y crecientes con la temperatura",
                bool(((fr >= -1e-12) & (fr <= 1 + 1e-12)).all().all()
                     and (fr.diff(axis=1).iloc[:, 1:] >= -1e-12).all().all())))
    chk.append(("Distribuciones normalizadas", all(abs(sum(f for _, _, f in v) - 1) < 1e-9 for v in dist.values())))
    for esc in ("INT", "MAX"):
        ok = (cli[f"{esc}_CALOR_CUBIERTO_MWH"].fillna(0) <= cli["DEMANDA_CALOR_MWH"] + 1e-6).all() and \
             (cli[f"{esc}_N_BATERIAS"].fillna(0) * a.dias * cli[f"{esc}_CAPACIDAD_MODULO_MWH"].fillna(0)
              >= cli[f"{esc}_CALOR_CUBIERTO_MWH"].fillna(0) - 1e-6).all()
        chk.append((f"Escenario {esc}: calor cubierto <= demanda y R N C >= calor cubierto", bool(ok)))
    chk.append(("Cobertura MAX >= INT", bool((cli["MAX_CALOR_CUBIERTO_MWH"].fillna(0)
                                            >= cli["INT_CALOR_CUBIERTO_MWH"].fillna(0) - 1e-6).all())))

    # ---------------------------------------------------------------- escritura
    a.outdir.mkdir(parents=True, exist_ok=True)
    stem = a.base.stem
    nuevas = [c for c in b.columns if c not in base.columns and c != "_k"]
    b[list(base.columns) + nuevas].to_csv(a.outdir / f"{stem}_temperaturas.csv", index=False, encoding="utf-8-sig")
    cli.to_csv(a.outdir / f"{stem}_clientes_baterias.csv", index=False, encoding="utf-8-sig")
    res.to_csv(a.outdir / f"{stem}_resumen_baterias.csv", index=False, encoding="utf-8-sig")

    lineas = [f"CupraTherm — temperaturas y baterías potenciales (versión {VERSION})",
              f"Base: {a.base.name} ({len(b)} establecimientos, {H / 1e3:,.1f} GWh_th)",
              f"Clientes (RUT x región): {len(cli)}" + (f"; con perfil: {int(cli['CON_PERFIL_2025'].sum())}"
                                                       if pares is not None else ""),
              "", "Parámetros:",
              f"  método de temperaturas: {a.metodo}",
              f"  dT_ap = {a.dt_ap:g} K; T_max módulo = {a.t_max_modulo:g} °C; T_int_min = {a.t_int_min:g} °C",
              f"  N = {a.dias} d; eta_ch = {a.eta_ch:g}; L = {a.ventana:g} h; módulo: {MODULO}",
              f"  C(T_H) = {capacidad_MWh(26.0) - capacidad_MWh(25.0):.6f} MWh/K x (T_H - {MODULO['T_L_C']:g} °C)",
              "", "Validaciones:"] + [f"  [{'OK' if v else 'FALLA'}] {t}" for t, v in chk] + \
             ["", "Avisos:"] + [f"  - {x}" for x in avisos] + \
             ["", "Resumen por macrozona (TOTAL):",
              res[res["SECTOR_INDUSTRIAL"] == "TOTAL"].round(1).to_string(index=False)]
    (a.outdir / f"{stem}_registro.txt").write_text("\n".join(lineas), encoding="utf-8")
    print("\n".join(lineas))
    if not all(v for _, v in chk):
        sys.exit("Alguna validación falló; revisar el registro.")


if __name__ == "__main__":
    main()
