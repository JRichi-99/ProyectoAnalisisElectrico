#!/usr/bin/env python3
"""
Pipeline RETC -> base de establecimientos con demanda de calor (proyecto CupraTherm)
====================================================================================

Toma la hoja «Data» del RETC publicada por el MMA (ckan_fp_<año>_da.xlsx), con
una fila por fuente emisora y contaminante, y produce la base de trabajo
filtrada con una fila por establecimiento, con la misma estructura que
Resumen_Establecimientos.csv (base 2024).

Pasos
-----
1. Lectura de la hoja Data.
2. Exclusión por fuente (no por establecimiento):
   - generación eléctrica: grupos electrógenos, motores y turbinas de
     generación, calderas de generación eléctrica; antorchas e incineradores;
   - fuentes cuyo combustible primario es biomasa (leña, biomasa, aserrín,
     viruta, biogás, licor negro, carbón de leña, etc.).
3. Consolidación por establecimiento (id_vu):
   - cada contaminante = suma de emision_combustible_primario +
     emision_combustible_secundario de las fuentes retenidas (t/año);
     no incluye emision_procesos ni usa emision_retc;
   - COMBUSTIBLE_PRIMARIO = combustible único o «Varios»;
   - CALNUM = número de fuentes tipo caldera retenidas (con CO2).
4. Demanda de calor (Ec. 1 del manuscrito), fuente por fuente y por
   combustible (primario y secundario):  Q = sum eta_f * CO2 / EF_f,
   con factores IPCC 2006 (base PCI) y eficiencias de la Tabla 2.
5. Selección por actividad económica (CIIU6): se conservan las 118
   actividades de la base de trabajo 2024 (lista CIIU6_INCLUIDAS). Excluye
   comercio, servicios, administración pública/municipalidades, generación,
   refinerías, celulosa, fundiciones y otros clientes sin calor de proceso.
   Actividades nuevas (no presentes en 2024) se excluyen y se listan.
6. Exclusión de emisiones anómalas: CO2 (RUEA) > UMBRAL_CO2_T y emisión
   validada por el MMA < 50 % de ese valor.

7. Mezcla de combustibles (agregado): el calor del paso 4 se guarda separado por
   familia de combustible, en columnas CALOR_MWH_<FAMILIA>. Suman
   DEMANDA_CALOR_MWH. No cambia ninguna de las columnas anteriores.

Salidas (en --outdir)
---------------------
- Resumen_Establecimientos_<año>_filtrado_mezcla.csv
                                                base de trabajo final, con la mezcla
- Resumen_Establecimientos_<año>_mezcla.csv     base consolidada sin filtros 5-6
- Revision_exclusiones_<año>.csv                casos a revisar (anómalos,
                                                grandes conservados, CIIU nuevos)
- Resumen_pipeline_<año>.md                     conteos y totales de cada paso
- Mezcla_Varios_<año>.csv                       calor de los «Varios» de la base
                                                filtrada, por región y familia

Uso
---
    python pipeline_retc_establecimientos_mezcla.py ckan_fp_2025_da.xlsx --outdir salida

Opciones: --umbral-co2 (t, por defecto 70000); --reglas-ciiu CSV con columnas
CIIU6 e INCLUIR (reemplaza la lista interna).

Requiere: Python >= 3.9, pandas, numpy, openpyxl.
"""
from __future__ import annotations

import argparse
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd

# ----------------------------------------------------------------------------
# Parámetros
# ----------------------------------------------------------------------------
UMBRAL_CO2_T = 70_000.0          # máximo conservado en la base 2024: 69 593 t
FRACCION_VALIDADA_MIN = 0.5      # emision_retc / RUEA bajo la cual es anómala

POLLUTANTS = [
    "Acrolein", "Arsenic", "Benzene", "Cadmium", "Carbon dioxide",
    "Carbon monoxide", "Formaldehyde", "Lead", "Mercury", "Methane",
    "Nitrogen oxides (NOx)", "Nitrous oxide", "Pentachlorophenol (PCP)",
    "Sulfur dioxide", "Toluene", "Volatile organic compounds (VOC)",
    "Black Carbon", "PCDD-F", "Sulfur oxides (SOx)", "Ammonia",
    "PM, primary", "PM10, primary", "PM2.5, primary",
]

# Factores de emisión por defecto IPCC 2006 (kg CO2/GJ, PCI) -> t CO2/MWh
# y eficiencias de caldera de la Tabla 2 del manuscrito.
REF = {
    "gas natural": (56.1 * 3.6e-3, 0.82),
    "glp": (63.1 * 3.6e-3, 0.82),
    "diesel": (74.1 * 3.6e-3, 0.78),
    "petroleo residual": (77.4 * 3.6e-3, 0.70),
    "carbon bituminoso": (94.6 * 3.6e-3, 0.65),
    "petcoke": (97.5 * 3.6e-3, 0.65),
}
# Equivalencias declaradas en el manuscrito (comentario de la Tabla 2).
FUEL_MAP = {
    "gas natural": "gas natural",
    "gas de caneria": "gas natural",
    "gas licuado de petroleo": "glp",
    "propano": "glp",
    "petroleo n 2 (diesel)": "diesel",
    "mdo (marine diesel oil)": "diesel",
    "petroleo n 6": "petroleo residual",
    "petroleo n 5": "petroleo residual",
    "carbon bituminoso": "carbon bituminoso",
    "carbon bituminoso pulverizado": "carbon bituminoso",
    "coke de petroleo (petcoke)": "petcoke",
}
# Columna de calor de cada familia de combustible
COL_CALOR = {
    "gas natural": "CALOR_MWH_GAS_NATURAL",
    "glp": "CALOR_MWH_GLP",
    "diesel": "CALOR_MWH_DIESEL",
    "petroleo residual": "CALOR_MWH_PETROLEO_COMBUSTIBLE",
    "carbon bituminoso": "CALOR_MWH_CARBON",
    "petcoke": "CALOR_MWH_PETCOKE",
}
# Patrones (texto normalizado sin tildes, minúsculas)
PAT_GENERACION = "electr|generaci|turbina|antorcha|incinerador"
PAT_BIOMASA = ("lena|biomasa|pellet|aserrin|astilla|desecho|biogas|licor|"
               "corteza|residuo|carbon de lena|cascara|viruta")

# Actividades CIIU6 conservadas en la base de trabajo 2024 (118), por rubro.
CIIU6_INCLUIDAS = {
    'Gestores de residuos': [
        'Recuperación y reciclamiento de desperdicios y desechos metálicos',
        'Recuperación y reciclamiento de otros desperdicios y desechos n.c.p.',
        'Recuperación y reciclamiento de vidrio',
        'Tratamiento y eliminación de desechos peligrosos',
    ],
    'Industria de la madera y silvicultura': [
        'Aserrado y acepilladura de madera',
        'Explotación de viveros forestales',
        'Fabricación de hojas de madera para enchapado y tableros a base de madera',
        'Fabricación de partes y piezas de carpintería para edificios y construcciones',
        'Fabricación de recipientes de madera',
        'Otros servicios de apoyo a la silvicultura n.c.p.',
        'Silvicultura y otras actividades forestales (excepto explotación de viveros forestales)',
    ],
    'Industria química, de plástico y caucho': [
        'Fabricación de abonos y compuestos de nitrógeno',
        'Fabricación de cubiertas y cámaras de caucho; recauchutado y renovación de cubiertas de caucho',
        'Fabricación de explosivos y productos pirotécnicos',
        'Fabricación de jabones y detergentes, preparados para limpiar, perfumes y preparados de tocador',
        'Fabricación de otras sustancias químicas básicas n.c.p.',
        'Fabricación de otros productos de caucho',
        'Fabricación de otros productos químicos n.c.p.',
        'Fabricación de pinturas, barnices y productos de revestimiento, tintas de imprenta y masillas',
        'Fabricación de plaguicidas y otros productos químicos de uso agropecuario',
        'Fabricación de productos de plástico',
    ],
    'Minería': [
        'Actividades de apoyo para la explotación de otras minas y canteras prestados por empresas',
        'Explotación de otras minas y canteras n.c.p.',
        'Extracción de minerales para la fabricación de abonos y productos químicos n.c.p.',
        'Extracción de oro y plata',
        'Extracción de otros minerales metalíferos no ferrosos n.c.p. (excepto zinc, plomo y manganeso)',
        'Extracción de piedra, arena y arcilla',
        'Extracción y procesamiento de cobre',
    ],
    'Otras actividades': [
        'Actividades de descontaminación y otros servicios de gestión de desechos',
        'Lavado y limpieza, incluida la limpieza en seco, de productos textiles y de piel',
        'Otras actividades de apoyo al transporte n.c.p.',
        'Suministro de vapor y de aire acondicionado',
    ],
    'Otras industrias manufactureras': [
        'Acabado de productos textiles',
        'Actividades de servicios relacionadas con la impresión',
        'Construcción de buques, embarcaciones menores y estructuras flotantes',
        'Curtido y adobo de cueros; adobo y teñido de pieles',
        'Destilación, rectificación y mezclas de bebidas alcohólicas; excepto pisco',
        'Elaboración de aceites y grasas de origen vegetal y animal (excepto elaboración de mantequilla)',
        'Elaboración de azúcar',
        'Elaboración de bebidas malteadas y de malta',
        'Elaboración de bebidas no alcohólicas',
        'Elaboración de cacao, chocolate y de productos de confitería',
        'Elaboración de cigarros y cigarrillos',
        'Elaboración de comidas y platos preparados envasados, rotulados y con información nutricional',
        'Elaboración de levaduras naturales o artificiales',
        'Elaboración de macarrones, fideos, alcuzcuz y productos farináceos similares',
        'Elaboración de otros productos alimenticios n.c.p.',
        'Elaboración de otros productos de molinería n.c.p.',
        'Elaboración de piensos preparados para animales',
        'Elaboración de pisco (industrias pisqueras)',
        'Elaboración de productos de panadería y pastelería',
        'Elaboración de productos lácteos',
        'Elaboración de té, café, mate e infusiones de hierbas',
        'Elaboración de vinagres, mostazas, mayonesas y condimentos en general',
        'Elaboración de vinos',
        'Elaboración y conservación de carne y productos cárnicos',
        'Elaboración y conservación de crustáceos, moluscos y otros productos acuáticos, en plantas en tierra',
        'Elaboración y conservación de frutas, legumbres y hortalizas',
        'Elaboración y conservación de otros pescados, en plantas en tierra (excepto barcos factoría)',
        'Elaboración y conservación de salmónidos',
        'Elaboración y procesamiento de algas',
        'Explotación de mataderos de aves y de otros tipos de animales n.c.p.',
        'Explotación de mataderos de bovinos, ovinos, equinos, caprinos, porcinos y camélidos ',
        'Fabricación de artículos de cuchillería, herramientas de mano y artículos de ferretería',
        'Fabricación de artículos de hormigón, cemento y yeso',
        'Fabricación de colchones; fabricación de otros muebles n.c.p.',
        'Fabricación de maquinaria para la explotación de minas y canteras y para obras de construcción',
        'Fabricación de materiales de construcción de arcilla',
        'Fabricación de motores, generadores y transformadores eléctricos, aparatos de distribución y control',
        'Fabricación de muebles principalmente de madera',
        'Fabricación de otros productos elaborados de metal n.c.p.',
        'Fabricación de otros productos minerales no metálicos n.c.p.',
        'Fabricación de otros productos textiles n.c.p.',
        'Fabricación de otros tipos de maquinaria de uso especial',
        'Fabricación de partes, piezas y accesorios para vehículos automotores',
        'Fabricación de prendas de vestir de materiales textiles y similares',
        'Fabricación de productos de hornos de coque',
        'Fabricación de productos farmacéuticos, sustancias químicas medicinales y productos botánicos',
        'Fabricación de productos metálicos para uso estructural',
        'Fabricación de productos primarios de metales preciosos y de otros metales no ferrosos n.c.p.',
        'Fabricación de tejidos de punto y ganchillo',
        'Fabricación de vidrio hueco',
        'Fabricación de vidrio plano',
        'Forja, prensado, estampado y laminado de metales; pulvimetalurgia',
        'Impresión de libros',
        'Industrias básicas de hierro y acero',
        'Molienda de trigo: producción de harina, sémola y gránulos',
        'Otras industrias manufactureras n.c.p.',
        'Preparación e hilatura de fibras textiles',
        'Producción de aguas minerales y otras aguas embotelladas',
        'Producción de harina de pescado',
        'Reparación de otro tipo de maquinaria y equipos industriales n.c.p.',
        'Tejedura de productos textiles',
        'Tratamiento y revestimiento de metales; maquinado',
    ],
    'Pesca y acuicultura': [
        'Acuicultura de agua dulce',
        'Cultivo y crianza de peces marinos',
        'Cultivo, reproducción y manejo de algas marinas',
        'Pesca marítima industrial, excepto de barcos factoría',
        'Recolección y extracción de productos marinos',
        'Reproducción y cría de moluscos, crustáceos y gusanos marinos',
        'Servicios relacionados con la acuicultura marina',
        'Servicios relacionados con la pesca marítima',
    ],
    'Producción agropecuaria': [
        'Actividades de apoyo a la agricultura',
        'Actividades de apoyo a la ganadería',
        'Actividades poscosecha',
        'Cría de aves de corral para la producción de carne',
        'Cría de aves de corral para la producción de huevos',
        'Cría de cerdos',
        'Cría de ganado bovino para la producción lechera',
        'Cultivo de flores',
        'Cultivo de frutas de pepita y de hueso',
        'Cultivo de hortalizas y melones ',
        'Cultivo de otras plantas perennes',
        'Cultivo de plantas vivas incluida la producción en viveros (excepto viveros forestales)',
        'Cultivo de productos agrícolas en combinación con la cría de animales (explotación mixta)',
        'Cultivo de uva destinada a la producción de vino',
        'Cultivo de uva para mesa',
    ],
    'Producción de cemento, cal y yeso': [
        'Fabricación de cemento, cal y yeso',
    ],
}

# Actividades presentes en el RETC 2024 y excluidas de la base de trabajo (135):
# comercio, servicios, administración pública, generación, refinerías, etc.
CIIU6_EXCLUIDAS = {
    'Captación, tratamiento y distribución de agua': [
        'Captación, tratamiento y distribución de agua',
    ],
    'Comercio mayorista': [
        'Venta al por mayor de combustibles sólidos, líquidos y gaseosos y productos conexos',
        'Venta al por mayor de frutas y verduras',
        'Venta al por mayor de maquinaria metalúrgica, para la minería, extracción de petróleo y construcción',
        'Venta al por mayor de maquinaria, equipo y materiales agropecuarios',
        'Venta al por mayor de materiales de construcción, artículos de ferretería, gasfitería y calefacción',
        'Venta al por mayor de materias primas agrícolas',
        'Venta al por mayor de otros tipos de maquinaria y equipo n.c.p.',
        'Venta al por mayor de productos químicos',
        'Venta al por mayor de productos textiles, prendas de vestir y calzado',
        'Venta al por mayor no especializada',
    ],
    'Comercio minorista': [
        'Otras actividades de venta por menor no realizadas en comercios, puestos de venta o mercados n.c.p.',
        'Venta al por menor de alimento y accesorios para mascotas en comercios especializados',
        'Venta al por menor de alimentos en comercios especializados (almacenes pequeños y minimarket)',
        'Venta al por menor de otros productos en puestos de venta y mercados (incluye ferias)',
        'Venta al por menor de productos farmacéuticos y medicinales en comercios especializados',
        'Venta al por menor de recuerdos, artesanías y artículos religiosos en comercios especializados',
        'Venta al por menor en comercios de alimentos, bebidas o tabaco (supermercados e hipermercados)',
        'Venta al por menor en comercios de vestuario y productos para el hogar (grandes tiendas)',
        'Venta al por menor en comercios especializados de productos de panadería y pastelería',
    ],
    'Construcción': [
        'Construcción de carreteras y líneas de ferrocarril',
        'Construcción de edificios para uso residencial',
        'Construcción de otras obras de ingeniería civil',
        'Construcción de proyectos de servicio público',
        'Otras actividades especializadas de construcción',
    ],
    'Gestores de residuos': [
        'Recogida de desechos no peligrosos',
    ],
    'Industria del papel y celulosa': [
        'Fabricación de celulosa y otras pastas de madera',
        'Fabricación de otros artículos de papel y cartón',
        'Fabricación de papel y cartón ondulado y de envases de papel y cartón',
        'Fabricación de papel y cartón para su posterior uso industrial n.c.p.',
    ],
    'Industria química, de plástico y caucho': [
        'Fabricación de plásticos y caucho sintético en formas primarias',
    ],
    'Minería': [
        'Extracción de gas natural',
        'Extracción de minerales de hierro',
    ],
    'Otras actividades': [
        'Actividades artísticas realizadas por bandas de música, compañías de teatro, circenses y similares',
        'Actividades bancarias',
        'Actividades combinadas de apoyo a instalaciones',
        'Actividades combinadas de servicios administrativos de oficina',
        'Actividades de Isapres',
        'Actividades de apoyo a la enseñanza',
        'Actividades de asistencia social sin alojamiento para personas de edad y personas con discapacidad',
        'Actividades de asociaciones empresariales y de empleadores',
        'Actividades de atención de enfermería en instituciones',
        'Actividades de atención en instituciones para personas con discapacidad mental y toxicómanos',
        'Actividades de atención en instituciones para personas de edad y personas con discapacidad física',
        'Actividades de bibliotecas y archivos',
        'Actividades de casinos de juegos',
        'Actividades de centros de salud municipalizados (servicios de salud pública)',
        'Actividades de defensa',
        'Actividades de hospitales y clínicas privadas',
        'Actividades de hospitales y clínicas públicas',
        'Actividades de hoteles',
        'Actividades de la administración pública en general',
        'Actividades de laboratorios clínicos y bancos de sangre',
        'Actividades de los hogares como empleadores de personal doméstico',
        'Actividades de mantenimiento del orden público y de seguridad',
        'Actividades de moteles',
        'Actividades de museos, gestión de lugares y edificios históricos',
        'Actividades de organizaciones religiosas',
        'Actividades de organizaciones y órganos extraterritoriales',
        'Actividades de otras asociaciones n.c.p.',
        'Actividades de otros clubes deportivos n.c.p.',
        'Actividades de paisajismo, servicios de jardinería y servicios conexos',
        'Actividades de residenciales para estudiantes y trabajadores ',
        'Actividades de restaurantes y de servicio móvil de comidas',
        'Actividades de salones de masajes, baños turcos, saunas, servicio de baños públicos',
        'Actividades de servicios vinculadas al transporte terrestre n.c.p.',
        'Actividades inmobiliarias realizadas a cambio de una retribución o por contrata',
        'Actividades no diferenciadas de los hogares como productores de bienes para uso propio',
        'Actividades no diferenciadas de los hogares como productores de servicios para uso propio',
        'Administración de mercados financieros',
        'Alquiler de bienes inmuebles amoblados o con equipos y maquinarias',
        'Cajas de compensación',
        'Centros de atención odontológica privados (establecimientos de atención ambulatoria)',
        'Centros médicos privados (establecimientos de atención ambulatoria)',
        'Compra, venta y alquiler (excepto amoblados) de inmuebles',
        'Consejo de administración de edificios y condominios',
        'Empresas de servicios de ingeniería y actividades conexas de consultoría técnica ',
        'Enseñanza deportiva y recreativa',
        'Enseñanza preescolar privada',
        'Enseñanza preescolar pública',
        'Enseñanza preuniversitaria',
        'Enseñanza primaria, secundaria científico humanista y técnico profesional privada',
        'Enseñanza primaria, secundaria científico humanista y técnico profesional pública',
        'Enseñanza superior en institutos profesionales',
        'Enseñanza superior en universidades privadas',
        'Enseñanza superior en universidades públicas',
        'Fabricación de gas; distribución de combustibles gaseosos por tubería, excepto regasificación de GNL',
        'Fondo Nacional de Salud (FONASA) ',
        'Fondos y sociedades de inversión y entidades financieras similares',
        'Gestión de otras instalaciones deportivas n.c.p.',
        'Investigaciones y desarrollo experimental en el campo de las ciencias naturales y la ingeniería',
        'Otras actividades auxiliares de las actividades de servicios financieros n.c.p.',
        'Otras actividades creativas, artísticas y de entretenimiento n.c.p.',
        'Otras actividades de alojamiento n.c.p.',
        'Otras actividades de alojamiento para turistas n.c.p.',
        'Otras actividades de asistencia social sin alojamiento',
        'Otras actividades de atención en instituciones',
        'Otras actividades de esparcimiento y recreativas n.c.p.',
        'Otras actividades de servicios de apoyo a las empresas n.c.p.',
        'Otras actividades de servicios financieros, excepto las de seguros y fondos de pensiones n.c.p.',
        'Otras actividades de servicios personales n.c.p.',
        'Otras actividades deportivas n.c.p.',
        'Otras actividades profesionales, científicas y técnicas n.c.p.',
        'Otros planes de seguridad social de afiliación obligatoria n.c.p.',
        'Otros servicios de almacenamiento y depósito n.c.p.',
        'Otros servicios de atención de la salud humana prestados por empresas',
        'Otros servicios de telecomunicaciones inalámbricas n.c.p.',
        'Otros tipos de enseñanza n.c.p.',
        'Programación y transmisiones de televisión',
        'Regasificación de Gas Natural Licuado (GNL)',
        'Regulación de las actividades de organismos que prestan servicios sanitarios, educativos, culturales',
        'Relaciones exteriores',
        'Seguros de vida',
        'Servicios imputados de alquiler de viviendas',
        'Servicios personales de educación',
        'Servicios prestados de forma independiente por otros profesionales de la salud',
        'Servicios prestados por concesionarios de carreteras',
        'Suministro de comidas por encargo (Servicios de banquetería)',
        'Suministro industrial de comidas por encargo; concesión de servicios de alimentación ',
        'Transporte de carga por carretera',
        'Transporte de pasajeros en buses interurbanos ',
        'Transporte de pasajeros por vía aérea',
    ],
    'Otras centrales de generación eléctrica': [
        'Generación de energía eléctrica en centrales hidroeléctricas',
    ],
    'Otras industrias manufactureras': [
        'Fabricación de cuerdas, cordeles, bramantes y redes',
        'Fundición de hierro y acero',
        'Fundición de metales no ferrosos',
        'Reparación de otros tipos de equipo',
    ],
    'Plantas de tratamiento de aguas servidas': [
        'Evacuación y tratamiento de aguas servidas',
    ],
    'Producción agropecuaria': [
        'Cría de otros animales n.c.p.',
        'Cultivo de maíz',
    ],
    'Refinería de petróleo': [
        'Fabricación de productos de la refinación del petróleo',
    ],
    'Termoeléctricas': [
        'Generación de energía eléctrica en centrales termoeléctricas',
    ],
    'Ventas y mantención de vehículos automotores': [
        'Mantenimiento y reparación de vehículos automotores',
        'Venta al por mayor de vehículos automotores',
        'Venta al por menor de vehículos automotores nuevos o usados (incluye compraventa)',
    ],
}


# ----------------------------------------------------------------------------
# Utilidades
# ----------------------------------------------------------------------------
def norm(s: pd.Series) -> pd.Series:
    """Texto sin tildes, en minúsculas y sin espacios extremos."""
    return s.fillna("").map(
        lambda v: unicodedata.normalize("NFKD", str(v))
        .encode("ascii", "ignore").decode("ascii").lower().strip())


def heat_from_co2(emission: pd.Series, fuel_norm: pd.Series):
    """Calor útil (MWh_th) = eta * CO2 / EF; devuelve calor y máscara de
    combustibles con factor (o sin emisión)."""
    ref = fuel_norm.map(FUEL_MAP)
    ef = ref.map(lambda k: REF[k][0] if isinstance(k, str) else np.nan)
    eta = ref.map(lambda k: REF[k][1] if isinstance(k, str) else np.nan)
    q = eta * emission / ef
    ok = ref.notna() | (emission.fillna(0) == 0)
    return q.fillna(0.0), ok


# ----------------------------------------------------------------------------
# Pasos 1-4: lectura, exclusión por fuente, consolidación y calor
# ----------------------------------------------------------------------------
def consolidate(xlsx: Path) -> tuple[pd.DataFrame, dict]:
    log: dict = {}
    d = pd.read_excel(xlsx, sheet_name="Data")
    years = sorted(d["año"].unique())
    log["filas_data"] = len(d)
    log["establecimientos_data"] = d["id_vu"].nunique()
    log["años"] = years

    d["tf"] = norm(d["tipo_fuente"])
    d["cp"] = norm(d["combustible_primario"])
    d["cs"] = norm(d["combustible_secundario"])
    d["comb"] = (d["emision_combustible_primario"].fillna(0)
                 + d["emision_combustible_secundario"].fillna(0))

    is_gen = d["tf"].str.contains(PAT_GENERACION)
    is_bio = d["cp"].str.contains(PAT_BIOMASA)
    kept = d[~is_gen & ~is_bio]

    co2_all = d[d["contaminante"] == "Carbon dioxide"]
    log["co2_generacion_excluido_t"] = float(co2_all.loc[is_gen.loc[co2_all.index], "comb"].sum())
    log["co2_biomasa_excluido_t"] = float(
        co2_all.loc[~is_gen.loc[co2_all.index] & is_bio.loc[co2_all.index], "comb"].sum())

    attrs = (d.sort_values(["id_vu", "declaracion_id"])
             .drop_duplicates("id_vu").set_index("id_vu"))
    wide = (kept.groupby(["id_vu", "contaminante"])["comb"].sum()
            .unstack().reindex(columns=POLLUTANTS))

    co2 = kept[kept["contaminante"] == "Carbon dioxide"].copy()
    q1, ok1 = heat_from_co2(co2["emision_combustible_primario"], co2["cp"])
    q2, ok2 = heat_from_co2(co2["emision_combustible_secundario"], co2["cs"])
    co2["q"] = q1 + q2
    # Calor por establecimiento y familia: primario y secundario van cada uno a su combustible
    mezcla = pd.concat([
        pd.DataFrame({"id_vu": co2["id_vu"], "familia": co2["cp"].map(FUEL_MAP), "q": q1}),
        pd.DataFrame({"id_vu": co2["id_vu"], "familia": co2["cs"].map(FUEL_MAP), "q": q2}),
    ]).dropna(subset=["familia"])
    mezcla = (mezcla.groupby(["id_vu", "familia"])["q"].sum().unstack()
              .reindex(columns=list(COL_CALOR)).rename(columns=COL_CALOR))
    co2["co2_ok"] = (co2["emision_combustible_primario"].fillna(0) * ok1
                     + co2["emision_combustible_secundario"].fillna(0) * ok2)
    unmapped = pd.concat([
        co2.loc[~ok1, ["id_vu", "combustible_primario"]]
        .rename(columns={"combustible_primario": "f"}),
        co2.loc[~ok2, ["id_vu", "combustible_secundario"]]
        .rename(columns={"combustible_secundario": "f"}),
    ])
    g = co2.groupby("id_vu")
    fuels = g["combustible_primario"].agg(lambda s: sorted(s.dropna().unique()))
    sec = g["combustible_secundario"].agg(lambda s: sorted(s.dropna().unique()))
    excl_gen = co2_all[is_gen.loc[co2_all.index]].groupby("id_vu")["comb"].sum()
    excl_bio = co2_all[~is_gen.loc[co2_all.index] & is_bio.loc[co2_all.index]] \
        .groupby("id_vu")["comb"].sum()

    ids = wide.index[wide["Carbon dioxide"].fillna(0) > 0]
    a = attrs.loc[ids]
    res = pd.DataFrame({
        "CODIGO_VU": ids,
        "RAZON_SOCIAL": a["razon_social"].values,
        "RUT_RAZON_SOCIAL": a["rut_razon_social"].values,
        "NOMBRE_ESTABLECIMIENTO": a["nombre_establecimiento"].values,
        "COMBUSTIBLE_PRIMARIO": [f[0] if len(f) == 1 else "Varios" for f in fuels.reindex(ids)],
        "LATITUD": a["latitud"].values,
        "LONGITUD": a["longitud"].values,
        "REGION": a["region"].values,
        "RUBRO": a["rubro"].values,
        "CIIU6": a["ciiu6"].values,
        "DEMANDA_CALOR_MWH": g["q"].sum().reindex(ids).values,
        "CALNUM": co2[co2["tf"].str.contains("caldera")].groupby("id_vu").size()
        .reindex(ids).fillna(0).astype(int).values,
    })
    published = set(d["contaminante"].unique())
    for p in POLLUTANTS:
        # Publicado pero sin emisión en el establecimiento -> 0;
        # no publicado ese año -> vacío.
        res[p] = wide.loc[ids, p].fillna(0).values if p in published else np.nan

    res["AÑO_RETC"] = ",".join(str(y) for y in years)
    res["PROVINCIA"] = a["provincia"].values
    res["COMUNA"] = a["comuna"].values
    res["CIIU4"] = a["ciiu4"].values
    res["N_FUENTES_RETENIDAS"] = g["source_id"].nunique().reindex(ids).values
    res["COMBUSTIBLES_PRIMARIOS"] = ["; ".join(f) for f in fuels.reindex(ids)]
    res["COMBUSTIBLES_SECUNDARIOS"] = ["; ".join(f) for f in sec.reindex(ids)]
    res["COMBUSTIBLES_SIN_FACTOR"] = (
        unmapped.dropna().groupby("id_vu")["f"]
        .agg(lambda s: "; ".join(sorted(s.unique()))).reindex(ids).fillna("").values)
    res["COBERTURA_CALOR_CO2"] = (g["co2_ok"].sum() / g["comb"].sum()).reindex(ids).values
    res["CO2_EXCLUIDO_GENERACION_T"] = excl_gen.reindex(ids).fillna(0).values
    res["CO2_EXCLUIDO_BIOMASA_T"] = excl_bio.reindex(ids).fillna(0).values
    res["CO2_EMISION_RETC_VALIDADA_T"] = co2.groupby("id_vu")["emision_retc"].sum().reindex(ids).values
    for c in COL_CALOR.values():
        res[c] = mezcla[c].reindex(ids).fillna(0).values
    cols = list(COL_CALOR.values())
    if not np.allclose(res[cols].sum(axis=1), res["DEMANDA_CALOR_MWH"]):
        raise AssertionError("El calor por combustible no suma DEMANDA_CALOR_MWH")

    log["consolidados"] = len(res)
    return res, log


# ----------------------------------------------------------------------------
# Pasos 5-6: selección por actividad y emisiones anómalas
# ----------------------------------------------------------------------------
def select(res: pd.DataFrame, included: set[str], umbral: float, log: dict):
    motive = pd.Series("", index=res.index)
    motive[~res["CIIU6"].isin(included)] = "actividad CIIU6 excluida"
    if KNOWN_2024_CIIU6:
        new = ~res["CIIU6"].isin(KNOWN_2024_CIIU6)
        motive[new] = "actividad CIIU6 nueva (revisar)"
    big = res["Carbon dioxide"] > umbral
    valid = res["CO2_EMISION_RETC_VALIDADA_T"].fillna(0)
    anom = big & (valid < FRACCION_VALIDADA_MIN * res["Carbon dioxide"])
    motive[(motive == "") & anom] = f"CO2 > {umbral:.0f} t y validada < 50% (emision anomala)"
    keep_big = (motive == "") & big

    sel = res[motive == ""].copy()
    review_motive = motive.copy()
    review_motive[keep_big] = f"conservado: CO2 > {umbral:.0f} t con emision validada coherente"
    rev = res[review_motive.str.contains("revisar|anomala|conservado")].copy()
    rev.insert(0, "MOTIVO_EXCLUSION", review_motive[rev.index])
    rev = rev[["MOTIVO_EXCLUSION", "CODIGO_VU", "RAZON_SOCIAL", "NOMBRE_ESTABLECIMIENTO",
               "REGION", "RUBRO", "CIIU6", "COMBUSTIBLE_PRIMARIO", "Carbon dioxide",
               "CO2_EMISION_RETC_VALIDADA_T", "DEMANDA_CALOR_MWH"]] \
        .sort_values("Carbon dioxide", ascending=False)

    log["excluidos_ciiu6"] = int((motive == "actividad CIIU6 excluida").sum())
    log["excluidos_ciiu6_nuevos"] = int(motive.str.contains("nueva").sum())
    log["excluidos_anomalos"] = int(motive.str.contains("anomala").sum())
    log["grandes_conservados"] = int(keep_big.sum())
    log["seleccionados"] = len(sel)
    log["empresas_rut"] = int(sel["RUT_RAZON_SOCIAL"].nunique())
    log["co2_t"] = float(sel["Carbon dioxide"].sum())
    log["calor_mwh"] = float(sel["DEMANDA_CALOR_MWH"].sum())
    log["cobertura_incompleta"] = int((sel["COBERTURA_CALOR_CO2"] < 0.999).sum())
    return sel, rev


# Actividades presentes en el RETC 2024 (incluidas + excluidas): toda actividad
# fuera de este conjunto se marca como nueva y se lista para revisión.
KNOWN_2024_CIIU6: set[str] = set()


# ----------------------------------------------------------------------------
# Paso 7: mezcla de los «Varios»
# ----------------------------------------------------------------------------
def varios_por_region(sel: pd.DataFrame) -> pd.DataFrame:
    """Calor de los establecimientos «Varios» por región y familia (GWh y %)."""
    cols = list(COL_CALOR.values())
    v = sel[sel["COMBUSTIBLE_PRIMARIO"] == "Varios"]
    t = v.groupby("REGION")[cols].sum() / 1000
    t.columns = [c.replace("CALOR_MWH_", "") for c in cols]
    t.loc["TOTAL"] = t.sum()
    gwh = t.sum(axis=1)
    out = pd.DataFrame({"ESTABLECIMIENTOS": v.groupby("REGION").size().reindex(t.index)})
    out.loc["TOTAL", "ESTABLECIMIENTOS"] = len(v)
    out["ESTABLECIMIENTOS"] = out["ESTABLECIMIENTOS"].astype(int)
    out["CALOR_GWH"] = gwh
    out["DOMINA"] = t.idxmax(axis=1).where(gwh > 0, "")
    pct = 100 * t.div(gwh.where(gwh > 0), axis=0)
    return out.join(pct.add_prefix("PCT_")).round(1)


def resumen_mezcla(sel: pd.DataFrame) -> None:
    cols = list(COL_CALOR.values())
    q = sel[cols].sum(axis=1)
    part = sel[cols].max(axis=1) / q.where(q > 0)
    varios = sel["COMBUSTIBLE_PRIMARIO"] == "Varios"
    n, gwh = varios.sum(), q[varios].sum() / 1000
    print(f"\n«Varios»: {n} establecimientos, {gwh:,.1f} GWh de calor")
    for txt, m in [("un solo combustible aporta todo el calor", part >= 0.999),
                   ("un combustible aporta más del 90 %", part > 0.9),
                   ("un combustible aporta más del 50 %", part > 0.5)]:
        print(f"  {txt}: {(varios & m).sum()} ({q[varios & m].sum() / 1000:,.1f} GWh)")
    otros = ~varios & (part < 0.999)
    print(f"No «Varios», pero con calor de más de un combustible (por el secundario): {otros.sum()} "
          f"({q[otros].sum() / 1000:,.1f} GWh)")
    sin = sel["COBERTURA_CALOR_CO2"] < 0.999
    print(f"Con combustibles sin factor de emisión, su calor queda subestimado: {sin.sum()} "
          f"(de ellos con calor 0: {(sin & (q == 0)).sum()})")


def write_summary(path: Path, log: dict, umbral: float) -> None:
    lines = [
        f"# Resumen del pipeline RETC ({', '.join(map(str, log['años']))})", "",
        "| Paso | Valor |", "|---|---|",
        f"| Filas hoja Data | {log['filas_data']:,} |",
        f"| Establecimientos en hoja Data | {log['establecimientos_data']:,} |",
        f"| CO2 excluido de generación eléctrica (t) | {log['co2_generacion_excluido_t']:,.0f} |",
        f"| CO2 excluido de biomasa (t) | {log['co2_biomasa_excluido_t']:,.0f} |",
        f"| Establecimientos consolidados (CO2 > 0) | {log['consolidados']:,} |",
        f"| Excluidos por actividad CIIU6 | {log['excluidos_ciiu6']:,} |",
        f"| Excluidos por actividad nueva (revisar) | {log['excluidos_ciiu6_nuevos']:,} |",
        f"| Excluidos por emisión anómala (> {umbral:,.0f} t y validada < 50 %) | {log['excluidos_anomalos']:,} |",
        f"| Grandes emisores conservados | {log['grandes_conservados']:,} |",
        f"| **Establecimientos seleccionados** | **{log['seleccionados']:,}** |",
        f"| Empresas (RUT) | {log['empresas_rut']:,} |",
        f"| CO2 por combustible (t) | {log['co2_t']:,.0f} |",
        f"| Demanda de calor (MWh_th/año) | {log['calor_mwh']:,.0f} |",
        f"| Establecimientos con cobertura de calor < 1 | {log['cobertura_incompleta']:,} |",
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("xlsx", type=Path, help="ckan_fp_<año>_da.xlsx (hoja Data)")
    ap.add_argument("--outdir", type=Path, default=Path("."))
    ap.add_argument("--umbral-co2", type=float, default=UMBRAL_CO2_T)
    ap.add_argument("--reglas-ciiu", type=Path, default=None,
                    help="CSV con columnas CIIU6 e INCLUIR (reemplaza la lista interna)")
    args = ap.parse_args()

    global KNOWN_2024_CIIU6
    included = {c for cs in CIIU6_INCLUIDAS.values() for c in cs}
    KNOWN_2024_CIIU6 = included | {c for cs in CIIU6_EXCLUIDAS.values() for c in cs}
    if args.reglas_ciiu:
        r = pd.read_csv(args.reglas_ciiu)
        included = set(r.loc[r["INCLUIR"].astype(str).str.lower() == "true", "CIIU6"])
        if "n_2024" in r.columns:
            KNOWN_2024_CIIU6 = set(r.loc[r["n_2024"] > 0, "CIIU6"])

    args.outdir.mkdir(parents=True, exist_ok=True)
    res, log = consolidate(args.xlsx)
    year = "-".join(str(y) for y in log["años"])
    res.to_csv(args.outdir / f"Resumen_Establecimientos_{year}_mezcla.csv", index=False, encoding="utf-8")

    sel, rev = select(res, included, args.umbral_co2, log)
    sel.to_csv(args.outdir / f"Resumen_Establecimientos_{year}_filtrado_mezcla.csv", index=False, encoding="utf-8")
    rev.to_csv(args.outdir / f"Revision_exclusiones_{year}.csv", index=False, encoding="utf-8")
    write_summary(args.outdir / f"Resumen_pipeline_{year}.md", log, args.umbral_co2)

    print(f"Consolidados: {log['consolidados']} | seleccionados: {log['seleccionados']} "
          f"| calor: {log['calor_mwh'] / 1e6:.2f} TWh_th | CO2: {log['co2_t'] / 1e6:.2f} Mt")
    resumen_mezcla(sel)
    t = varios_por_region(sel)
    t.to_csv(args.outdir / f"Mezcla_Varios_{year}.csv", encoding="utf-8-sig")
    print("\nCalor de los «Varios» por región y participación de cada combustible:")
    print(t.to_string())


if __name__ == "__main__":
    main()