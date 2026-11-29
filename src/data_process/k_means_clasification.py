"""Cluster electrical load profiles by zone using DTW K-medoids.

Replacement for the previous Euclidean KMeans workflow. It keeps the same input
and output files, but the objective is now the sum of DTW distances to cluster
medoids rather than Euclidean inertia to arithmetic centroids.
"""
from __future__ import annotations

import pandas as pd
from kneed import KneeLocator

from src.data_process.k_medoids_dtw import KMedoidsDTW


def find_optimal_k_dtw(
    X,
    *,
    k_max: int = 10,
    window: int | None = 3,
    normalize: bool = False,
    n_init: int = 3,
    max_iter: int = 20,
    random_state: int = 42,
    return_curve: bool = False,
):
    """Find a candidate K using the elbow method with DTW inertia.

    Con ``return_curve=True`` devuelve ``(k, curva)``: ``curva`` es una lista de
    dicts con K, inercia DTW y si se detectó codo. Sin ese argumento devuelve
    solo K (comportamiento anterior, usado por las otras funciones).
    """
    inertias: list[float] = []
    k_range = range(2, k_max + 1)

    print(f"Buscando codo DTW en rango 2-{k_max}...")
    for k in k_range:
        model = KMedoidsDTW(
            n_clusters=k,
            window=window,
            normalize=normalize,
            n_init=n_init,
            max_iter=max_iter,
            random_state=random_state,
        ).fit(X)
        if model.inertia_ is None:
            raise RuntimeError("KMedoidsDTW no calculó inertia_.")
        inertias.append(model.inertia_)

    kn = KneeLocator(
        list(k_range),
        inertias,
        curve="convex",
        direction="decreasing",
        interp_method="interp1d",
    )

    codo_detectado = kn.knee is not None
    if codo_detectado:
        k_optimo = int(kn.knee)
        print(f"✅ Codo DTW detectado en K={k_optimo}")
    else:
        k_optimo = min(3, k_max)
        print(f"⚠️ No se detectó un codo claro con DTW. Usando K={k_optimo} por defecto.")

    if not return_curve:
        return k_optimo

    curva = [
        {"K": k, "inercia_dtw": inercia, "codo_detectado": codo_detectado}
        for k, inercia in zip(k_range, inertias)
    ]
    return k_optimo, curva


def cluster_por_macrozonaV2(
    df: pd.DataFrame,
    *,
    value_col: str = "medida_mean",
    window: int | None = 3,
    normalize: bool = False,
    k_max_global: int = 10,
    n_init: int = 5,
    max_iter: int = 30,
    random_state: int = 42,
    n_init_busqueda: int | None = None,
    return_inertias: bool = False,
    k_fijo: dict[str, int] | None = None,
):

    """Cluster clients by macrozona using DTW over their hourly profiles.

    n_init_busqueda: inicializaciones en la búsqueda de K. ``None`` mantiene la
        regla anterior (``min(n_init, 3)``); el ajuste final usa ``n_init``.
    return_inertias: si es ``True`` devuelve un tercer DataFrame con la curva de
        inercia por macrozona (macrozona, K, inercia_dtw, codo_detectado,
        k_elegido, es_k_elegido).
    k_fijo: K fijado a mano por macrozona, por ejemplo ``{"Norte": 4}``. La curva de
        inercia se calcula igual; la tabla guarda el K del codo (``k_codo``) y el
        usado (``k_elegido``), y ``k_fijado`` indica si se fijó a mano.

    El DataFrame etiquetado incluye ``dtw_dist_medoide``: distancia DTW de cada
    perfil al medoide de su grupo (repetida en sus 24 horas). Contando un valor
    por perfil, su suma por macrozona es igual a ``dtw_inertia``.

    La función se detiene (ValueError) si algún perfil quedaría fuera o con
    horas rellenadas: macrozona vacía, valores vacíos, perfil en más de una
    macrozona, horas repetidas o faltantes, o macrozona con menos de 3 perfiles.
    """

    # 1. Columnas obligatorias
    required_cols = {"MACROZONA", "clave", "clave_unica", "RUT_CLIENTE", "REGION_CLIENTE", "Hora", "Zona", value_col}
    missing = required_cols.difference(df.columns)
    if missing:
        raise ValueError(f"❌ Error: Faltan columnas obligatorias: {sorted(missing)}")

    df = df.copy()

    # 2. Controles de entrada: detenerse en vez de descartar o rellenar en silencio
    sin_mz = df.loc[df["MACROZONA"].isna(), "clave_unica"].unique()
    if len(sin_mz):
        raise ValueError(
            f"❌ {len(sin_mz)} perfiles sin MACROZONA (quedarían fuera): {sorted(map(str, sin_mz))[:10]}"
        )

    if df[value_col].isna().any():
        n = df.loc[df[value_col].isna(), "clave_unica"].nunique()
        raise ValueError(f"❌ {n} perfiles con valores vacíos en '{value_col}'.")

    mz_por_perfil = df.groupby("clave_unica")["MACROZONA"].nunique()
    if (mz_por_perfil > 1).any():
        raise ValueError(
            f"❌ Perfiles en más de una MACROZONA: {mz_por_perfil[mz_por_perfil > 1].index.tolist()[:10]}"
        )

    if df.duplicated(["clave_unica", "Hora"]).any():
        raise ValueError("❌ Hay horas repetidas para un mismo perfil (el pivot las promediaría).")

    horas = df.groupby("clave_unica")["Hora"].nunique()
    if (horas != 24).any():
        malos = horas[horas != 24]
        raise ValueError(f"❌ {len(malos)} perfiles sin 24 horas: {malos.head(10).to_dict()}")

    k_fijo = k_fijo or {}
    desconocidas = set(k_fijo) - set(df["MACROZONA"].unique())
    if desconocidas:
        raise ValueError(f"❌ k_fijo tiene macrozonas que no están en los datos: {sorted(desconocidas)}")

    lista_centroides = []
    lista_datos_clusterizados = []
    lista_inercias = []
    n_init_k = max(1, min(n_init, 3)) if n_init_busqueda is None else n_init_busqueda

    for mz in df["MACROZONA"].unique():
        df_zona = df[df["MACROZONA"] == mz].copy()

        n_claves = df_zona["clave_unica"].nunique()
        n_filas = len(df_zona)

        print(f"\nMACROZONA: {mz}")
        print(f" └─ Prospectos únicos (Clave+RUT+Región): {n_claves:,}")
        print(f" └─ Total de registros horarios: {n_filas:,}")

        # 3. Matriz perfil × hora (sin rellenar)
        df_wide = (
            df_zona.pivot_table(index="clave_unica", columns="Hora", values=value_col, aggfunc="first")
            .sort_index(axis=1)
        )
        if df_wide.shape[1] != 24 or df_wide.isna().any().any():
            raise ValueError(f"❌ {mz}: la matriz de perfiles no tiene 24 horas completas.")

        if len(df_wide) < 3:
            raise ValueError(
                f"❌ MACROZONA {mz} tiene {len(df_wide)} perfiles; no se puede agrupar y quedaría fuera."
            )

        X = df_wide.to_numpy(dtype=float)
        k_maximo_zona = min(k_max_global, len(df_wide) - 1)

                # 4. Búsqueda de K por codo, guardando la curva de inercia
        k_codo, curva = find_optimal_k_dtw(
            X,
            k_max=k_maximo_zona,
            window=window,
            normalize=normalize,
            n_init=n_init_k,
            max_iter=max_iter,
            random_state=random_state,
            return_curve=True,
        )

        # K fijado a mano (si corresponde)
        k_optimo = k_fijo.get(mz, k_codo)
        if not 2 <= k_optimo <= k_maximo_zona:
            raise ValueError(f"❌ {mz}: K fijado = {k_optimo} fuera del rango 2–{k_maximo_zona}.")
        if mz in k_fijo:
            print(f"📌 {mz}: K fijado a mano en {k_optimo} (el codo daba {k_codo}).")

        for punto in curva:
            lista_inercias.append({
                "MACROZONA": mz,
                **punto,
                "k_codo": k_codo,
                "k_elegido": k_optimo,
                "k_fijado": mz in k_fijo,
                "es_k_elegido": punto["K"] == k_optimo,
            })

        # 5. Ajuste final con el K elegido
        model = KMedoidsDTW(
            n_clusters=k_optimo,
            window=window,
            normalize=normalize,
            n_init=n_init,
            max_iter=max_iter,
            random_state=random_state,
            verbose=False,
        ).fit(X)

        if model.labels_ is None or model.cluster_centers_ is None or model.medoid_indices_ is None:
            raise RuntimeError(f"El modelo DTW no generó labels para {mz}.")

        # 6. Medoides
        df_centroides_wide = pd.DataFrame(model.cluster_centers_, columns=df_wide.columns)
        df_centroides_wide["id_cluster"] = range(k_optimo)
        df_centroides_wide["MACROZONA"] = mz
        df_centroides_wide["clave_medoid"] = df_wide.index[model.medoid_indices_].to_numpy()
        df_centroides_wide["dtw_inertia"] = model.inertia_

        df_resultado_1 = df_centroides_wide.melt(
            id_vars=["MACROZONA", "id_cluster", "clave_medoid", "dtw_inertia"],
            var_name="Hora",
            value_name=value_col,
        )

        # 7. Etiquetar perfiles
        df_zona["id_cluster"] = df_zona["clave_unica"].map(dict(zip(df_wide.index, model.labels_)))
        df_zona["metodo_cluster"] = "kmedoids_dtw"
        df_zona["dtw_window"] = -1 if window is None else window
        df_zona["dtw_normalize"] = normalize

        lista_centroides.append(df_resultado_1)
        lista_datos_clusterizados.append(df_zona)

    if not lista_centroides:
        print("\nError: No se generaron clusters válidos.")
        return (None, None, None) if return_inertias else (None, None)

    df_centroides_final = pd.concat(lista_centroides, ignore_index=True)
    df_clusterizado_final = pd.concat(lista_datos_clusterizados, ignore_index=True)

    print("\nPROCESO COMPLETADO EXITOSAMENTE CON DTW")
    if return_inertias:
        return df_centroides_final, df_clusterizado_final, pd.DataFrame(lista_inercias)
    return df_centroides_final, df_clusterizado_final

def cluster_por_macrozona(
    df: pd.DataFrame,
    *,
    value_col: str = "medida",  
    window: int | None = 3,
    normalize: bool = False,
    k_max_global: int = 10,
    n_init: int = 5,
    max_iter: int = 30,
    random_state: int = 42,
):
    """Cluster clients by macrozona using DTW over their hourly profiles."""
    
    # Asumiendo que la columna se llama "Zona" o "macrozona" para hacer la diferencia
    required_cols = {"MACROZONA", "clave", "Hora", value_col}
    missing = required_cols.difference(df.columns)
    if missing:
        raise ValueError(f"❌ Error: Faltan columnas obligatorias: {sorted(missing)}")

    df = df.copy()
    df["clave_unica"] = df["clave"].astype(str) + "_" + df["Zona"].astype(str)

    lista_centroides = []
    lista_datos_clusterizados = []

    for mz in df["MACROZONA"].dropna().unique():
        df_zona = df[df["MACROZONA"] == mz].copy()
        
        # Ahora contamos claves únicas reales
        n_claves = df_zona["clave_unica"].nunique()
        n_filas = len(df_zona)

        print(f"\nMACROZONA: {mz}")
        print(f" └─ Claves únicas (clientes/barras): {n_claves:,}")
        print(f" └─ Total de registros: {n_filas:,}")

        # PIVOTAR usando clave_unica
        df_wide = (
            df_zona.pivot_table(index="clave_unica", columns="Hora", values=value_col, aggfunc="mean")
            .sort_index(axis=1)
            .fillna(0.0)
        )

        if len(df_wide) < 3:
            print(f"⚠️ MACROZONA {mz} ignorada: insuficientes datos para clusterizar.")
            continue

        X = df_wide.to_numpy(dtype=float)
        k_maximo_zona = min(k_max_global, len(df_wide) - 1)
        
        k_optimo = find_optimal_k_dtw(
            X,
            k_max=k_maximo_zona,
            window=window,
            normalize=normalize,
            n_init=max(1, min(n_init, 3)), 
            max_iter=max_iter,
            random_state=random_state,
        )

        model = KMedoidsDTW(
            n_clusters=k_optimo,
            window=window,
            normalize=normalize,
            n_init=n_init,
            max_iter=max_iter,
            random_state=random_state,
            verbose=False,
        ).fit(X)

        if model.labels_ is None or model.cluster_centers_ is None or model.medoid_indices_ is None:
            raise RuntimeError(f"El modelo DTW no generó labels para {mz}.")

        # Centros
        df_centroides_wide = pd.DataFrame(model.cluster_centers_, columns=df_wide.columns)
        df_centroides_wide["id_cluster"] = range(k_optimo)
        df_centroides_wide["MACROZONA"] = mz 
        df_centroides_wide["clave_medoid"] = df_wide.index[model.medoid_indices_].to_numpy()
        df_centroides_wide["dtw_inertia"] = model.inertia_

        df_resultado_1 = df_centroides_wide.melt(
            id_vars=["MACROZONA", "id_cluster", "clave_medoid", "dtw_inertia"],
            var_name="Hora",
            value_name=value_col,
        )

        # Etiquetar usando clave_unica
        df_zona["id_cluster"] = df_zona["clave_unica"].map(dict(zip(df_wide.index, model.labels_)))
        df_zona["metodo_cluster"] = "kmedoids_dtw"
        df_zona["dtw_window"] = -1 if window is None else window
        df_zona["dtw_normalize"] = normalize

        lista_centroides.append(df_resultado_1)
        lista_datos_clusterizados.append(df_zona)

    if not lista_centroides:
        print("\nError: No se generaron clusters válidos.")
        return None, None

    df_centroides_final = pd.concat(lista_centroides, ignore_index=True)
    df_clusterizado_final = pd.concat(lista_datos_clusterizados, ignore_index=True)

    print("\nPROCESO COMPLETADO EXITOSAMENTE CON DTW")
    return df_centroides_final, df_clusterizado_final



def subcluster_macrozona_cluster(
    df: pd.DataFrame,
    macrozona_target: str,
    cluster_target: int,
    *,
    value_col: str = "medida",
    window: int | None = 3,
    normalize: bool = False,
    k_max_global: int = 8,  
    n_init: int = 5,
    max_iter: int = 30,
    random_state: int = 42,
):
    """
    Realiza una subclusterizacion DTW sobre un cluster especifico de una macrozona.
    Requiere que el DataFrame de entrada ya tenga las columnas 'macrozona' e 'id_cluster'.
    """
    required_cols = {"macrozona", "clave", "Hora", value_col, "id_cluster"}
    missing = required_cols.difference(df.columns)
    if missing:
        raise ValueError(f"Error: Faltan columnas en el DataFrame: {sorted(missing)}")

    # 1. Filtrar los datos objetivo
    mask = (df["macrozona"] == macrozona_target) & (df["id_cluster"] == cluster_target)
    df_sub = df[mask].copy()

    if df_sub.empty:
        print(f"Atencion: No se encontraron datos para la macrozona '{macrozona_target}' y cluster {cluster_target}.")
        return None, None

    # Crear clave unica para evitar colisiones de dimensiones por duplicados de nombre
    df_sub["clave_unica"] = df_sub["clave"].astype(str) + "_" + df_sub["Zona"].astype(str)

    n_claves = df_sub["clave_unica"].nunique()
    n_filas = len(df_sub)

    print(f"\n--- SUBCLUSTERIZANDO ---")
    print(f"Macrozona: {macrozona_target} | Cluster Padre: {cluster_target}")
    print(f" |- Claves unicas a procesar: {n_claves:,}")
    print(f" |- Total de registros: {n_filas:,}")

    if n_claves < 3:
        print("Atencion: Insuficientes clientes para subclusterizar (se requieren al menos 3).")
        return None, None

    # 2. Pivotar formato Wide usando clave_unica
    df_wide = (
        df_sub.pivot_table(index="clave_unica", columns="Hora", values=value_col, aggfunc="mean")
        .sort_index(axis=1)
        .fillna(0.0)
    )

    # 3. Preparar matriz y buscar K optimo
    X = df_wide.to_numpy(dtype=float)
    k_maximo_zona = min(k_max_global, len(df_wide) - 1)

    k_optimo = find_optimal_k_dtw(
        X,
        k_max=k_maximo_zona,
        window=window,
        normalize=normalize,
        n_init=max(1, min(n_init, 3)),
        max_iter=max_iter,
        random_state=random_state,
    )

    # 4. Ajustar modelo final
    model = KMedoidsDTW(
        n_clusters=k_optimo,
        window=window,
        normalize=normalize,
        n_init=n_init,
        max_iter=max_iter,
        random_state=random_state,
        verbose=False,
    ).fit(X)

    if model.labels_ is None or model.cluster_centers_ is None or model.medoid_indices_ is None:
        raise RuntimeError("El modelo DTW no genero resultados para la subclusterizacion.")

    # 5. Resultado 1: Nuevos Centroides (Medoids)
    df_centroides_wide = pd.DataFrame(model.cluster_centers_, columns=df_wide.columns)
    df_centroides_wide["id_subcluster"] = range(k_optimo)
    df_centroides_wide["id_cluster_padre"] = cluster_target
    df_centroides_wide["macrozona"] = macrozona_target
    df_centroides_wide["clave_medoid"] = df_wide.index[model.medoid_indices_].to_numpy()
    df_centroides_wide["dtw_inertia"] = model.inertia_

    # Volver a formato "long"
    df_centroides_final = df_centroides_wide.melt(
        id_vars=["macrozona", "id_cluster_padre", "id_subcluster", "clave_medoid", "dtw_inertia"],
        var_name="Hora",
        value_name=value_col,
    )

    # 6. Resultado 2: Datos mapeados usando la clave_unica
    map_subclusters = dict(zip(df_wide.index, model.labels_))
    df_sub["id_subcluster"] = df_sub["clave_unica"].map(map_subclusters)

    print("\nSUBCLUSTERIZACION COMPLETADA CON EXITO")
    
    return df_centroides_final, df_sub



if __name__ == "__main__":
    cluster_por_macrozona(0, window=3, normalize=False, overwrite=False)
