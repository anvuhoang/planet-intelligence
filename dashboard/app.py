"""Vietnam Biodiversity Lakehouse — Gold Layer Dashboard."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

try:
    import h3 as _h3
except ImportError:
    _h3 = None

st.set_page_config(
    page_title="Planet Intelligence — Vietnam Wildlife",
    page_icon="🌿",
    layout="wide",
)

DEFAULT_DB = os.environ.get("GOLD_DB_PATH", "data/gold.duckdb")


@st.cache_resource
def get_connection(db_path: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(db_path, read_only=True)
    con.execute("SET schema = 'gold'")
    return con


def gold_tables(con: duckdb.DuckDBPyConnection) -> set[str]:
    rows = con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'gold'"
    ).fetchall()
    return {r[0] for r in rows}


def table_columns(con: duckdb.DuckDBPyConnection, table: str) -> set[str]:
    rows = con.execute(
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = 'gold' AND table_name = '{table}'"
    ).fetchall()
    return {r[0] for r in rows}


@st.cache_data
def build_h3_geojson(cells: tuple[str, ...]) -> dict:
    features = []
    for cell in cells:
        ring = [[lng, lat] for lat, lng in _h3.cell_to_boundary(cell)]
        ring.append(ring[0])
        features.append(
            {
                "type": "Feature",
                "id": cell,
                "geometry": {"type": "Polygon", "coordinates": [ring]},
            }
        )
    return {"type": "FeatureCollection", "features": features}


def render_h3_map(con: duckdb.DuckDBPyConnection, tables: set[str]) -> None:
    if "mart_species_by_h3" not in tables:
        st.info("Rebuild `silver_occurrence` and `gold_dbt` to view the H3 hexagonal map.")
        return

    cols = table_columns(con, "mart_species_by_h3")
    has_threatened = "threatened_species_count" in cols
    threat_select = (
        ", threatened_species_count, threatened_observation_count" if has_threatened else ""
    )

    h3_df = con.execute(f"""
        SELECT
            h3_res5,
            primary_province,
            ROUND(avg_latitude, 4) AS lat,
            ROUND(avg_longitude, 4) AS lon,
            observation_count,
            distinct_species_count,
            distinct_family_count
            {threat_select}
        FROM mart_species_by_h3
        WHERE h3_res5 IS NOT NULL
        ORDER BY distinct_species_count DESC
    """).df()

    metric_map = {
        "Distinct Species Richness": "distinct_species_count",
        "Observation Count": "observation_count",
    }
    if has_threatened:
        metric_map["Threatened Species (IUCN CR/EN/VU)"] = "threatened_species_count"

    metric_label = st.radio(
        "Hexagon metric",
        options=list(metric_map.keys()),
        horizontal=True,
    )
    metric_col = metric_map[metric_label]
    plot_df = h3_df[h3_df[metric_col] > 0] if metric_col == "threatened_species_count" else h3_df
    palette = "YlOrRd" if metric_col == "threatened_species_count" else "Viridis"

    if _h3 is not None and not plot_df.empty:
        geojson = build_h3_geojson(tuple(plot_df["h3_res5"].tolist()))
        choropleth_fn = getattr(px, "choropleth_map", None)
        hover_cols = {
            "h3_res5": True,
            "distinct_species_count": True,
            "distinct_family_count": True,
            "observation_count": True,
        }
        if has_threatened:
            hover_cols["threatened_species_count"] = True
        common_kwargs = {
            "geojson": geojson,
            "locations": "h3_res5",
            "featureidkey": "id",
            "color": metric_col,
            "color_continuous_scale": palette,
            "hover_name": "primary_province",
            "hover_data": hover_cols,
            "zoom": 4.8,
            "center": {"lat": 16.0, "lon": 106.5},
            "opacity": 0.75,
            "title": f"H3 Biodiversity Hotspots (Resolution 5, ~253 km²) — {metric_label}",
        }
        if choropleth_fn is not None:
            fig_map = choropleth_fn(plot_df, map_style="open-street-map", **common_kwargs)
        else:
            fig_map = px.choropleth_mapbox(
                plot_df, mapbox_style="open-street-map", **common_kwargs
            )
    else:
        st.caption("Tip: install `h3` (`pip install h3`) to render full hexagonal polygons.")
        scatter_fn = getattr(px, "scatter_map", None)
        if scatter_fn is not None:
            fig_map = scatter_fn(
                plot_df,
                lat="lat",
                lon="lon",
                size=metric_col,
                color=metric_col,
                size_max=22,
                hover_name="primary_province",
                zoom=4.8,
                center={"lat": 16.0, "lon": 106.5},
                map_style="open-street-map",
                title=f"H3 Cell Centroids — {metric_label}",
            )
        else:
            fig_map = px.scatter_mapbox(
                plot_df,
                lat="lat",
                lon="lon",
                size=metric_col,
                color=metric_col,
                size_max=22,
                hover_name="primary_province",
                zoom=4.8,
                center={"lat": 16.0, "lon": 106.5},
                mapbox_style="open-street-map",
                title=f"H3 Cell Centroids — {metric_label}",
            )

    fig_map.update_layout(height=640, margin={"r": 0, "t": 40, "l": 0, "b": 0})
    st.plotly_chart(fig_map, use_container_width=True)

    st.subheader("Top 15 H3 Hotspot Cells")
    st.dataframe(
        plot_df.sort_values(metric_col, ascending=False).head(15),
        use_container_width=True,
        hide_index=True,
    )


def render_threatened_tab(con: duckdb.DuckDBPyConnection, tables: set[str]) -> None:
    if "mart_threatened_species" not in tables:
        st.info("Run `iucn_redlist` and `gold_dbt` DAGs to populate IUCN conservation metrics.")
        return

    by_cat = con.execute("""
        SELECT
            iucn_code,
            iucn_category,
            COUNT(*) AS species_count,
            SUM(observation_count) AS observations
        FROM mart_threatened_species
        GROUP BY 1, 2
        ORDER BY CASE iucn_code WHEN 'CR' THEN 1 WHEN 'EN' THEN 2 WHEN 'VU' THEN 3 ELSE 4 END
    """).df()

    col1, col2 = st.columns(2)
    with col1:
        fig_cat = px.bar(
            by_cat,
            x="iucn_category",
            y="species_count",
            color="iucn_code",
            title="Threatened Species Observed in Vietnam by IUCN Category",
            labels={"iucn_category": "IUCN Category", "species_count": "Distinct Species"},
        )
        st.plotly_chart(fig_cat, use_container_width=True)

    with col2:
        by_class = con.execute("""
            SELECT
                class_name,
                COUNT(*) AS threatened_species
            FROM mart_threatened_species
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 12
        """).df()
        fig_cls = px.bar(
            by_class,
            x="threatened_species",
            y="class_name",
            orientation="h",
            title="Top Taxonomic Classes by Threatened Species Count",
            labels={"class_name": "Class", "threatened_species": "Threatened Species"},
        )
        fig_cls.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_cls, use_container_width=True)

    selected_codes = st.multiselect(
        "Filter by IUCN category",
        options=["CR", "EN", "VU"],
        default=["CR", "EN", "VU"],
    )
    if selected_codes:
        placeholders = ", ".join(f"'{c}'" for c in selected_codes)
        species_df = con.execute(f"""
            SELECT
                canonical_species AS species,
                iucn_code,
                iucn_category,
                class_name,
                family,
                observation_count,
                h3_cell_count,
                province_count,
                sample_province,
                latest_observed_year
            FROM mart_threatened_species
            WHERE iucn_code IN ({placeholders})
            ORDER BY
                CASE iucn_code WHEN 'CR' THEN 1 WHEN 'EN' THEN 2 ELSE 3 END,
                observation_count DESC
            LIMIT 100
        """).df()
        st.subheader("Threatened Species Inventory (Top 100)")
        st.dataframe(species_df, use_container_width=True, hide_index=True)


def render_climate_tab(con: duckdb.DuckDBPyConnection, tables: set[str]) -> None:
    if "mart_species_climate_seasonality" not in tables:
        st.info("Run `climate_earth` and `gold_dbt` DAGs to populate climate seasonality charts.")
        return

    st.info(
        "Scientific caveat: Observed monthly patterns combine ecological seasonality with human "
        "sampling effort (e.g., more field surveys during drier months). Correlation does not "
        "imply causation."
    )

    monthly = con.execute("""
        SELECT
            climate_month AS month,
            ROUND(AVG(avg_temp_c), 2) AS avg_temp_c,
            ROUND(AVG(total_precip_mm), 1) AS avg_precip_mm,
            SUM(observation_count) AS observations,
            ROUND(AVG(distinct_species_count), 1) AS avg_species_per_cell
        FROM mart_species_climate_seasonality
        GROUP BY 1
        ORDER BY 1
    """).df()

    col1, col2 = st.columns(2)
    with col1:
        fig_temp = px.bar(
            monthly,
            x="month",
            y="observations",
            color="avg_temp_c",
            color_continuous_scale="YlOrRd",
            title="Monthly Observations Colored by Mean Temperature (°C)",
            labels={"month": "Month", "observations": "Observations", "avg_temp_c": "Temp (°C)"},
        )
        st.plotly_chart(fig_temp, use_container_width=True)

    with col2:
        fig_rain = px.bar(
            monthly,
            x="month",
            y="avg_species_per_cell",
            color="avg_precip_mm",
            color_continuous_scale="Blues",
            title="Mean Species Richness per H3 Cell Colored by Rainfall (mm)",
            labels={
                "month": "Month",
                "avg_species_per_cell": "Mean Species / H3 Cell",
                "avg_precip_mm": "Rainfall (mm)",
            },
        )
        st.plotly_chart(fig_rain, use_container_width=True)

    sample = con.execute("""
        SELECT
            h3_res5,
            primary_province,
            climate_year,
            climate_month,
            avg_temp_c,
            total_precip_mm,
            distinct_species_count,
            observation_count
        FROM mart_species_climate_seasonality
        ORDER BY observation_count DESC
        LIMIT 500
    """).df()
    fig_scatter = px.scatter(
        sample,
        x="avg_temp_c",
        y="total_precip_mm",
        size="distinct_species_count",
        color="distinct_species_count",
        hover_name="primary_province",
        hover_data={"climate_year": True, "climate_month": True, "observation_count": True},
        color_continuous_scale="Viridis",
        title="Temperature vs. Monthly Rainfall Across Top 500 Observed H3-Months",
        labels={
            "avg_temp_c": "Mean Temperature (°C)",
            "total_precip_mm": "Monthly Precipitation (mm)",
            "distinct_species_count": "Distinct Species",
        },
    )
    st.plotly_chart(fig_scatter, use_container_width=True)


def main() -> None:
    st.title("Vietnam Wildlife — Biodiversity Lakehouse")
    st.caption(
        "Gold layer analytics built from GBIF & IUCN Red List records "
        "(Bronze -> Silver + H3 -> dbt Gold)"
    )

    db_path = st.sidebar.text_input("Gold DuckDB path", value=DEFAULT_DB)
    if not Path(db_path).exists():
        st.warning(
            f"DuckDB file not found at `{db_path}`. "
            "Run the `gold_dbt` Airflow DAG (or `dbt build`) first to generate the Gold layer."
        )
        return

    con = get_connection(db_path)
    tables = gold_tables(con)
    dim_sp_cols = table_columns(con, "dim_species")
    sp_col = "canonical_species" if "canonical_species" in dim_sp_cols else "species"
    has_iucn = "is_threatened" in dim_sp_cols

    threat_expr = (
        f"COUNT(DISTINCT s.{sp_col}) FILTER (WHERE s.is_threatened)" if has_iucn else "0"
    )
    kpi = con.execute(f"""
        SELECT
            COUNT(*) AS total_observations,
            COUNT(DISTINCT s.{sp_col}) AS distinct_species,
            COUNT(DISTINCT s.family) AS distinct_families,
            {threat_expr} AS threatened_species
        FROM fact_observation f
        JOIN dim_species s ON f.species_dim_key = s.species_dim_key
    """).fetchone()

    dq_summary = con.execute("""
        SELECT
            COALESCE(SUM(clean_records), 0) AS clean_total,
            COALESCE(SUM(total_records), 0) AS all_total
        FROM mart_data_quality_by_source
    """).fetchone()

    clean_pct = (100.0 * dq_summary[0] / dq_summary[1]) if dq_summary[1] else 0.0

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Clean Observations", f"{kpi[0]:,}")
    c2.metric("Distinct Species", f"{kpi[1]:,}")
    c3.metric("Threatened (CR/EN/VU)", f"{kpi[3]:,}")
    c4.metric("Distinct Families", f"{kpi[2]:,}")
    c5.metric("Quality Pass Rate", f"{clean_pct:.1f}%")

    tab_map, tab_iucn, tab_climate, tab_trends, tab_quality = st.tabs(
        [
            "H3 Biodiversity Map",
            "Threatened Species (IUCN)",
            "Climate & Seasonality",
            "Species & Trends",
            "Data Quality",
        ]
    )

    with tab_map:
        render_h3_map(con, tables)

    with tab_iucn:
        render_threatened_tab(con, tables)

    with tab_climate:
        render_climate_tab(con, tables)

    with tab_trends:
        yearly = con.execute("""
            SELECT
                observed_year AS year,
                SUM(observation_count) AS observations,
                SUM(distinct_species_count) AS species_records
            FROM mart_species_by_region_time
            WHERE observed_year IS NOT NULL AND observed_year >= 1990
            GROUP BY 1
            ORDER BY 1
        """).df()

        col_a, col_b = st.columns(2)
        with col_a:
            fig_year = px.bar(
                yearly,
                x="year",
                y="observations",
                title="Observations per Year (since 1990)",
                labels={"year": "Year", "observations": "Observations"},
            )
            st.plotly_chart(fig_year, use_container_width=True)

        with col_b:
            provinces = con.execute("""
                SELECT
                    state_province AS province,
                    SUM(observation_count) AS observations,
                    SUM(distinct_species_count) AS species_records
                FROM mart_species_by_region_time
                WHERE state_province != 'Unknown'
                GROUP BY 1
                ORDER BY observations DESC
                LIMIT 15
            """).df()
            fig_prov = px.bar(
                provinces,
                x="observations",
                y="province",
                orientation="h",
                title="Top 15 Provinces by Observations",
                labels={"province": "Province", "observations": "Observations"},
            )
            fig_prov.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(fig_prov, use_container_width=True)

        taxa = con.execute("""
            SELECT
                kingdom,
                family,
                SUM(observation_count) AS observations,
                SUM(distinct_species_count) AS distinct_species
            FROM mart_taxonomic_summary
            GROUP BY 1, 2
            ORDER BY observations DESC
            LIMIT 20
        """).df()
        st.subheader("Top 20 Families")
        st.dataframe(taxa, use_container_width=True, hide_index=True)

    with tab_quality:
        dq_cols = table_columns(con, "mart_data_quality_by_source")
        reason_selects = [
            "SELECT 'missing_coordinates' AS reason, "
            "SUM(missing_coordinates_count) AS rows FROM mart_data_quality_by_source",
            "SELECT 'high_uncertainty', "
            "SUM(high_uncertainty_count) FROM mart_data_quality_by_source",
            "SELECT 'country_mismatch', "
            "SUM(country_mismatch_count) FROM mart_data_quality_by_source",
            "SELECT 'outside_vietnam_box', "
            "SUM(outside_vietnam_box_count) FROM mart_data_quality_by_source",
            "SELECT 'invalid_year', "
            "SUM(invalid_year_count) FROM mart_data_quality_by_source",
        ]
        for extra in (
            "duplicate_observation",
            "outside_vietnam_border",
            "country_or_grid_centroid",
            "invalid_coordinate_flag",
        ):
            if f"{extra}_count" in dq_cols:
                reason_selects.append(
                    f"SELECT '{extra}', SUM({extra}_count) FROM mart_data_quality_by_source"
                )
        union_sql = " UNION ALL ".join(reason_selects)
        dq_reasons = con.execute(
            f"SELECT reason, rows FROM ({union_sql}) ORDER BY rows DESC"
        ).df()

        fig_dq = px.bar(
            dq_reasons,
            x="reason",
            y="rows",
            title="Quarantined Rows by Rejection Reason",
            labels={"reason": "Rejection Reason", "rows": "Rows"},
        )
        st.plotly_chart(fig_dq, use_container_width=True)

        sources = con.execute("""
            SELECT
                institution_code,
                dataset_key,
                total_records,
                clean_records,
                quarantined_records,
                clean_rate_pct
            FROM mart_data_quality_by_source
            ORDER BY total_records DESC
            LIMIT 25
        """).df()
        st.subheader("Top 25 Data Sources by Volume")
        st.dataframe(sources, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
