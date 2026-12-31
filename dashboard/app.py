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


def render_h3_map(con: duckdb.DuckDBPyConnection) -> None:
    tables = {
        r[0]
        for r in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'gold'"
        ).fetchall()
    }
    if "mart_species_by_h3" not in tables:
        st.info("Rebuild `silver_occurrence` and `gold_dbt` to view the H3 hexagonal map.")
        return

    h3_df = con.execute("""
        SELECT
            h3_res5,
            primary_province,
            ROUND(avg_latitude, 4) AS lat,
            ROUND(avg_longitude, 4) AS lon,
            observation_count,
            distinct_species_count,
            distinct_family_count
        FROM mart_species_by_h3
        WHERE h3_res5 IS NOT NULL
        ORDER BY distinct_species_count DESC
    """).df()

    metric_label = st.radio(
        "Hexagon metric",
        options=["Distinct Species Richness", "Observation Count"],
        horizontal=True,
    )
    metric_col = (
        "distinct_species_count"
        if metric_label == "Distinct Species Richness"
        else "observation_count"
    )

    if _h3 is not None and not h3_df.empty:
        geojson = build_h3_geojson(tuple(h3_df["h3_res5"].tolist()))
        choropleth_fn = getattr(px, "choropleth_map", None)
        common_kwargs = {
            "geojson": geojson,
            "locations": "h3_res5",
            "featureidkey": "id",
            "color": metric_col,
            "color_continuous_scale": "Viridis",
            "hover_name": "primary_province",
            "hover_data": {
                "h3_res5": True,
                "distinct_species_count": True,
                "distinct_family_count": True,
                "observation_count": True,
            },
            "zoom": 4.8,
            "center": {"lat": 16.0, "lon": 106.5},
            "opacity": 0.72,
            "title": f"H3 Biodiversity Hotspots (Resolution 5, ~253 km²) — {metric_label}",
        }
        if choropleth_fn is not None:
            fig_map = choropleth_fn(h3_df, map_style="open-street-map", **common_kwargs)
        else:
            fig_map = px.choropleth_mapbox(
                h3_df, mapbox_style="open-street-map", **common_kwargs
            )
    else:
        st.caption("Tip: install `h3` (`pip install h3`) to render full hexagonal polygons.")
        scatter_fn = getattr(px, "scatter_map", None)
        if scatter_fn is not None:
            fig_map = scatter_fn(
                h3_df,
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
                h3_df,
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

    st.subheader("Top 15 H3 Biodiversity Hotspot Cells")
    st.dataframe(h3_df.head(15), use_container_width=True, hide_index=True)


def main() -> None:
    st.title("Vietnam Wildlife — Biodiversity Lakehouse")
    st.caption(
        "Gold layer analytics built from GBIF occurrence records (Bronze -> Silver -> dbt Gold)"
    )

    db_path = st.sidebar.text_input("Gold DuckDB path", value=DEFAULT_DB)
    if not Path(db_path).exists():
        st.warning(
            f"DuckDB file not found at `{db_path}`. "
            "Run the `gold_dbt` Airflow DAG (or `dbt build`) first to generate the Gold layer."
        )
        return

    con = get_connection(db_path)

    kpi = con.execute("""
        SELECT
            COUNT(*) AS total_observations,
            COUNT(DISTINCT s.species) AS distinct_species,
            COUNT(DISTINCT s.family) AS distinct_families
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

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Clean Observations", f"{kpi[0]:,}")
    c2.metric("Distinct Species", f"{kpi[1]:,}")
    c3.metric("Distinct Families", f"{kpi[2]:,}")
    c4.metric("Data Quality Pass Rate", f"{clean_pct:.1f}%")

    tab_map, tab_trends, tab_quality = st.tabs(
        ["H3 Biodiversity Map", "Species & Trends", "Data Quality"]
    )

    with tab_map:
        render_h3_map(con)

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
        dq_cols = {
            r[0]
            for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'gold' AND table_name = 'mart_data_quality_by_source'"
            ).fetchall()
        }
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
