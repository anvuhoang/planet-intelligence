"""Vietnam Biodiversity Lakehouse — Gold Layer Dashboard."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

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

    # Top KPIs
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

    tab_trends, tab_map, tab_quality = st.tabs(
        ["Species & Trends", "Observation Map", "Data Quality"]
    )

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

    with tab_map:
        grid = con.execute("""
            SELECT
                ROUND(l.grid_lat, 1) AS lat,
                ROUND(l.grid_lon, 1) AS lon,
                ANY_VALUE(l.state_province) AS state_province,
                COUNT(*) AS observations
            FROM fact_observation f
            JOIN dim_location l ON f.location_dim_key = l.location_dim_key
            GROUP BY 1, 2
        """).df()
        map_fn = getattr(px, "scatter_map", None)
        if map_fn is not None:
            fig_map = map_fn(
                grid,
                lat="lat",
                lon="lon",
                size="observations",
                color="observations",
                size_max=22,
                hover_name="state_province",
                hover_data={"observations": True, "lat": True, "lon": True},
                zoom=4.8,
                center={"lat": 16.0, "lon": 106.5},
                map_style="open-street-map",
                title="Observation Density (0.1° Grid)",
            )
        else:
            fig_map = px.scatter_mapbox(
                grid,
                lat="lat",
                lon="lon",
                size="observations",
                color="observations",
                size_max=22,
                hover_name="state_province",
                hover_data={"observations": True, "lat": True, "lon": True},
                zoom=4.8,
                center={"lat": 16.0, "lon": 106.5},
                mapbox_style="open-street-map",
                title="Observation Density (0.1° Grid)",
            )
        fig_map.update_layout(height=600, margin={"r": 0, "t": 40, "l": 0, "b": 0})
        st.plotly_chart(fig_map, use_container_width=True)

    with tab_quality:
        dq_reasons = con.execute("""
            SELECT
                'missing_coordinates' AS reason,
                SUM(missing_coordinates_count) AS rows
            FROM mart_data_quality_by_source
            UNION ALL
            SELECT 'high_uncertainty', SUM(high_uncertainty_count)
            FROM mart_data_quality_by_source
            UNION ALL
            SELECT 'country_mismatch', SUM(country_mismatch_count)
            FROM mart_data_quality_by_source
            UNION ALL
            SELECT 'outside_vietnam_box', SUM(outside_vietnam_box_count)
            FROM mart_data_quality_by_source
            UNION ALL
            SELECT 'invalid_year', SUM(invalid_year_count)
            FROM mart_data_quality_by_source
        """).df()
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
