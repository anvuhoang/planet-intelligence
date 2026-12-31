"""Vectorized polygon border check for Vietnam and neighboring countries.

Uses Natural Earth 1:50m country polygons to catch records whose coordinates fall inside
neighboring countries' land territory (Laos, Cambodia, Thailand, China, etc.) even when they
lie inside Vietnam's coarse bounding box (6-24°N, 102-118°E) and lack GBIF's mismatch flag.
Coastal waters and offshore archipelagos (Hoang Sa, Truong Sa) remain valid because they do
not fall inside foreign terrestrial polygons.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

import numpy as np

_DATA_FILE = Path(__file__).resolve().parent / "data" / "boundaries.json"

# 0.04 deg (~4.4 km) tolerance protects observations right on simplified 1:50m frontier ridges
BORDER_TOLERANCE_DEG = 0.04


@lru_cache(maxsize=1)
def _load_polygons() -> tuple[list[np.ndarray], list[np.ndarray], np.ndarray]:
    payload = json.loads(_DATA_FILE.read_text(encoding="utf-8"))
    vn_rings = [np.asarray(r, dtype=np.float64) for r in payload["vn_rings"]]
    foreign_rings = [np.asarray(r, dtype=np.float64) for r in payload["foreign_rings"]]
    vn_vertices = np.vstack(vn_rings)
    return vn_rings, foreign_rings, vn_vertices


def _points_in_any_ring(lons: np.ndarray, lats: np.ndarray, rings: list[np.ndarray]) -> np.ndarray:
    inside = np.zeros(len(lons), dtype=bool)
    for ring in rings:
        minx, miny = ring.min(axis=0)
        maxx, maxy = ring.max(axis=0)
        mask = (lons >= minx) & (lons <= maxx) & (lats >= miny) & (lats <= maxy) & (~inside)
        if not mask.any():
            continue
        x0, y0 = ring[:-1, 0], ring[:-1, 1]
        x1, y1 = ring[1:, 0], ring[1:, 1]
        px = lons[mask][:, None]
        py = lats[mask][:, None]
        dy = np.where(y1 == y0, 1e-12, y1 - y0)
        crosses = ((y0 > py) != (y1 > py)) & (px < (x1 - x0) * (py - y0) / dy + x0)
        inside_sub = (np.count_nonzero(crosses, axis=1) % 2) == 1
        inside[np.flatnonzero(mask)] = inside_sub
    return inside


def is_in_foreign_territory(lons: np.ndarray, lats: np.ndarray) -> np.ndarray:
    """Return a boolean array: True where (lon, lat) lies inside a neighboring country's land."""
    vn_rings, foreign_rings, vn_vertices = _load_polygons()
    n = len(lons)
    out = np.zeros(n, dtype=bool)
    valid = np.isfinite(lons) & np.isfinite(lats)
    if not valid.any():
        return out

    v_lons = lons[valid]
    v_lats = lats[valid]
    in_vn = _points_in_any_ring(v_lons, v_lats, vn_rings)
    candidates = ~in_vn
    if not candidates.any():
        return out

    c_lons = v_lons[candidates]
    c_lats = v_lats[candidates]
    in_foreign = _points_in_any_ring(c_lons, c_lats, foreign_rings)
    if not in_foreign.any():
        return out

    # Exclude frontier ridge points within BORDER_TOLERANCE_DEG of any Vietnam border vertex
    f_lons = c_lons[in_foreign][:, None]
    f_lats = c_lats[in_foreign][:, None]
    dist_sq = (f_lons - vn_vertices[:, 0]) ** 2 + (f_lats - vn_vertices[:, 1]) ** 2
    far_from_border = dist_sq.min(axis=1) > (BORDER_TOLERANCE_DEG**2)

    cand_indices = np.flatnonzero(valid)[candidates]
    foreign_indices = cand_indices[in_foreign]
    out[foreign_indices] = far_from_border
    return out
