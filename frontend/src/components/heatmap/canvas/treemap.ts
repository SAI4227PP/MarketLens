import {
  hierarchy,
  treemap,
  treemapSquarify,
  type HierarchyRectangularNode
} from "d3-hierarchy";
import type { IndianStockHeatmapPoint } from "./heatmapStream";

export type HeatmapCanvasPoint = IndianStockHeatmapPoint & { value: number };
export type HeatmapCanvasNode = HierarchyRectangularNode<HeatmapCanvasPoint>;

type SectorGroup = {
  name: string;
  weight: number;
  children: HeatmapCanvasPoint[];
};

type SectorLayoutNode = {
  name: string;
  value: number;
};

type SectorLayoutRoot = {
  name: string;
  children: SectorLayoutNode[];
};

type StockLayoutRoot = {
  children: HeatmapCanvasPoint[];
};

type SectorPayloadMeta = {
  weight?: number;
  order?: number;
  advances?: number;
  declines?: number;
  avgChange?: number;
};

export type HeatmapSectorNode = HierarchyRectangularNode<SectorLayoutNode>;

const OUTER_PADDING = 3;
const SECTOR_SPACING = 1;
const STOCK_INNER_PADDING = 0.5;
const STOCK_HEADER_HEIGHT = 18;
const MIN_WEIGHT = 0.001;

export function buildTreemap(
  data: HeatmapCanvasPoint[],
  width: number,
  height: number
): {
  leafNodes: HeatmapCanvasNode[];
  sectorNodes: HeatmapSectorNode[];
} {
  if (data.length === 0 || width <= 0 || height <= 0) {
    return { leafNodes: [], sectorNodes: [] };
  }

  const bySector = new Map<string, HeatmapCanvasPoint[]>();
  const sectorPayloadMap = new Map<string, SectorPayloadMeta>();

  for (const row of data) {
    const sector = (row.sector ?? "").trim() || "Others";
    const current = bySector.get(sector);
    if (current) current.push(row);
    else bySector.set(sector, [row]);

    if (!sectorPayloadMap.has(sector)) {
      sectorPayloadMap.set(sector, {
        weight: Number.isFinite(Number(row.sectorWeight)) ? Number(row.sectorWeight) : undefined,
        order: Number.isFinite(Number(row.sectorOrder)) ? Number(row.sectorOrder) : undefined,
        advances: Number.isFinite(Number(row.sectorAdvances)) ? Number(row.sectorAdvances) : undefined,
        declines: Number.isFinite(Number(row.sectorDeclines)) ? Number(row.sectorDeclines) : undefined,
        avgChange: Number.isFinite(Number(row.sectorAvgChange)) ? Number(row.sectorAvgChange) : undefined
      });
    }
  }

  const sectorOrder = new Map(
    Array.from(sectorPayloadMap.entries()).map(([name, meta]) => [name, meta.order ?? 999] as const)
  );

  const sectors: SectorGroup[] = Array.from(bySector.entries())
    .map(([name, rows]) => {
      const sectorMeta = sectorPayloadMap.get(name);
      const advances = Math.max(Number(sectorMeta?.advances ?? 0), 0);
      const declines = Math.max(Number(sectorMeta?.declines ?? 0), 0);
      const total = advances + declines;
      const strength = total > 0 ? advances / total : 0.5;
      const dynamicMinWeight = 0.0008 + (1 - strength) * 0.0015;

      const children = [...rows]
        .filter((r) => r.value > Math.max(MIN_WEIGHT, dynamicMinWeight))
        .sort((a, b) => {
          if (b.value !== a.value) return b.value - a.value;
          return a.symbol.localeCompare(b.symbol);
        });

      return {
        name,
        weight: sectorMeta?.weight ?? 0,
        children
      };
    })
    .filter((sector) => sector.children.length > 0)
    .sort((a, b) => {
      return (sectorOrder.get(a.name) ?? 999) - (sectorOrder.get(b.name) ?? 999);
    });

  if (sectors.length === 0) {
    return { leafNodes: [], sectorNodes: [] };
  }

  const stockHeaderHeight = sectors.length === 1 ? 0 : STOCK_HEADER_HEIGHT;

  const sectorLookup = new Map(sectors.map((sector) => [sector.name, sector]));

  const sectorRoot = hierarchy<SectorLayoutRoot | SectorLayoutNode>({
    name: "root",
    children: sectors.map((sector) => ({
      name: sector.name,
      value: sector.weight
    }))
  })
    .sum((d) => ("value" in d ? (Number.isFinite(d.value) ? d.value : 0) : 0))
    .sort((a, b) => {
      const diff = (b.value || 0) - (a.value || 0);
      if (Math.abs(diff) >= 0.0001) return diff;
      const aName = "name" in a.data ? a.data.name || "" : "";
      const bName = "name" in b.data ? b.data.name || "" : "";
      return aName.localeCompare(bName);
    });

  treemap<SectorLayoutRoot | SectorLayoutNode>()
    .tile(treemapSquarify.ratio(1))
    .size([width, height])
    .paddingOuter(OUTER_PADDING)
    .paddingInner(SECTOR_SPACING)
    .round(true)(sectorRoot);

  const leafNodes: HeatmapCanvasNode[] = [];
  const sectorNodes: HeatmapSectorNode[] = [];

  for (const sectorNode of (sectorRoot.children ?? []) as HeatmapSectorNode[]) {
    const sectorName = "name" in sectorNode.data ? sectorNode.data.name : "";
    const sectorData = sectorLookup.get(sectorName);
    if (!sectorData) continue;

    sectorNodes.push(sectorNode);

    const sectorWidth = Math.max(sectorNode.x1 - sectorNode.x0, 0);
    const sectorHeight = Math.max(sectorNode.y1 - sectorNode.y0, 0);
    const stockRootHeight = Math.max(sectorHeight - stockHeaderHeight, 0);
    if (sectorWidth <= 0 || stockRootHeight <= 0) continue;

    const stockRoot = hierarchy<StockLayoutRoot | HeatmapCanvasPoint>({
      children: sectorData.children
    })
      .sum((d) => ("children" in d ? 0 : Number.isFinite(d.value) ? d.value : 0))
      .sort((a, b) => {
        const diff = (b.value || 0) - (a.value || 0);
        if (Math.abs(diff) >= 0.0001) return diff;
        const aSymbol = "symbol" in a.data ? a.data.symbol || "" : "";
        const bSymbol = "symbol" in b.data ? b.data.symbol || "" : "";
        return aSymbol.localeCompare(bSymbol);
      });

    treemap<StockLayoutRoot | HeatmapCanvasPoint>()
      .tile(treemapSquarify.ratio(1))
      .size([sectorWidth, stockRootHeight])
      .paddingInner(STOCK_INNER_PADDING)
      .paddingTop(0)
      .round(true)(stockRoot);

    for (const leaf of stockRoot.leaves() as HeatmapCanvasNode[]) {
      leaf.x0 += sectorNode.x0;
      leaf.x1 += sectorNode.x0;
      leaf.y0 += sectorNode.y0 + stockHeaderHeight;
      leaf.y1 += sectorNode.y0 + stockHeaderHeight;
      leafNodes.push(leaf);
    }
  }

  return { leafNodes, sectorNodes };
}

