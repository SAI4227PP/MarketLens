import { getTileFill } from "./heatmapStream";
import type { HeatmapCanvasNode, HeatmapSectorNode } from "./treemap";

export type DrawCacheRecord = {
  x0: number;
  y0: number;
  x1: number;
  y1: number;
  color: string;
  hovered: boolean;
  changePct: number;
};

export type DrawCache = Map<string, DrawCacheRecord>;

type TileLabelTier = "large" | "medium" | "small" | "tiny" | "nano" | "hidden";
type ContentMode =
  | "full_large"
  | "full_medium"
  | "logo_pct"
  | "logo_only"
  | "text_pct"
  | "pct_only"
  | "none";

type DrawOptions = {
  hoveredSymbol: string | null;
  hoveredSector?: string | null;
  previousCache?: DrawCache;
  forceFullRedraw?: boolean;
  textColor?: string;
  neutralColor?: string;
  logoImages?: Map<string, HTMLImageElement>;
  logoTheme?: "dark" | "light";
  sectorNodes?: HeatmapSectorNode[];
  sectorHeaderBg?: string;
  sectorHeaderHoverBg?: string;
  sectorBorderColor?: string;
  sectorTextColor?: string;
  tileBorderColor?: string;
  hoverOutlineColor?: string;
  sectorHoverFillColor?: string;
  backgroundColor?: string;
  sectorBorderWidth?: number;
  minScale?: number;
  maxScale?: number;
};

type TierStyle = {
  logoSize: number;
  symbolStart: number;
  symbolMin: number;
  pctSize: number;
  textWidthFactor: number;
};

const TIER_STYLE: Record<Exclude<TileLabelTier, "hidden">, TierStyle> = {
  large: {
    logoSize: 30,
    symbolStart: 18,
    symbolMin: 12,
    pctSize: 14,
    textWidthFactor: 0.78
  },
  medium: {
    logoSize: 22,
    symbolStart: 14,
    symbolMin: 10,
    pctSize: 12,
    textWidthFactor: 0.74
  },
  small: {
    logoSize: 16,
    symbolStart: 11,
    symbolMin: 9,
    pctSize: 10,
    textWidthFactor: 0.7
  },
  tiny: {
    logoSize: 12,
    symbolStart: 9,
    symbolMin: 8,
    pctSize: 9,
    textWidthFactor: 0.62
  },
  nano: {
    logoSize: 10,
    symbolStart: 8,
    symbolMin: 8,
    pctSize: 8,
    textWidthFactor: 0.58
  }
};

const HEADER_HEIGHT = 18;
const SECTOR_RADIUS = 12;

function clamp(value: number, min: number, max: number): number {
  return Math.min(Math.max(value, min), max);
}

function hexToRgb(hex: string): [number, number, number] {
  const normalized = hex.replace("#", "").trim();
  if (normalized.length !== 6) return [0, 0, 0];
  const r = Number.parseInt(normalized.slice(0, 2), 16);
  const g = Number.parseInt(normalized.slice(2, 4), 16);
  const b = Number.parseInt(normalized.slice(4, 6), 16);
  return [r, g, b];
}

function rgbToHex(r: number, g: number, b: number): string {
  const toHex = (channel: number) => clamp(Math.round(channel), 0, 255).toString(16).padStart(2, "0");
  return `#${toHex(r)}${toHex(g)}${toHex(b)}`;
}

function mixHex(a: string, b: string, t: number): string {
  const [ar, ag, ab] = hexToRgb(a);
  const [br, bg, bb] = hexToRgb(b);
  const ratio = clamp(t, 0, 1);
  return rgbToHex(
    ar + (br - ar) * ratio,
    ag + (bg - ag) * ratio,
    ab + (bb - ab) * ratio
  );
}

function applySectorBias(baseColor: string, bias: number): string {
  if (!Number.isFinite(bias) || bias === 0) return baseColor;
  const ratio = Math.min(Math.abs(bias), 0.35);
  return bias > 0 ? mixHex(baseColor, "#22c55e", ratio) : mixHex(baseColor, "#ef4444", ratio);
}


function getTileLabelTierByArea(area: number): TileLabelTier {
  if (!Number.isFinite(area) || area <= 0) return "hidden";
  if (area < 120) return "hidden";
  if (area < 300) return "nano";
  if (area < 850) return "tiny";
  if (area < 1800) return "small";
  if (area < 3800) return "medium";
  return "large";
}

function resolveContentMode(
  width: number,
  height: number,
  hasLogo: boolean
): ContentMode {
  const area = width * height;

  if (area > 18000) {
    return hasLogo ? "full_large" : "text_pct";
  }

  if (area > 6000) {
    return hasLogo ? "full_medium" : "text_pct";
  }

  if (area > 2000) {
    return hasLogo ? "logo_pct" : "pct_only";
  }

  return hasLogo ? "logo_only" : "none";
}

function formatPct(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function fitText(
  ctx: CanvasRenderingContext2D,
  text: string,
  maxWidth: number,
  startSize: number,
  minSize: number
): number {
  let size = startSize;
  while (size > minSize) {
    ctx.font = `700 ${size}px sans-serif`;
    if (ctx.measureText(text).width <= maxWidth) return size;
    size -= 1;
  }
  return minSize;
}

function ellipsizeText(ctx: CanvasRenderingContext2D, text: string, maxWidth: number): string {
  if (ctx.measureText(text).width <= maxWidth) return text;
  const ellipsis = "...";
  let out = text;
  while (out.length > 1 && ctx.measureText(`${out}${ellipsis}`).width > maxWidth) {
    out = out.slice(0, -1);
  }
  return `${out}${ellipsis}`;
}
function formatSectorName(name: string): string {
  const map: Record<string, string> = {
    "Information Technology": "IT",
    "Consumer Services / Retail": "Consumer Services",
    "Construction & Infrastructure": "Construction",
    "Metals & Mining": "Metals",
    Pharmaceuticals: "Pharma",
    "Fast Moving Consumer Goods": "FMCG"
  };

  return map[name] || name;
}

function normalizeSectorLabel(name: string): string {
  return name.replace(/\s*>+\s*$/g, "").trim();
}

function normalizeSectorKey(name?: string | null): string {
  return normalizeSectorLabel(name ?? "");
}

function drawHeaderChevron(
  ctx: CanvasRenderingContext2D,
  centerX: number,
  centerY: number,
  color: string
) {
  ctx.save();
  ctx.beginPath();
  ctx.strokeStyle = color;
  ctx.lineWidth = 1.8;
  ctx.lineCap = "round";
  ctx.lineJoin = "round";
  ctx.moveTo(centerX - 3, centerY - 4);
  ctx.lineTo(centerX + 1, centerY);
  ctx.lineTo(centerX - 3, centerY + 4);
  ctx.stroke();
  ctx.restore();
}

function smartShorten(name: string): string {
  if (name.length < 18) return name;
  return name
    .split(" ")
    .filter(Boolean)
    .map((word) => word[0])
    .join("")
    .toUpperCase();
}

function drawStackedContent(
  ctx: CanvasRenderingContext2D,
  cx: number,
  cy: number,
  items: {
    type: "logo" | "text";
    size: number;
    content?: string;
    img?: HTMLImageElement;
    color?: string;
    weight?: 500 | 600 | 700;
  }[],
  gap: number
) {
  const totalHeight =
    items.reduce((sum, item) => sum + item.size, 0) +
    gap * (items.length - 1);

  let currentY = cy - totalHeight / 2;

  for (const item of items) {
    if (item.type === "logo" && item.img) {
      ctx.save();
      const radius = item.size / 2;
      const x = cx;
      const y = currentY + radius;
      ctx.beginPath();
      ctx.arc(x, y, radius, 0, Math.PI * 2);
      ctx.closePath();
      ctx.clip();
      ctx.drawImage(item.img, x - radius, y - radius, item.size, item.size);
      ctx.restore();
    }

    if (item.type === "text" && item.content) {
      ctx.font = `${item.weight ?? 600} ${item.size}px sans-serif`;
      if (item.color) ctx.fillStyle = item.color;
      ctx.fillText(item.content, cx, currentY + item.size / 2);
    }

    currentY += item.size + gap;
  }
}

function traceRoundedRect(
  ctx: CanvasRenderingContext2D,
  x: number,
  y: number,
  width: number,
  height: number,
  radius: number
) {
  const safeRadius = Math.max(0, Math.min(radius, width / 2, height / 2));
  ctx.moveTo(x + safeRadius, y);
  ctx.lineTo(x + width - safeRadius, y);
  ctx.arcTo(x + width, y, x + width, y + safeRadius, safeRadius);
  ctx.lineTo(x + width, y + height - safeRadius);
  ctx.arcTo(x + width, y + height, x + width - safeRadius, y + height, safeRadius);
  ctx.lineTo(x + safeRadius, y + height);
  ctx.arcTo(x, y + height, x, y + height - safeRadius, safeRadius);
  ctx.lineTo(x, y + safeRadius);
  ctx.arcTo(x, y, x + safeRadius, y, safeRadius);
  ctx.closePath();
}

function drawSectorOverlays(ctx: CanvasRenderingContext2D, options: DrawOptions) {
  const sectors = options.sectorNodes ?? [];
  if (sectors.length === 0) return;
  const showSectorHeader = sectors.length > 1;

  for (const sector of sectors) {
    const x = sector.x0;
    const y = sector.y0;
    const width = sector.x1 - sector.x0;
    const height = sector.y1 - sector.y0;

    if (width < 36 || height < 22) continue;
    const isHoveredSector = normalizeSectorKey(options.hoveredSector) === normalizeSectorKey(sector.data.name);
    ctx.beginPath();
    traceRoundedRect(
      ctx,
      x + 0.5,
      y + 0.5,
      Math.max(width - 1, 0),
      Math.max(height - 1, 0),
      SECTOR_RADIUS
    );
    ctx.strokeStyle = isHoveredSector
      ? options.hoverOutlineColor ?? "#3b82f6"
      : options.sectorBorderColor ?? "transparent";
    ctx.lineWidth = isHoveredSector ? 2 : 1;
    ctx.stroke();

    if (!showSectorHeader) continue;


    const headerHeight = HEADER_HEIGHT;
    ctx.fillStyle = isHoveredSector
      ? options.sectorHeaderHoverBg ?? options.hoverOutlineColor ?? "#3b82f6"
      : options.sectorHeaderBg ?? "#0b1220";
    if (isHoveredSector) {
      // Keep header fill inside rounded corners so hover border shape stays visible.
      ctx.save();
      ctx.beginPath();
      traceRoundedRect(ctx, x + 0.5, y + 0.5, Math.max(width - 1, 0), Math.max(height - 1, 0), SECTOR_RADIUS);
      ctx.clip();
      ctx.fillRect(x, y, Math.max(width, 0), Math.max(headerHeight, 0));
      ctx.restore();
    } else {
      ctx.fillRect(x, y, Math.max(width, 0), Math.max(headerHeight, 0));
    }

    if (width < 60) continue;

    ctx.fillStyle = options.sectorTextColor ?? "#d1d4dc";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.font = "500 11px Inter, system-ui, sans-serif";
    const normalizedName = normalizeSectorLabel(sector.data.name);
    const formatted = formatSectorName(normalizedName);
    const chevronSpace = 14;
    const maxWidth = Math.max(width - 10 - chevronSpace, 0);

    let fittedTitle = formatted;

    // aggressive shorten if too long
    if (ctx.measureText(fittedTitle).width > maxWidth) {
      fittedTitle = smartShorten(normalizedName);
    }

    // fallback ellipsis; chevron is rendered as icon, not text suffix
    fittedTitle = ellipsizeText(ctx, fittedTitle, maxWidth);
    const textX = x + 6;
    const textY = y + headerHeight / 2 + 0.5;
    ctx.fillText(fittedTitle, textX, textY, maxWidth);

    const textWidth = ctx.measureText(fittedTitle).width;
    const chevronX = Math.min(textX + textWidth + 8, x + width - 8);
    drawHeaderChevron(ctx, chevronX, y + headerHeight / 2 + 0.5, options.sectorTextColor ?? "#d1d4dc");
  }
}

function drawSectorBackgrounds(ctx: CanvasRenderingContext2D, options: DrawOptions) {
  const sectors = options.sectorNodes ?? [];
  if (sectors.length === 0) return;

  for (const sector of sectors) {
    const x = sector.x0;
    const y = sector.y0;
    const width = sector.x1 - sector.x0;
    const height = sector.y1 - sector.y0;
    if (width <= 0 || height <= 0) continue;

    const isHoveredSector = normalizeSectorKey(options.hoveredSector) === normalizeSectorKey(sector.data.name);
    ctx.save();
    ctx.beginPath();
    traceRoundedRect(ctx, x + 0.5, y + 0.5, Math.max(width - 1, 0), Math.max(height - 1, 0), SECTOR_RADIUS);
    ctx.clip();
    ctx.fillStyle = isHoveredSector
      ? options.sectorHoverFillColor ?? "rgba(59,130,246,0.08)"
      : options.backgroundColor ?? "#0b0f14";
    ctx.fillRect(x, y, width, height);
    ctx.restore();
  }
}
function drawTile(
  ctx: CanvasRenderingContext2D,
  node: HeatmapCanvasNode,
  color: string,
  textColor: string,
  hovered: boolean,
  logoImages?: Map<string, HTMLImageElement>,
  logoTheme: "dark" | "light" = "light",
  tileBorderColor: string = "#1e293b",
  hoverOutlineColor: string = "#3b82f6"
) {
  const { x0, y0, x1, y1 } = node;
  const width = x1 - x0;
  const height = y1 - y0;
  const area = width * height;
  const tier = getTileLabelTierByArea(area);

  if (width <= 0 || height <= 0 || tier === "hidden") return;

  const style = TIER_STYLE[tier];
  const symbolText = node.data.symbol.toUpperCase();
  const pctText = formatPct(node.data.changePct);
  const pctColor = node.data.changePct >= 0 ? "#a7f3d0" : "#fca5a5";
  const cx = (x0 + x1) / 2;
  const cy = (y0 + y1) / 2;

  ctx.fillStyle = color;
  ctx.fillRect(x0, y0, width, height);
  if (width > 2 && height > 2) {
    ctx.strokeStyle = tileBorderColor;
    ctx.lineWidth = 1;
    ctx.strokeRect(x0 + 0.5, y0 + 0.5, Math.max(width - 1, 0), Math.max(height - 1, 0));
  }

  if (hovered) {
    ctx.strokeStyle = hoverOutlineColor;
    ctx.lineWidth = 2;
    ctx.strokeRect(x0 + 0.5, y0 + 0.5, Math.max(width - 1, 0), Math.max(height - 1, 0));
  }

  const logo = logoImages?.get(`${logoTheme}:${node.data.symbol}`);
  const canDrawLogo =
    !!logo &&
    logo.complete &&
    logo.naturalWidth > 0 &&
    logo.naturalHeight > 0 &&
    Math.min(width, height) >= 12;

  const maxTextWidth = Math.max(width * style.textWidthFactor, 0);
  const mode = resolveContentMode(width, height, canDrawLogo);

  ctx.save();
  ctx.beginPath();
  ctx.rect(x0 + 2, y0 + 2, Math.max(width - 4, 0), Math.max(height - 4, 0));
  ctx.clip();

  ctx.textAlign = "center";
  ctx.textBaseline = "middle";

  const gap = Math.max(2, Math.min(6, height * 0.04));

  if (mode === "logo_only") {
    if (canDrawLogo) {
      const size = Math.min(style.logoSize, Math.max(Math.min(width, height) - 4, 8));
      ctx.save();
      const r = size / 2;
      ctx.beginPath();
      ctx.arc(cx, cy, r, 0, Math.PI * 2);
      ctx.closePath();
      ctx.clip();
      ctx.drawImage(logo, cx - r, cy - r, size, size);
      ctx.restore();
    }
    ctx.restore();
    return;
  }

  if (mode === "full_large") {
    if (!canDrawLogo || width < 55 || height < 40) {
      ctx.restore();
      return;
    }
    if (ctx.measureText(symbolText).width > width * 0.85) {
      ctx.restore();
      return;
    }

    drawStackedContent(ctx, cx, cy, [
      { type: "logo", size: Math.min(style.logoSize, 30), img: logo },
      { type: "text", size: 16, content: symbolText, color: textColor, weight: 700 },
      { type: "text", size: 13, content: pctText, color: pctColor, weight: 600 }
    ], Math.max(4, gap));
    ctx.restore();
    return;
  }

  if (mode === "full_medium") {
    if (!canDrawLogo || width < 55 || height < 40) {
      ctx.restore();
      return;
    }
    if (ctx.measureText(symbolText).width > width * 0.85) {
      ctx.restore();
      return;
    }

    drawStackedContent(ctx, cx, cy, [
      { type: "logo", size: Math.min(style.logoSize, 22), img: logo },
      { type: "text", size: 12, content: symbolText, color: textColor, weight: 700 },
      { type: "text", size: 10, content: pctText, color: pctColor, weight: 600 }
    ], Math.max(3, gap));
    ctx.restore();
    return;
  }

  if (mode === "logo_pct") {
    if (canDrawLogo) {
      const pctFits = ctx.measureText(pctText).width <= width * 0.9;
      drawStackedContent(ctx, cx, cy, [
        { type: "logo", size: Math.min(style.logoSize, 16), img: logo },
        ...(pctFits
          ? [{ type: "text" as const, size: 10, content: pctText, color: pctColor, weight: 600 as const }]
          : [])
      ], Math.max(2, gap - 1));
    } else {
      ctx.font = `600 ${style.pctSize}px sans-serif`;
      ctx.fillStyle = pctColor;
      ctx.fillText(pctText, cx, cy, maxTextWidth);
    }
    ctx.restore();
    return;
  }

  if (mode === "text_pct") {
    const symbolLength = symbolText.length;
    const symbolPenalty = symbolLength >= 12 ? 3 : symbolLength >= 10 ? 2 : symbolLength >= 8 ? 1 : 0;
    const symbolBoost = symbolLength <= 4 ? 1 : 0;
    const symbolStartSize = Math.max(style.symbolMin, style.symbolStart - symbolPenalty + symbolBoost);
    const symbolMinSize = Math.max(8, style.symbolMin - (symbolLength >= 12 ? 1 : 0));
    const symbolWidthFactor =
      style.textWidthFactor + (symbolLength <= 5 ? 0.04 : 0) - (symbolLength >= 10 ? 0.04 : 0);
    const symbolMaxTextWidth = Math.max(width * symbolWidthFactor, 0);

    const fittedSize = fitText(ctx, symbolText, symbolMaxTextWidth, symbolStartSize, symbolMinSize);
    ctx.font = `700 ${fittedSize}px sans-serif`;
    const safeSymbol = ellipsizeText(ctx, symbolText, symbolMaxTextWidth);
    ctx.fillStyle = textColor;
    ctx.fillText(safeSymbol, cx, cy - 4, symbolMaxTextWidth);

    ctx.font = `600 ${style.pctSize}px sans-serif`;
    ctx.fillStyle = pctColor;
    ctx.fillText(pctText, cx, cy + 12, maxTextWidth);
    ctx.restore();
    return;
  }

  if (mode === "pct_only") {
    ctx.font = `600 ${style.pctSize}px sans-serif`;
    ctx.fillStyle = pctColor;
    ctx.fillText(pctText, cx, cy, maxTextWidth);
  }

  ctx.restore();
}

export function drawHeatmap(
  ctx: CanvasRenderingContext2D,
  nodes: HeatmapCanvasNode[],
  options: DrawOptions
): DrawCache {
  const previousCache = options.previousCache ?? new Map();
  const nextCache: DrawCache = new Map();

  if (options.forceFullRedraw) {
    ctx.clearRect(0, 0, ctx.canvas.width, ctx.canvas.height);
  }
  drawSectorBackgrounds(ctx, options);


  for (const node of nodes) {
    const symbol = node.data.symbol;
    const hovered = options.hoveredSymbol === symbol;
    const minScale = Number.isFinite(options.minScale) ? (options.minScale as number) : -3;
    const maxScale = Number.isFinite(options.maxScale) ? (options.maxScale as number) : 3;
    const color = getTileFill(node.data.changePct, node.data.colorBucket, options.neutralColor ?? "#2a2e39", minScale, maxScale);

    const current: DrawCacheRecord = {
      x0: node.x0,
      y0: node.y0,
      x1: node.x1,
      y1: node.y1,
      color,
      hovered,
      changePct: node.data.changePct
    };

    const previous = previousCache.get(symbol);
    const changed =
      options.forceFullRedraw ||
      !previous ||
      previous.x0 !== current.x0 ||
      previous.y0 !== current.y0 ||
      previous.x1 !== current.x1 ||
      previous.y1 !== current.y1 ||
      previous.color !== current.color ||
      previous.hovered !== current.hovered ||
      previous.changePct !== current.changePct;

    if (changed) {
      if (!options.forceFullRedraw) {
        const clearX = Math.min(previous?.x0 ?? current.x0, current.x0) - 3;
        const clearY = Math.min(previous?.y0 ?? current.y0, current.y0) - 3;
        const clearW = Math.max(previous?.x1 ?? current.x1, current.x1) - clearX + 3;
        const clearH = Math.max(previous?.y1 ?? current.y1, current.y1) - clearY + 3;
        ctx.clearRect(clearX, clearY, clearW, clearH);
      }
      const sectorNode = (options.sectorNodes ?? []).find((sector) =>
        node.x0 >= sector.x0 && node.x1 <= sector.x1 && node.y0 >= sector.y0 && node.y1 <= sector.y1
      );
      if (sectorNode) {
        ctx.save();
        ctx.beginPath();
        traceRoundedRect(
          ctx,
          sectorNode.x0 + 0.5,
          sectorNode.y0 + 0.5,
          Math.max(sectorNode.x1 - sectorNode.x0 - 1, 0),
          Math.max(sectorNode.y1 - sectorNode.y0 - 1, 0),
          SECTOR_RADIUS
        );
        ctx.clip();
      }

      drawTile(
        ctx,
        node,
        color,
        options.textColor ?? "#ffffff",
        hovered,
        options.logoImages,
        options.logoTheme,
        options.tileBorderColor ?? "#1e293b",
        options.hoverOutlineColor ?? "#3b82f6"
      );

      if (sectorNode) {
        ctx.restore();
      }
    }

    nextCache.set(symbol, current);
  }

  drawSectorOverlays(ctx, options);
  return nextCache;
}

export type SkeletonDrawTokens = {
  chartBackground: string;
  neutralTileColor: string;
};

export function drawSkeleton(
  ctx: CanvasRenderingContext2D,
  nodes: HeatmapCanvasNode[],
  sectors: HeatmapSectorNode[],
  tokens: SkeletonDrawTokens,
  width: number,
  height: number,
  nowMs: number = performance.now()
) {
  const viewWidth = Math.max(width, 1);
  const viewHeight = Math.max(height, 1);

  ctx.clearRect(0, 0, viewWidth, viewHeight);
  ctx.fillStyle = tokens.chartBackground;
  ctx.fillRect(0, 0, viewWidth, viewHeight);

  const shimmer = (Math.sin(nowMs / 800) + 1) / 2;

  if (sectors.length === 0 || nodes.length === 0) {
    const gap = 8;
    const cols = 6;
    const rows = 4;
    const tileW = Math.max((viewWidth - gap * (cols + 1)) / cols, 6);
    const tileH = Math.max((viewHeight - gap * (rows + 1)) / rows, 6);

    for (let row = 0; row < rows; row += 1) {
      for (let col = 0; col < cols; col += 1) {
        const x = gap + col * (tileW + gap);
        const y = gap + row * (tileH + gap);
        const grow = (row + col) % 5 === 0;
        const w = Math.min(tileW * (grow ? 2 : 1) + (grow ? gap : 0), viewWidth - x - gap);
        const h = Math.min(tileH * (grow ? 2 : 1) + (grow ? gap : 0), viewHeight - y - gap);
        if (w <= 0 || h <= 0) continue;

        ctx.globalAlpha = 0.26 + shimmer * 0.22;
        ctx.fillStyle = tokens.neutralTileColor;
        ctx.fillRect(x, y, w, h);
      }
    }

    ctx.globalAlpha = 1;
    return;
  }

  for (const sector of sectors) {
    const x = sector.x0;
    const y = sector.y0;
    const w = sector.x1 - sector.x0;
    const h = sector.y1 - sector.y0;
    if (w <= 0 || h <= 0) continue;

    ctx.globalAlpha = 0.15 + shimmer * 0.1;
    ctx.fillStyle = tokens.neutralTileColor;
    ctx.fillRect(x, y, w, h);

    ctx.globalAlpha = 0.25 + shimmer * 0.1;
    ctx.fillRect(x, y, w, 18);
  }

  for (const node of nodes) {
    const x = node.x0;
    const y = node.y0;
    const w = node.x1 - node.x0;
    const h = node.y1 - node.y0;
    if (w <= 0 || h <= 0) continue;

    ctx.globalAlpha = 0.35 + shimmer * 0.2;
    ctx.fillStyle = tokens.neutralTileColor;
    ctx.fillRect(x, y, w, h);
  }

  ctx.globalAlpha = 1;
}

