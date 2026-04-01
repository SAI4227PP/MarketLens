package heatmapengine

import (
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type HeatmapEngineConfig struct {
	MaxConstituents int
	MaxGlobalSymbols int
}

const (
	symbolBestHeapSoftCap       = 64
	ffmcRecomputeEverySeq int64 = 10000
	sectorBuildDebounce         = 40 * time.Millisecond
	symbolShardCount            = 64
)


var (
	heatmapDeltaSlicePool = sync.Pool{
		New: func() any {
			buf := make([]HeatmapDelta, 0, 64)
			return &buf
		},
	}
	heatmapSectorSlicePool = sync.Pool{
		New: func() any {
			buf := make([]SectorHeatmap, 0, 16)
			return &buf
		},
	}
)
type HeatmapTile struct {
	Symbol      string  `json:"symbol"`
    InstrumentID string  `json:"instrument_id,omitempty"`
	Industry    string  `json:"industry"`
	LastPrice   float64 `json:"last_price"`
	Change      float64 `json:"change"`
	PChange     float64 `json:"p_change"`
	UpdatedAt   int64   `json:"updated_at"`
	FFMC        float64 `json:"-"`
	SizeWeight  float64 `json:"size_weight"`
	ColorScore  float64 `json:"color_score"`
	ColorBucket string  `json:"color_bucket"`
}

type HeatmapSummary struct {
	Advances       int     `json:"advances"`
	Declines       int     `json:"declines"`
	Unchanged      int     `json:"unchanged"`
	AveragePChange float64 `json:"average_p_change"`
	TotalFFMC      float64 `json:"total_ffmc"`
}

type HeatmapSnapshot struct {
	IndexName   string         `json:"index_name"`
	Timestamp   int64          `json:"timestamp"`
	GeneratedAt int64          `json:"generated_at"`
	Seq         int64          `json:"seq"`
	Tiles       []HeatmapTile  `json:"tiles"`
	Summary     HeatmapSummary `json:"summary"`
}
type HeatmapDeltaBatch struct {
	Type      string         `json:"type"`
	Index     string         `json:"index"`
	Seq       int64          `json:"seq"`
	Timestamp int64          `json:"timestamp"`
	Data      []HeatmapDelta `json:"data"`
}

type HeatmapDelta struct {
	Symbol      string   `json:"symbol"`
    InstrumentID string   `json:"instrument_id,omitempty"`
	LastPrice   *float64 `json:"last_price,omitempty"`
	PChange     *float64 `json:"p_change,omitempty"`
	ColorBucket string   `json:"color_bucket,omitempty"`
	Deleted     bool     `json:"deleted,omitempty"`
}
type SectorHeatmap struct {
	Sector    string        `json:"sector"`
	Tiles     []HeatmapTile `json:"tiles"`
	Weight    float64       `json:"weight"`
	AvgChange float64       `json:"avg_change"`
	Color     string        `json:"color"`
	Advances  int           `json:"advances"`
	Declines  int           `json:"declines"`
	Unchanged int           `json:"unchanged"`
	TopGainer string        `json:"top_gainer"`
	TopLoser  string        `json:"top_loser"`
}

type sectorAggregate struct {
	TotalFFMC       float64
	WeightedPChange float64
	Advances        int
	Declines        int
	Unchanged       int
}

type symbolBestCandidate struct {
	Index     string
	UpdatedAt int64
	FFMC      float64
	Version   uint64
}

type symbolBestHeap []symbolBestCandidate

func (h symbolBestHeap) Len() int { return len(h) }
func (h symbolBestHeap) Less(i, j int) bool {
	if h[i].UpdatedAt == h[j].UpdatedAt {
		if h[i].FFMC == h[j].FFMC {
			return h[i].Index < h[j].Index
		}
		return h[i].FFMC > h[j].FFMC
	}
	return h[i].UpdatedAt > h[j].UpdatedAt
}
func (h symbolBestHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *symbolBestHeap) Push(x any)   { *h = append(*h, x.(symbolBestCandidate)) }
func (h *symbolBestHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type symbolShardState struct {
	mu                       sync.Mutex
	globalTiles              map[string]*HeatmapTile
	globalTilesBySymbolIndex map[string]map[string]struct{}
	globalBestIndex          map[string]string
	symbolBestHeaps          map[string]*symbolBestHeap
	symbolIndexVersion       map[string]map[string]uint64
}

type indexTileLookupFn func(indexKey, symbol string) (HeatmapTile, bool)

type tilesIndexStore struct {
	byIndex sync.Map // string -> map[string]HeatmapTile (immutable per index snapshot)
}

func newTilesIndexStore() *tilesIndexStore {
	return &tilesIndexStore{}
}

func (s *tilesIndexStore) LoadIndex(indexKey string) (map[string]HeatmapTile, bool) {
	if s == nil {
		return nil, false
	}
	v, ok := s.byIndex.Load(indexKey)
	if !ok {
		return nil, false
	}
	tiles, ok := v.(map[string]HeatmapTile)
	if !ok || tiles == nil {
		return nil, false
	}
	return tiles, true
}

func (s *tilesIndexStore) StoreIndex(indexKey string, tiles map[string]HeatmapTile) {
	if s == nil || strings.TrimSpace(indexKey) == "" {
		return
	}
	s.byIndex.Store(indexKey, tiles)
}


type HeatmapEngine struct {
	cfg HeatmapEngineConfig

	stateMu  sync.RWMutex
	sectorMu sync.RWMutex
	cacheMu  sync.RWMutex
	latest   map[string]HeatmapSnapshot
	tiles    map[string]map[string]HeatmapTile // index -> symbol -> tile
	// Atomic pointer to index store to avoid copying top-level maps in ingest hot path.
	tilesLookup atomic.Value // *tilesIndexStore
	// Global merged symbol state, sharded by symbol hash to reduce lock contention.
	symbolShards [symbolShardCount]symbolShardState
	sectorBuckets map[string]map[string]struct{} // sector -> symbols
	globalTotalFFMC float64
	sectorViews      map[string]SectorHeatmap
	sectorAggregates map[string]sectorAggregate
	sectorTileIndex  map[string]map[string]int // sector -> symbol -> tile index in sectorViews[sector].Tiles
	sectorDirty      map[string]struct{}

	processedCount int64
	errorCount     int64
	staleDropCount int64
	deltaSeq       int64
	globalDeltaSeq int64
	latestGlobalDelta  HeatmapDeltaBatch
	globalSectorCache  []SectorHeatmap
	globalSectorDirty  bool
	globalSectorVersion uint64
	sectorBuildReq      chan struct{}
}

func NewHeatmapEngineWithConfig(cfg HeatmapEngineConfig) *HeatmapEngine {
	if cfg.MaxConstituents <= 0 {
		cfg.MaxConstituents = 500
	}
	if cfg.MaxGlobalSymbols <= 0 {
		cfg.MaxGlobalSymbols = 5000
	}
	h := &HeatmapEngine{
		cfg:              cfg,
		latest:           make(map[string]HeatmapSnapshot),
		tiles:            make(map[string]map[string]HeatmapTile),
		sectorBuckets:    make(map[string]map[string]struct{}),
		sectorViews:      make(map[string]SectorHeatmap),
		sectorAggregates: make(map[string]sectorAggregate),
		sectorTileIndex:  make(map[string]map[string]int),
		sectorDirty:      make(map[string]struct{}),
		globalSectorDirty: true,
		sectorBuildReq:   make(chan struct{}, 1),
	}
	for i := range h.symbolShards {
		h.symbolShards[i] = symbolShardState{
			globalTiles:              make(map[string]*HeatmapTile),
			globalTilesBySymbolIndex: make(map[string]map[string]struct{}),
			globalBestIndex:          make(map[string]string),
			symbolBestHeaps:          make(map[string]*symbolBestHeap),
			symbolIndexVersion:       make(map[string]map[string]uint64),
		}
	}
	lookupStore := newTilesIndexStore()
	h.tilesLookup.Store(lookupStore)
	go h.runGlobalSectorBuilder()
	return h
}

func NewHeatmapEngineDefault() *HeatmapEngine {
	return NewHeatmapEngineWithConfig(HeatmapEngineConfig{MaxConstituents: 500})
}

func (h *HeatmapEngine) requestGlobalSectorBuild() {
	if h == nil || h.sectorBuildReq == nil {
		return
	}
	select {
	case h.sectorBuildReq <- struct{}{}:
	default:
	}
}

func (h *HeatmapEngine) runGlobalSectorBuilder() {
	if h == nil || h.sectorBuildReq == nil {
		return
	}
	var timer *time.Timer
	var timerC <-chan time.Time
	for {
		select {
		case <-h.sectorBuildReq:
			if timer == nil {
				timer = time.NewTimer(sectorBuildDebounce)
				timerC = timer.C
				continue
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(sectorBuildDebounce)
		case <-timerC:
			_, _ = h.BuildGlobalSectorView()
			timerC = nil
		}
	}
}

func symbolShardIndex(symbol string) int {
	const prime uint32 = 16777619
	h := uint32(2166136261)
	for i := 0; i < len(symbol); i++ {
		h ^= uint32(symbol[i])
		h *= prime
	}
	return int(h % uint32(symbolShardCount))
}

func (h *HeatmapEngine) symbolShard(symbol string) *symbolShardState {
	return &h.symbolShards[symbolShardIndex(symbol)]
}

func (h *HeatmapEngine) globalSymbolCount() int {
	total := 0
	for i := range h.symbolShards {
		sh := &h.symbolShards[i]
		sh.mu.Lock()
		total += len(sh.globalTiles)
		sh.mu.Unlock()
	}
	return total
}

func (h *HeatmapEngine) recomputeGlobalTotalFFMCLocked() {
	total := 0.0
	for i := range h.symbolShards {
		sh := &h.symbolShards[i]
		sh.mu.Lock()
		for _, tilePtr := range sh.globalTiles {
			if tilePtr == nil {
				continue
			}
			total += math.Max(tilePtr.FFMC, 0)
		}
		sh.mu.Unlock()
	}
	h.sectorMu.Lock()
	h.globalTotalFFMC = total
	h.sectorMu.Unlock()
}

func (h *HeatmapEngine) setGlobalTileLocked(sh *symbolShardState, symbol string, tile HeatmapTile) {
	if existing := sh.globalTiles[symbol]; existing != nil {
		*existing = tile
		return
	}
	t := tile
	sh.globalTiles[symbol] = &t
}

func tileOrderBefore(a, b HeatmapTile) bool {
	if a.FFMC == b.FFMC {
		return a.Symbol < b.Symbol
	}
	return a.FFMC > b.FFMC
}

func (h *HeatmapEngine) reindexSectorTilesLocked(sector string, tiles []HeatmapTile) {
	idxMap := h.sectorTileIndex[sector]
	if idxMap == nil {
		idxMap = make(map[string]int, len(tiles))
		h.sectorTileIndex[sector] = idxMap
	}
	for k := range idxMap {
		delete(idxMap, k)
	}
	for i := range tiles {
		idxMap[tiles[i].Symbol] = i
	}
}

func (h *HeatmapEngine) insertSectorTileSortedLocked(sector string, tiles []HeatmapTile, tile HeatmapTile) []HeatmapTile {
	insertAt := len(tiles)
	for i := 0; i < len(tiles); i++ {
		if tileOrderBefore(tile, tiles[i]) {
			insertAt = i
			break
		}
	}
	tiles = append(tiles, HeatmapTile{})
	copy(tiles[insertAt+1:], tiles[insertAt:])
	tiles[insertAt] = tile
	h.reindexSectorTilesLocked(sector, tiles)
	return tiles
}

func (h *HeatmapEngine) removeSectorTileAtLocked(sector string, tiles []HeatmapTile, idx int) []HeatmapTile {
	if idx < 0 || idx >= len(tiles) {
		return tiles
	}
	copy(tiles[idx:], tiles[idx+1:])
	tiles = tiles[:len(tiles)-1]
	h.reindexSectorTilesLocked(sector, tiles)
	return tiles
}
func (h *HeatmapEngine) IngestRecord(record map[string]any) (HeatmapSnapshot, error) {
	snapshot, _, err := h.IngestRecordWithDeltas(record)
	return snapshot, err
}

func (h *HeatmapEngine) IngestRecordWithDeltas(record map[string]any) (HeatmapSnapshot, HeatmapDeltaBatch, error) {
	indexName := strings.TrimSpace(anyToString(record["index_name"]))
	if indexName == "" {
		atomic.AddInt64(&h.errorCount, 1)
		return HeatmapSnapshot{}, HeatmapDeltaBatch{}, errors.New("heatmap record missing index_name")
	}
	timestampMs := anyToMillis(record["timestamp"])
	if timestampMs <= 0 {
		timestampMs = time.Now().UTC().UnixMilli()
	}
	rawConstituents, ok := record["constituents"].([]any)
	if !ok || len(rawConstituents) == 0 {
		atomic.AddInt64(&h.errorCount, 1)
		return HeatmapSnapshot{}, HeatmapDeltaBatch{}, errors.New("heatmap record missing constituents")
	}

	indexKey := strings.ToUpper(indexName)

	h.stateMu.RLock()
	if prev, ok := h.latest[indexKey]; ok && prev.Timestamp > 0 && timestampMs > 0 && timestampMs < prev.Timestamp {
		h.stateMu.RUnlock()
		atomic.AddInt64(&h.staleDropCount, 1)
		return cloneSnapshot(prev), HeatmapDeltaBatch{}, nil
	}
	currentBySymbol := h.tiles[indexKey]
	h.stateMu.RUnlock()
	if currentBySymbol == nil {
		currentBySymbol = make(map[string]HeatmapTile, len(rawConstituents))
	} else {
		// Detach from shared immutable snapshot before mutating.
		currentBySymbol = cloneTileMap(currentBySymbol)
	}

	seen := make(map[string]struct{}, len(rawConstituents))
	for _, raw := range rawConstituents {
		row, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		symbol := strings.ToUpper(strings.TrimSpace(anyToString(row["symbol"])))
		if symbol == "" {
			continue
		}
		// NSE index payloads can include index-level pseudo rows (e.g. "NIFTY 50")
		// alongside stock constituents. Exclude those from heatmap tiles.
		if isIndexPseudoSymbol(symbol) {
			continue
		}

		lastPrice, ok := anyToFloatStrict(row["lastPrice"])
		if !ok || lastPrice <= 0 {
			continue
		}
		ffmc, ok := anyToFloatStrict(row["ffmc"])
		if !ok || ffmc <= 0 {
			continue
		}
		change, _ := anyToFloatStrict(row["change"])
		pChange, _ := anyToFloatStrict(row["pChange"])
		updatedAt := timestampMs
		if uv := anyToMillis(row["updated_at"]); uv > 0 {
			updatedAt = uv
		} else if uv := anyToMillis(row["updatedAt"]); uv > 0 {
			updatedAt = uv
		}

		meta, _ := row["meta"].(map[string]any)
		industry := "Others"
		if meta != nil {
			if cleaned := strings.TrimSpace(anyToString(meta["industry"])); cleaned != "" {
				industry = cleaned
			}
		}

        instrumentID := strings.TrimSpace(anyToString(row["instrument_id"]))
        if instrumentID == "" {
            instrumentID = strings.TrimSpace(anyToString(row["instrumentId"]))
        }
        if instrumentID == "" {
            instrumentID = symbol
        }
		currentBySymbol[symbol] = HeatmapTile{
            InstrumentID: instrumentID,
			Symbol:      symbol,
			Industry:    industry,
			LastPrice:   lastPrice,
			Change:      change,
			PChange:     pChange,
			UpdatedAt:   updatedAt,
			FFMC:        ffmc,
			SizeWeight:  ffmc,
			ColorScore:  clamp(pChange/10.0, -1, 1),
			ColorBucket: bucketForPChange(pChange),
		}
		seen[symbol] = struct{}{}
	}

	for symbol := range currentBySymbol {
		if _, ok := seen[symbol]; !ok {
			delete(currentBySymbol, symbol)
		}
	}

	tiles := make([]HeatmapTile, 0, len(currentBySymbol))
	var (
		sumFFMC   float64
		advances  int
		declines  int
		unchanged int
	)
	for _, tile := range currentBySymbol {
		sumFFMC += tile.FFMC
		switch {
		case tile.PChange > 0:
			advances++
		case tile.PChange < 0:
			declines++
		default:
			unchanged++
		}
		tiles = append(tiles, tile)
	}
	if len(tiles) == 0 {
		atomic.AddInt64(&h.errorCount, 1)
		return HeatmapSnapshot{}, HeatmapDeltaBatch{}, fmt.Errorf("heatmap record has no valid constituents index=%s", indexName)
	}

	if sumFFMC > 0 {
		for i := range tiles {
			tiles[i].SizeWeight = tiles[i].FFMC / sumFFMC
		}
	} else {
		eq := 1.0 / float64(len(tiles))
		for i := range tiles {
			tiles[i].SizeWeight = eq
		}
	}

	sort.Slice(tiles, func(i, j int) bool {
		if tiles[i].SizeWeight == tiles[j].SizeWeight {
			return tiles[i].Symbol < tiles[j].Symbol
		}
		return tiles[i].SizeWeight > tiles[j].SizeWeight
	})
	if h.cfg.MaxConstituents > 0 && len(tiles) > h.cfg.MaxConstituents {
		tiles = tiles[:h.cfg.MaxConstituents]
	}

	sumPChange := 0.0
	for _, tile := range tiles {
		sumPChange += tile.PChange
	}
	count := float64(len(tiles))
	if count == 0 {
		count = 1
	}

	out := HeatmapSnapshot{
		IndexName:   indexName,
		Timestamp:   timestampMs,
		GeneratedAt: time.Now().UTC().UnixMilli(),
		Tiles:       tiles,
		Summary: HeatmapSummary{
			Advances:       advances,
			Declines:       declines,
			Unchanged:      unchanged,
			AveragePChange: sumPChange / count,
			TotalFFMC:      sumFFMC,
		},
	}

	nextSeq := atomic.AddInt64(&h.deltaSeq, 1)
	out.Seq = nextSeq

	var prevSnapshot HeatmapSnapshot
	var hasPrevSnapshot bool
	currIndexTiles := currentBySymbol
	h.stateMu.Lock()
	if prev, ok := h.latest[indexKey]; ok {
		prevSnapshot = cloneSnapshot(prev)
		hasPrevSnapshot = true
	}
	h.latest[indexKey] = out
	prevIndexTiles := h.tiles[indexKey]
	h.tiles[indexKey] = currIndexTiles
	h.stateMu.Unlock()
	h.loadTilesLookupStore().StoreIndex(indexKey, currIndexTiles)

	globalDelta := h.updateGlobalTilesForIndex(indexKey, prevIndexTiles, currIndexTiles, timestampMs)
	if h.cfg.MaxGlobalSymbols > 0 && h.globalSymbolCount() > h.cfg.MaxGlobalSymbols {
		h.pruneGlobalStateBySizeLocked(h.cfg.MaxGlobalSymbols)
	}
	if nextSeq%ffmcRecomputeEverySeq == 0 {
		h.recomputeGlobalTotalFFMCLocked()
	}

	if nextSeq%500 == 0 {
		h.PruneStaleGlobalState(time.Now().UTC().Add(-24 * time.Hour).UnixMilli())
	}

	h.cacheMu.Lock()
	h.globalSectorDirty = true
	h.globalSectorVersion++
	h.latestGlobalDelta = globalDelta
	h.cacheMu.Unlock()

	// Build global sector cache asynchronously with debounce to keep ingest path lean.
	h.requestGlobalSectorBuild()

	atomic.AddInt64(&h.processedCount, 1)
	if !hasPrevSnapshot {
		// First snapshot seeds client state; do not emit deltas yet.
		return cloneSnapshot(out), HeatmapDeltaBatch{
			Type:      "delta_batch",
			Index:     out.IndexName,
			Seq:       nextSeq,
			Timestamp: out.Timestamp,
			Data:      nil,
		}, nil
	}
	batch := buildHeatmapDeltaBatch(prevSnapshot, hasPrevSnapshot, out, nextSeq)
	return cloneSnapshot(out), batch, nil
}

func (h *HeatmapEngine) Latest(indexName string) (HeatmapSnapshot, bool) {
	key := strings.ToUpper(strings.TrimSpace(indexName))
	h.stateMu.RLock()
	defer h.stateMu.RUnlock()
	v, ok := h.latest[key]
	if !ok {
		return HeatmapSnapshot{}, false
	}
	return cloneSnapshot(v), true
}

func (h *HeatmapEngine) AllLatest() map[string]HeatmapSnapshot {
	h.stateMu.RLock()
	defer h.stateMu.RUnlock()
	out := make(map[string]HeatmapSnapshot, len(h.latest))
	for k, v := range h.latest {
		out[k] = cloneSnapshot(v)
	}
	return out
}

// BuildSectorView returns a global sector view merged across all indexes.
// indexName is kept for backward compatibility and is intentionally ignored.
func (h *HeatmapEngine) BuildSectorView(indexName string) ([]SectorHeatmap, error) {
	return h.BuildGlobalSectorView()
}

func (h *HeatmapEngine) BuildGlobalSectorView() ([]SectorHeatmap, error) {
	h.cacheMu.RLock()
	if !h.globalSectorDirty && len(h.globalSectorCache) > 0 {
		cached := cloneSectorHeatmaps(h.globalSectorCache)
		h.cacheMu.RUnlock()
		return cached, nil
	}
	startVersion := h.globalSectorVersion
	h.cacheMu.RUnlock()

	h.sectorMu.RLock()
	if len(h.sectorViews) == 0 {
		h.sectorMu.RUnlock()
		return nil, errors.New("no indexes found")
	}
	totalFFMC := h.globalTotalFFMC
	resultScratch := borrowSectorHeatmapSlice(len(h.sectorViews))
	defer releaseSectorHeatmapSlice(resultScratch)
	for sector, base := range h.sectorViews {
		row := cloneSectorHeatmap(base)
		agg := h.sectorAggregates[sector]
		if totalFFMC > 0 && agg.TotalFFMC > 0 {
			row.Weight = agg.TotalFFMC / totalFFMC
		} else {
			row.Weight = 0
		}
		if agg.TotalFFMC > 0 {
			row.AvgChange = agg.WeightedPChange / agg.TotalFFMC
		} else {
			row.AvgChange = 0
		}
		row.Color = bucketForPChange(row.AvgChange)
		row.Advances = agg.Advances
		row.Declines = agg.Declines
		row.Unchanged = agg.Unchanged
		for i := range row.Tiles {
			if totalFFMC > 0 && row.Tiles[i].FFMC > 0 {
				row.Tiles[i].SizeWeight = row.Tiles[i].FFMC / totalFFMC
			} else {
				row.Tiles[i].SizeWeight = 0
			}
		}
		resultScratch = append(resultScratch, row)
	}

	// Defensive normalization to keep total sector weight stable at ~1.0 even
	// under floating-point accumulation drift.
	weightSum := 0.0
	for i := range resultScratch {
		if resultScratch[i].Weight > 0 {
			weightSum += resultScratch[i].Weight
		}
	}
	if weightSum > 0 && math.Abs(weightSum-1.0) > 1e-9 {
		for i := range resultScratch {
			if resultScratch[i].Weight > 0 {
				resultScratch[i].Weight = resultScratch[i].Weight / weightSum
			}
		}
	}
	h.sectorMu.RUnlock()

	sort.Slice(resultScratch, func(i, j int) bool {
		if resultScratch[i].Weight == resultScratch[j].Weight {
			return resultScratch[i].Sector < resultScratch[j].Sector
		}
		return resultScratch[i].Weight > resultScratch[j].Weight
	})
	result := append(make([]SectorHeatmap, 0, len(resultScratch)), resultScratch...)

	h.cacheMu.Lock()
	if h.globalSectorVersion == startVersion {
		h.globalSectorCache = cloneSectorHeatmaps(result)
		h.globalSectorDirty = false
	}
	h.cacheMu.Unlock()

	return result, nil
}

func sectorCountBucket(p float64) int {
	switch {
	case p > 0:
		return 1
	case p < 0:
		return -1
	default:
		return 0
	}
}

func (h *HeatmapEngine) sectorAggAddTile(agg sectorAggregate, tile HeatmapTile) sectorAggregate {
	ffmc := math.Max(tile.FFMC, 0)
	agg.TotalFFMC += ffmc
	agg.WeightedPChange += tile.PChange * ffmc
	switch sectorCountBucket(tile.PChange) {
	case 1:
		agg.Advances++
	case -1:
		agg.Declines++
	default:
		agg.Unchanged++
	}
	return agg
}

func (h *HeatmapEngine) sectorAggRemoveTile(agg sectorAggregate, tile HeatmapTile) sectorAggregate {
	ffmc := math.Max(tile.FFMC, 0)
	agg.TotalFFMC -= ffmc
	agg.WeightedPChange -= tile.PChange * ffmc
	switch sectorCountBucket(tile.PChange) {
	case 1:
		agg.Advances--
	case -1:
		agg.Declines--
	default:
		agg.Unchanged--
	}
	if agg.TotalFFMC < 0 {
		agg.TotalFFMC = 0
	}
	if agg.Advances < 0 {
		agg.Advances = 0
	}
	if agg.Declines < 0 {
		agg.Declines = 0
	}
	if agg.Unchanged < 0 {
		agg.Unchanged = 0
	}
	return agg
}

func (h *HeatmapEngine) recomputeSectorExtremaLocked(sector string, view *SectorHeatmap) {
	if view == nil || len(view.Tiles) == 0 {
		if view != nil {
			view.TopGainer = ""
			view.TopLoser = ""
		}
		return
	}
	g := view.Tiles[0]
	l := view.Tiles[0]
	for i := 1; i < len(view.Tiles); i++ {
		t := view.Tiles[i]
		if t.PChange > g.PChange {
			g = t
		}
		if t.PChange < l.PChange {
			l = t
		}
	}
	if len(view.Tiles) > 1 {
		view.TopGainer = g.Symbol
		view.TopLoser = l.Symbol
	} else {
		view.TopGainer = ""
		view.TopLoser = ""
	}
}

func (h *HeatmapEngine) addGlobalTileToSectorBucket(tile HeatmapTile) {
	sector := normalizeSector(tile.Industry)
	h.ensureSectorBucketSymbol(sector, tile.Symbol)
	view := h.sectorViews[sector]
	view.Sector = sector
	agg := h.sectorAggregates[sector]
	idxMap := h.sectorTileIndex[sector]
	if idxMap == nil {
		idxMap = make(map[string]int, 8)
		h.sectorTileIndex[sector] = idxMap
	}
	if idx, ok := idxMap[tile.Symbol]; ok {
		old := view.Tiles[idx]
		agg = h.sectorAggRemoveTile(agg, old)
		view.Tiles = h.removeSectorTileAtLocked(sector, view.Tiles, idx)
	}
	view.Tiles = h.insertSectorTileSortedLocked(sector, view.Tiles, tile)
	agg = h.sectorAggAddTile(agg, tile)
	h.recomputeSectorExtremaLocked(sector, &view)
	if agg.TotalFFMC > 0 {
		view.AvgChange = agg.WeightedPChange / agg.TotalFFMC
	} else {
		view.AvgChange = 0
	}
	view.Color = bucketForPChange(view.AvgChange)
	view.Advances = agg.Advances
	view.Declines = agg.Declines
	view.Unchanged = agg.Unchanged
	h.sectorViews[sector] = view
	h.sectorAggregates[sector] = agg
	h.sectorDirty[sector] = struct{}{}
}
func (h *HeatmapEngine) removeGlobalTileFromSectorBucket(tile HeatmapTile) {
	sector := normalizeSector(tile.Industry)
	bucket := h.sectorBuckets[sector]
	if len(bucket) == 0 {
		return
	}
	delete(bucket, tile.Symbol)
	view, ok := h.sectorViews[sector]
	if !ok {
		if len(bucket) == 0 {
			delete(h.sectorBuckets, sector)
			delete(h.sectorAggregates, sector)
			delete(h.sectorTileIndex, sector)
		}
		h.sectorDirty[sector] = struct{}{}
		return
	}
	idxMap := h.sectorTileIndex[sector]
	idx, hasIdx := idxMap[tile.Symbol]
	if !hasIdx {
		if len(bucket) == 0 {
			delete(h.sectorBuckets, sector)
			delete(h.sectorViews, sector)
			delete(h.sectorAggregates, sector)
			delete(h.sectorTileIndex, sector)
		}
		h.sectorDirty[sector] = struct{}{}
		return
	}
	agg := h.sectorAggregates[sector]
	old := view.Tiles[idx]
	agg = h.sectorAggRemoveTile(agg, old)
	view.Tiles = h.removeSectorTileAtLocked(sector, view.Tiles, idx)
	if len(view.Tiles) == 0 || len(bucket) == 0 {
		delete(h.sectorBuckets, sector)
		delete(h.sectorViews, sector)
		delete(h.sectorAggregates, sector)
		delete(h.sectorTileIndex, sector)
		h.sectorDirty[sector] = struct{}{}
		return
	}
	h.recomputeSectorExtremaLocked(sector, &view)
	if agg.TotalFFMC > 0 {
		view.AvgChange = agg.WeightedPChange / agg.TotalFFMC
	} else {
		view.AvgChange = 0
	}
	view.Color = bucketForPChange(view.AvgChange)
	view.Advances = agg.Advances
	view.Declines = agg.Declines
	view.Unchanged = agg.Unchanged
	h.sectorViews[sector] = view
	h.sectorAggregates[sector] = agg
	h.sectorDirty[sector] = struct{}{}
}
func normalizeSector(industry string) string {
	i := strings.ToLower(strings.TrimSpace(industry))
	if i == "" {
		return "Others"
	}

	switch {
	case containsAny(i, "bank", "financial", "finance", "insurance", "nbfc", "housing finance", "microfinance"):
		return "Banking"
	case containsAny(i, "exchange", "depositor", "clearing", "market infrastructure", "stockbroking", "data platform"):
		return "Exchange / Market Infrastructure"
	case containsAny(i, "telecom"):
		return "Telecom"
	case containsAny(i, "aerospace", "defense"):
		return "Aerospace & Defense"
	case containsAny(i, "logistics", "shipping", "railway", "wagon", "port", "airport", "transport"):
		return "Logistics & Transportation"
	case containsAny(i, "real estate", "residential commercial projects", "property"):
		return "Real Estate"
	case containsAny(i, "construction", "civil", "cement", "infrastructure"):
		return "Construction & Infrastructure"
	case containsAny(i, "steel", "aluminium", "zinc", "copper", "iron", "metal", "mining", "coal", "minerals"):
		return "Metals & Mining"
	case containsAny(i, "chemical", "agrochemical", "fertilizer", "carbon black", "petrochemical"):
		return "Chemicals"
	case containsAny(i, "oil", "gas", "energy", "refiner", "petroleum", "lpg", "cng", "png", "lng", "exploration"):
		return "Energy"
	case containsAny(i, "auto", "vehicle", "tyre", "wheel"):
		return "Auto"
	case containsAny(i, "power", "utilities", "utility", "transmission", "distribution", "electricity", "renewable"):
		return "Utilities"
	case containsAny(i, "appliances", "consumer electronics", "electrical equipment", "electricals", "durables"):
		return "Consumer Durables"
	case containsAny(i, "retail", "e-commerce", "internet", "catalogue", "hotel", "resort", "restaurant", "travel", "airline", "leisure"):
		return "Consumer Services / Retail"
	case containsAny(i, "industrial products", "industrial", "machinery", "heavy electrical equipment", "compressor", "pump", "cables", "engineering"):
		return "Capital Goods / Industrials"
	case containsAny(i, "software", "information technology", "it enabled", "it services", "computers"):
		return "IT"
	case containsAny(i, "pharma", "healthcare", "hospital", "drug"):
		return "Pharma"
	case containsAny(i, "fmcg", "consumer", "food", "beverage", "paint", "personal care", "packaged foods"):
		return "FMCG"
	default:
		return "Others"
	}
}

func containsAny(s string, terms ...string) bool {
	for _, t := range terms {
		if t != "" && strings.Contains(s, t) {
			return true
		}
	}
	return false
}

func (h *HeatmapEngine) Metrics() map[string]int64 {
	h.stateMu.RLock()
	indexesCached := len(h.latest)
	h.stateMu.RUnlock()

	return map[string]int64{
		"processed_total":  atomic.LoadInt64(&h.processedCount),
		"errors_total":     atomic.LoadInt64(&h.errorCount),
		"stale_drop_total": atomic.LoadInt64(&h.staleDropCount),
		"indexes_cached":   int64(indexesCached),
	}
}

func bucketForPChange(p float64) string {
	switch {
	case p <= -5:
		return "deep_red"
	case p <= -2:
		return "red"
	case p < 0:
		return "light_red"
	case p == 0:
		return "neutral"
	case p < 2:
		return "light_green"
	case p < 5:
		return "green"
	default:
		return "deep_green"
	}
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func anyToString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	default:
		return fmt.Sprint(v)
	}
}

func anyToFloat(v any) float64 {
	f, _ := anyToFloatStrict(v)
	return f
}

func anyToFloatStrict(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	case string:
		s := strings.TrimSpace(strings.ReplaceAll(x, ",", ""))
		if s == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return 0, false
		}
		return f, true
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func anyToMillis(v any) int64 {
	switch x := v.(type) {
	case int64:
		if x > 0 {
			return x
		}
	case int:
		if x > 0 {
			return int64(x)
		}
	case float64:
		if x > 0 {
			return int64(x)
		}
	case json.Number:
		if iv, err := x.Int64(); err == nil && iv > 0 {
			return iv
		}
		if fv, err := x.Float64(); err == nil && fv > 0 {
			return int64(fv)
		}
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0
		}
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil && iv > 0 {
			return iv
		}
		layouts := []string{
			time.RFC3339,
			"02-Jan-2006 15:04:05",
			"02-Jan-2006 15:04",
		}
		for _, layout := range layouts {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UTC().UnixMilli()
			}
		}
	}
	return 0
}

func cloneSnapshot(in HeatmapSnapshot) HeatmapSnapshot {
	out := in
	if len(in.Tiles) > 0 {
		out.Tiles = make([]HeatmapTile, len(in.Tiles))
		copy(out.Tiles, in.Tiles)
	}
	return out
}
func cloneTileMap(in map[string]HeatmapTile) map[string]HeatmapTile {
	if len(in) == 0 {
		return map[string]HeatmapTile{}
	}
	out := make(map[string]HeatmapTile, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (h *HeatmapEngine) loadTilesLookupStore() *tilesIndexStore {
	if h == nil {
		return nil
	}
	if v := h.tilesLookup.Load(); v != nil {
		if s, ok := v.(*tilesIndexStore); ok && s != nil {
			return s
		}
	}
	// Fallback path should be rare; build and publish a store snapshot from state.
	s := newTilesIndexStore()
	h.stateMu.RLock()
	for idx, indexTiles := range h.tiles {
		s.StoreIndex(idx, indexTiles)
	}
	h.stateMu.RUnlock()
	h.tilesLookup.Store(s)
	return s
}

func (h *HeatmapEngine) bumpSymbolVersionLocked(sh *symbolShardState, symbol, indexKey string) uint64 {
	versions := sh.symbolIndexVersion[symbol]
	if versions == nil {
		versions = make(map[string]uint64, 2)
		sh.symbolIndexVersion[symbol] = versions
	}
	versions[indexKey] = versions[indexKey] + 1
	return versions[indexKey]
}

func (h *HeatmapEngine) rebuildSymbolHeapLocked(sh *symbolShardState, symbol string, lookup indexTileLookupFn) {
	indexes := sh.globalTilesBySymbolIndex[symbol]
	if len(indexes) == 0 {
		delete(sh.symbolBestHeaps, symbol)
		return
	}
	versions := sh.symbolIndexVersion[symbol]
	if versions == nil {
		versions = make(map[string]uint64, len(indexes))
		sh.symbolIndexVersion[symbol] = versions
	}
	rebuilt := &symbolBestHeap{}
	heap.Init(rebuilt)
	for idx := range indexes {
		tile, ok := lookup(idx, symbol)
		if !ok {
			continue
		}
		ver := versions[idx]
		if ver == 0 {
			ver = 1
			versions[idx] = ver
		}
		heap.Push(rebuilt, symbolBestCandidate{Index: idx, UpdatedAt: tile.UpdatedAt, FFMC: tile.FFMC, Version: ver})
	}
	if rebuilt.Len() == 0 {
		delete(sh.symbolBestHeaps, symbol)
		return
	}
	sh.symbolBestHeaps[symbol] = rebuilt
}

func (h *HeatmapEngine) pushSymbolCandidateLocked(sh *symbolShardState, symbol, indexKey string, tile HeatmapTile, lookup indexTileLookupFn) {
	version := h.bumpSymbolVersionLocked(sh, symbol, indexKey)
	hp := sh.symbolBestHeaps[symbol]
	if hp == nil {
		created := &symbolBestHeap{}
		heap.Init(created)
		hp = created
		sh.symbolBestHeaps[symbol] = hp
	}
	heap.Push(hp, symbolBestCandidate{Index: indexKey, UpdatedAt: tile.UpdatedAt, FFMC: tile.FFMC, Version: version})
	if hp.Len() > symbolBestHeapSoftCap {
		h.rebuildSymbolHeapLocked(sh, symbol, lookup)
	}
}

func (h *HeatmapEngine) invalidateSymbolCandidateLocked(sh *symbolShardState, symbol, indexKey string, lookup indexTileLookupFn) {
	_ = h.bumpSymbolVersionLocked(sh, symbol, indexKey)
	hp := sh.symbolBestHeaps[symbol]
	if hp != nil && hp.Len() > symbolBestHeapSoftCap {
		h.rebuildSymbolHeapLocked(sh, symbol, lookup)
	}
}

func (h *HeatmapEngine) clearSymbolCandidateStateLocked(sh *symbolShardState, symbol string) {
	delete(sh.symbolBestHeaps, symbol)
	delete(sh.symbolIndexVersion, symbol)
}

func (h *HeatmapEngine) pickLatestTileForSymbol(sh *symbolShardState, symbol string, indexes map[string]struct{}, lookup indexTileLookupFn) (HeatmapTile, bool) {
	if len(indexes) == 0 {
		delete(sh.globalBestIndex, symbol)
		h.clearSymbolCandidateStateLocked(sh, symbol)
		return HeatmapTile{}, false
	}
	hp := sh.symbolBestHeaps[symbol]
	if hp == nil || hp.Len() == 0 {
		h.rebuildSymbolHeapLocked(sh, symbol, lookup)
		hp = sh.symbolBestHeaps[symbol]
		if hp == nil || hp.Len() == 0 {
			delete(sh.globalBestIndex, symbol)
			return HeatmapTile{}, false
		}
	}
	versions := sh.symbolIndexVersion[symbol]
	if len(versions) == 0 {
		delete(sh.globalBestIndex, symbol)
		return HeatmapTile{}, false
	}
	for hp.Len() > 0 {
		top := (*hp)[0]
		if versions[top.Index] != top.Version {
			heap.Pop(hp)
			continue
		}
		if _, ok := indexes[top.Index]; !ok {
			heap.Pop(hp)
			continue
		}
		tile, ok := lookup(top.Index, symbol)
		if !ok {
			heap.Pop(hp)
			continue
		}
		sh.globalBestIndex[symbol] = top.Index
		return tile, true
	}
	delete(sh.globalBestIndex, symbol)
	return HeatmapTile{}, false
}

func (h *HeatmapEngine) pickLatestTileForSymbolFast(sh *symbolShardState, symbol string, indexes map[string]struct{}, changedIndex string, lookup indexTileLookupFn) (HeatmapTile, bool) {
	_ = changedIndex
	return h.pickLatestTileForSymbol(sh, symbol, indexes, lookup)
}
func (h *HeatmapEngine) updateGlobalTilesForIndex(indexKey string, prev, curr map[string]HeatmapTile, defaultTimestamp int64) HeatmapDeltaBatch {
	affected := make(map[string]struct{}, len(prev)+len(curr))
	for symbol := range prev {
		affected[symbol] = struct{}{}
	}
	for symbol := range curr {
		affected[symbol] = struct{}{}
	}
	dirtySectors := make(map[string]struct{}, 4)
	deltasScratch := borrowHeatmapDeltaSlice(len(affected))
	defer releaseHeatmapDeltaSlice(deltasScratch)
	batchTimestamp := defaultTimestamp
	tilesByIndex := h.loadTilesLookupStore()
	lookup := func(indexKey, symbol string) (HeatmapTile, bool) {
		indexTiles, ok := tilesByIndex.LoadIndex(indexKey)
		if !ok {
			return HeatmapTile{}, false
		}
		tile, found := indexTiles[symbol]
		return tile, found
	}

	for symbol := range affected {
		sh := h.symbolShard(symbol)
		sh.mu.Lock()

		prevGlobalPtr, hadPrevGlobal := sh.globalTiles[symbol]
		var prevGlobal HeatmapTile
		if hadPrevGlobal && prevGlobalPtr != nil {
			prevGlobal = *prevGlobalPtr
		}

		perIndex := sh.globalTilesBySymbolIndex[symbol]
		if perIndex == nil {
			perIndex = make(map[string]struct{}, 2)
			sh.globalTilesBySymbolIndex[symbol] = perIndex
		}
		if currTile, ok := curr[symbol]; ok {
			perIndex[indexKey] = struct{}{}
			h.pushSymbolCandidateLocked(sh, symbol, indexKey, currTile, lookup)
		} else {
			delete(perIndex, indexKey)
			h.invalidateSymbolCandidateLocked(sh, symbol, indexKey, lookup)
		}

		hasCurrGlobal := false
		var currGlobal HeatmapTile
		if len(perIndex) == 0 {
			delete(sh.globalTilesBySymbolIndex, symbol)
			delete(sh.globalTiles, symbol)
			delete(sh.globalBestIndex, symbol)
			h.clearSymbolCandidateStateLocked(sh, symbol)
		} else if best, ok := h.pickLatestTileForSymbolFast(sh, symbol, perIndex, indexKey, lookup); ok {
			h.setGlobalTileLocked(sh, symbol, best)
			currGlobal = best
			hasCurrGlobal = true
		}
		sh.mu.Unlock()

		h.sectorMu.Lock()
		if hadPrevGlobal {
			h.globalTotalFFMC -= math.Max(prevGlobal.FFMC, 0)
			dirtySectors[normalizeSector(prevGlobal.Industry)] = struct{}{}
		}
		if hasCurrGlobal {
			h.globalTotalFFMC += math.Max(currGlobal.FFMC, 0)
			dirtySectors[normalizeSector(currGlobal.Industry)] = struct{}{}
		}
		if h.globalTotalFFMC < 0 {
			h.globalTotalFFMC = 0
		}

		if hadPrevGlobal && hasCurrGlobal {
			prevSector := normalizeSector(prevGlobal.Industry)
			currSector := normalizeSector(currGlobal.Industry)
			if prevSector == currSector {
				h.addGlobalTileToSectorBucket(currGlobal)
			} else {
				h.removeGlobalTileFromSectorBucket(prevGlobal)
				h.addGlobalTileToSectorBucket(currGlobal)
			}
		} else if hadPrevGlobal {
			h.removeGlobalTileFromSectorBucket(prevGlobal)
		} else if hasCurrGlobal {
			h.addGlobalTileToSectorBucket(currGlobal)
		}
		h.sectorMu.Unlock()

		if hadPrevGlobal && prevGlobal.UpdatedAt > batchTimestamp {
			batchTimestamp = prevGlobal.UpdatedAt
		}
		if hasCurrGlobal && currGlobal.UpdatedAt > batchTimestamp {
			batchTimestamp = currGlobal.UpdatedAt
		}

		delta := HeatmapDelta{Symbol: symbol}
		switch {
		case !hadPrevGlobal && hasCurrGlobal:
            delta.InstrumentID = currGlobal.InstrumentID
			delta.LastPrice = float64Ptr(currGlobal.LastPrice)
			delta.PChange = float64Ptr(currGlobal.PChange)
			delta.ColorBucket = currGlobal.ColorBucket
			deltasScratch = append(deltasScratch, delta)
		case hadPrevGlobal && !hasCurrGlobal:
			delta.Deleted = true
			deltasScratch = append(deltasScratch, delta)
		case hadPrevGlobal && hasCurrGlobal:
			if !heatmapTileChanged(prevGlobal, currGlobal) {
				continue
			}
			changed := false
			if !heatmapNearlyEqual(prevGlobal.LastPrice, currGlobal.LastPrice) {
				delta.LastPrice = float64Ptr(currGlobal.LastPrice)
				changed = true
			}
			if !heatmapNearlyEqual(prevGlobal.PChange, currGlobal.PChange) {
				delta.PChange = float64Ptr(currGlobal.PChange)
				changed = true
			}
			if prevGlobal.ColorBucket != currGlobal.ColorBucket {
				delta.ColorBucket = currGlobal.ColorBucket
				changed = true
			}
			if changed {
				deltasScratch = append(deltasScratch, delta)
			}
		}
	}

	h.sectorMu.Lock()
	for sector := range dirtySectors {
		h.sectorDirty[sector] = struct{}{}
	}
	h.sectorMu.Unlock()

	if batchTimestamp <= 0 {
		batchTimestamp = time.Now().UTC().UnixMilli()
	}
	if len(deltasScratch) == 0 {
		return HeatmapDeltaBatch{Type: "global_delta", Index: "GLOBAL", Seq: atomic.LoadInt64(&h.globalDeltaSeq), Timestamp: batchTimestamp, Data: nil}
	}
	sort.Slice(deltasScratch, func(i, j int) bool {
		ii := heatmapDeltaImpact(deltasScratch[i])
		ij := heatmapDeltaImpact(deltasScratch[j])
		if ii == ij {
			return deltasScratch[i].Symbol < deltasScratch[j].Symbol
		}
		return ii > ij
	})
	deltas := append(make([]HeatmapDelta, 0, len(deltasScratch)), deltasScratch...)
	seq := atomic.AddInt64(&h.globalDeltaSeq, 1)
	return HeatmapDeltaBatch{Type: "global_delta", Index: "GLOBAL", Seq: seq, Timestamp: batchTimestamp, Data: deltas}
}
func (h *HeatmapEngine) ensureSectorBucketSymbol(sector, symbol string) {
	bucket := h.sectorBuckets[sector]
	if bucket == nil {
		bucket = make(map[string]struct{}, 8)
		h.sectorBuckets[sector] = bucket
	}
	bucket[symbol] = struct{}{}
}

func (h *HeatmapEngine) rebuildDirtySectorViewsLocked(dirtySectors map[string]struct{}) {
	// Sector state is maintained incrementally on each tile add/remove/update.
	_ = dirtySectors
}
func (h *HeatmapEngine) LatestGlobalDelta() (HeatmapDeltaBatch, bool) {
	h.cacheMu.RLock()
	defer h.cacheMu.RUnlock()
	if strings.TrimSpace(h.latestGlobalDelta.Type) == "" {
		return HeatmapDeltaBatch{}, false
	}
	out := h.latestGlobalDelta
	out.Data = cloneHeatmapDeltas(out.Data)
	return out, true
}
func (h *HeatmapEngine) PruneStaleGlobalState(cutoffMs int64) int {
	if cutoffMs <= 0 {
		return 0
	}
	removed := 0
	dirtySectors := make(map[string]struct{}, 8)
	tilesByIndex := h.loadTilesLookupStore()
	lookup := func(indexKey, symbol string) (HeatmapTile, bool) {
		indexTiles, ok := tilesByIndex.LoadIndex(indexKey)
		if !ok {
			return HeatmapTile{}, false
		}
		tile, found := indexTiles[symbol]
		return tile, found
	}

	for i := range h.symbolShards {
		sh := &h.symbolShards[i]
		sh.mu.Lock()
		for symbol, perIndex := range sh.globalTilesBySymbolIndex {
			for idx := range perIndex {
				tile, ok := lookup(idx, symbol)
				if !ok || (tile.UpdatedAt > 0 && tile.UpdatedAt < cutoffMs) {
					delete(perIndex, idx)
					h.invalidateSymbolCandidateLocked(sh, symbol, idx, lookup)
				}
			}
			if len(perIndex) == 0 {
				var oldTile HeatmapTile
				hadOld := false
				if oldPtr, ok := sh.globalTiles[symbol]; ok && oldPtr != nil {
					oldTile = *oldPtr
					hadOld = true
				}
				delete(sh.globalTiles, symbol)
				delete(sh.globalBestIndex, symbol)
				delete(sh.globalTilesBySymbolIndex, symbol)
				h.clearSymbolCandidateStateLocked(sh, symbol)
				removed++
				if hadOld {
					h.sectorMu.Lock()
					dirtySectors[normalizeSector(oldTile.Industry)] = struct{}{}
					h.globalTotalFFMC -= math.Max(oldTile.FFMC, 0)
					if h.globalTotalFFMC < 0 {
						h.globalTotalFFMC = 0
					}
					h.removeGlobalTileFromSectorBucket(oldTile)
					h.sectorMu.Unlock()
				}
				continue
			}

			if best, ok := h.pickLatestTileForSymbol(sh, symbol, perIndex, lookup); ok {
				oldPtr, hadOld := sh.globalTiles[symbol]
				var oldGlobal HeatmapTile
				hadOldGlobal := hadOld && oldPtr != nil
				if hadOldGlobal {
					oldGlobal = *oldPtr
				}
				h.setGlobalTileLocked(sh, symbol, best)
				h.sectorMu.Lock()
				if hadOldGlobal {
					oldSector := normalizeSector(oldGlobal.Industry)
					newSector := normalizeSector(best.Industry)
					h.globalTotalFFMC -= math.Max(oldGlobal.FFMC, 0)
					h.globalTotalFFMC += math.Max(best.FFMC, 0)
					if h.globalTotalFFMC < 0 {
						h.globalTotalFFMC = 0
					}
					dirtySectors[oldSector] = struct{}{}
					dirtySectors[newSector] = struct{}{}
					if oldSector != newSector {
						h.removeGlobalTileFromSectorBucket(oldGlobal)
						h.addGlobalTileToSectorBucket(best)
					} else {
						h.addGlobalTileToSectorBucket(best)
					}
				} else {
					h.globalTotalFFMC += math.Max(best.FFMC, 0)
					if h.globalTotalFFMC < 0 {
						h.globalTotalFFMC = 0
					}
					dirtySectors[normalizeSector(best.Industry)] = struct{}{}
					h.addGlobalTileToSectorBucket(best)
				}
				h.sectorMu.Unlock()
			}
		}
		sh.mu.Unlock()
	}

	h.sectorMu.Lock()
	for sector := range dirtySectors {
		h.sectorDirty[sector] = struct{}{}
	}
	h.rebuildDirtySectorViewsLocked(dirtySectors)
	h.sectorMu.Unlock()

	if len(dirtySectors) > 0 {
		h.cacheMu.Lock()
		h.globalSectorDirty = true
		h.globalSectorVersion++
		h.cacheMu.Unlock()
	}
	return removed
}
func (h *HeatmapEngine) pruneGlobalStateBySizeLocked(limit int) int {
	if limit <= 0 || h.globalSymbolCount() <= limit {
		return 0
	}
	type symbolAge struct {
		symbol    string
		updatedAt int64
		shard     int
	}
	ages := make([]symbolAge, 0, h.globalSymbolCount())
	for i := range h.symbolShards {
		sh := &h.symbolShards[i]
		sh.mu.Lock()
		for symbol, tilePtr := range sh.globalTiles {
			updatedAt := int64(0)
			if tilePtr != nil {
				updatedAt = tilePtr.UpdatedAt
			}
			ages = append(ages, symbolAge{symbol: symbol, updatedAt: updatedAt, shard: i})
		}
		sh.mu.Unlock()
	}
	sort.Slice(ages, func(i, j int) bool {
		if ages[i].updatedAt == ages[j].updatedAt {
			return ages[i].symbol < ages[j].symbol
		}
		return ages[i].updatedAt < ages[j].updatedAt
	})
	removeCount := len(ages) - limit
	if removeCount <= 0 {
		return 0
	}
	removed := 0
	dirtySectors := make(map[string]struct{}, 8)
	for i := 0; i < removeCount; i++ {
		age := ages[i]
		sh := &h.symbolShards[age.shard]
		sh.mu.Lock()
		tilePtr, ok := sh.globalTiles[age.symbol]
		if ok {
			delete(sh.globalTiles, age.symbol)
			delete(sh.globalTilesBySymbolIndex, age.symbol)
			delete(sh.globalBestIndex, age.symbol)
			h.clearSymbolCandidateStateLocked(sh, age.symbol)
		}
		sh.mu.Unlock()
		if !ok {
			continue
		}
		if tilePtr != nil {
			h.sectorMu.Lock()
			dirtySectors[normalizeSector(tilePtr.Industry)] = struct{}{}
			h.globalTotalFFMC -= math.Max(tilePtr.FFMC, 0)
			if h.globalTotalFFMC < 0 {
				h.globalTotalFFMC = 0
			}
			h.removeGlobalTileFromSectorBucket(*tilePtr)
			h.sectorMu.Unlock()
		}
		removed++
	}
	h.sectorMu.Lock()
	for sector := range dirtySectors {
		h.sectorDirty[sector] = struct{}{}
	}
	h.rebuildDirtySectorViewsLocked(dirtySectors)
	h.sectorMu.Unlock()
	return removed
}
func cloneSectorHeatmaps(in []SectorHeatmap) []SectorHeatmap {
	if len(in) == 0 {
		return nil
	}
	out := make([]SectorHeatmap, len(in))
	for i := range in {
		out[i] = in[i]
		if len(in[i].Tiles) > 0 {
			out[i].Tiles = make([]HeatmapTile, len(in[i].Tiles))
			copy(out[i].Tiles, in[i].Tiles)
		}
	}
	return out
}
func cloneSectorHeatmap(in SectorHeatmap) SectorHeatmap {
	out := in
	if len(in.Tiles) > 0 {
		out.Tiles = make([]HeatmapTile, len(in.Tiles))
		copy(out.Tiles, in.Tiles)
	}
	return out
}
func cloneHeatmapDeltas(in []HeatmapDelta) []HeatmapDelta {
	if len(in) == 0 {
		return nil
	}
	out := make([]HeatmapDelta, len(in))
	for i := range in {
		out[i] = in[i]
		if in[i].LastPrice != nil {
			v := *in[i].LastPrice
			out[i].LastPrice = &v
		}
		if in[i].PChange != nil {
			v := *in[i].PChange
			out[i].PChange = &v
		}
	}
	return out
}

func float64Ptr(v float64) *float64 {
	vv := v
	return &vv
}
func buildHeatmapDeltaBatch(prev HeatmapSnapshot, hasPrev bool, curr HeatmapSnapshot, seq int64) HeatmapDeltaBatch {
	currBySymbol := make(map[string]HeatmapTile, len(curr.Tiles))
	for _, tile := range curr.Tiles {
		symbol := strings.ToUpper(strings.TrimSpace(tile.Symbol))
		if symbol == "" {
			continue
		}
		tile.Symbol = symbol
		currBySymbol[symbol] = tile
	}
	if len(currBySymbol) == 0 {
		return HeatmapDeltaBatch{
			Type:      "delta_batch",
			Index:     curr.IndexName,
			Seq:       seq,
			Timestamp: curr.Timestamp,
			Data:      nil,
		}
	}

	prevBySymbol := map[string]HeatmapTile{}
	if hasPrev {
		prevBySymbol = make(map[string]HeatmapTile, len(prev.Tiles))
		for _, tile := range prev.Tiles {
			symbol := strings.ToUpper(strings.TrimSpace(tile.Symbol))
			if symbol == "" {
				continue
			}
			tile.Symbol = symbol
			prevBySymbol[symbol] = tile
		}
	}

	deltasScratch := borrowHeatmapDeltaSlice(len(currBySymbol))
	defer releaseHeatmapDeltaSlice(deltasScratch)
	for symbol, currTile := range currBySymbol {
		prevTile, ok := prevBySymbol[symbol]
		delta := HeatmapDelta{Symbol: symbol}
		if !ok {
            delta.InstrumentID = currTile.InstrumentID
			delta.LastPrice = float64Ptr(currTile.LastPrice)
			delta.PChange = float64Ptr(currTile.PChange)
			delta.ColorBucket = currTile.ColorBucket
			deltasScratch = append(deltasScratch, delta)
			continue
		}
		changed := false
		if !heatmapNearlyEqual(prevTile.LastPrice, currTile.LastPrice) {
			delta.LastPrice = float64Ptr(currTile.LastPrice)
			changed = true
		}
		if !heatmapNearlyEqual(prevTile.PChange, currTile.PChange) {
			delta.PChange = float64Ptr(currTile.PChange)
			changed = true
		}
		if prevTile.ColorBucket != currTile.ColorBucket {
			delta.ColorBucket = currTile.ColorBucket
			changed = true
		}
		if changed {
			deltasScratch = append(deltasScratch, delta)
		}
	}
	for symbol := range prevBySymbol {
		if _, ok := currBySymbol[symbol]; ok {
			continue
		}
		deltasScratch = append(deltasScratch, HeatmapDelta{Symbol: symbol, Deleted: true})
	}
	if len(deltasScratch) == 0 {
		return HeatmapDeltaBatch{
			Type:      "delta_batch",
			Index:     curr.IndexName,
			Seq:       seq,
			Timestamp: curr.Timestamp,
			Data:      nil,
		}
	}
	sort.Slice(deltasScratch, func(i, j int) bool {
		ii := heatmapDeltaImpact(deltasScratch[i])
		ij := heatmapDeltaImpact(deltasScratch[j])
		if ii == ij {
			return deltasScratch[i].Symbol < deltasScratch[j].Symbol
		}
		return ii > ij
	})
	deltas := append(make([]HeatmapDelta, 0, len(deltasScratch)), deltasScratch...)
	return HeatmapDeltaBatch{
		Type:      "delta_batch",
		Index:     curr.IndexName,
		Seq:       seq,
		Timestamp: curr.Timestamp,
		Data:      deltas,
	}
}

func heatmapDeltaImpact(delta HeatmapDelta) float64 {
	if delta.Deleted {
		// Deletions should be applied first to prevent stale symbols lingering.
		return 999
	}
	if delta.PChange != nil {
		return math.Abs(*delta.PChange)
	}
	return 0
}
func heatmapTileChanged(prev, curr HeatmapTile) bool {
	if prev.InstrumentID != curr.InstrumentID || prev.Symbol != curr.Symbol || prev.Industry != curr.Industry || prev.ColorBucket != curr.ColorBucket {
		return true
	}
	if !heatmapNearlyEqual(prev.LastPrice, curr.LastPrice) {
		return true
	}
	if !heatmapNearlyEqual(prev.Change, curr.Change) {
		return true
	}
	if !heatmapNearlyEqual(prev.PChange, curr.PChange) {
		return true
	}
	if !heatmapNearlyEqual(prev.SizeWeight, curr.SizeWeight) {
		return true
	}
	if !heatmapNearlyEqual(prev.ColorScore, curr.ColorScore) {
		return true
	}
	return false
}

func heatmapNearlyEqual(a, b float64) bool {
	const eps = 1e-9
	return math.Abs(a-b) <= eps
}



func isIndexPseudoSymbol(symbol string) bool {
	s := strings.ToUpper(strings.TrimSpace(symbol))
	if s == "" {
		return false
	}
	return strings.HasPrefix(s, "NIFTY ")
}

func borrowHeatmapDeltaSlice(sizeHint int) []HeatmapDelta {
	bufPtr := heatmapDeltaSlicePool.Get().(*[]HeatmapDelta)
	buf := (*bufPtr)[:0]
	if sizeHint > 0 && cap(buf) < sizeHint {
		buf = make([]HeatmapDelta, 0, sizeHint)
	}
	return buf
}

func releaseHeatmapDeltaSlice(buf []HeatmapDelta) {
	if cap(buf) > 4096 {
		return
	}
	buf = buf[:0]
	heatmapDeltaSlicePool.Put(&buf)
}

func borrowSectorHeatmapSlice(sizeHint int) []SectorHeatmap {
	bufPtr := heatmapSectorSlicePool.Get().(*[]SectorHeatmap)
	buf := (*bufPtr)[:0]
	if sizeHint > 0 && cap(buf) < sizeHint {
		buf = make([]SectorHeatmap, 0, sizeHint)
	}
	return buf
}

func releaseSectorHeatmapSlice(buf []SectorHeatmap) {
	if cap(buf) > 1024 {
		return
	}
	buf = buf[:0]
	heatmapSectorSlicePool.Put(&buf)
}

