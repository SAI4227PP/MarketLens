package calendareventsengine

import (
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type NSECalendarEngineConfig struct {
	BaseURL             string
	SiteURL             string
	UserAgent           string
	RequestTimeout      time.Duration
	RequestInterval     time.Duration
	RefreshInterval     time.Duration
}

type CalendarEvent struct {
	EventID         string   `json:"eventId"`
	InstrumentID    string   `json:"instrumentId"`
	Exchange        string   `json:"exchange"`
	Symbol          string   `json:"symbol"`
	Name            string   `json:"name"`
	Sector          string   `json:"sector"`
	EventType       string   `json:"eventType"`
	EventCategory   string   `json:"eventCategory"`
	Date            *string  `json:"date"`
	EventTimestamp  int64    `json:"eventTimestamp"`
	EventTime       string   `json:"eventTime"`
	Headline        string   `json:"headline"`
	ShortTitle      string   `json:"shortTitle"`
	DisplayDate     string   `json:"displayDate"`
	EventGroup      string   `json:"eventGroup"`
	Description     string   `json:"description"`
	AnnouncementText *string `json:"announcementText"`
	AttachmentURL   *string  `json:"attachmentUrl"`
	EventSubtype    *string  `json:"eventSubtype"`
	ExDate          *string  `json:"exDate"`
	RecordDate      *string  `json:"recordDate"`
	Value           *float64 `json:"value"`
	Currency        string   `json:"currency"`
	Ratio           *string  `json:"ratio"`
	FaceValue       any      `json:"faceValue"`
	IsImportant     bool     `json:"isImportant"`
	ImportanceScore int      `json:"importanceScore"`
	IsUpcoming      bool     `json:"isUpcoming"`
	DaysToEvent     int      `json:"daysToEvent"`
	Source          string   `json:"source"`
	RawType         string   `json:"rawType"`
	SeqID           *string  `json:"seqId"`
	Hash            string   `json:"-"`
}

func (e CalendarEvent) MarshalJSON() ([]byte, error) {
	base := map[string]any{
		"eventId":         e.EventID,
		"instrumentId":    e.InstrumentID,
		"exchange":        e.Exchange,
		"symbol":          e.Symbol,
		"name":            e.Name,
		"sector":          e.Sector,
		"eventType":       e.EventType,
		"eventCategory":   e.EventCategory,
		"eventTimestamp":  e.EventTimestamp,
		"eventTime":       e.EventTime,
		"headline":        e.Headline,
		"shortTitle":      e.ShortTitle,
		"displayDate":     e.DisplayDate,
		"eventGroup":      e.EventGroup,
		"description":     e.Description,
		"currency":        e.Currency,
		"isImportant":     e.IsImportant,
		"importanceScore": e.ImportanceScore,
		"isUpcoming":      e.IsUpcoming,
		"daysToEvent":     e.DaysToEvent,
		"source":          e.Source,
		"rawType":         e.RawType,
	}
	if e.Date != nil {
		base["date"] = *e.Date
	}
	if e.AnnouncementText != nil {
		base["attchmntText"] = *e.AnnouncementText
	}
	if e.AttachmentURL != nil {
		base["attchmntFile"] = *e.AttachmentURL
	}
	if e.EventSubtype != nil {
		base["eventSubtype"] = *e.EventSubtype
	}
	if e.ExDate != nil {
		base["exDate"] = *e.ExDate
	}
	if e.RecordDate != nil {
		base["recordDate"] = *e.RecordDate
	}
	if e.Value != nil {
		base["value"] = *e.Value
	}
	if e.Ratio != nil {
		base["ratio"] = *e.Ratio
	}
	if e.FaceValue != nil {
		base["faceValue"] = e.FaceValue
	}
	if e.SeqID != nil {
		base["seqId"] = *e.SeqID
	}

	return json.Marshal(base)
}

type NSECalendarEngine struct {
	cfg         NSECalendarEngineConfig
	client      *http.Client
	rateTicker  *time.Ticker
	rateLimiter <-chan time.Time
	rateStop    chan struct{}
	closeOnce   sync.Once
	lastWarmup  time.Time
	lastWarmupUnixNano int64
	warmupMu    sync.Mutex
	fetchMu     sync.Mutex
	eventMu            sync.RWMutex
	eventIndex         map[string]*CalendarEvent
	lastFetchTime      time.Time
	responseHashMu     sync.Mutex
	lastResponseHashByEndpoint map[string]string
	sectorMu    sync.RWMutex
	sectorCache map[string]string
	kafkaMu     sync.RWMutex
	kafkaJSONPublisher func(context.Context, any, string, string) error
	kafkaChannel string
	kafkaAnnouncementsChannel string
	kafkaActionsChannel       string
}

type calendarDeletedEvent struct {
	EventID string
	RawType string
	Symbol  string
}

const (
	RawTypeAnnouncement = "corporate_announcements"
	RawTypeAction       = "corporate_actions"
)

type ChangeSet struct {
	Added   []CalendarEvent `json:"added"`
	Updated []CalendarEvent `json:"updated"`
}

func init() {
	rand.Seed(time.Now().UnixNano())
}

func NewNSECalendarEngineWithConfig(cfg NSECalendarEngineConfig) *NSECalendarEngine {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://www.nseindia.com/api"
	}
	if cfg.SiteURL == "" {
		cfg.SiteURL = "https://www.nseindia.com"
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 20 * time.Second
	}
	if cfg.RequestInterval <= 0 {
		cfg.RequestInterval = 1 * time.Second
	}
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 8 * time.Hour
	}

	jar, _ := cookiejar.New(nil)
	client := &http.Client{
		Timeout: cfg.RequestTimeout,
		Jar:     jar,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   20,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ForceAttemptHTTP2:     true,
		},
	}

	ticker := time.NewTicker(cfg.RequestInterval)
	rateStop := make(chan struct{})
	rateLimiter := make(chan time.Time, 1)
	go func() {
		for {
			select {
			case <-ticker.C:
				select {
				case rateLimiter <- time.Now():
				default:
				}
			case <-rateStop:
				return
			}
		}
	}()
	select {
	case rateLimiter <- time.Now():
	default:
	}

	return &NSECalendarEngine{
		cfg:         cfg,
		client:      client,
		rateTicker:  ticker,
		rateLimiter: rateLimiter,
		rateStop:    rateStop,
		eventIndex:  make(map[string]*CalendarEvent, 4096),
		lastResponseHashByEndpoint: make(map[string]string, 8),
		sectorCache: make(map[string]string, 1024),
		kafkaChannel: "calendar_events",
		kafkaAnnouncementsChannel: "calendar_announcements",
		kafkaActionsChannel:       "calendar_actions",
	}
}

func (n *NSECalendarEngine) Close() error {
	n.closeOnce.Do(func() {
		if n.rateStop != nil {
			close(n.rateStop)
		}
		if n.rateTicker != nil {
			n.rateTicker.Stop()
		}
	})
	return nil
}

func (n *NSECalendarEngine) FetchCorporateCalendar(ctx context.Context, date, from, to, symbol, eventTypeFilter string) (map[string]any, error) {
	fromTS, toTS := normalizeRangeOrDate(date, from, to)
	query := strings.TrimSpace(symbol)
	qLower := strings.ToLower(query)
	symbol = normalizeNSESymbol(symbol)
	eventTypeFilter = normalizeNSEEventTypeFilter(eventTypeFilter)

	nowUTC := time.Now().UTC()
	if n.shouldRefreshCalendar(nowUTC) {
		refreshErr := func() error {
			n.fetchMu.Lock()
			defer n.fetchMu.Unlock()

			refreshNow := time.Now().UTC()
			if !n.shouldRefreshCalendar(refreshNow) {
				return nil
			}

			rawRows, err := n.fetchCalendarRows(ctx)
			if err != nil {
				return err
			}
			if rawRows == nil {
				n.eventMu.Lock()
				n.lastFetchTime = refreshNow
				n.eventMu.Unlock()
				return nil
			}
			nowDayUTC := refreshNow.Truncate(24 * time.Hour)
			incomingRows := make([]CalendarEvent, 0, len(rawRows))
			seenEventIDs := make(map[string]struct{}, len(rawRows))
			sectorBySymbol := make(map[string]string, 256)
			getSector := func(sym string, row map[string]any) string {
				if sector, ok := sectorBySymbol[sym]; ok {
					return sector
				}
				sector := n.resolveSector(ctx, sym, row)
				sectorBySymbol[sym] = sector
				return sector
			}
			for _, r := range rawRows {
		rawSource := nseRawSourceFromRow(r)
		announcement := nseAnnouncementTextFromRow(r)
		desc := strings.TrimSpace(asAnyString(firstNonEmptyAny(r, "desc", "subject", "purpose", "announcementType")))
		subtype := strings.ToLower(announcement)
		isCorporateAction := rawSource == "nse_corporate_actions"

		eventDate, eventTS, eventClock := parseNSEEventDateAndTimestamp(r)
		if eventDate == "" {
			continue
		}
		ets, parseErr := time.Parse("2006-01-02", eventDate)
		if parseErr != nil {
			continue
		}

		sym := normalizeNSESymbol(asAnyString(firstNonEmptyAny(r, "symbol", "sm_name", "symbolName")))
		companyName := asAnyString(firstNonEmptyAny(r, "companyName", "sm_name", "comp", "name"))
		companyLower := strings.ToLower(companyName)
		if strings.HasSuffix(sym, "GS") || strings.Contains(companyLower, "government") {
			continue
		}
		if symbol != "" {
			if sym != symbol && !strings.Contains(companyLower, qLower) {
				continue
			}
		}
		eventDayUTC := ets.Truncate(24 * time.Hour)
		daysToEvent := int(eventDayUTC.Sub(nowDayUTC).Hours() / 24)
		sector := getSector(sym, r)

		if isCorporateAction {
			subject := strings.TrimSpace(asAnyString(firstNonEmptyAny(r, "subject", "purpose", "desc", "announcementType")))
			eventType := classifyCorporateAction(subject)
			if eventTypeFilter != "all" && eventType != eventTypeFilter {
				continue
			}
			exDate := normalizeNSEDate(asAnyString(firstNonEmptyAny(r, "exDate", "ex_date", "date", "recordDate")))
			if exDate == "" {
				exDate = eventDate
			}
			recordDate := normalizeNSEDate(asAnyString(firstNonEmptyAny(r, "recordDate", "record_date", "recDate", "date", "exDate")))
			if recordDate == "" {
				recordDate = exDate
			}
			caEventTS := eventTS
			if caEventTS == 0 {
				if t, err := time.Parse("2006-01-02", exDate); err == nil {
					caEventTS = t.UnixMilli()
				}
			}
			caSeqID := extractSeqID(r)
			eventID := buildCalendarEventID(sym, eventType, exDate, caSeqID, subject+exDate+recordDate)
			if _, exists := seenEventIDs[eventID]; exists {
				continue
			}
			seenEventIDs[eventID] = struct{}{}
			value := extractValue(subject)
			ratio := strings.TrimSpace(caRatioRegex.FindString(subject))
			var ratioValue *string
			if ratio != "" {
				ratioCopy := ratio
				ratioValue = &ratioCopy
			}
			exDateCopy := exDate
			recordDateCopy := recordDate
			importanceScore := eventTypePriority(eventType) + 2
			row := CalendarEvent{
				EventID:         eventID,
				Exchange:        "NSE",
				Symbol:          sym,
				Name:            companyName,
				Sector:          sector,
				EventType:       eventType,
				EventCategory:   "corporate_action",
				Date:            &exDateCopy,
				EventTimestamp:  caEventTS,
				EventTime:       "UNKNOWN",
				Headline:        buildCAHeadline(eventType, value, ratio, sym),
				ShortTitle:      strings.ToUpper(eventType),
				DisplayDate:     exDate,
				EventGroup:      getEventGroup(daysToEvent),
				Description:     subject,
				AnnouncementText: nil,
				AttachmentURL:   nil,
				EventSubtype:    nil,
				ExDate:          &exDateCopy,
				RecordDate:      &recordDateCopy,
				Value:           value,
				Currency:        resolveCurrency(sym),
				Ratio:           ratioValue,
				FaceValue:       extractFaceValue(r),
				IsImportant:     eventType == "earnings" || eventType == "dividend" || eventType == "bonus" || eventType == "split",
				ImportanceScore: importanceScore,
				IsUpcoming:      ets.After(refreshNow),
				DaysToEvent:     daysToEvent,
				Source:          "nse",
				RawType:         RawTypeAction,
				SeqID:           stringPtrOrNil(caSeqID),
			}
			incomingRows = append(incomingRows, row)
			continue
		}

		eventType := classifyAnnouncement(desc, announcement)
		if eventTypeFilter != "all" && eventType != eventTypeFilter {
			continue
		}
		descLower := strings.ToLower(desc)
		if eventType == "announcement" {
			continue
		}
		if strings.Contains(descLower, "newspaper") || strings.Contains(descLower, "trading window") {
			continue
		}
		timeClass := mapNSETimeClassFromClock(eventClock, asAnyString(firstNonEmptyAny(r, "time", "bm_desc", "timing")))
		eventCategory := mapNSEEventCategory(eventType)
		seqID := extractSeqID(r)
		annEventTS := eventTS
		if annEventTS == 0 {
			annEventTS = ets.UnixMilli()
		}
		eventID := buildCalendarEventID(sym, eventType, eventDate, seqID, desc+announcement)
		if _, exists := seenEventIDs[eventID]; exists {
			continue
		}
		seenEventIDs[eventID] = struct{}{}
		dateCopy := eventDate
		attachment := extractAttachmentURL(r)
		description := desc
		if description == "" {
			description = announcement
		}

		var announcementPtr *string
		if announcement != "" {
			announcementCopy := announcement
			announcementPtr = &announcementCopy
		}
		var attachmentPtr *string
		if attachment != "" {
			attachmentCopy := attachment
			attachmentPtr = &attachmentCopy
		}
		var subtypePtr *string
		if subtype != "" {
			subtypeCopy := subtype
			subtypePtr = &subtypeCopy
		}
		var seqPtr *string
		if seqID != "" {
			seqCopy := seqID
			seqPtr = &seqCopy
		}

		importanceScore := eventTypePriority(eventType)
		if eventType == "earnings" || eventType == "dividend" {
			importanceScore += 2
		}

		row := CalendarEvent{
			EventID:          eventID,
			Exchange:         "NSE",
			Symbol:           sym,
			Name:             companyName,
			Sector:           sector,
			EventType:        eventType,
			EventCategory:    eventCategory,
			Date:             &dateCopy,
			EventTimestamp:   annEventTS,
			EventTime:        timeClass,
			Headline:         buildHeadline(eventType, announcement, sym),
			ShortTitle:       strings.ToUpper(eventType),
			DisplayDate:      eventDate,
			EventGroup:       getEventGroup(daysToEvent),
			Description:      description,
			AnnouncementText: announcementPtr,
			AttachmentURL:    attachmentPtr,
			EventSubtype:     subtypePtr,
			ExDate:           nil,
			RecordDate:       nil,
			Value:            nil,
			Currency:         resolveCurrency(sym),
			Ratio:            nil,
			FaceValue:        nil,
			IsImportant:      eventType == "earnings" || eventType == "dividend" || eventType == "bonus" || eventType == "split",
			ImportanceScore:  importanceScore,
			IsUpcoming:       ets.After(refreshNow),
			DaysToEvent:      daysToEvent,
			Source:           "nse",
			RawType:          RawTypeAnnouncement,
			SeqID:            seqPtr,
		}
		incomingRows = append(incomingRows, row)
	}

			changes, _, _, _ := n.mergeIndexedEvents(incomingRows)
			var deletedEvents []calendarDeletedEvent
			if len(incomingRows) > 0 {
				deletedEvents = n.cleanupOldEvents()
			}
			if err := n.publishCalendarUpdate(ctx, changes, deletedEvents, refreshNow); err != nil {
				return err
			}
			return nil
		}()
		if refreshErr != nil {
			return nil, refreshErr
		}
	}

	filteredRows := n.listIndexedEvents(fromTS, toTS, symbol, qLower, eventTypeFilter)
	sortCalendarEvents(filteredRows)
	rows := filteredRows

	n.eventMu.RLock()
	lastFetch := n.lastFetchTime
	n.eventMu.RUnlock()

	payload := map[string]any{
		"version":         1,
		"source":          "nse",
		"exchange":        "NSE",
		"from":            fromTS.Format("2006-01-02"),
		"to":              toTS.Format("2006-01-02"),
		"symbol_filter":   query,
		"type_filter":     eventTypeFilter,
		"lastFetchTime":   lastFetch.Format(time.RFC3339),
		"events":          rows,
		"meta": map[string]any{
			"version":       1,
			"exchange":      "NSE",
			"lastFetchTime": lastFetch.Format(time.RFC3339),
			"source":        "nse",
		},
	}

	return payload, nil
}

func sortCalendarEvents(rows []CalendarEvent) {
	now := time.Now().UTC().UnixMilli()
	sort.Slice(rows, func(i, j int) bool {
		ti := rows[i].EventTimestamp
		tj := rows[j].EventTimestamp
		iUpcoming := ti >= now
		jUpcoming := tj >= now
		if iUpcoming != jUpcoming {
			return iUpcoming
		}
		if iUpcoming {
			if ti != tj {
				return ti < tj
			}
		} else {
			if ti != tj {
				return ti > tj
			}
		}
		if ti == tj {
			pi := eventTypePriority(rows[i].EventType)
			pj := eventTypePriority(rows[j].EventType)
			if pi != pj {
				return pi > pj
			}
			if rows[i].ImportanceScore != rows[j].ImportanceScore {
				return rows[i].ImportanceScore > rows[j].ImportanceScore
			}
			return rows[i].Symbol < rows[j].Symbol
		}
		return rows[i].Symbol < rows[j].Symbol
	})
}


func (n *NSECalendarEngine) ResolveSymbol(ctx context.Context, q string) (string, error) {
	query := strings.TrimSpace(q)
	if query == "" {
		return "", errors.New("symbol or name is required")
	}
	candidate := normalizeNSESymbol(query)
	if candidate != "" && !strings.Contains(query, " ") {
		return candidate, nil
	}

	qLower := strings.ToLower(query)
	if sym, ok := n.resolveSymbolFromIndex(query, qLower); ok {
		return sym, nil
	}

	if n.shouldRefreshCalendar(time.Now().UTC()) {
		if _, err := n.FetchCorporateCalendar(ctx, "", "", "", "", "all"); err != nil {
			if candidate != "" {
				return candidate, nil
			}
			return "", err
		}
		if sym, ok := n.resolveSymbolFromIndex(query, qLower); ok {
			return sym, nil
		}
	}
	if candidate != "" {
		return candidate, nil
	}
	return "", errors.New("unable to resolve symbol from name")
}

func (n *NSECalendarEngine) resolveSymbolFromIndex(query, qLower string) (string, bool) {
	querySymbol := normalizeNSESymbol(query)
	n.eventMu.RLock()
	defer n.eventMu.RUnlock()
	for _, ev := range n.eventIndex {
		if ev == nil {
			continue
		}
		if ev.Symbol == querySymbol || strings.Contains(strings.ToLower(strings.TrimSpace(ev.Name)), qLower) {
			return ev.Symbol, true
		}
	}
	return "", false
}

func (n *NSECalendarEngine) fetchCalendarRows(ctx context.Context) ([]map[string]any, error) {
	if err := n.ensureWarmup(ctx); err != nil {
		return nil, err
	}

	var (
		announcements []map[string]any
		actions       []map[string]any
		annErr        error
		actErr        error
	)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		announcements, annErr = n.fetchNSEEndpointRowsWithFallback(ctx,
			"/corporate-announcements?index=equities",
			"/corporate-announcements",
		)
	}()

	go func() {
		defer wg.Done()
		actions, actErr = n.fetchNSEEndpointRowsWithFallback(ctx,
			"/corporates-corporateActions?index=equities",
			"/corporates-corporateActions",
		)
	}()

	wg.Wait()
	if annErr != nil && actErr != nil {
		return nil, fmt.Errorf("both endpoints failed: ann=%v act=%v", annErr, actErr)
	}
	if annErr != nil {
		announcements = []map[string]any{}
	}
	if actErr != nil {
		actions = []map[string]any{}
	}
	annUnchanged := announcements == nil
	actUnchanged := actions == nil
	if annUnchanged && actUnchanged {
		return nil, nil
	}
	taggedAnnouncements := tagRowsWithRawSource(announcements, "nse_corporate_announcements")
	taggedActions := tagRowsWithRawSource(actions, "nse_corporate_actions")
	out := make([]map[string]any, 0, len(taggedAnnouncements)+len(taggedActions))
	out = append(out, taggedAnnouncements...)
	out = append(out, taggedActions...)
	return out, nil
}

func (n *NSECalendarEngine) fetchNSEEndpointRowsWithFallback(ctx context.Context, endpoints ...string) ([]map[string]any, error) {
	var lastErr error
	for _, endpoint := range endpoints {
		rows, err := n.fetchNSEEndpointRows(ctx, endpoint)
		if err != nil {
			lastErr = err
			continue
		}
		if rows != nil {
			return rows, nil
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, nil
}


func (n *NSECalendarEngine) fetchNSEEndpointRows(ctx context.Context, endpoint string) ([]map[string]any, error) {
	requestLabel := strings.TrimSpace(endpoint)
	if requestLabel == "" {
		requestLabel = "unknown"
	}
	startedAt := time.Now()
	if err := waitForRateLimit(ctx, n.rateLimiter); err != nil {
		return nil, err
	}
	if err := n.ensureWarmup(ctx); err != nil {
		log.Printf("nse calendar api call failed endpoint=%s stage=ensure_warmup err=%v duration=%s", requestLabel, err, time.Since(startedAt).String())
		return nil, err
	}
	if err := sleepWithContext(ctx, 500*time.Millisecond); err != nil {
		return nil, err
	}
	base := strings.TrimRight(n.cfg.BaseURL, "/")
	u, err := url.Parse(base + endpoint)
	if err != nil {
		return nil, err
	}

	var (
		resp    *http.Response
		lastErr error
	)
	for i := 0; i < 3; i++ {
		attempt := i + 1
		if err := sleepWithContext(ctx, time.Duration(50+rand.Intn(100))*time.Millisecond); err != nil {
			return nil, err
		}

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if reqErr != nil {
			return nil, reqErr
		}
		n.setAPIHeaders(req)

		resp, err = n.client.Do(req)
		if err != nil {
			log.Printf("nse calendar api call failed endpoint=%s attempt=%d err=%v duration=%s", requestLabel, attempt, err, time.Since(startedAt).String())
			lastErr = err
		} else if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			msg, _ := readHTTPResponseBody(resp)
			log.Printf("nse calendar api call auth-block endpoint=%s attempt=%d status=%d duration=%s", requestLabel, attempt, resp.StatusCode, time.Since(startedAt).String())
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("nse calendar session/auth blocked status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
			if warmupErr := n.warmupSession(ctx); warmupErr != nil {
				log.Printf("nse calendar api retry warmup failed endpoint=%s attempt=%d err=%v", requestLabel, attempt, warmupErr)
			} else {
				log.Printf("nse calendar api retry warmup success endpoint=%s attempt=%d", requestLabel, attempt)
			}
			backoff := time.Duration(i+1) * time.Second
			if err := sleepWithContext(ctx, backoff); err != nil {
				return nil, err
			}
			continue
		} else if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			msg, _ := readHTTPResponseBody(resp)
			log.Printf("nse calendar api call transient-fail endpoint=%s attempt=%d status=%d duration=%s", requestLabel, attempt, resp.StatusCode, time.Since(startedAt).String())
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("nse calendar transient failure status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
		} else {
			log.Printf("nse calendar api call success endpoint=%s attempt=%d status=%d duration=%s", requestLabel, attempt, resp.StatusCode, time.Since(startedAt).String())
			break
		}

		if i < 2 {
			backoff := time.Duration(i+1) * time.Second
			if err := sleepWithContext(ctx, backoff); err != nil {
				return nil, err
			}
		}
	}
	if resp == nil {
		return nil, lastErr
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := readHTTPResponseBody(resp)
		log.Printf("nse calendar api call failed endpoint=%s status=%d duration=%s", requestLabel, resp.StatusCode, time.Since(startedAt).String())
		return nil, fmt.Errorf("nse calendar request failed status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	body, err := readHTTPResponseBody(resp)
	if err != nil {
		log.Printf("nse calendar api call failed endpoint=%s stage=read_body err=%v duration=%s", requestLabel, err, time.Since(startedAt).String())
		return nil, err
	}
	if isEmptyJSONPayload(body) {
		log.Printf("nse calendar api call failed endpoint=%s stage=empty_json duration=%s", requestLabel, time.Since(startedAt).String())
		return nil, errors.New("nse empty response")
	}
	if n.shouldSkipUnchangedEndpointResponse(endpoint, body) {
		return nil, nil
	}

	var arr []map[string]any
	if err := json.Unmarshal(body, &arr); err == nil {
		return arr, nil
	}

	var envelope map[string]any
	if err := json.Unmarshal(body, &envelope); err != nil {
		log.Printf("nse calendar api call failed endpoint=%s stage=decode err=%v duration=%s", requestLabel, err, time.Since(startedAt).String())
		return nil, errors.New("nse calendar decode failed")
	}
	data, ok := envelope["data"].([]any)
	if !ok {
		return []map[string]any{}, nil
	}
	out := make([]map[string]any, 0, len(data))
	for _, item := range data {
		if row, ok := item.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out, nil
}


func (n *NSECalendarEngine) warmupSession(ctx context.Context) error {
	startedAt := time.Now()
	base := strings.TrimRight(n.cfg.SiteURL, "/")

	// Homepage request to establish session cookies.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base, nil)
	if err != nil {
		return err
	}
	n.setPageHeaders(req)

	resp, err := n.client.Do(req)
	if err != nil {
		log.Printf("nse calendar warmup failed err=%v duration=%s", err, time.Since(startedAt).String())
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		log.Printf("nse calendar warmup failed status=%d duration=%s", resp.StatusCode, time.Since(startedAt).String())
		return fmt.Errorf("nse warmup homepage failed status=%d", resp.StatusCode)
	}
	_, _ = io.Copy(io.Discard, resp.Body)

	u, parseErr := url.Parse(base)
	if parseErr != nil {
		return parseErr
	}
	cookies := n.client.Jar.Cookies(u)
	if len(cookies) == 0 {
		log.Printf("nse calendar warmup failed reason=no_cookies duration=%s", time.Since(startedAt).String())
		return fmt.Errorf("no cookies received from NSE")
	}

	if err := sleepWithContext(ctx, 300*time.Millisecond); err != nil {
		log.Printf("nse calendar warmup failed err=%v duration=%s", err, time.Since(startedAt).String())
		return err
	}
	log.Printf("nse calendar warmup success duration=%s", time.Since(startedAt).String())

	return nil
}

func (n *NSECalendarEngine) ensureWarmup(ctx context.Context) error {
	lastWarmup := time.Unix(0, atomic.LoadInt64(&n.lastWarmupUnixNano))
	if !lastWarmup.IsZero() && time.Since(lastWarmup) < 5*time.Minute {
		return nil
	}

	n.warmupMu.Lock()
	defer n.warmupMu.Unlock()
	lastWarmup = time.Unix(0, atomic.LoadInt64(&n.lastWarmupUnixNano))
	if !lastWarmup.IsZero() && time.Since(lastWarmup) < 5*time.Minute {
		return nil
	}

	var warmupErr error
	for i := 0; i < 3; i++ {
		warmupErr = n.warmupSession(ctx)
		if warmupErr == nil {
			break
		}
		if i < 2 {
			if err := sleepWithContext(ctx, time.Duration(i+1)*time.Second); err != nil {
				return err
			}
		}
	}
	if warmupErr != nil {
		return warmupErr
	}
	n.lastWarmup = time.Now()
	atomic.StoreInt64(&n.lastWarmupUnixNano, n.lastWarmup.UnixNano())
	return nil
}

func (n *NSECalendarEngine) setPageHeaders(req *http.Request) {
	req.Header.Set("User-Agent", n.cfg.UserAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	req.Header.Set("Connection", "keep-alive")
	req.Header.Set("Upgrade-Insecure-Requests", "1")
	req.Header.Set("Sec-Fetch-Dest", "document")
	req.Header.Set("Sec-Fetch-Mode", "navigate")
	req.Header.Set("Sec-Fetch-Site", "none")
	req.Header.Set("Sec-Fetch-User", "?1")
	req.Host = "www.nseindia.com"
	req.Header.Set("Host", "www.nseindia.com")
	req.Header.Set("Referer", strings.TrimRight(n.cfg.SiteURL, "/")+"/")
}

func (n *NSECalendarEngine) setAPIHeaders(req *http.Request) {
	req.Header.Set("User-Agent", n.cfg.UserAgent)
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	req.Header.Set("Connection", "keep-alive")
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Host = "www.nseindia.com"
	req.Header.Set("Host", "www.nseindia.com")
	req.Header.Set("Referer", strings.TrimRight(n.cfg.SiteURL, "/")+"/")
	req.Header.Set("Origin", strings.TrimRight(n.cfg.SiteURL, "/"))
}

func readHTTPResponseBody(resp *http.Response) ([]byte, error) {
	if resp == nil || resp.Body == nil {
		return nil, errors.New("empty response body")
	}
	encoding := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	switch encoding {
	case "", "identity":
		return io.ReadAll(resp.Body)
	case "gzip":
		zr, err := gzip.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		return io.ReadAll(zr)
	case "deflate":
		zr, err := zlib.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		return io.ReadAll(zr)
	default:
		// Unknown encoding: fall back to raw bytes for diagnostics.
		return io.ReadAll(resp.Body)
	}
}

func isEmptyJSONPayload(body []byte) bool {
	s := strings.TrimSpace(string(body))
	return s == "{}" || s == "null"
}

func classifyAnnouncement(desc, text string) string {
	s := strings.ToLower(strings.TrimSpace(desc + " " + text))
	switch {
	case strings.Contains(s, "result"), strings.Contains(s, "financial"), strings.Contains(s, "earnings"):
		return "earnings"
	case strings.Contains(s, "dividend"):
		return "dividend"
	case strings.Contains(s, "split"):
		return "split"
	case strings.Contains(s, "bonus"):
		return "bonus"
	case strings.Contains(s, "trading window"), strings.Contains(s, "insider trading"):
		return "compliance"
	case strings.Contains(s, "order") && strings.Contains(s, "contract"):
		return "order"
	case strings.Contains(s, "bagging"), strings.Contains(s, "contract award"), strings.Contains(s, "awarded contract"), strings.Contains(s, "order win"), strings.Contains(s, "wins order"):
		return "order"
	case strings.Contains(s, "acquisition"), strings.Contains(s, "merger"), strings.Contains(s, "amalgamation"):
		return "mna"
	case strings.Contains(s, "sale of stake"), strings.Contains(s, "stake sale"), strings.Contains(s, "disclosure of material issue"):
		return "mna"
	case strings.Contains(s, "board meeting"), strings.Contains(s, "board"):
		return "board_meeting"
	case strings.Contains(s, "appointment"), strings.Contains(s, "cessation"), strings.Contains(s, "change in director"):
		return "management_change"
	default:
		return "announcement"
	}
}

func mapNSETimeClass(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(raw, "after"):
		return "AMC"
	case strings.Contains(raw, "before"):
		return "BMO"
	case strings.Contains(raw, "during"), strings.Contains(raw, "market"):
		return "DMH"
	default:
		return "UNKNOWN"
	}
}

func mapNSETimeClassFromClock(parsed time.Time, fallback string) string {
	if !parsed.IsZero() {
		mins := parsed.Hour()*60 + parsed.Minute()
		if mins < 9*60+15 {
			return "BMO"
		}
		if mins <= 15*60+30 {
			return "DMH"
		}
		return "AMC"
	}
	return mapNSETimeClass(fallback)
}

func normalizeRangeOrDate(date, from, to string) (time.Time, time.Time) {
	if strings.TrimSpace(date) != "" {
		d := normalizeNSEDate(date)
		ts, err := time.Parse("2006-01-02", d)
		if err == nil {
			return ts, ts
		}
	}
	fromTS, fromErr := time.Parse("2006-01-02", normalizeNSEDate(from))
	toTS, toErr := time.Parse("2006-01-02", normalizeNSEDate(to))
	if fromErr != nil {
		fromTS = time.Time{}
	}
	if toErr != nil {
		toTS = time.Time{}
	}
	now := time.Now().UTC()
	if fromTS.IsZero() && toTS.IsZero() {
		return now, now.AddDate(0, 0, 7)
	}
	if fromTS.IsZero() {
		fromTS = toTS
	}
	if toTS.IsZero() {
		toTS = fromTS
	}
	if fromTS.After(toTS) {
		fromTS, toTS = toTS, fromTS
	}
	return fromTS, toTS
}

func parseNumber(s string) (float64, bool) {
	s = strings.ReplaceAll(strings.TrimSpace(s), ",", "")
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func tagRowsWithRawSource(rows []map[string]any, source string) []map[string]any {
	for _, row := range rows {
		if row == nil {
			continue
		}
		row["_raw_source"] = source
	}
	return rows
}

func nseRawSourceFromRow(row map[string]any) string {
	if row == nil {
		return ""
	}
	return asAnyString(row["_raw_source"])
}

func nseAnnouncementTextFromRow(row map[string]any) string {
	if row == nil {
		return ""
	}
	return asAnyString(firstNonEmptyAny(row, "attchmntText", "announcement", "desc", "subject"))
}

func asAnyString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		s := strings.TrimSpace(x)
		if strings.EqualFold(s, "<nil>") {
			return ""
		}
		return s
	case []byte:
		s := strings.TrimSpace(string(x))
		if strings.EqualFold(s, "<nil>") {
			return ""
		}
		return s
	case fmt.Stringer:
		s := strings.TrimSpace(x.String())
		if strings.EqualFold(s, "<nil>") {
			return ""
		}
		return s
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		s := strings.TrimSpace(fmt.Sprintf("%v", v))
		if strings.EqualFold(s, "<nil>") {
			return ""
		}
		return s
	}
}

func firstNonEmptyAny(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			s := strings.TrimSpace(asAnyString(v))
			if s != "" && s != "-" && !strings.EqualFold(s, "n/a") && !strings.EqualFold(s, "null") && !strings.EqualFold(s, "<nil>") {
				return v
			}
		}
	}
	return nil
}

func normalizeNSESymbol(sym string) string {
	sym = strings.ToUpper(strings.TrimSpace(sym))
	sym = strings.ReplaceAll(sym, ".NS", "")
	sym = strings.ReplaceAll(sym, " EQ", "")
	return sym
}

func normalizeNSEDate(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	layouts := []string{
		"2006-01-02",
		"02-Jan-2006",
		"02/01/2006",
		"Jan 2 2006",
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, raw); err == nil {
			return t.Format("2006-01-02")
		}
	}
	return raw
}

func parseNSEEventDateAndTimestamp(row map[string]any) (string, int64, time.Time) {
	candidates := []string{
		asAnyString(firstNonEmptyAny(row, "exDate", "recordDate", "recDate", "date")),
		asAnyString(firstNonEmptyAny(row, "caBroadcastDate", "an_dt", "broadcastDate", "announcementDate", "sort_date", "dt")),
	}
	for _, raw := range candidates {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if ts, ok := parseNSEDateTimeRaw(raw); ok {
			day := ts.Format("2006-01-02")
			return day, ts.UnixMilli(), ts
		}
		day := normalizeNSEDate(raw)
		if day == "" {
			continue
		}
		if t, err := time.Parse("2006-01-02", day); err == nil {
			return day, t.UnixMilli(), time.Time{}
		}
	}
	return "", 0, time.Time{}
}

func parseNSEDateTimeRaw(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	layouts := []string{
		"02-Jan-2006 15:04:05",
		"2006-01-02 15:04:05",
		"02-Jan-2006 15:04",
		"2006-01-02T15:04:05",
		"02012006150405",
		time.RFC3339,
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}


func buildHeadline(eventType, text, symbol string) string {
	s := strings.ToLower(text)
	ss := strings.TrimSpace(symbol)
	if ss == "" {
		return "Corporate update"
	}
	switch eventType {
	case "order":
		return fmt.Sprintf("%s wins new order", ss)
	case "earnings":
		return fmt.Sprintf("%s earnings announced", ss)
	case "dividend":
		return fmt.Sprintf("%s dividend update", ss)
	case "mna":
		if strings.Contains(s, "sale") {
			return fmt.Sprintf("%s sells stake", ss)
		}
		if strings.Contains(s, "acquisition") {
			return fmt.Sprintf("%s acquires company", ss)
		}
		return fmt.Sprintf("%s M&A update", ss)
	case "board_meeting":
		return fmt.Sprintf("%s board meeting update", ss)
	case "management_change":
		return fmt.Sprintf("%s management change", ss)
	case "compliance":
		return fmt.Sprintf("%s compliance update", ss)
	default:
		return fmt.Sprintf("%s announcement", ss)
	}
}

func classifyCorporateAction(subject string) string {
	s := strings.ToLower(strings.TrimSpace(subject))
	switch {
	case strings.Contains(s, "dividend"):
		return "dividend"
	case strings.Contains(s, "bonus"):
		return "bonus"
	case strings.Contains(s, "split"), strings.Contains(s, "sub-division"):
		return "split"
	case strings.Contains(s, "rights"):
		return "rights"
	case strings.Contains(s, "interest"):
		return "interest"
	default:
		return "other"
	}
}
var (
	caValueRegex = regexp.MustCompile(`(?i)(rs|re|\x{20B9}|inr)\s*([\d]+(?:\.\d+)?)(?:/-)?`)
	caRatioRegex = regexp.MustCompile(`\d+\s*:\s*\d+`)
)



func extractValue(subject string) *float64 {
	match := caValueRegex.FindStringSubmatch(subject)
	if len(match) < 3 {
		return nil
	}
	cleanValue := strings.TrimSpace(strings.ReplaceAll(match[2], "/", ""))
	v, err := strconv.ParseFloat(cleanValue, 64)
	if err != nil {
		return nil
	}
	return &v
}

func buildCAHeadline(actionType string, value *float64, ratio, symbol string) string {
	s := strings.TrimSpace(symbol)
	switch actionType {
	case "dividend":
		if value != nil {
			return fmt.Sprintf("%s dividend \u20B9%.2f", s, *value)
		}
		return fmt.Sprintf("%s dividend", s)
	case "bonus":
		if strings.TrimSpace(ratio) != "" {
			return fmt.Sprintf("%s bonus %s", s, ratio)
		}
		return fmt.Sprintf("%s bonus issue", s)
	case "split":
		return fmt.Sprintf("%s stock split", s)
	case "rights":
		if strings.TrimSpace(ratio) != "" {
			return fmt.Sprintf("%s rights %s", s, ratio)
		}
		return fmt.Sprintf("%s rights issue", s)
	case "interest":
		return fmt.Sprintf("%s interest payment", s)
	default:
		return fmt.Sprintf("%s corporate action", s)
	}
}

func eventTypePriority(eventType string) int {
	switch eventType {
	case "earnings":
		return 5
	case "dividend":
		return 4
	case "bonus", "split":
		return 3
	case "mna":
		return 2
	default:
		return 1
	}
}

func extractFaceValue(row map[string]any) any {
	raw := asAnyString(firstNonEmptyAny(row, "faceValue", "face_value", "fv", "faceVal"))
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	v, ok := parseNumber(raw)
	if !ok {
		return nil
	}
	return v
}
func extractAttachmentURL(row map[string]any) string {
	return strings.TrimSpace(asAnyString(firstNonEmptyAny(
		row,
		"attchmntFile",
		"attachmentUrl",
		"attachment_url",
		"attachmentUri",
		"attachment_uri",
		"attachment",
	)))
}

func extractSeqID(row map[string]any) string {
	return strings.TrimSpace(asAnyString(firstNonEmptyAny(
		row,
		"seqId",
		"seq_id",
		"sm_seq",
	)))
}

func hashString(s string) string {
	h := sha1.Sum([]byte(strings.TrimSpace(strings.ToLower(s))))
	return fmt.Sprintf("%x", h[:8])
}

func buildCalendarEventID(symbol, eventType, eventDate, seqID, fallbackSeed string) string {
	sym := strings.TrimSpace(symbol)
	et := strings.TrimSpace(eventType)
	ed := strings.TrimSpace(eventDate)
	seq := strings.TrimSpace(seqID)
	if seq != "" {
		return sym + "|nse|" + seq
	}
	id := sym + "|" + et + "|" + ed
	seed := strings.TrimSpace(fallbackSeed)
	if seed != "" {
		id += "|" + hashString(seed)
	}
	return id
}

func mapNSEEventCategory(eventType string) string {
	switch eventType {
	case "earnings":
		return "earnings"
	case "dividend", "split", "bonus":
		return "corporate_action"
	case "buyback", "mna":
		return "capital_structure"
	case "board_meeting", "management_change":
		return "governance"
	case "compliance":
		return "compliance"
	case "order":
		return "business_update"
	default:
		return "announcement"
	}
}

func (n *NSECalendarEngine) resolveSector(ctx context.Context, symbol string, row map[string]any) string {
	_ = ctx
	direct := strings.TrimSpace(asAnyString(firstNonEmptyAny(row, "sector", "industry", "smIndustry", "ind")))
	if direct != "" {
		return direct
	}
	symbol = normalizeNSESymbol(symbol)
	if symbol == "" {
		return "unknown"
	}

	n.sectorMu.RLock()
	if v, ok := n.sectorCache[symbol]; ok && strings.TrimSpace(v) != "" {
		n.sectorMu.RUnlock()
		return v
	}
	n.sectorMu.RUnlock()

	sector := "unknown"

	n.sectorMu.Lock()
	if len(n.sectorCache) > 5000 {
		n.sectorCache = make(map[string]string, 1024)
	}
	n.sectorCache[symbol] = sector
	n.sectorMu.Unlock()
	return sector
}

func normalizeNSEEventTypeFilter(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "all":
		return "all"
	case "earnings", "dividend", "split", "bonus", "buyback", "board_meeting", "management_change", "compliance", "order", "mna", "rights", "interest", "other", "announcement":
		return s
	default:
		return "all"
	}
}

func getEventGroup(days int) string {
	switch {
	case days < 0:
		return "Past"
	case days == 0:
		return "Today"
	case days == 1:
		return "Tomorrow"
	case days <= 3:
		return "Next 3 Days"
	case days <= 7:
		return "This Week"
	case days <= 30:
		return "This Month"
	default:
		return "Upcoming"
	}
}

func resolveCurrency(symbol string) string {
	_ = symbol
	return "INR"
}

func (n *NSECalendarEngine) shouldRefreshCalendar(now time.Time) bool {
	n.eventMu.RLock()
	hasEvents := len(n.eventIndex) > 0
	lastFetch := n.lastFetchTime
	n.eventMu.RUnlock()
	if !hasEvents {
		return true
	}
	if lastFetch.IsZero() {
		return true
	}
	refreshInterval := refreshIntervalForNow(now)
	return now.Sub(lastFetch) >= refreshInterval
}

func refreshIntervalForNow(now time.Time) time.Duration {
	ist := now.In(time.FixedZone("IST", 5*3600+30*60))
	if ist.Weekday() == time.Saturday || ist.Weekday() == time.Sunday {
		return 2 * time.Hour
	}

	marketOpen := time.Date(ist.Year(), ist.Month(), ist.Day(), 9, 15, 0, 0, ist.Location())
	marketClose := time.Date(ist.Year(), ist.Month(), ist.Day(), 15, 30, 0, 0, ist.Location())
	if !ist.Before(marketOpen) && !ist.After(marketClose) {
		return 10 * time.Minute
	}
 
	return 2 * time.Hour
}

func (n *NSECalendarEngine) listIndexedEvents(fromTS, toTS time.Time, symbol, qLower, eventTypeFilter string) []CalendarEvent {
	n.eventMu.RLock()
	defer n.eventMu.RUnlock()

	rows := make([]CalendarEvent, 0, len(n.eventIndex))
	for _, ev := range n.eventIndex {
		if ev == nil {
			continue
		}
		if eventTypeFilter != "all" && ev.EventType != eventTypeFilter {
			continue
		}
		if symbol != "" {
			if ev.Symbol != symbol && !strings.Contains(strings.ToLower(ev.Name), qLower) {
				continue
			}
		}
		eventDate, ok := eventDateForFilter(*ev)
		if !ok {
			continue
		}
		if eventDate.Before(fromTS) || eventDate.After(toTS) {
			continue
		}
		rows = append(rows, *ev)
	}
	return rows
}

func eventDateForFilter(ev CalendarEvent) (time.Time, bool) {
	if ev.Date != nil {
		if t, err := time.Parse("2006-01-02", strings.TrimSpace(*ev.Date)); err == nil {
			return t, true
		}
	}
	if ev.DisplayDate != "" {
		if t, err := time.Parse("2006-01-02", strings.TrimSpace(ev.DisplayDate)); err == nil {
			return t, true
		}
	}
	if ev.EventTimestamp > 0 {
		t := time.UnixMilli(ev.EventTimestamp).UTC()
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), true
	}
	return time.Time{}, false
}

func (n *NSECalendarEngine) mergeIndexedEvents(events []CalendarEvent) (changes ChangeSet, added, updated, unchanged int) {
	fetchedAt := time.Now().UTC()
	n.eventMu.Lock()
	defer n.eventMu.Unlock()

	if len(events) == 0 {
		n.lastFetchTime = fetchedAt
		return
	}

	for _, ev := range events {
		if strings.TrimSpace(ev.Hash) == "" {
			ev.Hash = buildEventHash(ev)
		}
		evCopy := ev
		existing, exists := n.eventIndex[ev.EventID]

		if !exists || existing == nil {
			n.eventIndex[ev.EventID] = &evCopy
			changes.Added = append(changes.Added, evCopy)
			added++
			continue
		}

		if existing.Hash != ev.Hash {
			n.eventIndex[ev.EventID] = &evCopy
			changes.Updated = append(changes.Updated, evCopy)
			updated++
		} else {
			unchanged++
		}
	}
	n.lastFetchTime = fetchedAt
	if len(changes.Added)+len(changes.Updated) > 0 {
		// keep computed change set for downstream delta publishers
	}
	return
}

func (n *NSECalendarEngine) cleanupOldEvents() []calendarDeletedEvent {
	cutoff := time.Now().UTC().AddDate(0, 0, -30)
	n.eventMu.Lock()
	defer n.eventMu.Unlock()
	deletedEvents := make([]calendarDeletedEvent, 0, 16)
	for eventID, ev := range n.eventIndex {
		if ev == nil {
			delete(n.eventIndex, eventID)
			deletedEvents = append(deletedEvents, calendarDeletedEvent{EventID: eventID, RawType: RawTypeAnnouncement, Symbol: ""})
			continue
		}
		eventDate, ok := eventDateForFilter(*ev)
		if ok && eventDate.Before(cutoff) {
			delete(n.eventIndex, eventID)
			deletedEvents = append(deletedEvents, calendarDeletedEvent{EventID: eventID, RawType: ev.RawType, Symbol: strings.TrimSpace(ev.Symbol)})
		}
	}
	return deletedEvents
}

func (n *NSECalendarEngine) SetKafkaJSONChannelPublisher(fn func(context.Context, any, string, string) error) {
	n.kafkaMu.Lock()
	n.kafkaJSONPublisher = fn
	n.kafkaMu.Unlock()
}

func (n *NSECalendarEngine) SetKafkaCalendarChannel(channel string) {
	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch == "" {
		return
	}
	if ch != "calendar_events" {
		return
	}
	n.kafkaMu.Lock()
	n.kafkaChannel = ch
	n.kafkaMu.Unlock()
}

func (n *NSECalendarEngine) SetKafkaAnnouncementChannel(channel string) {
	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch == "" {
		return
	}
	n.kafkaMu.Lock()
	n.kafkaAnnouncementsChannel = ch
	n.kafkaMu.Unlock()
}

func (n *NSECalendarEngine) SetKafkaActionChannel(channel string) {
	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch == "" {
		return
	}
	n.kafkaMu.Lock()
	n.kafkaActionsChannel = ch
	n.kafkaMu.Unlock()
}

func (n *NSECalendarEngine) publishCalendarUpdate(ctx context.Context, changes ChangeSet, deletedEvents []calendarDeletedEvent, sentAt time.Time) error {
	n.kafkaMu.RLock()
	publisher := n.kafkaJSONPublisher
	annChannel := n.kafkaAnnouncementsChannel
	actionChannel := n.kafkaActionsChannel
	n.kafkaMu.RUnlock()

	if publisher == nil {
		return nil
	}
	if len(changes.Added) == 0 && len(changes.Updated) == 0 && len(deletedEvents) == 0 {
		return nil
	}
	if strings.TrimSpace(annChannel) == "" {
		annChannel = "calendar_announcements"
	}
	if strings.TrimSpace(actionChannel) == "" {
		actionChannel = "calendar_actions"
	}

	updatedAt := sentAt.UnixMilli()
	version := sentAt.UnixNano()
	sentAtText := sentAt.Format(time.RFC3339)
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	sem := make(chan struct{}, 20)
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	for _, ev := range changes.Added {
		evCopy := ev
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			setErr(n.publishOneEvent(ctx, publisher, annChannel, actionChannel, evCopy, "insert", version, sentAtText, updatedAt))
		}()
	}
	for _, ev := range changes.Updated {
		evCopy := ev
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			setErr(n.publishOneEvent(ctx, publisher, annChannel, actionChannel, evCopy, "update", version, sentAtText, updatedAt))
		}()
	}
	for _, de := range deletedEvents {
		deCopy := de
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			setErr(n.publishOneDeleteEvent(ctx, publisher, annChannel, actionChannel, deCopy, version, sentAtText, updatedAt))
		}()
	}
	wg.Wait()
	return firstErr
}

func (n *NSECalendarEngine) publishOneEvent(
	ctx context.Context,
	publisher func(context.Context, any, string, string) error,
	announcementChannel string,
	actionChannel string,
	ev CalendarEvent,
	op string,
	version int64,
	sentAt string,
	updatedAt int64,
) error {
	rec := calendarEventToKafkaRecord(ev)
	rec["message_type"] = "calendar_event"
	rec["version"] = version
	rec["sent_at"] = sentAt
	rec["op"] = op
	rec["updated_at"] = updatedAt

	channel := announcementChannel
	stream := RawTypeAnnouncement
	if ev.RawType == RawTypeAction {
		channel = actionChannel
		stream = RawTypeAction
		// remove announcement-specific fields
		delete(rec, "attachment_text")
		delete(rec, "attachment_url")
		delete(rec, "event_subtype")
	} else {
		// remove action-specific fields
		delete(rec, "ex_date")
		delete(rec, "record_date")
		delete(rec, "value")
		delete(rec, "currency")
		delete(rec, "ratio")
		delete(rec, "face_value")
	}
	rec["stream"] = stream

	key := strings.TrimSpace(ev.Symbol)
	if key == "" {
		key = strings.TrimSpace(ev.EventID)
	}

	return publisher(ctx, rec, channel, key)
}

func (n *NSECalendarEngine) publishOneDeleteEvent(
	ctx context.Context,
	publisher func(context.Context, any, string, string) error,
	announcementChannel string,
	actionChannel string,
	de calendarDeletedEvent,
	version int64,
	sentAt string,
	updatedAt int64,
) error {
	rec := calendarDeleteKafkaRecord(de.EventID, updatedAt)
	rec["message_type"] = "calendar_event"
	rec["version"] = version
	rec["sent_at"] = sentAt
	rec["op"] = "delete"

	channel := announcementChannel
	stream := RawTypeAnnouncement
	if de.RawType == RawTypeAction {
		channel = actionChannel
		stream = RawTypeAction
	}
	rec["stream"] = stream

	key := strings.TrimSpace(de.Symbol)
	if key == "" {
		key = strings.TrimSpace(de.EventID)
	}

	return publisher(ctx, rec, channel, key)
}

func calendarEventToKafkaRecord(e CalendarEvent) map[string]any {
	eventHash := strings.TrimSpace(e.Hash)
	if eventHash == "" {
		eventHash = buildEventHash(e)
	}
	faceValue := ""
	if e.FaceValue != nil {
		faceValue = asAnyString(e.FaceValue)
	}
	seqID := ""
	if e.SeqID != nil {
		seqID = strings.TrimSpace(*e.SeqID)
	}
	date := ""
	if e.Date != nil {
		date = strings.TrimSpace(*e.Date)
	}
	announcement := ""
	if e.AnnouncementText != nil {
		announcement = strings.TrimSpace(*e.AnnouncementText)
	}
	attachment := ""
	if e.AttachmentURL != nil {
		attachment = strings.TrimSpace(*e.AttachmentURL)
	}
	subtype := ""
	if e.EventSubtype != nil {
		subtype = strings.TrimSpace(*e.EventSubtype)
	}
	exDate := ""
	if e.ExDate != nil {
		exDate = strings.TrimSpace(*e.ExDate)
	}
	recordDate := ""
	if e.RecordDate != nil {
		recordDate = strings.TrimSpace(*e.RecordDate)
	}
	ratio := ""
	if e.Ratio != nil {
		ratio = strings.TrimSpace(*e.Ratio)
	}
	value := 0.0
	if e.Value != nil {
		value = *e.Value
	}

	return map[string]any{
		"event_id":         e.EventID,
		"hash":             eventHash,
		"exchange":         e.Exchange,
		"symbol":           e.Symbol,
		"name":             e.Name,
		"sector":           e.Sector,
		"event_type":       e.EventType,
		"event_category":   e.EventCategory,
		"date":             date,
		"event_timestamp":  e.EventTimestamp,
		"event_time":       e.EventTime,
		"headline":         e.Headline,
		"short_title":      e.ShortTitle,
		"display_date":     e.DisplayDate,
		"event_group":      e.EventGroup,
		"description":      e.Description,
		"attachment_text":  announcement,
		"attachment_url":   attachment,
		"event_subtype":    subtype,
		"ex_date":          exDate,
		"record_date":      recordDate,
		"value":            value,
		"currency":         e.Currency,
		"ratio":            ratio,
		"face_value":       faceValue,
		"is_important":     e.IsImportant,
		"importance_score": e.ImportanceScore,
		"is_upcoming":      e.IsUpcoming,
		"days_to_event":    e.DaysToEvent,
		"source":           e.Source,
		"raw_type":         e.RawType,
		"seq_id":           seqID,
	}
}

func calendarDeleteKafkaRecord(eventID string, updatedAt int64) map[string]any {
	return map[string]any{
		"op":         "delete",
		"event_id":   strings.TrimSpace(eventID),
		"updated_at": updatedAt,
	}
}

func stringPtrOrNil(s string) *string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	v := s
	return &v
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func derefFloat(f *float64) float64 {
	if f == nil {
		return 0
	}
	return *f
}

func buildEventHash(e CalendarEvent) string {
	base := strings.Join([]string{
		e.Symbol,
		e.EventType,
		e.EventTime,
		e.EventCategory,
		e.Sector,
		e.DisplayDate,
		e.Headline,
		e.Description,
		derefString(e.AnnouncementText),
		derefString(e.AttachmentURL),
		derefString(e.Ratio),
		strconv.FormatFloat(derefFloat(e.Value), 'f', -1, 64),
	}, "|")

	h := sha1.Sum([]byte(base))
	return fmt.Sprintf("%x", h[:8])
}

func (n *NSECalendarEngine) shouldSkipUnchangedEndpointResponse(endpoint string, body []byte) bool {
	sum := sha1.Sum(body)
	newHash := fmt.Sprintf("%x", sum)

	n.responseHashMu.Lock()
	defer n.responseHashMu.Unlock()
	if len(n.lastResponseHashByEndpoint) > 20 {
		n.lastResponseHashByEndpoint = make(map[string]string, 8)
	}
	if prev, ok := n.lastResponseHashByEndpoint[endpoint]; ok && prev == newHash {
		return true
	}
	n.lastResponseHashByEndpoint[endpoint] = newHash
	return false
}
