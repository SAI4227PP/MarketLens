package routes

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	calendareventsengine "marketlens/data/engines/calendar_events"
)

var (
	nseCalendarPostgresOnce sync.Once
	nseCalendarPostgresPool *pgxpool.Pool
	nseCalendarPostgresErr  error
)

func getNSECalendarPostgresPool(ctx context.Context) (*pgxpool.Pool, error) {
	nseCalendarPostgresOnce.Do(func() {
		dsn := strings.TrimSpace(envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"))
		if dsn == "" {
			nseCalendarPostgresErr = errors.New("MARKET_DATA_POSTGRES_DSN is not configured")
			return
		}
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			nseCalendarPostgresErr = fmt.Errorf("failed to create postgres pool: %w", err)
			return
		}
		nseCalendarPostgresPool = pool
	})
	if nseCalendarPostgresErr != nil {
		return nil, nseCalendarPostgresErr
	}
	if nseCalendarPostgresPool == nil {
		return nil, errors.New("postgres pool is unavailable")
	}
	return nseCalendarPostgresPool, nil
}

func normalizeCalendarTypeFilter(raw string) string {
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

func normalizeAnnouncementEndpointTypeFilter(raw string) string {
	s := normalizeCalendarTypeFilter(raw)
	switch s {
	case "rights", "interest", "other":
		return "all"
	default:
		return s
	}
}

func normalizeActionEndpointTypeFilter(raw string) string {
	s := normalizeCalendarTypeFilter(raw)
	switch s {
	case "all", "dividend", "split", "bonus", "rights", "interest", "other":
		return s
	default:
		return "all"
	}
}

func calendarDateRangeAndSymbol(r *http.Request) (string, string, string, string) {
	date := r.URL.Query().Get("date")
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	symbol := querySymbolOrName(r)
	return date, from, to, symbol
}

func querySymbolOrName(r *http.Request) string {
	symbol := strings.TrimSpace(r.URL.Query().Get("symbol"))
	if symbol == "" {
		symbol = strings.TrimSpace(r.URL.Query().Get("name"))
	}
	return symbol
}

func queryLimitOffset(r *http.Request) (int, int) {
	limit := 50
	offset := 0

	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			if n < 1 {
				n = 1
			}
			if n > 500 {
				n = 500
			}
			limit = n
		}
	}

	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}

	return limit, offset
}

func NSECalendarAnnouncementsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	handleNSECalendarTypedEndpoint(w, r, normalizeAnnouncementEndpointTypeFilter, "corporate_announcements")
}

func NSECalendarActionsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	handleNSECalendarTypedEndpoint(w, r, normalizeActionEndpointTypeFilter, "corporate_actions")
}

func NSECalendarAllHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	date, from, to, symbol := calendarDateRangeAndSymbol(r)
	requestedType := strings.TrimSpace(r.URL.Query().Get("type"))
	eventType := normalizeCalendarTypeFilter(requestedType)
	limit, offset := queryLimitOffset(r)

	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()

	events, err := fetchNSECalendarAllFromPostgres(ctx, date, from, to, symbol, eventType, limit, offset)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	total, err := countNSECalendarAllFromPostgres(ctx, date, from, to, symbol, eventType)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	if date != "" {
		from = date
		to = date
	}

	totalPages := 0
	if limit > 0 && total > 0 {
		totalPages = (total + limit - 1) / limit
	}
	hasMore := offset+len(events) < total

	writeJSON(w, http.StatusOK, map[string]any{
		"version":  1,
		"exchange": "NSE",
		"from":     from,
		"to":       to,
		"limit":    limit,
		"offset":   offset,
		"count":    len(events),
		"total":    total,
		"totalPages": totalPages,
		"hasMore":  hasMore,
		"events":   events,
	})
}


func handleNSECalendarTypedEndpoint(
	w http.ResponseWriter,
	r *http.Request,
	typeFilter func(string) string,
	endpointType string,
) {
	date, from, to, symbol := calendarDateRangeAndSymbol(r)
	requestedType := strings.TrimSpace(r.URL.Query().Get("type"))
	eventType := typeFilter(requestedType)
	limit, offset := queryLimitOffset(r)
	handleNSECalendarPostgresResponse(w, r, date, from, to, symbol, requestedType, eventType, endpointType, limit, offset)
}

func handleNSECalendarPostgresResponse(
	w http.ResponseWriter,
	r *http.Request,
	date string,
	from string,
	to string,
	symbol string,
	requestedType string,
	eventType string,
	endpointType string,
	limit int,
	offset int,
) {
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()

	events, lastFetchTime, err := fetchNSECalendarFromPostgres(ctx, endpointType, date, from, to, symbol, eventType, limit, offset)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	total, err := countNSECalendarFromPostgres(ctx, endpointType, date, from, to, symbol, eventType)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	lastFetchValue := any(nil)
	if !lastFetchTime.IsZero() {
		lastFetchValue = lastFetchTime.UTC().Format(time.RFC3339)
	}

	if date != "" {
		from = date
		to = date
	}

	totalPages := 0
	if limit > 0 && total > 0 {
		totalPages = (total + limit - 1) / limit
	}
	hasMore := offset+len(events) < total

	meta := map[string]any{
		"version":             1,
		"exchange":            "NSE",
		"source":              "nse",
		"totalCount":          total,
		"count":               len(events),
		"deltaCount":          len(events),
		"lastFetchTime":       lastFetchValue,
		"endpointType":        endpointType,
		"requestedTypeFilter": requestedType,
		"appliedTypeFilter":   eventType,
		"limit":               limit,
		"offset":              offset,
		"totalPages":          totalPages,
		"hasMore":             hasMore,
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"version":       1,
		"source":        "nse",
		"exchange":      "NSE",
		"from":          from,
		"to":            to,
		"symbol_filter": symbol,
		"type_filter":   eventType,
		"count":         len(events),
		"total":         total,
		"limit":         limit,
		"offset":        offset,
		"totalPages":    totalPages,
		"hasMore":       hasMore,
		"events":        events,
		"meta":          meta,
	})
}

func countNSECalendarFromPostgres(
	ctx context.Context,
	endpointType string,
	date string,
	from string,
	to string,
	symbol string,
	eventType string,
) (int, error) {
	pool, err := getNSECalendarPostgresPool(ctx)
	if err != nil {
		return 0, err
	}

	var baseSQL string
	switch endpointType {
	case "corporate_announcements":
		baseSQL = `SELECT COUNT(*) FROM corporate_announcements WHERE UPPER(exchange) = 'NSE'`
	case "corporate_actions":
		baseSQL = `SELECT COUNT(*) FROM corporate_actions WHERE UPPER(exchange) = 'NSE'`
	default:
		return 0, fmt.Errorf("unsupported endpointType: %s", endpointType)
	}

	args := make([]any, 0, 5)
	b := strings.Builder{}
	b.WriteString(baseSQL)

	appendArg := func(clause string, value any) {
		args = append(args, value)
		b.WriteString("\n")
		b.WriteString(fmt.Sprintf(clause, len(args)))
	}

	if date != "" {
		appendArg("AND date = $%d::date", date)
	} else {
		if from != "" {
			appendArg("AND date >= $%d::date", from)
		}
		if to != "" {
			appendArg("AND date <= $%d::date", to)
		}
	}
	if symbol != "" {
		appendArg("AND (UPPER(symbol) = UPPER($%d) OR name ILIKE '%%' || $%d || '%%')", symbol)
	}
	if eventType != "" && eventType != "all" {
		appendArg("AND LOWER(event_type) = LOWER($%d)", eventType)
	}

	var total int
	if err := pool.QueryRow(ctx, b.String(), args...).Scan(&total); err != nil {
		return 0, fmt.Errorf("postgres calendar count query failed: %w", err)
	}

	return total, nil
}

func countNSECalendarAllFromPostgres(
	ctx context.Context,
	date string,
	from string,
	to string,
	symbol string,
	eventType string,
) (int, error) {
	pool, err := getNSECalendarPostgresPool(ctx)
	if err != nil {
		return 0, err
	}

	const baseSQL = `
SELECT COUNT(*)
FROM (
	SELECT
		event_id,
		exchange,
		symbol,
		name,
		event_type,
		event_category,
		date,
		event_timestamp,
		headline,
		is_important,
		importance_score,
		'announcement'::text AS stream
	FROM corporate_announcements
	UNION ALL
	SELECT
		event_id,
		exchange,
		symbol,
		name,
		event_type,
		event_category,
		date,
		event_timestamp,
		headline,
		is_important,
		importance_score,
		'action'::text AS stream
	FROM corporate_actions
) calendar_events
WHERE UPPER(exchange) = 'NSE'`

	args := make([]any, 0, 5)
	b := strings.Builder{}
	b.WriteString(baseSQL)

	appendArg := func(clause string, value any) {
		args = append(args, value)
		b.WriteString("\n")
		b.WriteString(fmt.Sprintf(clause, len(args)))
	}

	if date != "" {
		appendArg("AND date = $%d::date", date)
	} else {
		if from != "" {
			appendArg("AND date >= $%d::date", from)
		}
		if to != "" {
			appendArg("AND date <= $%d::date", to)
		}
	}
	if symbol != "" {
		appendArg("AND (UPPER(symbol) = UPPER($%d) OR name ILIKE '%%' || $%d || '%%')", symbol)
	}
	if eventType != "" && eventType != "all" {
		appendArg("AND LOWER(event_type) = LOWER($%d)", eventType)
	}

	var total int
	if err := pool.QueryRow(ctx, b.String(), args...).Scan(&total); err != nil {
		return 0, fmt.Errorf("postgres all-calendar count query failed: %w", err)
	}

	return total, nil
}

func fetchNSECalendarFromPostgres(
	ctx context.Context,
	endpointType string,
	date string,
	from string,
	to string,
	symbol string,
	eventType string,
	limit int,
	offset int,
) ([]calendareventsengine.CalendarEvent, time.Time, error) {
	pool, err := getNSECalendarPostgresPool(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}

	var selectSQL string
	switch endpointType {
	case "corporate_announcements":
		selectSQL = `
SELECT
	event_id,
	COALESCE(instrument_id, ''),
	exchange,
	symbol,
	name,
	COALESCE(sector, ''),
	event_type,
	event_category,
	TO_CHAR(date, 'YYYY-MM-DD'),
	event_timestamp,
	event_time,
	COALESCE(headline, ''),
	COALESCE(short_title, ''),
	COALESCE(display_date, ''),
	COALESCE(event_group, ''),
	COALESCE(description, ''),
	COALESCE(attachment_text, ''),
	COALESCE(attachment_url, ''),
	'',
	'',
	NULL::double precision,
	'',
	is_important,
	importance_score,
	is_upcoming,
	days_to_event,
	COALESCE(source, ''),
	raw_type,
	ingested_at
FROM corporate_announcements
WHERE UPPER(exchange) = 'NSE'`
	case "corporate_actions":
		selectSQL = `
SELECT
	event_id,
	COALESCE(instrument_id, ''),
	exchange,
	symbol,
	name,
	COALESCE(sector, ''),
	event_type,
	event_category,
	TO_CHAR(date, 'YYYY-MM-DD'),
	event_timestamp,
	event_time,
	COALESCE(headline, ''),
	COALESCE(short_title, ''),
	COALESCE(display_date, ''),
	COALESCE(event_group, ''),
	COALESCE(description, ''),
	'',
	'',
	COALESCE(TO_CHAR(ex_date, 'YYYY-MM-DD'), ''),
	COALESCE(TO_CHAR(record_date, 'YYYY-MM-DD'), ''),
	value,
	COALESCE(currency, ''),
	is_important,
	importance_score,
	is_upcoming,
	days_to_event,
	COALESCE(source, ''),
	raw_type,
	ingested_at
FROM corporate_actions
WHERE UPPER(exchange) = 'NSE'`
	default:
		return nil, time.Time{}, fmt.Errorf("unsupported endpointType: %s", endpointType)
	}

	args := make([]any, 0, 5)
	b := strings.Builder{}
	b.WriteString(selectSQL)

	appendArg := func(clause string, value any) {
		args = append(args, value)
		b.WriteString("\n")
		b.WriteString(fmt.Sprintf(clause, len(args)))
	}

	if date != "" {
		appendArg("AND date = $%d::date", date)
	} else {
		if from != "" {
			appendArg("AND date >= $%d::date", from)
		}
		if to != "" {
			appendArg("AND date <= $%d::date", to)
		}
	}
	if symbol != "" {
		appendArg("AND (UPPER(symbol) = UPPER($%d) OR name ILIKE '%%' || $%d || '%%')", symbol)
	}
	if eventType != "" && eventType != "all" {
		appendArg("AND LOWER(event_type) = LOWER($%d)", eventType)
	}

	b.WriteString("\nORDER BY date ASC, is_important DESC, importance_score DESC, event_timestamp ASC, event_id ASC")

	args = append(args, limit)
	b.WriteString(fmt.Sprintf("\nLIMIT $%d", len(args)))
	args = append(args, offset)
	b.WriteString(fmt.Sprintf("\nOFFSET $%d", len(args)))

	rows, err := pool.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("postgres query failed: %w", err)
	}
	defer rows.Close()

	events := make([]calendareventsengine.CalendarEvent, 0, 128)
	var lastFetch time.Time

	for rows.Next() {
		var (
			eventID          string
			instrumentID     string
			exchange         string
			eventSymbol      string
			name             string
			sector           string
			evtType          string
			eventCategory    string
			eventDate        string
			eventTimestamp   int64
			eventTime        string
			headline         string
			shortTitle       string
			displayDate      string
			eventGroup       string
			description      string
			announcementText string
			attachmentURL    string
			exDate           string
			recordDate       string
			value            *float64
			currency         string
			isImportant      bool
			importanceScore  int
			isUpcoming       bool
			daysToEvent      int
			source           string
			rawType          string
			ingestedAt       time.Time
		)

		if err := rows.Scan(
			&eventID,
			&instrumentID,
			&exchange,
			&eventSymbol,
			&name,
			&sector,
			&evtType,
			&eventCategory,
			&eventDate,
			&eventTimestamp,
			&eventTime,
			&headline,
			&shortTitle,
			&displayDate,
			&eventGroup,
			&description,
			&announcementText,
			&attachmentURL,
			&exDate,
			&recordDate,
			&value,
			&currency,
			&isImportant,
			&importanceScore,
			&isUpcoming,
			&daysToEvent,
			&source,
			&rawType,
			&ingestedAt,
		); err != nil {
			return nil, time.Time{}, fmt.Errorf("postgres scan failed: %w", err)
		}

		if ingestedAt.After(lastFetch) {
			lastFetch = ingestedAt
		}

		datePtr := eventDate
		ev := calendareventsengine.CalendarEvent{
			EventID:         eventID,
			InstrumentID:    instrumentID,
			Exchange:        exchange,
			Symbol:          eventSymbol,
			Name:            name,
			Sector:          sector,
			EventType:       evtType,
			EventCategory:   eventCategory,
			Date:            &datePtr,
			EventTimestamp:  eventTimestamp,
			EventTime:       eventTime,
			Headline:        headline,
			ShortTitle:      shortTitle,
			DisplayDate:     displayDate,
			EventGroup:      eventGroup,
			Description:     description,
			Value:           value,
			Currency:        currency,
			IsImportant:     isImportant,
			ImportanceScore: importanceScore,
			IsUpcoming:      isUpcoming,
			DaysToEvent:     daysToEvent,
			Source:          source,
			RawType:         rawType,
		}

		if announcementText != "" {
			v := announcementText
			ev.AnnouncementText = &v
		}
		if attachmentURL != "" {
			v := attachmentURL
			ev.AttachmentURL = &v
		}
		if exDate != "" {
			v := exDate
			ev.ExDate = &v
		}
		if recordDate != "" {
			v := recordDate
			ev.RecordDate = &v
		}

		events = append(events, ev)
	}

	if err := rows.Err(); err != nil {
		return nil, time.Time{}, fmt.Errorf("postgres rows error: %w", err)
	}

	return events, lastFetch, nil
}

func fetchNSECalendarAllFromPostgres(
	ctx context.Context,
	date string,
	from string,
	to string,
	symbol string,
	eventType string,
	limit int,
	offset int,
) ([]map[string]any, error) {
	pool, err := getNSECalendarPostgresPool(ctx)
	if err != nil {
		return nil, err
	}

	const baseSQL = `
SELECT
	event_id,
	instrument_id,
	symbol,
	event_type,
	event_category,
	TO_CHAR(date, 'YYYY-MM-DD') AS event_date,
	event_timestamp,
	COALESCE(headline, '') AS headline,
	COALESCE(attachment_text, '') AS attachment_text,
	COALESCE(attachment_url, '') AS attachment_url,
	stream,
	is_important,
	importance_score
FROM (
	SELECT
		event_id,
		COALESCE(instrument_id, '') AS instrument_id,
		exchange,
		symbol,
		name,
		event_type,
		event_category,
		date,
		event_timestamp,
		headline,
		COALESCE(attachment_text, '') AS attachment_text,
		COALESCE(attachment_url, '') AS attachment_url,
		is_important,
		importance_score,
		'announcement'::text AS stream
	FROM corporate_announcements
	UNION ALL
	SELECT
		event_id,
		COALESCE(instrument_id, '') AS instrument_id,
		exchange,
		symbol,
		name,
		event_type,
		event_category,
		date,
		event_timestamp,
		headline,
		''::text AS attachment_text,
		''::text AS attachment_url,
		is_important,
		importance_score,
		'action'::text AS stream
	FROM corporate_actions
) calendar_events
WHERE UPPER(exchange) = 'NSE'`

	args := make([]any, 0, 5)
	b := strings.Builder{}
	b.WriteString(baseSQL)

	appendArg := func(clause string, value any) {
		args = append(args, value)
		b.WriteString("\n")
		b.WriteString(fmt.Sprintf(clause, len(args)))
	}

	if date != "" {
		appendArg("AND date = $%d::date", date)
	} else {
		if from != "" {
			appendArg("AND date >= $%d::date", from)
		}
		if to != "" {
			appendArg("AND date <= $%d::date", to)
		}
	}
	if symbol != "" {
		appendArg("AND (UPPER(symbol) = UPPER($%d) OR name ILIKE '%%' || $%d || '%%')", symbol)
	}
	if eventType != "" && eventType != "all" {
		appendArg("AND LOWER(event_type) = LOWER($%d)", eventType)
	}

	b.WriteString("\nORDER BY date ASC, is_important DESC, importance_score DESC, event_timestamp ASC, event_id ASC")

	args = append(args, limit)
	b.WriteString(fmt.Sprintf("\nLIMIT $%d", len(args)))
	args = append(args, offset)
	b.WriteString(fmt.Sprintf("\nOFFSET $%d", len(args)))

	rows, err := pool.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("postgres all-calendar query failed: %w", err)
	}
	defer rows.Close()

	events := make([]map[string]any, 0, 256)
	for rows.Next() {
		var (
			eventID         string
			instrumentID    string
			eventSymbol     string
			evtType         string
			eventCategory   string
			eventDate       string
			eventTimestamp  int64
			headline        string
			announcementText string
			attachmentURL   string
			stream          string
			isImportant     bool
			importanceScore int
		)

		if err := rows.Scan(
			&eventID,
			&instrumentID,
			&eventSymbol,
			&evtType,
			&eventCategory,
			&eventDate,
			&eventTimestamp,
			&headline,
			&announcementText,
			&attachmentURL,
			&stream,
			&isImportant,
			&importanceScore,
		); err != nil {
			return nil, fmt.Errorf("postgres all-calendar scan failed: %w", err)
		}

		events = append(events, map[string]any{
			"eventId":         eventID,
			"instrumentId":    instrumentID,
			"symbol":          eventSymbol,
			"eventType":       evtType,
			"eventCategory":   eventCategory,
			"date":            eventDate,
			"eventTimestamp":  eventTimestamp,
			"headline":        headline,
			"attchmntText":    announcementText,
			"attchmntFile":    attachmentURL,
			"stream":          stream,
			"isImportant":     isImportant,
			"importanceScore": importanceScore,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres all-calendar rows error: %w", err)
	}

	return events, nil
}



