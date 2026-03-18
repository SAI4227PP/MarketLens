package alphalab

import (
	"fmt"
	"strings"
	"time"
)

type walkForwardWindow struct {
	TrainStart string
	TrainEnd   string
	TestStart  string
	TestEnd    string
}

func buildWalkForwardWindows(req RunRequest) ([]walkForwardWindow, error) {
	end := time.Now().UTC()
	if strings.TrimSpace(req.EndDate) != "" {
		v, err := time.Parse("2006-01-02", strings.TrimSpace(req.EndDate))
		if err != nil {
			return nil, fmt.Errorf("invalid end_date: %w", err)
		}
		end = v
	}
	start := resolveStartFromPeriod(req.Period, end)
	if strings.TrimSpace(req.StartDate) != "" {
		v, err := time.Parse("2006-01-02", strings.TrimSpace(req.StartDate))
		if err != nil {
			return nil, fmt.Errorf("invalid start_date: %w", err)
		}
		start = v
	}
	if !start.Before(end) {
		return nil, fmt.Errorf("start_date must be before end_date")
	}
	trainMonths := req.WFTrainMonths
	testMonths := req.WFTestMonths
	stepMonths := req.WFStepMonths
	if trainMonths <= 0 || testMonths <= 0 || stepMonths <= 0 {
		return nil, fmt.Errorf("walk-forward months must be > 0")
	}

	curTrainStart := start
	out := make([]walkForwardWindow, 0, 24)
	for {
		trainEnd := curTrainStart.AddDate(0, trainMonths, 0)
		testStart := trainEnd
		testEnd := testStart.AddDate(0, testMonths, 0)
		if !testEnd.Before(end) {
			if testStart.Before(end) {
				testEnd = end
			} else {
				break
			}
		}
		if !curTrainStart.Before(trainEnd) || !testStart.Before(testEnd) {
			break
		}
		out = append(out, walkForwardWindow{
			TrainStart: curTrainStart.Format("2006-01-02"),
			TrainEnd:   trainEnd.Format("2006-01-02"),
			TestStart:  testStart.Format("2006-01-02"),
			TestEnd:    testEnd.Format("2006-01-02"),
		})
		next := curTrainStart.AddDate(0, stepMonths, 0)
		if !next.Before(end) {
			break
		}
		curTrainStart = next
	}
	return out, nil
}

func resolveStartFromPeriod(period string, end time.Time) time.Time {
	switch strings.ToLower(strings.TrimSpace(period)) {
	case "1m":
		return end.AddDate(0, -1, 0)
	case "3m":
		return end.AddDate(0, -3, 0)
	case "6m":
		return end.AddDate(0, -6, 0)
	case "1y":
		return end.AddDate(-1, 0, 0)
	case "3y":
		return end.AddDate(-3, 0, 0)
	case "5y":
		return end.AddDate(-5, 0, 0)
	case "10y":
		return end.AddDate(-10, 0, 0)
	default:
		return end.AddDate(-1, 0, 0)
	}
}
