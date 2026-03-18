package alphalab

import (
	"context"
	"fmt"
	"strings"
)

func (l *AlphaLab) loadEnabledFactorUniverse(ctx context.Context) ([]string, error) {
	q := fmt.Sprintf(`SELECT factor_name
FROM %s.factor_definitions
WHERE enabled = 1
ORDER BY updated_at DESC, factor_name ASC
FORMAT JSONEachRow`, l.cfg.ClickHouseDatabase)
	rows, err := l.query.QueryJSONEachRow(ctx, q, nil, 512)
	if err != nil {
		return nil, err
	}
	factors := make([]string, 0, len(rows))
	for _, row := range rows {
		f := strings.ToLower(strings.TrimSpace(fmt.Sprintf("%v", row["factor_name"])))
		if f == "" {
			continue
		}
		factors = append(factors, f)
	}
	return factors, nil
}
