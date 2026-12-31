package mt5

import (
	"context"
	"errors"
	"sort"
)

// HistoryDeals returns all broker deals visible in the inclusive date range.
// It is the account-level history primitive used by the HTTP bridge.
func (c *Client) HistoryDeals(ctx context.Context, from, to string) ([]Deal, error) {
	period, err := historyRange(from, to)
	if err != nil {
		return nil, err
	}
	var result []Deal
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		body, err := s.request(ctx, cmdHistory, period)
		if err != nil { return err }
		rows, _, err := historyRows(body)
		if err != nil { return err }
		seen := map[uint64]bool{}
		for len(rows) >= dealSize {
			d, ok := decodeFill(rows[:dealSize])
			rows = rows[dealSize:]
			if ok && !seen[d.Ticket] {
				seen[d.Ticket] = true
				result = append(result, d)
			}
		}
		return nil
	})
	if err != nil { return nil, err }
	sort.Slice(result, func(i, j int) bool {
		if result[i].TimeMS == result[j].TimeMS { return result[i].Ticket < result[j].Ticket }
		return result[i].TimeMS < result[j].TimeMS
	})
	return result, nil
}

// PositionDeals returns fills from all orders on a position. BalanceDeals
// returns cash deposits and withdrawals (DEAL_TYPE_BALANCE) in the same range.
func (c *Client) PositionDeals(ctx context.Context, ticket uint64, from, to string) ([]Deal, error) {
	if ticket == 0 {
		return nil, errors.New("empty position ticket")
	}
	return c.historicalDeals(ctx, ticket, false, from, to)
}
func (c *Client) BalanceDeals(ctx context.Context, from, to string) ([]Deal, error) {
	return c.historicalDeals(ctx, 0, false, from, to)
}

// OrderDeals returns complete execution amounts and fees across partial fills.
func (c *Client) OrderDeals(ctx context.Context, ticket uint64, from, to string) ([]Deal, error) {
	if ticket == 0 {
		return nil, errors.New("empty order ticket")
	}
	return c.historicalDeals(ctx, ticket, true, from, to)
}
func (c *Client) historicalDeals(ctx context.Context, ticket uint64, byOrder bool, from, to string) ([]Deal, error) {
	period, err := historyRange(from, to)
	if err != nil {
		return nil, err
	}
	var result []Deal
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		body, err := s.request(ctx, cmdHistory, period)
		if err != nil {
			return err
		}
		rows, _, err := historyRows(body)
		if err != nil {
			return err
		}
		seen := map[uint64]bool{}
		for len(rows) > 0 {
			row := rows[:dealSize]
			rows = rows[dealSize:]
			var d Deal
			if ticket == 0 {
				if little.Uint32(row[152:]) != 2 {
					continue
				}
				d = Deal{Ticket: little.Uint64(row), Profit: moneyAt(row, 200), TimeMS: int64(little.Uint32(row[80:]))*1000 + int64(int32(little.Uint32(row[340:])))}
			} else {
				var ok bool
				d, ok = decodeFill(row)
				if !ok || (byOrder && d.Order != ticket) || (!byOrder && d.Position != ticket) {
					continue
				}
			}
			if d.Ticket == 0 {
				return errors.New("invalid deal ticket")
			}
			if !seen[d.Ticket] {
				result = append(result, d)
				seen[d.Ticket] = true
			}
		}
		return nil
	})
	return result, err
}

// InvalidateQuote discards one instrument when a multiplexed feed is reset.
func (c *Client) InvalidateQuote(symbol string) {
	c.mu.Lock()
	delete(c.quotes, symbol)
	c.quoteEpoch++
	c.valuationPending = true
	c.mu.Unlock()
	c.revalue()
}
