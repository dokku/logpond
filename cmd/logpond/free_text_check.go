package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query/parser"
)

// checkFreeText logs, once, each saved query whose results may differ
// since #321 made each free-text word match on its own: one warn line a
// query, naming it, whether it has an enabled alert, and why
// (parser.FreeTextChanges). The catalog's marker keeps later starts
// from logging the same queries again. It runs before the alert
// evaluator and the HTTP server start.
func checkFreeText(ctx context.Context, cat *catalog.Catalog, logger *slog.Logger, now time.Time) error {
	done, err := cat.FreeTextChecked(ctx)
	if err != nil || done {
		return err
	}
	saved, err := cat.ListSavedQueries(ctx)
	if err != nil {
		return err
	}
	alerts, err := cat.ListAlerts(ctx, true)
	if err != nil {
		return err
	}
	alerting := map[string]bool{}
	for _, a := range alerts {
		alerting[a.SavedQueryID] = true
	}
	affected := 0
	for _, sq := range saved {
		// A body that isn't JSON or lacks the fields reads as empty.
		var body struct {
			Q      string `json:"q"`
			Search string `json:"search"`
		}
		_ = json.Unmarshal([]byte(sq.QueryJSON), &body)
		reasons := parser.FreeTextChanges(body.Q, body.Search)
		if len(reasons) == 0 {
			continue
		}
		affected++
		logger.Warn("saved query free text may match differently since this upgrade: each word now matches on its own and quotes mean a phrase",
			"saved_query_id", sq.ID, "name", sq.Name, "alert_enabled", alerting[sq.ID],
			"reasons", reasons, "q", body.Q, "search", body.Search)
	}
	if affected > 0 {
		logger.Warn(fmt.Sprintf("%d saved queries changed meaning; see the release notes' Upgrading section", affected))
	}
	return cat.MarkFreeTextChecked(ctx, now)
}
