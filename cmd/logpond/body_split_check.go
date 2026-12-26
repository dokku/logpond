package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query/parser"
)

// checkBodySplit logs, once, each saved query with a free-text term
// whose results may differ since #143 stored each message once
// (parser.SplitTextTerms): one warn line a query,
// naming it, whether it has an enabled alert, and the terms. The
// catalog's marker keeps later starts from logging the same queries
// again. It runs before the alert evaluator and the HTTP server start.
func checkBodySplit(ctx context.Context, cat *catalog.Catalog, logger *slog.Logger, now time.Time) error {
	done, err := cat.StartupCheckDone(ctx, catalog.StartupCheckBodySplit)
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
		terms := parser.SplitTextTerms(sq.QueryJSON)
		if len(terms) == 0 {
			continue
		}
		affected++
		logger.Warn(`saved query free text may match differently since this upgrade: a term with a ", a \ or a wildcard no longer matches across the edge of an event's message, or the message's escaped spelling; check whether a term relied on the line around an event's message`,
			"saved_query_id", sq.ID, "name", sq.Name, "alert_enabled", alerting[sq.ID], "terms", terms)
	}
	if affected > 0 {
		logger.Warn(fmt.Sprintf("%d saved queries hold free text that may match differently; see the release notes' Upgrading section", affected))
	}
	return cat.MarkStartupCheckDone(ctx, catalog.StartupCheckBodySplit, now)
}
